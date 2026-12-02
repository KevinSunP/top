package org.apache.spark.shuffle.top

import java.nio.{ByteBuffer, ByteOrder}
import org.apache.spark.{Aggregator, HashPartitioner, InterruptibleIterator, RangePartitioner, ShuffleDependency, SparkConf, SparkEnv, TaskContext}
import org.apache.spark.scheduler.MapStatus
import org.apache.spark.shuffle._
import org.apache.spark.serializer.Serializer
import org.apache.spark.util.CompletionIterator
import org.apache.spark.util.collection.ExternalSorter

class TopShuffleHandle(id: Int, val mode: String, val bounds: Array[Int],
    val dependency: Option[ShuffleDependency[Any, Any, Any]] = None,
    val filter: Option[FilterPredicate] = None,
    val query: Option[QueryDescriptor] = None) extends ShuffleHandle(id)

object TopFinalAggregation {
  def useSpark(conf: SparkConf): Boolean = {
    val selected = conf.get("spark.top.finalAggregator", "spark")
    require(Set("native", "spark").contains(selected),
      "spark.top.finalAggregator must be native or spark")
    selected == "spark"
  }

  def combine[K, V, C](records: Iterator[(K, V)], aggregator: Aggregator[K, V, C],
      mapSideCombine: Boolean, context: TaskContext): Iterator[(K, C)] = {
    if(mapSideCombine)
      aggregator.combineCombinersByKey(records.asInstanceOf[Iterator[(K, C)]], context)
    else aggregator.combineValuesByKey(records, context)
  }

  def sort[K, C](records: Iterator[Product2[K, C]], ordering: Ordering[K],
      serializer: Serializer, context: TaskContext): Iterator[Product2[K, C]] = {
    val sorter = new ExternalSorter[K, C, C](context, ordering = Some(ordering), serializer = serializer)
    context.addTaskCompletionListener[Unit](_ => sorter.stop())
    sorter.insertAll(records)
    context.taskMetrics().incMemoryBytesSpilled(sorter.memoryBytesSpilled)
    context.taskMetrics().incDiskBytesSpilled(sorter.diskBytesSpilled)
    context.taskMetrics().incPeakExecutionMemory(sorter.peakMemoryUsedBytes)
    CompletionIterator[Product2[K, C], Iterator[Product2[K, C]]](sorter.iterator, sorter.stop())
  }

  def finish[K, V, C](records: Iterator[(K, V)], dependency: ShuffleDependency[K, V, C],
      context: TaskContext): Iterator[Product2[K, C]] = {
    val aggregated = dependency.aggregator match {
      case Some(aggregator) => combine(records, aggregator, dependency.mapSideCombine, context)
      case None => records.asInstanceOf[Iterator[Product2[K, C]]]
    }
    dependency.keyOrdering match {
      case Some(ordering) => sort(aggregated, ordering, dependency.serializer, context)
      case None => aggregated
    }
  }
}

class TopShuffleManager(conf: SparkConf) extends ShuffleManager {
  private var registered = false
  private val sparkFinal = TopFinalAggregation.useSpark(conf)
  override val shuffleBlockResolver = new IndexShuffleBlockResolver(conf)
  override def registerShuffle[K, V, C](id: Int, maps: Int,
      dep: ShuffleDependency[K, V, C]): ShuffleHandle = synchronized {
    require(!registered && maps == 32 && dep.partitioner.numPartitions == 32,
      "TOP supports one shuffle with 32 mappers and 32 reducers")
    val mode = conf.get("spark.top.mode")
    val bounds = dep.partitioner match {
      case p: RangePartitioner[_, _] =>
        require(mode == "sort")
        val f = p.getClass.getDeclaredFields.find(_.getName.endsWith("rangeBounds")).get
        f.setAccessible(true)
        f.get(p).asInstanceOf[Array[Int]].clone()
      case _: GlobalOwnerPartitioner =>
        require(mode == "skyline")
        null
      case _: HashPartitioner =>
        require(mode == "reduce" || mode == "distinct" || Set("filter", "topk", "semijoin").contains(mode))
        null
      case other => throw new IllegalArgumentException("Unsupported TOP partitioner: " + other)
    }
    val filter = if(mode == "filter") {
      require(!dep.mapSideCombine && dep.aggregator.isEmpty && dep.keyOrdering.isEmpty,
        "Filter exchange requires raw pairs without a combiner or ordering")
      Some(FilterPredicate.fromConf(conf))
    } else None
    val query = if(Set("topk", "skyline", "semijoin").contains(mode)) {
      require(!dep.mapSideCombine && dep.aggregator.isEmpty && dep.keyOrdering.isEmpty,
        "Query exchange requires raw pairs without a combiner or ordering")
      Some(QueryDescriptor.fromConf(conf))
    } else None
    val dependency = if(sparkFinal) {
      require(query.isDefined || filter.isDefined || dep.aggregator.isDefined || dep.keyOrdering.isDefined,
        "Spark finalization requires a shuffle aggregator or key ordering")
      Some(dep.asInstanceOf[ShuffleDependency[Any, Any, Any]])
    } else None
    registered = true
    new TopShuffleHandle(id, mode, bounds, dependency, filter, query)
  }
  override def getWriter[K, V](handle: ShuffleHandle, mapId: Int,
      context: TaskContext): ShuffleWriter[K, V] =
    new TopWriter[K, V](handle.asInstanceOf[TopShuffleHandle], mapId, context)
  override def getReader[K, C](handle: ShuffleHandle, start: Int, end: Int,
      context: TaskContext): ShuffleReader[K, C] = {
    require(end == start + 1, "TOP reads one reducer per task")
    new TopReader[K, C](handle.asInstanceOf[TopShuffleHandle], start, context)
  }
  override def unregisterShuffle(id: Int): Boolean = true
  override def stop(): Unit = { TopExecutor.stop(); shuffleBlockResolver.stop() }
}

class TopWriter[K, V](handle: TopShuffleHandle, mid: Int, context: TaskContext)
    extends ShuffleWriter[K, V] {
  private val runtime = TopExecutor.handle
  private val mapper = TopNative.mapperOpen(runtime, mid, handle.bounds)
  private var completed = false
  context.addTaskFailureListener((_: TaskContext, _: Throwable) => TopNative.abort(runtime))
  override def write(records: Iterator[Product2[K, V]]): Unit = {
    val batch = ByteBuffer.allocateDirect(64 * 1024).order(ByteOrder.nativeOrder())
    val start = System.nanoTime()
    var count = 0
    def flush(): Unit = if(count > 0) {
      if(context.isInterrupted()) { TopNative.abort(runtime); throw new InterruptedException("TOP mapper cancelled") }
      TopNative.append(mapper, batch, count)
      batch.clear(); count = 0
    }
    records.foreach { row =>
      val pair = if(handle.mode == "distinct") {
        require(row._2 == null, "Distinct shuffle expects tuple keys and null values")
        row._1.asInstanceOf[(Int, Int)]
      } else (row._1.asInstanceOf[Int], row._2.asInstanceOf[Int])
      if(handle.mode == "distinct") require(pair._2 == 1, "TOP Distinct workload values must equal one")
      batch.putInt(pair._1).putInt(pair._2); count += 1
      if(!batch.hasRemaining) flush()
    }
    flush(); TopNative.finish(mapper); completed = true
    context.taskMetrics().shuffleWriteMetrics.incWriteTime(System.nanoTime() - start)
  }
  override def stop(success: Boolean): Option[MapStatus] = {
    if(!success || !completed) { TopNative.abort(runtime); None }
    else Some(MapStatus(SparkEnv.get.blockManager.blockManagerId, Array.fill[Long](32)(1L)))
  }
}

class TopReader[K, C](handle: TopShuffleHandle, rid: Int, context: TaskContext)
    extends ShuffleReader[K, C] {
  private def records(): Iterator[Product2[K, C]] = new Iterator[Product2[K, C]] {
    private val runtime = TopExecutor.handle
    private val batch = ByteBuffer.allocateDirect(64 * 1024).order(ByteOrder.nativeOrder())
    private var remaining = 0
    private var offset = 0L
    private var ended = false
    context.addTaskFailureListener((_: TaskContext, _: Throwable) => TopNative.abort(runtime))
    override def hasNext: Boolean = {
      if(remaining == 0 && !ended) {
        var n = -2
        while(n == -2) {
          if(context.isInterrupted()) { TopNative.abort(runtime); throw new InterruptedException("TOP reducer cancelled") }
          n = TopNative.read(runtime, rid, offset, batch)
          if(n == -2) Thread.sleep(1)
        }
        remaining = n; offset += n; batch.clear(); ended = n == 0
      }
      remaining > 0
    }
    override def next(): Product2[K, C] = {
      if(!hasNext) throw new NoSuchElementException("TOP reducer exhausted")
      val pair = (batch.getInt(), batch.getInt()); remaining -= 1
      (if(handle.mode == "distinct") (pair, null) else pair).asInstanceOf[Product2[K, C]]
    }
  }

  override def read(): Iterator[Product2[K, C]] = handle.dependency match {
    case None => records()
    case Some(dependency) =>
      val dep = dependency.asInstanceOf[ShuffleDependency[K, Any, C]]
      val combined = handle.filter match {
        case Some(predicate) => records().filter { row =>
          predicate.accepts(row._1.asInstanceOf[Int], row._2.asInstanceOf[Int])
        }
        case None => handle.query match {
          case Some(query) => QueryOperator.finish(records().asInstanceOf[Iterator[(Int, Int)]], query, context)
            .asInstanceOf[Iterator[Product2[K, C]]]
          case None => TopFinalAggregation.finish(records().asInstanceOf[Iterator[(K, Any)]], dep, context)
        }
      }
      val completed = new Iterator[Product2[K, C]] {
        private var count = 0L
        private var ended = false
        override def hasNext: Boolean = {
          val more = combined.hasNext
          if(!more && !ended) {
            TopNative.finishRead(TopExecutor.handle, rid, count)
            ended = true
          }
          more
        }
        override def next(): Product2[K, C] = {
          if(!hasNext) throw new NoSuchElementException("TOP JVM reducer exhausted")
          val pair = combined.next()
          count += 1
          pair
        }
      }
      new InterruptibleIterator(context, completed)
  }
}
