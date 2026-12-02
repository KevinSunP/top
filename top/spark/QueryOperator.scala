package org.apache.spark.shuffle.top

import java.nio.{ByteBuffer, ByteOrder}
import java.security.MessageDigest
import org.apache.spark.{HashPartitioner, Partitioner, SparkConf, SparkEnv, TaskContext}
import org.apache.spark.rdd.RDD
import scala.collection.mutable

case class QueryDescriptor(mode: String, k: Int = 10, buildPath: String = "",
    buildDigest: String = "", buildBudget: Long = 67108864L) extends Serializable {
  require(Set("topk", "skyline", "semijoin").contains(mode))
  require(k >= 0 && buildBudget >= 0)
  if(mode == "semijoin") require(buildPath.nonEmpty && buildDigest.matches("[0-9a-f]{64}"))
  def modeId: Int = Map("topk" -> 5, "skyline" -> 6, "semijoin" -> 7)(mode)
}
object QueryDescriptor {
  def fromConf(c: SparkConf): QueryDescriptor = QueryDescriptor(c.get("spark.top.mode"),
    c.getInt("spark.top.topk.k", 10), c.get("spark.top.semijoin.buildPath", ""),
    c.get("spark.top.semijoin.buildDigest", ""), c.getSizeAsBytes("spark.top.semijoin.buildBudget", "64m"))
}
class GlobalOwnerPartitioner(val numPartitions: Int) extends Partitioner {
  require(numPartitions > 0)
  override def getPartition(key: Any): Int = 0
  override def equals(other: Any): Boolean = other match {
    case p: GlobalOwnerPartitioner => p.numPartitions == numPartitions
    case _ => false
  }
  override def hashCode(): Int = numPartitions * 31 + 7
}
object QueryOperator {
  private var cachedBuild: Option[(QueryDescriptor, Array[Int])] = None
  // Better records compare negative; the priority queue keeps the worst at its root.
  val ranking: Ordering[(Int, Int)] = new Ordering[(Int, Int)] with Serializable {
    def compare(a: (Int, Int), b: (Int, Int)): Int = {
      val score = java.lang.Integer.compare(b._2, a._2)
      if(score != 0) score else java.lang.Integer.compare(a._1, b._1)
    }
  }
  def topK(rows: Iterator[(Int, Int)], k: Int): Array[(Int, Int)] = {
    require(k >= 0)
    val heap = mutable.PriorityQueue.empty[(Int, Int)](ranking)
    rows.foreach { row =>
      if(heap.size < k) heap.enqueue(row)
      else if(k > 0 && ranking.lt(row, heap.head)) { heap.dequeue(); heap.enqueue(row) }
    }
    heap.dequeueAll.reverse.toArray
  }
  def loadBuild(d: QueryDescriptor): Array[Int] = synchronized {
    cachedBuild match {
      case Some((descriptor, keys)) if descriptor == d => return keys
      case _ =>
    }
    val source = scala.io.Source.fromFile(d.buildPath, "UTF-8")
    val keys = mutable.ArrayBuilder.make[Int]
    val hash = MessageDigest.getInstance("SHA-256")
    var previous: Option[Int] = None
    var count = 0L
    try source.getLines().foreach { line =>
      require(line.matches("-?[0-9]+"), "Invalid build key")
      val key = line.toInt
      require(previous.forall(_ <= key), "Build keys must be sorted")
      if(!previous.contains(key)) {
        count += 1; require(count <= d.buildBudget / 4, "Build exceeds memory budget")
        keys += key
        hash.update(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(key).array())
      }
      previous = Some(key)
    } finally source.close()
    require(WordCount.hex(hash.digest()) == d.buildDigest, "Build digest differs")
    val result = keys.result()
    cachedBuild = Some((d, result))
    result
  }
  def finish(rows: Iterator[(Int, Int)], d: QueryDescriptor, context: TaskContext): Iterator[(Int, Int)] = d.mode match {
    case "topk" => topK(rows, d.k).iterator
    case "semijoin" =>
      val keys = loadBuild(d)
      rows.filter(p => java.util.Arrays.binarySearch(keys, p._1) >= 0)
    case "skyline" =>
      val candidates = BlockSkyline.candidates(rows)
      val sorted = TopFinalAggregation.sort[(Int, Int), Int](candidates.map(p => (p, 0)),
        Ordering.Tuple2[Int, Int], SparkEnv.get.serializer, context)
      var best: Option[Int] = None
      sorted.map(_._1).filter { p =>
        if(best.forall(p._2 < _)) { best = Some(p._2); true } else false
      }
  }
  def exchange(input: RDD[(Int, Int)], d: QueryDescriptor, reducers: Int): RDD[(Int, Int)] = {
    val conf = input.sparkContext.getConf
    if(TopWorkload.enabled(conf)) require(QueryDescriptor.fromConf(conf) == d)
    val localPruning = conf.getBoolean("spark.top.query.localPruning", false)
    require(!localPruning || (Set("skyline", "topk").contains(d.mode) && !TopWorkload.enabled(conf)))
    val raw = if(localPruning && d.mode == "skyline") input.mapPartitions(rows => BlockSkyline.candidates(rows))
              else if(localPruning) input.mapPartitions(rows => topK(rows, d.k).iterator, preservesPartitioning = false)
              else input.mapPartitions(rows => rows, preservesPartitioning = false)
    val partitioner = if(d.mode == "skyline") new GlobalOwnerPartitioner(reducers) else new HashPartitioner(reducers)
    val shuffled = raw.partitionBy(partitioner)
    if(TopWorkload.enabled(conf)) shuffled
    else shuffled.mapPartitions(rows => finish(rows, d, TaskContext.get()), preservesPartitioning = true)
  }
  def collect(input: RDD[(Int, Int)], d: QueryDescriptor, reducers: Int): Array[(Int, Int)] = {
    val parts = TopWorkload.owned(exchange(input, d, reducers)).collect()
    if(d.mode == "topk") topK(parts.iterator, d.k) else parts
  }
  def mix(value: Int): Int = {
    var x = value; x ^= x >>> 16; x *= 0x7feb352d; x ^= x >>> 15
    x *= 0x846ca68b; x ^ (x >>> 16)
  }
  def generate(mode: String, id: Int, seed: Int, keys: Int): (Int, Int) = {
    val a = mix(id ^ seed); val b = mix(id ^ seed ^ 0x9e3779b9)
    def coordinate(n: Int): Int = ((n.toLong & 0xffffffffL) % keys).toInt - keys / 2
    if(mode == "topk") (id, b) else (coordinate(a), if(mode == "skyline") coordinate(b) else b)
  }
}
