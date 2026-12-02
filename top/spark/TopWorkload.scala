package org.apache.spark.shuffle.top

import java.io.{File, PrintWriter}
import org.apache.spark.{Partition, SparkConf, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.rdd.RDD
import scala.reflect.ClassTag

class OwnedRDD[T: ClassTag](parent: RDD[T], owners: Array[String]) extends RDD[T](parent) {
  override protected def getPartitions: Array[Partition] = firstParent[T].partitions
  override protected def getPreferredLocations(p: Partition): Seq[String] = Seq(owners(p.index / (TopWorkload.Partitions / owners.length)))
  override def compute(p: Partition, context: TaskContext): Iterator[T] =
    firstParent[T].iterator(p, context)
}

object TopWorkload {
  val Partitions = 32
  def hosts(conf: SparkConf): Array[String] = {
    val addresses = conf.get("spark.top.hosts").split(",", -1).map(_.trim)
    require(addresses.forall(_.nonEmpty) && addresses.distinct.length == addresses.length &&
      Partitions % addresses.length == 0, "Executor hosts must evenly divide the TOP partitions")
    addresses
  }
  def enabled(conf: SparkConf): Boolean = conf.get("spark.shuffle.manager", "").endsWith("TopShuffleManager")
  def placement(conf: SparkConf): Boolean = enabled(conf) || conf.getBoolean("spark.top.placement.enforce", false)
  def configure(conf: SparkConf): Unit = if(placement(conf)) {
    require(conf.get("spark.master").startsWith("spark://"), "TOP requires standalone Spark")
    conf.setMaster("top://" + conf.get("spark.master").stripPrefix("spark://"))
    require(!conf.getBoolean("spark.speculation", false))
    require(!conf.getBoolean("spark.dynamicAllocation.enabled", false))
    val localPartitions = Partitions / hosts(conf).length
    require(conf.getInt("spark.executor.cores", localPartitions) == localPartitions)
    conf.set("spark.task.maxFailures", "1").set("spark.stage.maxConsecutiveAttempts", "1")
    conf.set("spark.deploy.maxExecutorRetries", "0")
  }
  def owned[T: ClassTag](input: RDD[T]): RDD[T] = {
    val conf = input.sparkContext.getConf
    if(placement(conf)) {
      require(input.partitions.length == 32, "TOP requires 32 partitions")
      new OwnedRDD(input, hosts(conf))
    } else input
  }
  def marker(conf: SparkConf, name: String): File = new File(conf.get("spark.top.control"), name)
  def write(file: File, text: String): Unit = {
    val w = new PrintWriter(file); try w.println(text) finally w.close()
  }
  def waitFor(file: File): Unit = while(!file.isFile) Thread.sleep(100)
  def initialize(sc: SparkContext): Unit = if(enabled(sc.getConf)) {
    sc.setJobGroup("top-initialize", "Initialize executor TOP runtimes")
    owned(sc.parallelize(0 until 32, 32)).foreachPartition { _ => TopExecutor.initialize() }
    write(marker(sc.getConf, "initialized"), "ready")
    waitFor(marker(sc.getConf, "start"))
  }
  def complete(sc: SparkContext): Unit = if(enabled(sc.getConf)) {
    sc.setJobGroup("top-statistics", "Collect native shuffle statistics")
    val localPartitions = Partitions / hosts(sc.getConf).length
    val reports = owned(sc.parallelize(0 until 32, 32)).mapPartitions { _ =>
      if(TaskContext.getPartitionId() % localPartitions == 0) {
        TopNative.complete(TopExecutor.handle)
        Iterator(TopNative.statistics(TopExecutor.handle))
      } else Iterator.empty
    }.collect().distinct
    write(marker(sc.getConf, "native.json"), reports.mkString("[", ",", "]"))
  }
  def shutdown(sc: SparkContext): Unit = {
    if(enabled(sc.getConf)) {
      write(marker(sc.getConf, "finished"), "finished")
      waitFor(marker(sc.getConf, "dpu-stopped"))
    }
    sc.stop()
  }
}

object TopExecutor {
  @volatile private var runtime = 0L
  private var attempted = false
  def initialize(): Long = synchronized {
    if(!attempted) {
      attempted = true
      val conf = SparkEnv.get.conf
      val release = TopWorkload.marker(conf, "dpu-stopped")
      Runtime.getRuntime.addShutdownHook(new Thread(new Runnable {
        override def run(): Unit = { TopWorkload.waitFor(release); TopNative.close(0L) }
      }, "top-memory-lifetime"))
      runtime = TopNative.open(conf.get("spark.top.config"),
        conf.getSizeAsBytes("spark.top.dma.writeSize", "512m"),
        conf.getSizeAsBytes("spark.top.dma.readSize", "1g"),
        conf.getSizeAsBytes("spark.top.dma.spillSize", "512m"),
        conf.getBoolean("spark.top.input.variablePartitions", false),
        TopFinalAggregation.useSpark(conf),
        conf.getSizeAsBytes("spark.top.jvm.bufferSize", "4g"),
        org.apache.spark.util.Utils.getLocalDir(conf))
      if(conf.get("spark.top.mode") == "filter") {
        val predicate = FilterPredicate.fromConf(conf)
        TopNative.checkFilter(runtime, predicate.fieldId, predicate.minimum, predicate.maximum)
      }
      if(Set("topk", "skyline", "semijoin").contains(conf.get("spark.top.mode"))) {
        val query = QueryDescriptor.fromConf(conf)
        TopNative.checkQuery(runtime, query.modeId, query.k, query.buildDigest)
      }
    }
    require(runtime != 0L, "TOP initialization failed")
    runtime
  }
  def handle: Long = initialize()
  def stop(): Unit = synchronized {
    if(attempted) {
      TopWorkload.waitFor(TopWorkload.marker(SparkEnv.get.conf, "dpu-stopped"))
      TopNative.close(runtime); runtime = 0L
    }
  }
}
