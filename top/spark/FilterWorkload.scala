package org.apache.spark.shuffle.top

import java.io.{File, PrintWriter}
import org.apache.spark.{SparkConf, SparkContext}

/** Filter plus exchange over the shared legacy-v1 uniform input. */
object FilterWorkload {
  def main(args: Array[String]): Unit = {
    require(args.length == 9 && args(0) == "filter",
      "Usage: FilterWorkload filter entries mappers reducers keys uniform skew seed result.json")
    val entries = args(1).toLong
    val mappers = args(2).toInt
    val reducers = args(3).toInt
    val keys = args(4).toInt
    val distribution = args(5)
    val skew = args(6).toDouble
    val seed = args(7).toLong
    require(entries > 0 && mappers > 0 && reducers > 0 && entries % mappers == 0)
    require(entries / mappers <= Int.MaxValue && keys > 0 && skew > 0)
    require(distribution == "uniform", "Filter requires uniform input")
    val conf = new SparkConf().setAppName("TOP filter exchange").set("spark.top.mode", "filter")
    val predicate = FilterPredicate.fromConf(conf)
    TopWorkload.configure(conf)
    val sc = new SparkContext(conf)
    try {
      val setupStarted = System.nanoTime()
      TopWorkload.initialize(sc)
      val perMapper = (entries / mappers).toInt
      val generated = sc.parallelize(0 until mappers, mappers).mapPartitions { _ =>
        Iterator.range(0, perMapper).map(index => (index % keys, 1))
      }
      // The input is identical to uniform RBK; predicates and alpha share its cache.
      val diskInput = SyntheticCache(generated, "reduce", entries, mappers, keys, distribution, skew, seed)
      sc.setJobGroup("prepare", "Load and materialize the uniform input cache")
      val cached = diskInput.persist()
      val placed = TopWorkload.owned(cached)
      require(SyntheticCache.materialize(cached, placed) == entries)
      val storage = sc.getRDDStorageInfo.find(_.id == cached.id).get
      val readsBefore = diskInput.inputReads.value
      val output = FilterOperator(placed, predicate, reducers)
      val outputDirectory = conf.get("spark.top.query.outputRoot",
        new File(new File(args(8)).getParentFile, "query-output").getAbsolutePath)
      val setupSeconds = (System.nanoTime() - setupStarted) / 1e9
      sc.setJobGroup("shuffle", "Filter, exchange and write accepted records")
      val start = System.nanoTime()
      val calibration = sc.getConf.getBoolean("spark.top.calibration.shuffleOnly", false)
      val counts = if(calibration) QueryOutput.count(output) else QueryOutput.write(output, outputDirectory)
      val seconds = (System.nanoTime() - start) / 1e9
      val reads = diskInput.inputReads.value - readsBefore
      require(reads == 0, "Shuffle reread the input cache")
      val outputRecords = counts.map(_._2).sum
      if(ShuffleCalibration.finish(sc, args(8),
          "mode" -> "filter", "data_contract" -> "legacy-v1", "distribution" -> distribution,
          "entries" -> entries, "logical_bytes" -> (entries * 8), "mappers" -> mappers,
          "reducers" -> reducers, "keys" -> keys, "seed" -> seed,
          "cached_partitions" -> storage.numCachedPartitions, "cache_bytes" -> storage.memSize,
          "input_reads_during_shuffle" -> reads, "action_seconds" -> seconds,
          "output_records" -> outputRecords, "setup_seconds" -> setupSeconds,
          "complete_seconds" -> (setupSeconds + seconds), "map_side_combine" -> false,
          "filter_field" -> predicate.field, "filter_min" -> predicate.minimum, "filter_max" -> predicate.maximum)) {
        cached.unpersist(blocking = true)
        return
      }
      val partitions = counts.map { case (rid,count) => s"[$rid,$count]" }.mkString("[",",","]")
      val directoryJson = "\"" + outputDirectory.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
      val json = s"""{"variant":"shared","data_contract":"legacy-v1","mode":"filter","distribution":"uniform","entries":$entries,"logical_bytes":${entries * 8},"mappers":$mappers,"reducers":$reducers,"keys":$keys,"seed":$seed,"cached_partitions":${storage.numCachedPartitions},"cache_bytes":${storage.memSize},"input_reads_during_shuffle":$reads,"action_seconds":$seconds,"setup_seconds":$setupSeconds,"complete_seconds":${seconds+setupSeconds},"output_records":$outputRecords,"output_directory":$directoryJson,"partitions":$partitions,"filter_field":"${predicate.field}","filter_min":${predicate.minimum},"filter_max":${predicate.maximum},"map_side_combine":false,"validation":"pending_external"}"""
      val report = new PrintWriter(args(8))
      try report.println(json) finally report.close()
      println("TOP_RESULT " + json)
      TopWorkload.complete(sc)
      cached.unpersist(blocking = true)
    } finally TopWorkload.shutdown(sc)
  }
}
