package org.apache.spark.shuffle.top

import java.io.{File, PrintWriter}
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.SparkSession

/** Controlled raw exchange and separately selected native Spark algorithms. */
object QueryWorkload {
  def main(args: Array[String]): Unit = {
    require(args.length == 7, "Usage: QueryWorkload mode entries mappers reducers keys seed result.json")
    val mode = args(0); val entries = args(1).toLong; val mappers = args(2).toInt
    val reducers = args(3).toInt; val keys = args(4).toInt; val seedNumber = args(5).toLong
    require(seedNumber >= 0 && seedNumber <= 0xffffffffL); val seed = seedNumber.toInt
    require(entries > 0 && entries <= Int.MaxValue && mappers > 0 && entries % mappers == 0 && keys > 0)
    val conf = new SparkConf().setAppName("TOP " + mode).set("spark.top.mode", mode)
    val descriptor = QueryDescriptor.fromConf(conf)
    val algorithm = conf.get("spark.top.query.algorithm", "exchange")
    require(Set("exchange", "native").contains(algorithm))
    require(algorithm == "exchange" || (mode != "skyline" && !TopWorkload.enabled(conf)))
    TopWorkload.configure(conf)
    val sc = new SparkContext(conf)
    try {
      val startSetup = System.nanoTime()
      // Validate the completed snapshot before admitting probe input.
      val build = if(mode == "semijoin") QueryOperator.loadBuild(descriptor) else Array.empty[Int]
      TopWorkload.initialize(sc)
      val perMapper = (entries / mappers).toInt
      val generated = sc.parallelize(0 until mappers, mappers).mapPartitionsWithIndex { (mid, _) =>
        Iterator.range(0, perMapper).map(i => QueryOperator.generate(mode, mid * perMapper + i, seed, keys))
      }
      val root = SyntheticCache.root(conf)
      val disk = new SyntheticCache(generated, s"$root/query-v1-$mode-n$entries-p$mappers-keys$keys-seed$seed", perMapper)
      val cached = disk.persist(); val placed = TopWorkload.owned(cached)
      sc.setJobGroup("prepare", "Materialize query input")
      require(SyntheticCache.materialize(cached, placed) == entries)
      val cachedPartitions = sc.getRDDStorageInfo.find(_.id == cached.id).map(_.numCachedPartitions).getOrElse(0)
      require(cachedPartitions == mappers, "Input must fit completely in memory")
      val calibration = sc.getConf.getBoolean("spark.top.calibration.shuffleOnly", false)
      val before = disk.inputReads.value
      val setupSeconds = (System.nanoTime() - startSetup) / 1e9
      sc.setJobGroup("shuffle", "Complete query including global finalization")
      val start = System.nanoTime()
      val localPruning = conf.getBoolean("spark.top.query.localPruning", false)
      require(!localPruning || algorithm == "exchange")
      val skylinePruning = localPruning && mode == "skyline"
      val sourcePolicy = if(skylinePruning) "block-local-skyline" else if(algorithm == "native") "native-" + mode else if(localPruning) "local-topk-candidates" else "raw"
      var physicalPlan = if(skylinePruning) "block-local skyline candidates then exchange; mapSideCombine=false" else if(localPruning) "partition-local top-k candidates then exchange; mapSideCombine=false" else "raw exchange; mapSideCombine=false"
      val outputDirectory = conf.get("spark.top.query.outputRoot", new File(new File(args(6)).getParentFile, "query-output").getAbsolutePath)
      var counts = Array.empty[(Int,Long)]
      val result = if(mode == "topk") {
        if(algorithm == "exchange") QueryOperator.collect(placed, descriptor, reducers)
        else {
          physicalPlan = "RDD.takeOrdered; native local candidates"
          placed.takeOrdered(descriptor.k)(QueryOperator.ranking)
        }
      } else if(algorithm == "native") {
        val spark = SparkSession.builder().config(conf).getOrCreate()
        import spark.implicits._
        val query = placed.toDF("key", "value").join(sc.parallelize(build.toSeq).toDF("key"), Seq("key"), "left_semi")
        physicalPlan = query.queryExecution.executedPlan.toString
        query.collect().map(row => (row.getInt(0), row.getInt(1)))
      } else {
        val output = QueryOperator.exchange(placed, descriptor, reducers)
        counts = if(calibration) QueryOutput.count(output) else QueryOutput.write(output, outputDirectory)
        Array.empty[(Int,Int)]
      }
      val seconds = (System.nanoTime() - start) / 1e9
      require(disk.inputReads.value == before, "Query reread its input cache")
      val outputRecords = if(mode == "topk" || algorithm == "native") result.length.toLong else counts.map(_._2).sum
      if(ShuffleCalibration.finish(sc, args(6),
          "mode" -> mode, "algorithm" -> algorithm, "data_contract" -> "query-v1",
          "entries" -> entries, "logical_bytes" -> (entries * 8), "mappers" -> mappers,
          "reducers" -> reducers, "keys" -> keys, "seed" -> seedNumber, "distribution" -> "uniform",
          "cached_partitions" -> cachedPartitions, "input_reads_during_shuffle" -> 0,
          "action_seconds" -> seconds, "output_records" -> outputRecords, "setup_seconds" -> setupSeconds,
          "skyline_finalizer" -> (if(mode == "skyline") "block-prune-sort-scan" else "unused"),
          "complete_seconds" -> (setupSeconds + seconds), "source_policy" -> sourcePolicy, "map_side_combine" -> false, "physical_plan" -> physicalPlan)) {
        cached.unpersist(blocking = true)
        return
      }
      val destination = new File(args(6)); Option(destination.getParentFile).foreach(_.mkdirs())
      val out = new PrintWriter(new File(destination.getParentFile, "result.txt"))
      try result.foreach(out.println) finally out.close()
      def quote(value: String): String = "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""
      val partitions = counts.map { case (rid,count) => s"[$rid,$count]" }.mkString("[",",","]")
      val json = s"""{"mode":"$mode","algorithm":"$algorithm","data_contract":"query-v1","entries":$entries,"seed":$seedNumber,"mappers":$mappers,"reducers":$reducers,"keys":$keys,"logical_bytes":${entries*8},"distribution":"uniform","cached_partitions":${cached.partitions.length},"action_seconds":$seconds,"setup_seconds":$setupSeconds,"complete_seconds":${seconds+setupSeconds},"input_reads_during_shuffle":0,"output_records":$outputRecords,"output_directory":${quote(outputDirectory)},"partitions":$partitions,"map_side_combine":false,"source_policy":"$sourcePolicy","physical_plan":${quote(physicalPlan)},"validation":"pending_external"}"""
      val report = new PrintWriter(destination);try report.println(json) finally report.close()
      println("TOP_RESULT " + json);TopWorkload.complete(sc);cached.unpersist(blocking=true)
    } finally TopWorkload.shutdown(sc)
  }
}
