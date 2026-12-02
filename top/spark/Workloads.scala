package top.spark

import java.io.PrintWriter
import org.apache.spark.shuffle.top.{RawShuffle, ShuffleCalibration, SyntheticCache, TopWorkload}
import java.util.Random
import org.apache.spark.{SparkConf, SparkContext}

/** RBK, Distinct and SBK over cached, deterministic int32 key/value pairs. */
object Workloads {
  case class Stats(count: Long, sum: Long, weighted: Long, square: Long,
                   first: Int, last: Int, ordered: Boolean) extends Serializable

  def summarize(rows: Iterator[(Int, Int)], checkOrder: Boolean): Stats = {
    var count = 0L
    var sum = 0L
    var weighted = 0L
    var square = 0L
    var first = -1
    var last = -1
    var ordered = true
    rows.foreach { case (key, value) =>
      if (count == 0) first = key
      if (checkOrder && count > 0 && key < last) ordered = false
      last = key
      count += 1
      sum += value.toLong
      weighted += key.toLong * value
      square += key.toLong * key.toLong * value
    }
    Stats(count, sum, weighted, square, first, last, ordered)
  }

  def main(args: Array[String]): Unit = {
    require(args.length == 9,
      "Usage: Workloads <reduce|distinct|sort> <entries> <mappers> <reducers> " +
      "<keys> <uniform|zipf> <skew> <seed> <result.json>")
    val mode = args(0)
    val entries = args(1).toLong
    val mappers = args(2).toInt
    val reducers = args(3).toInt
    val keyCount = args(4).toInt
    val distribution = args(5)
    val skew = args(6).toDouble
    val seed = args(7).toLong
    require(Set("reduce", "distinct", "sort").contains(mode))
    require(Set("uniform", "zipf").contains(distribution))
    require(entries > 0 && mappers > 0 && reducers > 0 && entries % mappers == 0)
    require(entries / mappers <= Int.MaxValue && keyCount > 0 && skew > 0)
    val direct = mode == "sort" && keyCount == Int.MaxValue
    require(!direct || distribution == "uniform")
    val perMapper = (entries / mappers).toInt
    val conf = new SparkConf().setAppName(mode).set("spark.top.mode", mode)
    val mapSideCombine = conf.getBoolean("spark.top.baseline.mapSideCombine", false)
    require(!mapSideCombine || (!TopWorkload.enabled(conf) && Set("reduce", "distinct").contains(mode)),
      "Combine controls require Spark RBK or Distinct")
    val sourcePolicy = if(mapSideCombine) "map-combine" else "raw-exchange"
    TopWorkload.configure(conf)
    val sc = new SparkContext(conf)
    try {
      TopWorkload.initialize(sc)
      val poolRandom = new Random(seed)
      val seen = scala.collection.mutable.Set.empty[Int]
      if (distribution == "zipf") {
        while (seen.size < keyCount) seen += (poolRandom.nextInt() & Int.MaxValue)
      }
      val pool = seen.toArray
      val cdf = if (distribution == "zipf") {
        val denominator = (1 to keyCount).map(i => 1.0 / math.pow(i, skew)).sum
        val probabilities = (1 to keyCount).map(i => 1.0 / (math.pow(i, skew) * denominator)).toArray
        var cumulative = 0.0
        probabilities.indices.foreach { i =>
          cumulative += probabilities(i)
          probabilities(i) = cumulative
        }
        probabilities
      } else Array.empty[Double]
      val keys = sc.broadcast(pool)
      val cumulative = sc.broadcast(cdf)
      val randIntGenerator = new scala.util.Random(seed)
      val input = (if (distribution == "uniform") {
        sc.parallelize(0 until mappers, mappers).flatMap { p =>
          val records = new Array[(Int, Int)](perMapper)
          for (loop <- 0 until perMapper) {
            records(loop) = if (mode == "sort") (randIntGenerator.nextInt(keyCount), 1)
                           else (loop % keyCount, 1)
          }
          records
        }
      } else {
        sc.parallelize(0 until mappers, mappers).flatMap { p =>
          val random = new Random(p)
          val localKeys = keys.value
          val localCdf = cumulative.value
          val records = new scala.collection.mutable.ArrayBuffer[(Int, Int)]()
          val selectedKeys = new Array[Int](perMapper)
          for (loop <- 0 until perMapper) {
            val draw = random.nextDouble()
            var low = 0
            var high = keyCount - 1
            var selectedIndex = 0
            while (low <= high) {
              val mid = low + (high - low) / 2
              if (localCdf(mid) < draw) low = mid + 1
              else {
                selectedIndex = mid
                high = mid - 1
              }
            }
            selectedKeys(loop) = localKeys(selectedIndex)
          }
          for (loop <- 0 until perMapper) records += ((selectedKeys(loop), 1))
          records.toIterable
        }
      }).persist()

      sc.setJobGroup("prepare", "Generate input and materialize the persisted RDD")
      val cacheLevel = input.getStorageLevel
      input.unpersist(blocking = true)
      val diskInput = SyntheticCache(input, mode, entries, mappers, keyCount, distribution, skew, seed)
      val cachedInput = diskInput.persist(cacheLevel)
      val placedInput = TopWorkload.owned(cachedInput)
      val inputCount = SyntheticCache.materialize(cachedInput, placedInput)
      println(inputCount)
      require(inputCount == entries, "Input record count mismatch")
      val storage = sc.getRDDStorageInfo.find(_.id == cachedInput.id)
      val cachedPartitions = storage.map(_.numCachedPartitions).getOrElse(0)
      val cacheBytes = storage.map(_.memSize).getOrElse(0L)
      require(cachedPartitions == mappers, "Input must fit completely in memory")
      val readsBeforeShuffle = diskInput.inputReads.value

      sc.setJobGroup("partitioning", "Build shuffle and sample sort boundaries")
      val output = mode match {
        case "reduce" if mapSideCombine => placedInput.reduceByKey(_ + _, reducers)
        case "distinct" if mapSideCombine => placedInput.distinct(reducers)
        case "reduce" => RawShuffle.reduce(placedInput, new org.apache.spark.HashPartitioner(reducers), _ + _)
        case "distinct" => RawShuffle.distinct(placedInput, reducers)
        case "sort" => placedInput.sortByKey(ascending = true, numPartitions = reducers)
      }
      sc.setJobGroup("shuffle", "Execute measured shuffle action")
      val start = System.nanoTime()
      val result = TopWorkload.owned(output).collect()
      val actionSeconds = (System.nanoTime() - start) / 1e9
      val inputReadsDuringShuffle = diskInput.inputReads.value - readsBeforeShuffle
      require(inputReadsDuringShuffle == 0, "Shuffle reread the disk input cache")
      if(ShuffleCalibration.finish(sc, args(8),
          "variant" -> "original", "mode" -> mode, "distribution" -> distribution,
          "entries" -> entries, "logical_bytes" -> (entries * 8), "mappers" -> mappers,
          "reducers" -> reducers, "keys" -> keyCount, "seed" -> seed,
          "cached_partitions" -> cachedPartitions, "cache_bytes" -> cacheBytes,
          "input_reads_during_shuffle" -> inputReadsDuringShuffle,
          "action_seconds" -> actionSeconds, "output_records" -> result.length,
          "map_side_combine" -> mapSideCombine, "source_policy" -> sourcePolicy)) {
        cachedInput.unpersist(blocking = true)
        return
      }
      val stats = Array(summarize(result.iterator, mode == "sort"))
      sc.setJobGroup("validate", "Check the collected result against input")
      if (mode == "distinct") {
        val expectedDistinct = placedInput.mapPartitions { rows =>
          val local = scala.collection.mutable.HashSet.empty[Int]
          rows.foreach(pair => local += pair._1)
          Iterator(local.toArray)
        }.collect().iterator.flatMap(_.iterator).toSet
        require(result.forall(_._2 == 1), "Distinct value mismatch")
        require(result.map(_._1).toSet == expectedDistinct, "Distinct key set mismatch")
        require(result.length == expectedDistinct.size, "Duplicate distinct output")
      } else {
        val inputStats = placedInput.mapPartitions(rows => Iterator(summarize(rows, false))).collect()
        require(stats.map(_.sum).sum == entries, "Output value sum mismatch")
        require(stats.map(_.weighted).sum == inputStats.map(_.weighted).sum,
          "Output weighted checksum mismatch")
        require(stats.map(_.square).sum == inputStats.map(_.square).sum,
          "Output square checksum mismatch")
        if (mode == "reduce") require(result.map(_._1).distinct.length == result.length,
          "Duplicate reduce output keys")
        if (mode == "sort") {
          require(stats.map(_.count).sum == entries, "Sort record count mismatch")
          require(stats.forall(_.ordered), "Unordered sort partition")
          val nonempty = stats.filter(_.count > 0)
          require(nonempty.sliding(2).forall(pair => pair.length < 2 || pair(0).last <= pair(1).first),
            "Overlapping sort partitions")
        }
      }
      val outputFile = new java.io.File(new java.io.File(args(8)).getParentFile, "result.txt")
      val outputWriter = new PrintWriter(outputFile)
      try result.foreach { case (key, value) => outputWriter.println(s"($key,$value)") }
      finally outputWriter.close()
      val json = s"""{"variant":"original","mode":"$mode","distribution":"$distribution","entries":$entries,"logical_bytes":${entries * 8},"mappers":$mappers,"reducers":$reducers,"keys":$keyCount,"seed":$seed,"cached_partitions":$cachedPartitions,"cache_bytes":$cacheBytes,"input_reads_during_shuffle":$inputReadsDuringShuffle,"action_seconds":$actionSeconds,"output_records":${stats.map(_.count).sum},"output_file":"${outputFile.getAbsolutePath}","map_side_combine":$mapSideCombine,"source_policy":"$sourcePolicy","validation":"pass"}"""
      val writer = new PrintWriter(args(8))
      try writer.println(json) finally writer.close()
      println("TOP_RESULT " + json)
      TopWorkload.complete(sc)
      cachedInput.unpersist(blocking = true)
    } finally TopWorkload.shutdown(sc)
  }
}
