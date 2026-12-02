package org.apache.spark.shuffle.top

import java.io.{BufferedOutputStream, File, FileOutputStream}
import java.nio.{ByteBuffer, ByteOrder}
import java.security.MessageDigest
import java.util.zip.GZIPOutputStream
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.{HashPartitioner, SparkConf, SparkContext}
import org.apache.spark.storage.StorageLevel

object ClickBench {
  val Contract = "clickbench-exact-ids-v1"
  val Measurement = "cached-integer-shuffle-v1"

  def pack(rows: Iterator[(Int, Int)]): Iterator[Array[Int]] = if(!rows.hasNext) Iterator(Array.empty[Int]) else new Iterator[Array[Int]] {
    override def hasNext: Boolean = rows.hasNext
    override def next(): Array[Int] = {
      if(!hasNext) throw new NoSuchElementException("Reducer output exhausted")
      val chunk = new Array[Int](65536)
      var used = 0
      while(used < chunk.length && rows.hasNext) {
        val (id, count) = rows.next()
        chunk(used) = id; chunk(used + 1) = count; used += 2
      }
      if(used == chunk.length) chunk else java.util.Arrays.copyOf(chunk, used)
    }
  }

  def unpack(chunks: Iterator[Array[Int]]): Iterator[(Int, Int)] =
    chunks.flatMap(chunk => (0 until chunk.length by 2).iterator.map(i => (chunk(i), chunk(i + 1))))

  def main(args: Array[String]): Unit = {
    require(args.length == 4, "Usage: ClickBench DATASET WORKLOAD INPUT_REPETITIONS RESULT_JSON")
    val started = System.nanoTime()
    val root = new File(args(0))
    val workload = args(1)
    val repetitions = args(2).toInt
    val json = new ObjectMapper()
    val manifest = json.readTree(new File(root, "manifest.json"))
    require(manifest.get("contract").asText() == Contract)
    require(manifest.get("input_encoding").asText() == "clickbench-int32-le-v1")
    val column = workload match {
      case "clickbench_pageviews" => "URL"
      case "clickbench_user_hits" | "clickbench_unique_users" => "UserID"
      case _ => throw new IllegalArgumentException("Unknown ClickBench workload")
    }
    require(manifest.get("column").asText() == column)
    val distinct = workload == "clickbench_unique_users"
    val mode = if(distinct) "distinct" else "reduce"
    val sourceEntries = manifest.get("entries").asLong()
    val entries = Math.multiplyExact(sourceEntries, repetitions.toLong)
    val keys = manifest.get("keys").asInt()
    val partitions = manifest.get("partitions").asInt()
    require(repetitions > 0 && entries > 0 && entries <= Int.MaxValue && keys > 0 && keys <= sourceEntries)
    require(partitions > 0 && partitions <= 32)
    val shards = manifest.get("shards")
    require(shards.size() == partitions)
    val hashes = (0 until partitions).map { p =>
      require(shards.get(p).get("file").asText() == f"part-$p%05d.ids")
      shards.get(p).get("sha256").asText()
    }.toArray
    val sizes = (0 until partitions).map(p => shards.get(p).get("entries").asLong()).toArray
    require(sizes.sum == sourceEntries)
    val conf = new SparkConf().setAppName("ClickBench " + workload)
      .set("spark.top.input.variablePartitions", "true")
    conf.getOption("spark.top.mode").foreach(value => require(value == mode, "TOP mode differs from query"))
    conf.set("spark.top.mode", mode)
    TopWorkload.configure(conf)
    val sc = new SparkContext(conf)
    try {
      TopWorkload.initialize(sc)
      sc.setJobGroup("prepare", "Load verified ClickBench IDs into primitive arrays in memory")
      val inputRoot = root.getAbsolutePath
      val fileReads = sc.longAccumulator("clickbench.input_shard_reads")
      val cachedInput = TopWorkload.owned(sc.parallelize(0 until partitions, partitions)).mapPartitions { rows =>
        rows.flatMap { p =>
          val chunks = (0 until repetitions).iterator.flatMap { _ =>
            fileReads.add(1)
            WordCount.readIds(new File(inputRoot, f"part-$p%05d.ids"), hashes(p), sizes(p), keys)
          }
          if(sizes(p) == 0) chunks ++ Iterator(Array.empty[Int]) else chunks
        }
      }.persist(StorageLevel.MEMORY_ONLY)
      val placedInput = TopWorkload.owned(cachedInput)
      val inputCount = placedInput.mapPartitions(chunks => Iterator(chunks.map(_.length.toLong).sum)).collect().sum
      val expectedReads = partitions.toLong * repetitions
      require(inputCount == entries && fileReads.value == expectedReads)
      val storage = sc.getRDDStorageInfo.find(_.id == cachedInput.id).get
      require(storage.numCachedPartitions == partitions && storage.diskSize == 0, "Input must fit completely in memory")
      val input = placedInput.flatMap(chunk => chunk.iterator.map(id => (id, 1)))
      val reduced = if(distinct) input.distinct(partitions)
                    else input.reduceByKey(new HashPartitioner(partitions), (a: Int, b: Int) => Math.addExact(a, b))
      val output = TopWorkload.owned(reduced).mapPartitions(pack).persist(StorageLevel.MEMORY_ONLY)
      val setupSeconds = (System.nanoTime() - started) / 1e9
      sc.setJobGroup("shuffle", "Aggregate cached records and materialize reducer results in memory")
      val actionStart = System.nanoTime()
      val outputRecords = TopWorkload.owned(output).mapPartitions(chunks =>
        Iterator(chunks.map(_.length.toLong / 2).sum)).collect().sum
      val actionSeconds = (System.nanoTime() - actionStart) / 1e9
      require(fileReads.value == expectedReads, "Input was reread during measured shuffle")
      require(sc.getRDDStorageInfo.find(_.id == output.id).exists(_.numCachedPartitions == partitions),
        "Reducer results must remain cached for finalization")

      if(ShuffleCalibration.finish(sc, args(3),
          "workload" -> workload, "entries" -> entries, "keys" -> keys,
          "mappers" -> partitions, "reducers" -> partitions,
          "cached_partitions" -> storage.numCachedPartitions, "cache_bytes" -> storage.memSize,
          "input_reads_during_shuffle" -> (fileReads.value - expectedReads),
          "setup_seconds" -> setupSeconds, "action_seconds" -> actionSeconds,
          "output_records" -> outputRecords)) {
        output.unpersist(blocking = true); cachedInput.unpersist(blocking = true)
        return
      }
      sc.setJobGroup("finalize", "Complete the ClickBench query from cached reducer results")
      val finalizationStart = System.nanoTime()
      val answer = json.createObjectNode()
      if(distinct) answer.put("distinct_users", outputRecords)
      else {
        val top = TopWorkload.owned(output.mapPartitions(unpack)).takeOrdered(10)(
          Ordering.by[(Int, Int), (Int, Int)] { case (id, count) => (-count, id) })
        val wanted = top.map(_._1).toSet
        val values = scala.collection.mutable.Map.empty[Int, com.fasterxml.jackson.databind.JsonNode]
        val dictionary = new File(root, "dictionary.jsonl")
        require(WordCount.sha256(dictionary) == manifest.get("files").get("dictionary.jsonl").asText())
        val lines = scala.io.Source.fromFile(dictionary, "UTF-8")
        try {
          val iterator = lines.getLines()
          var id = 0
          while(iterator.hasNext && values.size < wanted.size) {
            val line = iterator.next()
            if(wanted(id)) {
              val row = json.readTree(line)
              require(row.get("id").asInt() == id, "Dictionary IDs are out of order")
              values(id) = row.get("value")
            }
            id += 1
          }
        } finally lines.close()
        val result = answer.putArray("top10")
        top.foreach { case (id, count) =>
          require(values.contains(id), "Result ID missing from dictionary")
          val row = result.addObject().put("id", id).put("count", count)
          row.set("value", values(id))
        }
      }
      val finalizationSeconds = (System.nanoTime() - finalizationStart) / 1e9

      sc.setJobGroup("validate", "Verify every reduced key against the independent SQL reference")
      val validationStart = System.nanoTime()
      require(outputRecords == keys, "Output key count differs")
      val counts = new Array[Int](keys)
      TopWorkload.owned(output).collect().foreach { chunk =>
        unpack(Iterator(chunk)).foreach { case (id, count) =>
          require(id >= 0 && id < keys && count > 0, "Invalid reducer output")
          require(counts(id) == 0, "Duplicate reduced key")
          if(distinct) require(count == 1, "Invalid distinct value")
          counts(id) = count
        }
      }
      require(fileReads.value == expectedReads, "Input was reread after shuffle")
      val resultFile = new File(args(3)).getAbsoluteFile
      val outputFile = new File(resultFile.getParentFile, "counts.i32.gz")
      val stream = new GZIPOutputStream(new BufferedOutputStream(new FileOutputStream(outputFile), 65536))
      val reference = new java.io.DataInputStream(new java.io.BufferedInputStream(
        new java.io.FileInputStream(new File(root, "expected-counts.i32")), 65536))
      val digest = MessageDigest.getInstance("SHA-256")
      val batch = ByteBuffer.allocate(65536).order(ByteOrder.LITTLE_ENDIAN)
      var total = 0L
      def flush(): Unit = if(batch.position() > 0) {
        stream.write(batch.array(), 0, batch.position())
        digest.update(batch.array(), 0, batch.position()); batch.clear()
      }
      try {
        counts.foreach { count =>
          val raw = java.lang.Integer.reverseBytes(reference.readInt())
          val expected = if(distinct) 1 else Math.multiplyExact(raw, repetitions)
          require(count == expected && raw > 0, "Complete output differs from independent SQL reference")
          total += count
          batch.putInt(count)
          if(!batch.hasRemaining) flush()
        }
        require(reference.read() == -1, "Reference has trailing records")
        flush()
      } finally { stream.close(); reference.close() }
      require(total == (if(distinct) keys.toLong else entries), "Output total differs")
      require(WordCount.sha256(new File(root, "expected-counts.i32")) ==
        manifest.get("files").get("expected-counts.i32").asText(), "Reference checksum differs")
      val report = json.createObjectNode()
      report.put("workload", workload).put("data_contract", Contract).put("measurement", Measurement)
        .put("key_encoding", "int").put("dataset", manifest.get("dataset").asText())
        .put("column", column).put("mode", mode).put("distribution", "natural")
        .put("entries", entries).put("source_entries", sourceEntries).put("input_repetitions", repetitions)
        .put("keys", keys).put("logical_bytes", entries * 8).put("encoded_input_bytes", entries * 4)
        .put("source_bytes", manifest.get("source").get("bytes").asLong())
        .put("mappers", partitions).put("reducers", partitions)
        .put("cached_partitions", storage.numCachedPartitions).put("cache_bytes", storage.memSize)
        .put("input_reads_during_shuffle", 0).put("setup_seconds", setupSeconds).put("action_seconds", actionSeconds)
        .put("setup_action_seconds", setupSeconds + actionSeconds).put("finalization_seconds", finalizationSeconds)
        .put("validation_seconds", (System.nanoTime() - validationStart) / 1e9)
        .put("output_records", keys).put("output_format", "counts-int32-le-gzip")
        .put("output_file", outputFile.getAbsolutePath).put("output_sha256", WordCount.hex(digest.digest()))
        .put("source_sha256", manifest.get("source").get("sha256").asText())
        .put("manifest_sha256", WordCount.sha256(new File(root, "manifest.json"))).put("validation", "pass")
      report.set("query_result", answer)
      TopWorkload.complete(sc)
      json.writerWithDefaultPrettyPrinter().writeValue(resultFile, report)
      json.writerWithDefaultPrettyPrinter().writeValue(new File(resultFile.getParentFile, "query-result.json"), answer)
      println("TOP_RESULT " + report.toString)
      output.unpersist(blocking = true); cachedInput.unpersist(blocking = true)
    } finally TopWorkload.shutdown(sc)
  }
}
