package org.apache.spark.shuffle.top

import java.io.{BufferedOutputStream, File, FileInputStream, FileOutputStream}
import java.nio.{ByteBuffer, ByteOrder}
import java.security.{DigestInputStream, MessageDigest}
import java.util.zip.GZIPOutputStream
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.{HashPartitioner, SparkConf, SparkContext, TaskContext}
import org.apache.spark.storage.StorageLevel

case class PackedWordCounts(rid: Int, counts: Array[Int], records: Long, duplicates: Long) extends Serializable

object WordCount {
  val Contract = "wordcount-ascii-whitespace-v1"
  val Measurement = "cached-integer-shuffle-v1"

  def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 255}%02x").mkString
  def sha256(file: File): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val input = new FileInputStream(file)
    val buffer = new Array[Byte](65536)
    try {
      var n = input.read(buffer)
      while(n >= 0) { digest.update(buffer, 0, n); n = input.read(buffer) }
    } finally input.close()
    hex(digest.digest())
  }

  def readIds(file: File, expected: String, entries: Long, keys: Int): Iterator[Array[Int]] =
    new Iterator[Array[Int]] {
      require(entries >= 0 && keys > 0, "Invalid encoded input dimensions")
      private val digest = MessageDigest.getInstance("SHA-256")
      private val input = new DigestInputStream(new FileInputStream(file), digest)
      private var remaining = entries
      private var closed = false
      private def close(): Unit = if(!closed) { closed = true; input.close() }
      private def finish(): Unit = if(!closed) {
        try {
          require(input.read() == -1, "Encoded shard has trailing bytes")
          require(hex(digest.digest()) == expected, "Encoded shard checksum mismatch")
        } finally close()
      }
      Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => close()))
      override def hasNext: Boolean = { if(remaining == 0) finish(); remaining > 0 }
      override def next(): Array[Int] = {
        if(!hasNext) throw new NoSuchElementException("Encoded input exhausted")
        try {
          val count = math.min(65536L, remaining).toInt
          val bytes = new Array[Byte](count * 4)
          var offset = 0
          while(offset < bytes.length) {
            val n = input.read(bytes, offset, bytes.length - offset)
            require(n > 0, "Encoded shard ended early")
            offset += n
          }
          val ids = new Array[Int](count)
          ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).asIntBuffer().get(ids)
          require(ids.forall(id => id >= 0 && id < keys), "Encoded ID outside dictionary")
          remaining -= count
          if(remaining == 0) finish()
          ids
        } catch { case error: Throwable => close(); throw error }
      }
    }

  def main(args: Array[String]): Unit = {
    require(args.length == 2, "Usage: WordCount ENCODED_DATASET_DIRECTORY RESULT_JSON")
    val started = System.nanoTime()
    val root = new File(args(0))
    val json = new ObjectMapper()
    val manifest = json.readTree(new File(root, "manifest.json"))
    require(manifest.get("contract").asText() == Contract)
    require(manifest.get("input_encoding").asText() == "wordcount-int32-le-v1")
    val entries = manifest.get("entries").asLong()
    val keys = manifest.get("keys").asInt()
    val partitions = manifest.get("partitions").asInt()
    require(entries > 0 && entries <= Int.MaxValue && keys > 0 && keys <= entries)
    require(partitions > 0 && partitions <= 32)
    val shards = manifest.get("shards")
    require(shards.size() == partitions)
    val hashes = (0 until partitions).map { p =>
      require(shards.get(p).get("file").asText() == f"part-$p%05d.ids")
      shards.get(p).get("sha256").asText()
    }.toArray
    val sizes = (0 until partitions).map(p => shards.get(p).get("entries").asLong()).toArray
    require(sizes.sum == entries)
    val conf = new SparkConf().setAppName("Wikipedia integer-ID shuffle")
      .set("spark.top.input.variablePartitions", "true").set("spark.top.mode", "reduce")
    TopWorkload.configure(conf)
    val sc = new SparkContext(conf)
    try {
      TopWorkload.initialize(sc)
      sc.setJobGroup("prepare", "Load verified integer IDs into primitive arrays in memory")
      val inputRoot = root.getAbsolutePath
      val fileReads = sc.longAccumulator("wordcount.input_shard_reads")
      val cachedInput = TopWorkload.owned(sc.parallelize(0 until partitions, partitions)).mapPartitions { rows =>
        rows.flatMap { p =>
          fileReads.add(1)
          readIds(new File(inputRoot, f"part-$p%05d.ids"), hashes(p), sizes(p), keys)
        }
      }.persist(StorageLevel.MEMORY_ONLY)
      val placedInput = TopWorkload.owned(cachedInput)
      val inputCount = placedInput.mapPartitions(chunks => Iterator(chunks.map(_.length.toLong).sum)).collect().sum
      require(inputCount == entries && fileReads.value == partitions)
      val storage = sc.getRDDStorageInfo.find(_.id == cachedInput.id).get
      require(storage.numCachedPartitions == partitions && storage.diskSize == 0, "Input must fit completely in memory")
      val input = placedInput.flatMap(chunk => chunk.iterator.map(id => (id, 1)))
      val reduced = input.reduceByKey(new HashPartitioner(partitions), (a: Int, b: Int) => Math.addExact(a, b))
      val output = TopWorkload.owned(reduced).mapPartitionsWithIndex { (rid, rows) =>
        val values = new Array[Int](((keys.toLong + partitions - 1 - rid) / partitions).toInt)
        var records, duplicates = 0L
        rows.foreach { case (id, value) =>
          require(id >= 0 && id < keys && id % partitions == rid, "Invalid reducer output ID")
          val index = id / partitions
          if(values(index) != 0) duplicates += 1
          values(index) = value
          records += 1
        }
        Iterator(PackedWordCounts(rid, values, records, duplicates))
      }.persist(StorageLevel.MEMORY_ONLY)
      val setupSeconds = (System.nanoTime() - started) / 1e9
      sc.setJobGroup("shuffle", "Aggregate cached integer records and materialize reducer results in memory")
      val actionStart = System.nanoTime()
      val outputRecords = TopWorkload.owned(output).mapPartitions(rows => rows.map(_.records)).collect().sum
      val actionSeconds = (System.nanoTime() - actionStart) / 1e9

      sc.setJobGroup("validate", "Verify complete compact counts against the independent reference")
      val validationStart = System.nanoTime()
      require(fileReads.value == partitions, "Input was reread during measured shuffle")
      require(outputRecords == keys, "Output vocabulary size differs")
      require(sc.getRDDStorageInfo.find(_.id == output.id).exists(_.numCachedPartitions == partitions),
        "Reducer results must remain cached for validation")
      if(ShuffleCalibration.finish(sc, args(1),
          "workload" -> "wordcount", "entries" -> entries, "keys" -> keys,
          "mappers" -> partitions, "reducers" -> partitions,
          "cached_partitions" -> storage.numCachedPartitions, "cache_bytes" -> storage.memSize,
          "input_reads_during_shuffle" -> (fileReads.value - partitions),
          "setup_seconds" -> setupSeconds, "action_seconds" -> actionSeconds,
          "output_records" -> outputRecords)) {
        output.unpersist(blocking = true); cachedInput.unpersist(blocking = true)
        return
      }
      val counts = TopWorkload.owned(output).collect().sortBy(_.rid)
      require(counts.iterator.map(_.rid).sameElements((0 until partitions).iterator))
      require(counts.forall(_.duplicates == 0), "Duplicate reduced IDs")
      val resultFile = new File(args(1)).getAbsoluteFile
      val outputFile = new File(resultFile.getParentFile, "counts.i32.gz")
      val stream = new GZIPOutputStream(new BufferedOutputStream(new FileOutputStream(outputFile), 65536))
      val digest = MessageDigest.getInstance("SHA-256")
      val batch = ByteBuffer.allocate(65536).order(ByteOrder.LITTLE_ENDIAN)
      var total = 0L
      def flush(): Unit = if(batch.position() > 0) {
        stream.write(batch.array(), 0, batch.position())
        digest.update(batch.array(), 0, batch.position())
        batch.clear()
      }
      try {
        var id = 0
        while(id < keys) {
          val value = counts(id % partitions).counts(id / partitions)
          require(value > 0, "Missing or invalid output count")
          total += value
          batch.putInt(value)
          if(!batch.hasRemaining) flush()
          id += 1
        }
        flush()
      } finally stream.close()
      val outputHash = hex(digest.digest())
      require(total == entries, "Output token total differs")
      require(outputHash == manifest.get("files").get("expected-counts.i32").asText(),
        "Complete count output differs from independent reference")
      val validationSeconds = (System.nanoTime() - validationStart) / 1e9
      val report = json.createObjectNode()
      report.put("workload", "wordcount").put("data_contract", Contract)
        .put("measurement", Measurement).put("key_encoding", "int")
        .put("dictionary_sha256", manifest.get("dictionary_sha256").asText())
        .put("dataset", manifest.get("dataset").asText()).put("mode", "reduce").put("distribution", "natural")
        .put("entries", entries).put("keys", keys).put("logical_bytes", entries * 8)
        .put("source_bytes", manifest.get("source").get("bytes").asLong())
        .put("mappers", partitions).put("reducers", partitions)
        .put("cached_partitions", storage.numCachedPartitions).put("cache_bytes", storage.memSize)
        .put("input_reads_during_shuffle", fileReads.value - partitions)
        .put("setup_seconds", setupSeconds).put("action_seconds", actionSeconds)
        .put("setup_action_seconds", setupSeconds + actionSeconds).put("validation_seconds", validationSeconds)
        .put("output_records", keys).put("output_format", "counts-int32-le-gzip")
        .put("output_file", outputFile.getAbsolutePath).put("output_sha256", outputHash)
        .put("reference_tsv_sha256", manifest.get("reference_tsv_sha256").asText())
        .put("source_sha256", manifest.get("source").get("sha256").asText())
        .put("manifest_sha256", sha256(new File(root, "manifest.json"))).put("validation", "pass")
      TopWorkload.complete(sc)
      json.writerWithDefaultPrettyPrinter().writeValue(resultFile, report)
      println("TOP_RESULT " + report.toString)
      output.unpersist(blocking = true)
      cachedInput.unpersist(blocking = true)
    } finally TopWorkload.shutdown(sc)
  }
}
