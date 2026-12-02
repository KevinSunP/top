package org.apache.spark.shuffle.top

import java.io.{BufferedOutputStream, File, FileInputStream, FileOutputStream, OutputStreamWriter}
import java.nio.{ByteBuffer, ByteOrder}
import java.security.{DigestInputStream, MessageDigest}
import java.util.zip.GZIPOutputStream
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.{HashPartitioner, ShuffleDependency, SparkConf, SparkContext, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import scala.collection.mutable

case class AnalyticsOrder(id: Int, customer: Long, key: Long, price: String, date: String) extends Serializable

/** Complete analytics queries over one exact integer-pair shuffle. */
object Analytics {
  val Contract = "analytics-exact-pairs-v1"
  val Encoding = "analytics-int32-pairs-le-v1"

  def readPairs(file: File, expected: String, entries: Long, keys: Int): Iterator[Array[Int]] =
    new Iterator[Array[Int]] {
      require(entries >= 0 && (entries == 0 || keys > 0))
      private val digest = MessageDigest.getInstance("SHA-256")
      private val input = new DigestInputStream(new FileInputStream(file), digest)
      private var remaining = entries
      private var closed = false
      private def close(): Unit = if(!closed) { closed = true; input.close() }
      private def finish(): Unit = if(!closed) {
        try {
          require(input.read() == -1, "Pair shard has trailing bytes")
          require(WordCount.hex(digest.digest()) == expected, "Pair shard checksum differs")
        } finally close()
      }
      Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => close()))
      override def hasNext: Boolean = { if(remaining == 0) finish(); remaining > 0 }
      override def next(): Array[Int] = {
        if(!hasNext) throw new NoSuchElementException("Pair shard exhausted")
        try {
          val count = math.min(32768L, remaining).toInt
          val bytes = new Array[Byte](count * 8)
          var offset = 0
          while(offset < bytes.length) {
            val n = input.read(bytes, offset, bytes.length - offset)
            require(n > 0, "Pair shard ended early"); offset += n
          }
          val values = new Array[Int](count * 2)
          ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).asIntBuffer().get(values)
          var i = 0
          while(i < values.length) {
            require(values(i) >= 0 && values(i) < keys && values(i + 1) > 0, "Invalid encoded pair")
            i += 2
          }
          remaining -= count
          if(remaining == 0) finish()
          values
        } catch { case error: Throwable => close(); throw error }
      }
    }

  def jsonRows(file: File, expected: String): Iterator[JsonNode] = {
    require(WordCount.sha256(file) == expected, "Metadata checksum differs")
    val source = scala.io.Source.fromFile(file, "UTF-8")
    val lines = source.getLines()
    val json = new ObjectMapper()
    Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => source.close()))
    new Iterator[JsonNode] {
      override def hasNext: Boolean = { val available = lines.hasNext; if(!available) source.close(); available }
      override def next(): JsonNode = json.readTree(lines.next())
    }
  }

  def shuffleIds(rdd: RDD[_]): Set[Int] = rdd.dependencies.flatMap { dependency =>
    val own = dependency match { case s: ShuffleDependency[_, _, _] => Set(s.shuffleId); case _ => Set.empty[Int] }
    own ++ shuffleIds(dependency.rdd)
  }.toSet

  def main(args: Array[String]): Unit = {
    require(args.length == 2, "Usage: Analytics PREPARED_DIRECTORY RESULT_JSON")
    val started = System.nanoTime()
    val root = new File(args(0)).getAbsoluteFile
    val json = new ObjectMapper()
    val manifest = json.readTree(new File(root, "manifest.json"))
    require(manifest.get("contract").asText() == Contract && manifest.get("input_encoding").asText() == Encoding)
    val workload = manifest.get("workload").asText()
    require(Set("tpch_q4", "tpch_q12", "tpch_q13", "tpch_q18", "h2o_q1", "h2o_q2", "tlc_pickup_hour", "tlc_od_hour")(workload))
    val entries = manifest.get("entries").asLong()
    val keys = manifest.get("keys").asInt()
    val partitions = manifest.get("partitions").asInt()
    require(entries >= 0 && entries <= Int.MaxValue && keys >= 0 && keys <= entries && (keys == 0) == (entries == 0))
    require(partitions > 0 && partitions <= 32)
    val shards = manifest.get("shards")
    require(shards.size() == partitions)
    val sizes = (0 until partitions).map(p => shards.get(p).get("entries").asLong()).toArray
    val hashes = (0 until partitions).map { p =>
      require(shards.get(p).get("file").asText() == f"part-$p%05d.pairs")
      shards.get(p).get("sha256").asText()
    }.toArray
    require(sizes.sum == entries)
    val conf = new SparkConf().setAppName("Analytics " + workload)
      .set("spark.top.input.variablePartitions", "true").set("spark.top.mode", "reduce")
    require(TopFinalAggregation.useSpark(conf), "Analytics requires the Spark JVM final aggregator")
    TopWorkload.configure(conf)
    val sc = new SparkContext(conf)
    val hasInput = entries > 0
    try {
      if(hasInput) TopWorkload.initialize(sc)
      sc.setJobGroup("prepare", "Cache verified integer pairs")
      val rootPath = root.getAbsolutePath
      val reads = sc.longAccumulator("analytics.input_shard_reads")
      val cached = TopWorkload.owned(sc.parallelize(0 until partitions, partitions)).mapPartitions { rows =>
        rows.flatMap { p =>
          reads.add(1)
          val chunks = readPairs(new File(rootPath, f"part-$p%05d.pairs"), hashes(p), sizes(p), keys)
          if(sizes(p) == 0) { require(!chunks.hasNext); Iterator(Array.empty[Int]) } else chunks
        }
      }.persist(StorageLevel.MEMORY_ONLY)
      val input = TopWorkload.owned(cached)
      require(input.mapPartitions(chunks => Iterator(chunks.map(_.length.toLong / 2).sum)).collect().sum == entries)
      require(reads.value == partitions)
      val storage = sc.getRDDStorageInfo.find(_.id == cached.id).get
      require(storage.numCachedPartitions == partitions && storage.diskSize == 0, "Input must fit completely in memory")
      val reduced = if(hasInput) {
        input.mapPartitions(ClickBench.unpack).reduceByKey(new HashPartitioner(partitions),
          (a: Int, b: Int) => Math.addExact(a, b))
      } else input.mapPartitions(ClickBench.unpack)
      val output = TopWorkload.owned(reduced).mapPartitions(ClickBench.pack).persist(StorageLevel.MEMORY_ONLY)
      val dependencyCount = shuffleIds(output).size
      require(dependencyCount == (if(hasInput) 1 else 0), "Analytics requires exactly one shuffle for nonempty input")
      val setupSeconds = (System.nanoTime() - started) / 1e9
      sc.setJobGroup(if(hasInput) "shuffle" else "empty", "Aggregate and cache every reducer result")
      val actionStart = System.nanoTime()
      val outputRecords = TopWorkload.owned(output).mapPartitions(chunks => Iterator(chunks.map(_.length.toLong / 2).sum)).collect().sum
      val actionSeconds = if(hasInput) (System.nanoTime() - actionStart) / 1e9 else 0.0
      require(reads.value == partitions && outputRecords == keys, "Input reread or reduced key count differs")
      require(sc.getRDDStorageInfo.find(_.id == output.id).exists(r => r.numCachedPartitions == partitions && r.diskSize == 0),
        "All output partitions must remain in memory")
      if(ShuffleCalibration.finish(sc, args(1),
          "workload" -> workload, "entries" -> entries, "keys" -> keys,
          "mappers" -> partitions, "reducers" -> partitions,
          "cached_partitions" -> storage.numCachedPartitions, "cache_bytes" -> storage.memSize,
          "input_reads_during_shuffle" -> (reads.value - partitions),
          "setup_seconds" -> setupSeconds, "action_seconds" -> actionSeconds,
          "output_records" -> outputRecords)) {
        output.unpersist(blocking = true); cached.unpersist(blocking = true)
        return
      }
      sc.setJobGroup("finalize", "Complete query and commit its full answer")
      val finalizationStart = System.nanoTime()
      val resultFile = new File(args(1)).getAbsoluteFile
      val answerFile = new File(resultFile.getParentFile, "answer.jsonl.gz")
      val writer = new OutputStreamWriter(new GZIPOutputStream(new BufferedOutputStream(new FileOutputStream(answerFile))), "UTF-8")
      var answerRows = 0L
      def emit(row: JsonNode): Unit = { writer.write(row.toString); writer.write("\n"); answerRows += 1 }
      try {
        if(workload == "tpch_q13") {
          val partial = TopWorkload.owned(output).mapPartitions { chunks =>
            val histogram = mutable.Map.empty[Int, Long]
            ClickBench.unpack(chunks).foreach { case (_, count) =>
              require(count > 0)
              histogram(count) = histogram.getOrElse(count, 0L) + 1L
            }
            histogram.iterator
          }.collect()
          val histogram = mutable.Map.empty[Int, Long]
          partial.foreach { case (count, frequency) => histogram(count) = histogram.getOrElse(count, 0L) + frequency }
          val zero = manifest.get("details").get("customers").asLong() - outputRecords
          require(zero >= 0)
          if(zero > 0) histogram(0) = zero
          histogram.toSeq.sortBy { case (count, frequency) => (-frequency, -count) }.foreach { case (count, frequency) =>
            emit(json.createArrayNode().add(count).add(frequency))
          }
        } else if(workload == "tpch_q18") {
          val threshold = manifest.get("details").get("quantity_threshold").asInt()
          val selected = TopWorkload.owned(output.mapPartitions(ClickBench.unpack)).filter(_._2 > threshold).collect()
          val quantities = selected.toMap
          require(quantities.size == selected.length, "Duplicate order after aggregation")
          if(selected.nonEmpty) {
            val wanted = sc.broadcast(quantities.keySet)
            val orderFiles = (0 until partitions).map(p => f"orders-$p%05d.jsonl").toArray
            val orderHashes = orderFiles.map(name => manifest.get("files").get(name).asText())
            val orders = TopWorkload.owned(sc.parallelize(0 until partitions, partitions)).mapPartitions { parts =>
              parts.flatMap(p => jsonRows(new File(rootPath, orderFiles(p)), orderHashes(p))).filter(row => wanted.value(row.get(0).asInt()))
                .map(row => AnalyticsOrder(row.get(0).asInt(), row.get(1).asLong(), row.get(2).asLong(), row.get(3).asText(), row.get(4).asText()))
            }.collect()
            require(orders.length == quantities.size && orders.map(_.id).distinct.length == orders.length, "Q18 order lookup differs")
            wanted.destroy()
            val customersWanted = sc.broadcast(orders.map(_.customer).toSet)
            val customerFiles = (0 until partitions).map(p => f"customer-$p%05d.jsonl").toArray
            val customerHashes = customerFiles.map(name => manifest.get("files").get(name).asText())
            val customers = TopWorkload.owned(sc.parallelize(0 until partitions, partitions)).mapPartitions { parts =>
              parts.flatMap(p => jsonRows(new File(rootPath, customerFiles(p)), customerHashes(p)))
                .filter(row => customersWanted.value(row.get(0).asLong())).map(row => (row.get(0).asLong(), row.get(1).asText()))
            }.collect()
            val names = customers.toMap
            require(names.size == customers.length && names.keySet == customersWanted.value, "Q18 customer lookup differs")
            customersWanted.destroy()
            orders.sortBy(order => (-BigDecimal(order.price), order.date, order.key)).take(100).foreach { order =>
              emit(json.createArrayNode().add(names(order.customer)).add(order.customer).add(order.key)
                .add(order.price).add(order.date).add(quantities(order.id).toString + ".00"))
            }
          }
        } else {
          val counts = new Array[Int](keys)
          TopWorkload.owned(output).collect().foreach { chunk =>
            ClickBench.unpack(Iterator(chunk)).foreach { case (id, value) =>
              require(id >= 0 && id < keys && value > 0 && counts(id) == 0, "Invalid reduced group")
              counts(id) = value
            }
          }
          val dictionary = jsonRows(new File(root, "dictionary.jsonl"), manifest.get("files").get("dictionary.jsonl").asText())
          var id = 0
          val decoded = dictionary.map { row =>
            require(id < keys && counts(id) > 0)
            val fields = row.asInstanceOf[com.fasterxml.jackson.databind.node.ArrayNode]
            fields.add(counts(id))
            id += 1
            fields
          }
          if(workload == "tpch_q12") {
            val byMode = mutable.LinkedHashMap.empty[String, Array[Int]]
            decoded.foreach { row =>
              val countsByPriority = byMode.getOrElseUpdate(row.get(0).asText(), Array(0, 0))
              val high = row.get(1)
              if(!high.isNull) countsByPriority(if(high.asBoolean()) 0 else 1) = row.get(2).asInt()
            }
            byMode.foreach { case (mode, totals) =>
              emit(json.createArrayNode().add(mode).add(totals(0)).add(totals(1)))
            }
          } else decoded.foreach(emit)
          require(id == keys, "Dictionary cardinality differs")
        }
      } finally writer.close()
      require(reads.value == partitions, "Input reread during finalization")
      val finalizationSeconds = (System.nanoTime() - finalizationStart) / 1e9
      if(hasInput) TopWorkload.complete(sc)
      val report = json.createObjectNode().put("workload", workload).put("data_contract", Contract)
        .put("measurement", "cached-integer-shuffle-v1").put("key_encoding", "int").put("mode", "reduce")
        .put("distribution", "natural").put("entries", entries).put("keys", keys).put("logical_bytes", entries * 8)
        .put("encoded_input_bytes", entries * 8).put("source_bytes", manifest.get("source_bytes").asLong())
        .put("mappers", partitions).put("reducers", partitions).put("cached_partitions", storage.numCachedPartitions)
        .put("cache_bytes", storage.memSize).put("input_reads_during_shuffle", 0).put("shuffle_dependencies", dependencyCount)
        .put("setup_seconds", setupSeconds).put("action_seconds", actionSeconds).put("setup_action_seconds", setupSeconds + actionSeconds)
        .put("finalization_seconds", finalizationSeconds).put("validation_seconds", 0).put("output_records", outputRecords)
        .put("answer_rows", answerRows).put("answer_file", answerFile.getAbsolutePath)
        .put("manifest_sha256", WordCount.sha256(new File(root, "manifest.json"))).put("validation", "pending")
      json.writerWithDefaultPrettyPrinter().writeValue(resultFile, report)
      output.unpersist(blocking = true); cached.unpersist(blocking = true)
      println("TOP_RESULT " + report.toString)
    } finally {
      if(hasInput) TopWorkload.shutdown(sc) else sc.stop()
    }
  }
}
