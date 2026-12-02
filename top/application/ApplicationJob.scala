package org.apache.spark.shuffle.top

import java.io.{BufferedOutputStream, DataOutputStream, File, FileOutputStream}
import java.nio.file.Files
import java.util.concurrent.ExecutorService
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.{HashPartitioner, SparkConf, SparkContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import scala.collection.mutable
import scala.sys.process.Process

object ApplicationJob {
  private val partitions = 32

  private def pack(rid: Int, rows: Iterator[(Int, Int)], keys: Int): PackedWordCounts = {
    val counts = new Array[Int](((keys.toLong + partitions - 1 - rid) / partitions).toInt)
    var records = 0L
    rows.foreach { case (id, value) =>
      require(id >= 0 && id < keys && id % partitions == rid)
      counts(id / partitions) = value
      records += 1
    }
    PackedWordCounts(rid, counts, records, 0L)
  }

  private def writeCounts(work: File, packed: RDD[PackedWordCounts], keys: Int): Unit = {
    val shards = TopWorkload.owned(packed).map(p => (p.rid, p.counts)).collect().toMap
    val out = new BufferedOutputStream(new FileOutputStream(new File(work, "counts.bin")))
    try {
      var start = 0
      while (start < keys) {
        val chunk = Array.tabulate(math.min(262144, keys - start)) { i =>
          val key = start + i
          shards(key % partitions)(key / partitions)
        }
        out.write(MapperInput.bytes(chunk))
        start += chunk.length
      }
    } finally out.close()
  }

  private def writePairs(work: File, rows: Array[(Int, Int)]): Unit = {
    val out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(new File(work, "selected.bin"))))
    try rows.foreach { case (key, value) =>
      out.writeInt(Integer.reverseBytes(key))
      out.writeInt(Integer.reverseBytes(value))
    } finally out.close()
  }

  private def histogram(rows: RDD[(Int, Int)], customers: Long, groups: Long): String = {
    val partials = rows.mapPartitions { iter =>
      val hist = mutable.Map.empty[Int, Long]
      iter.foreach { case (_, n) => hist(n) = hist.getOrElse(n, 0L) + 1 }
      hist.iterator
    }.collect()
    val hist = mutable.Map.empty[Int, Long]
    partials.foreach { case (n, count) => hist(n) = hist.getOrElse(n, 0L) + count }
    require(customers >= groups)
    if (customers > groups) hist(0) = customers - groups
    hist.toArray.sortBy { case (k, v) => (-v, -k) }.map { case (k, v) => s"[$k,$v]\n" }.mkString
  }

  def main(args: Array[String]): Unit = {
    require(args.length == 3 || args.length == 4, "ApplicationJob WORKLOAD SOURCE NEW_OUTPUT [COPIES]")
    val workload = args(0)
    require(Set("wordcount", "clickbench_pageviews", "clickbench_user_hits", "clickbench_unique_users",
      "tpch_q4", "tpch_q12", "tpch_q13", "tpch_q18", "h2o_q1", "h2o_q2", "tlc_pickup_hour", "tlc_od_hour")(workload))
    val source = new File(args(1)).getAbsoluteFile
    val work = new File(args(2)).getAbsoluteFile
    val click = workload.startsWith("clickbench_")
    val word = workload == "wordcount"
    val distinct = workload == "clickbench_unique_users"
    val copies = if (args.length == 4) args(3).toInt else if (click) 21 else 1
    require(copies > 0 && (click || copies == 1))
    require(source.exists(), source.toString)
    Files.createDirectories(work.toPath.getParent)
    Files.createDirectory(work.toPath)
    val conf = new SparkConf().setAppName(workload)
      .set("spark.top.input.variablePartitions", "true")
      .set("spark.top.mode", if (distinct) "distinct" else "reduce")
    TopWorkload.configure(conf)
    val sc = new SparkContext(conf)
    val file = new File(work, "input.bin")
    val server = MapperInput.serve(file)
    def sourceTool(action: String): Unit = {
      val command = Seq(sys.env.getOrElse("TOP_PYTHON", "python3"), conf.get("spark.top.sourceTool"),
        action, workload, source.getPath, work.getPath)
      require(Process(command).! == 0, s"Source reader failed during $action")
    }
    try {
      TopWorkload.initialize(sc)
      val parts = TopWorkload.owned(sc.parallelize(0 until partitions, partitions))
      val host = sc.getConf.get("spark.driver.host")
      val port = server.getAddress.getPort
      val width = if (word || click) 4 else 8
      sc.setJobGroup("prepare", "Read source and cache mapper partitions")
      val start = System.nanoTime()
      sourceTool("pre")
      val json = new ObjectMapper()
      val layout = json.readTree(new File(work, "layout.json"))
      val sizes = Array.tabulate(partitions)(i => layout.get("rows").get(i).asLong())
      val offsets = sizes.scanLeft(0L)(_ + _)
      val input = parts.mapPartitions { ps => ps.flatMap { p =>
        val blocks = MapperInput.chunks(host, port, file, offsets(p) * width, offsets(p + 1) * width)
        if (copies == 1) blocks else {
          val original = blocks.toArray
          (0 until copies).iterator.flatMap(i => original.iterator.map(a => if (i == 0) a else a.clone()))
        }
      }}.persist(StorageLevel.MEMORY_ONLY)
      val placed = TopWorkload.owned(input)
      val elements = placed.mapPartitions(it => Iterator(it.map(_.length.toLong).sum)).collect().sum
      require(elements == sizes.sum * copies * (width / 4))
      require(sc.getRDDStorageInfo.exists(s => s.id == input.id && s.numCachedPartitions == partitions))
      sc.setJobGroup("shuffle", "Shuffle cached records")
      val pairs = if (width == 4) placed.flatMap(_.iterator.map(id => (id, 1)))
                  else placed.mapPartitions(ClickBench.unpack)
      val reduced = if (distinct) pairs.distinct(partitions)
                    else pairs.reduceByKey(new HashPartitioner(partitions), (a: Int, b: Int) => Math.addExact(a, b))
      val owned = TopWorkload.owned(reduced)
      val answer = new File(work, "answer").toPath
      val shuffleStart = System.nanoTime()
      val keys = layout.path("vocabulary_size").asInt()
      val words = if (word) Some(owned.mapPartitionsWithIndex { (rid, rows) =>
        Iterator(pack(rid, rows, keys))
      }.persist(StorageLevel.MEMORY_ONLY)) else None
      val packed = if (word) None else Some(owned.mapPartitions(ClickBench.pack).persist(StorageLevel.MEMORY_ONLY))
      val groups = words.map(r => TopWorkload.owned(r).map(_.records).collect().sum).getOrElse {
        TopWorkload.owned(packed.get).mapPartitions(it => Iterator(it.map(_.length.toLong / 2).sum)).collect().sum
      }
      val shuffleEnd = System.nanoTime()
      sc.setJobGroup("finalize", "Decode query answer")
      if (word) {
        writeCounts(work, words.get, keys)
        sourceTool("post")
      } else {
        val rows = TopWorkload.owned(packed.get).mapPartitions(ClickBench.unpack)
        workload match {
          case "clickbench_unique_users" => Files.write(answer, s"$groups\n".getBytes("UTF-8"))
          case "tpch_q13" =>
            Files.write(answer, histogram(rows, layout.get("customers").asLong(), groups).getBytes("UTF-8"))
          case "tlc_pickup_hour" | "tlc_od_hour" =>
            val n = Math.toIntExact(groups)
            writeCounts(work, rows.mapPartitionsWithIndex((rid, it) => Iterator(pack(rid, it, n))), n)
            sourceTool("post")
          case _ =>
            val selected = if (workload == "tpch_q18") rows.filter(_._2 > 300).collect()
              else if (click) rows.takeOrdered(10)(Ordering.by[(Int, Int), (Int, Int)](x => (-x._2, x._1)))
              else rows.collect()
            writePairs(work, selected)
            sourceTool("post")
        }
      }
      val end = System.nanoTime()
      val result = json.createObjectNode().put("workload", workload).put("logical_rows", sizes.sum * copies)
        .put("output_records", groups).put("application_jct_s", (end - start) / 1e9)
        .put("shuffle_s", (shuffleEnd - shuffleStart) / 1e9)
      json.writeValue(new File(work, "result.json"), result)
      TopWorkload.complete(sc)
    } finally {
      server.stop(0)
      server.getExecutor.asInstanceOf[ExecutorService].shutdownNow()
      TopWorkload.shutdown(sc)
    }
  }
}
