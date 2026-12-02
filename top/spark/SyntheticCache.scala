package org.apache.spark.shuffle.top

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream, File, FileInputStream, FileOutputStream}
import java.nio.file.{Files, StandardCopyOption}
import java.security.{DigestInputStream, DigestOutputStream, MessageDigest}
import java.util.UUID
import org.apache.spark.{Partition, TaskContext}
import org.apache.spark.rdd.RDD

/** Size-specific disk pairs shared by the two applications and all shuffle backends. */
class SyntheticCache(parent: RDD[(Int, Int)], root: String, records: Long)
    extends RDD[(Int, Int)](parent) {
  val inputReads = parent.sparkContext.longAccumulator("synthetic.disk_input_reads")
  override protected def getPartitions: Array[Partition] = firstParent[(Int, Int)].partitions
  override protected def getPreferredLocations(p: Partition): Seq[String] =
    firstParent[(Int, Int)].preferredLocations(p)

  override def compute(p: Partition, context: TaskContext): Iterator[(Int, Int)] = {
    inputReads.add(1)
    val directory = new File(root)
    Files.createDirectories(directory.toPath)
    val file = new File(directory, f"part-${p.index}%05d.pairs")
    val receipt = new File(directory, file.getName + ".sha256")
    if(!file.isFile || !receipt.isFile || file.length != records * 8) {
      val token = ".building-" + UUID.randomUUID().toString
      val temporary = new File(directory, file.getName + token)
      val checksum = new File(directory, receipt.getName + token)
      val digest = MessageDigest.getInstance("SHA-256")
      val out = new DataOutputStream(new DigestOutputStream(
        new BufferedOutputStream(new FileOutputStream(temporary)), digest))
      var count = 0L
      try {
        firstParent[(Int, Int)].iterator(p, context).foreach { case (key, value) =>
          out.writeInt(key); out.writeInt(value); count += 1
        }
        out.close()
        require(count == records, "Generated cache partition has a different record count")
        Files.write(checksum.toPath, WordCount.hex(digest.digest()).getBytes("UTF-8"))
        Files.move(temporary.toPath, file.toPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        Files.move(checksum.toPath, receipt.toPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      } finally {
        out.close(); Files.deleteIfExists(temporary.toPath); Files.deleteIfExists(checksum.toPath)
      }
    }
    val expected = new String(Files.readAllBytes(receipt.toPath), "UTF-8")
    val digest = MessageDigest.getInstance("SHA-256")
    val in = new DataInputStream(new DigestInputStream(new BufferedInputStream(new FileInputStream(file)), digest))
    var remaining = records
    var closed = false
    def close(): Unit = if(!closed) { closed = true; in.close() }
    context.addTaskCompletionListener[Unit](_ => close())
    new Iterator[(Int, Int)] {
      override def hasNext: Boolean = {
        if(remaining == 0 && !closed) {
          try {
            require(in.read() == -1, "Synthetic cache has trailing bytes")
            require(WordCount.hex(digest.digest()) == expected, "Synthetic cache checksum differs")
          } finally close()
        }
        remaining > 0
      }
      override def next(): (Int, Int) = {
        if(!hasNext) throw new NoSuchElementException("Synthetic cache exhausted")
        val pair = (in.readInt(), in.readInt())
        remaining -= 1
        if(remaining == 0) hasNext
        pair
      }
    }
  }
}

object SyntheticCache {
  def root(conf: org.apache.spark.SparkConf): String = conf.get("spark.top.input.cacheRoot",
    new File(System.getProperty("java.io.tmpdir"), "top-input-cache").getPath)

  def materialize(cached: RDD[(Int, Int)], placed: RDD[(Int, Int)]): Long = {
    var count = 0L
    var complete = false
    var attempt = 0
    // Concurrent object unrolling can exhaust storage before completed blocks settle.
    while(!complete && attempt < 3) {
      count = placed.count()
      complete = cached.sparkContext.getRDDStorageInfo.exists(info =>
        info.id == cached.id && info.numCachedPartitions == cached.partitions.length)
      attempt += 1
    }
    require(complete, "Input must fit completely in memory")
    count
  }

  def apply(input: RDD[(Int, Int)], mode: String, entries: Long, mappers: Int,
            keys: Int, distribution: String, skew: Double, seed: Long): SyntheticCache = {
    val cacheRoot = root(input.sparkContext.getConf)
    val identity = s"legacy-v1-$mode-$distribution-n$entries-p$mappers-k$keys-skew${java.lang.Double.toHexString(skew)}-seed$seed"
    new SyntheticCache(input, cacheRoot + "/" + identity, entries / mappers)
  }
}
