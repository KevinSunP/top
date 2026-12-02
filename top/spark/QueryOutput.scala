package org.apache.spark.shuffle.top

import java.io.{BufferedOutputStream, DataOutputStream, File, FileOutputStream}
import org.apache.spark.rdd.RDD

object QueryOutput {
  /** Consume the complete result at its final owners and return partition sizes. */
  def count(rows: RDD[(Int,Int)]): Array[(Int,Long)] =
    TopWorkload.owned(rows).mapPartitionsWithIndex { (rid, records) =>
      Iterator((rid, records.foldLeft(0L)((total, _) => total + 1L)))
    }.collect()

  /** Each final owner streams its complete output to disk and returns only a count. */
  def write(rows: RDD[(Int,Int)], directory: String): Array[(Int,Long)] =
    TopWorkload.owned(rows).mapPartitionsWithIndex { (rid, records) =>
      val root = new File(directory); require(root.mkdirs() || root.isDirectory)
      val stream = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(new File(root,s"part-$rid.pairs"))))
      var count = 0L
      try records.foreach { case (key,value) => stream.writeInt(key);stream.writeInt(value);count+=1 }
      finally stream.close()
      Iterator((rid,count))
    }.collect()
}
