package org.apache.spark.shuffle.top

import scala.collection.mutable.ArrayBuffer

object BlockSkyline {
  // The native 1 MiB block contains a 40-byte header and 8-byte coordinate pairs.
  val BlockPairs = (1048576 - 40) / 8
  val CachePairs = 64

  def candidates(rows: Iterator[(Int, Int)], blockPairs: Int = BlockPairs,
      cachePairs: Int = CachePairs): Iterator[(Int, Int)] = {
    require(blockPairs > 0 && cachePairs > 0)
    val cache = new Array[(Int, Int)](cachePairs)
    Iterator.continually(rows.take(blockPairs)).takeWhile(_.hasNext).flatMap { block =>
      val output = ArrayBuffer.empty[(Int, Int)]
      var used = 0
      block.foreach { p =>
        var i = 0
        while (i < used && !(cache(i)._1 <= p._1 && cache(i)._2 <= p._2)) i += 1
        if (i == used) {
          i = 0
          while (i < used) {
            if (p._1 <= cache(i)._1 && p._2 <= cache(i)._2) {
              used -= 1
              cache(i) = cache(used)
            } else i += 1
          }
          if (used == cachePairs) {
            used -= 1
            output += cache(used)
          }
          cache(used) = p
          used += 1
        }
      }
      output.iterator ++ cache.iterator.take(used)
    }
  }
}
