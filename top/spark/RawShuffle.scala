package org.apache.spark.shuffle.top

import org.apache.spark.HashPartitioner
import org.apache.spark.rdd.RDD

/** Controlled exchange: every original record reaches its reducer. */
object RawShuffle {
  def reduce(input: RDD[(Int, Int)], partitioner: HashPartitioner,
      merge: (Int, Int) => Int): RDD[(Int, Int)] =
    input.mapPartitions(rows => rows, preservesPartitioning = false)
      .combineByKeyWithClassTag[Int]((value: Int) => value, merge, merge,
        partitioner, mapSideCombine = false)

  def distinct(input: RDD[(Int, Int)], partitions: Int): RDD[(Int, Int)] =
    input.map(pair => (pair, null))
      .combineByKeyWithClassTag[Null]((_: Null) => null, (_: Null, _: Null) => null,
        (_: Null, _: Null) => null,
        new HashPartitioner(partitions), mapSideCombine = false).keys
}
