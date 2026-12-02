package org.apache.spark.shuffle.top

import org.apache.spark.{HashPartitioner, SparkConf}
import org.apache.spark.rdd.RDD

/** Inclusive signed int32 range; accepted records retain their multiplicity. */
case class FilterPredicate(field: String, minimum: Int, maximum: Int) extends Serializable {
  require(field == "key" || field == "value", "Filter field must be key or value")
  require(minimum <= maximum, "Filter minimum must not exceed maximum")
  def fieldId: Int = if(field == "key") 0 else 1
  def accepts(key: Int, value: Int): Boolean = {
    val selected = if(field == "key") key else value
    minimum <= selected && selected <= maximum
  }
}

object FilterPredicate {
  def fromConf(conf: SparkConf): FilterPredicate = FilterPredicate(
    conf.get("spark.top.filter.field", "key"),
    conf.getInt("spark.top.filter.min", Int.MinValue),
    conf.getInt("spark.top.filter.max", Int.MaxValue))
}

object FilterOperator {
  def apply(input: RDD[(Int, Int)], predicate: FilterPredicate, reducers: Int): RDD[(Int, Int)] = {
    val conf = input.sparkContext.getConf
    val source = if(TopWorkload.enabled(conf)) {
      require(conf.get("spark.top.mode") == "filter", "TOP filter requires mode=filter")
      require(FilterPredicate.fromConf(conf) == predicate, "TOP filter descriptor differs from the query")
      input
    } else input.filter { case (key, value) => predicate.accepts(key, value) }
    // Retain the requested exchange even when input already has a matching partitioner.
    val exchangeInput = if(source.partitioner.isDefined)
      source.mapPartitions(rows => rows, preservesPartitioning = false) else source
    // Spark partitionBy creates a raw-value exchange with mapSideCombine=false.
    exchangeInput.partitionBy(new HashPartitioner(reducers))
  }
}
