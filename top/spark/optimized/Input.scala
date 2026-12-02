package top.spark.optimized

import java.util.Random
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD

/** Streams the original partition records in their original order. */
object Input {
  def create(sc: SparkContext, mode: String, entries: Long, mappers: Int,
             keyCount: Int, distribution: String, skew: Double, seed: Long): RDD[(Int, Int)] = {
    val perMapper = (entries / mappers).toInt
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

    sc.parallelize(0 until mappers, mappers).mapPartitions { partitions =>
      partitions.flatMap { partition =>
        if (distribution == "uniform") {
          // The original captured RNG is serialized afresh with each mapper task.
          val random = new scala.util.Random(seed)
          Iterator.range(0, perMapper).map { index =>
            val key = if (mode == "sort") random.nextInt(keyCount) else index % keyCount
            (key, 1)
          }
        } else {
          val random = new Random(partition)
          val localKeys = keys.value
          val localCdf = cumulative.value
          Iterator.range(0, perMapper).map { _ =>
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
            (localKeys(selectedIndex), 1)
          }
        }
      }
    }
  }
}
