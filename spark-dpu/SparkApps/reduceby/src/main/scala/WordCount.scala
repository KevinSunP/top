// /* WordCount.scala */
// import java.io.PrintWriter
// import java.util.Random
// import org.apache.spark.{SparkConf, SparkContext, Partitioner}
// import org.apache.spark.broadcast.Broadcast
// import scala.util.Sorting
// import scala.collection.mutable.ArrayBuffer

// object WordCount {
//     def main(args: Array[String]) {
//         // Validate minimum number of arguments
//         if (args.length < 5) {
//             println("Usage: spark-submit WordCount.jar <num_worker> <mapper_per_worker> <reducer_per_worker> <kv_per_mapper> <total_key> [distributionType] [zipfS] [orderType]")
//             println("distributionType: 'uniform' or 'zipf' (default: uniform)")
//             println("zipfS: Zipf distribution parameter (default: 1.0)")
//             println("orderType: 'asc', 'desc', or 'none' (default: none)")
//             System.exit(1)
//         }

//         try {
//             val num_worker         = args(0).toInt
//             val mapper_per_worker  = args(1).toInt
//             val reducer_per_worker = args(2).toInt
//             val kv_per_mapper      = args(3).toInt
//             val total_key          = args(4).toInt

//             // Validate basic parameters
//             require(num_worker > 0, "Number of workers must be positive")
//             require(mapper_per_worker > 0, "Mappers per worker must be positive")
//             require(reducer_per_worker > 0, "Reducers per worker must be positive")
//             require(kv_per_mapper > 0, "Key-value pairs per mapper must be positive")
//             require(total_key > 0, "Total distinct keys must be positive")
//             require(total_key <= Int.MaxValue, "Total distinct keys must be within Int range")

//             val num_mapper         = num_worker * mapper_per_worker
//             val num_reducer        = num_worker * reducer_per_worker

//             // Configuration for data generation via command-line arguments
//             val distributionType = if (args.length > 5) args(5) else "uniform" // "uniform" or "zipf"
//             val zipfS = if (args.length > 6) args(6).toDouble else 1.0 // Zipf distribution parameter
//             val orderType = if (args.length > 7) args(7) else "none" // "asc", "desc", or "none" for ordering

//             // Validate distribution parameters
//             require(distributionType == "uniform" || distributionType == "zipf",
//                     "Distribution type must be 'uniform' or 'zipf'")
//             require(orderType == "asc" || orderType == "desc" || orderType == "none",
//                     "Order type must be 'asc', 'desc', or 'none'")
//             if (distributionType == "zipf") {
//                 require(zipfS > 0, "Zipf parameter s must be positive")
//             }

//         val cf = new SparkConf().setAppName("Word Count")
//         val sc = new SparkContext(cf)

//         // Generate global set of distinct random keys efficiently
//         val random = new Random(42) // Fixed seed for reproducibility
//         val distinctKeysSet = scala.collection.mutable.Set[Int]()
//         while (distinctKeysSet.size < total_key) {
//             distinctKeysSet += random.nextInt() & Int.MaxValue
//         }
//         val globalKeysArray = distinctKeysSet.toArray

//         // For Zipf distribution, compute probabilities based on key rank
//         var zipfProbabilities: Array[Double] = null
//         var keyRanks: Array[Int] = null
//         var cumulativeProbs: Array[Double] = null
//         if (distributionType == "zipf") {
//             // Assign ranks to keys (random order for Zipf)
//             keyRanks = (0 until total_key).toArray
//             scala.util.Random.shuffle(keyRanks.toList).toArray

//             // Compute Zipf probabilities efficiently
//             val denominator = (1 to total_key).map(i => 1.0 / math.pow(i, zipfS)).sum
//             zipfProbabilities = (1 to total_key).map(i => 1.0 / (math.pow(i, zipfS) * denominator)).toArray
            
//             // Precompute cumulative probabilities for faster sampling
//             cumulativeProbs = new Array[Double](total_key)
//             cumulativeProbs(0) = zipfProbabilities(0)
//             for (i <- 1 until total_key) {
//                 cumulativeProbs(i) = cumulativeProbs(i-1) + zipfProbabilities(i)
//             }
//         }

//         // Broadcast the global keys and distribution info
//         val broadcastKeys = sc.broadcast(globalKeysArray)
//         val broadcastZipfProbs = sc.broadcast(zipfProbabilities)
//         val broadcastKeyRanks = sc.broadcast(keyRanks)
//         val broadcastCumulativeProbs = if (distributionType == "zipf") sc.broadcast(cumulativeProbs) else null

//         var cnt = 0
//         while(cnt < 1) {
//             val myData = sc.parallelize(0 until num_mapper, num_mapper).flatMap { p =>
//                 val localRandom = new Random(p + cnt * 1000) // Different seed per partition
//                 val keys = broadcastKeys.value
//                 val zipfProbs = broadcastZipfProbs.value
//                 val keyRanks = broadcastKeyRanks.value

//                 // Generate key-value pairs based on distribution
//                 val arrBuffer = new ArrayBuffer[(Int, Int)]()
//                 val selectedKeys = new Array[Int](kv_per_mapper)

//                 if (distributionType == "uniform") {
//                     // Uniform distribution: select keys randomly with equal probability
//                     for (i <- 0 until kv_per_mapper) {
//                         selectedKeys(i) = keys(localRandom.nextInt(total_key))
//                     }
//                 } else if (distributionType == "zipf") {
//                     // Zipf distribution: use binary search on cumulative probabilities for efficient sampling
//                     val cumProbs = broadcastCumulativeProbs.value
//                     for (i <- 0 until kv_per_mapper) {
//                         val randVal = localRandom.nextDouble()
//                         // Binary search to find the index where cumulative probability >= randVal
//                         var low = 0
//                         var high = total_key - 1
//                         var selectedIndex = 0
//                         while (low <= high) {
//                             val mid = low + (high - low) / 2
//                             if (cumProbs(mid) < randVal) {
//                                 low = mid + 1
//                             } else {
//                                 selectedIndex = mid
//                                 high = mid - 1
//                             }
//                         }
//                         // Map rank index to actual key index
//                         val keyIndex = keyRanks(selectedIndex)
//                         selectedKeys(i) = keys(keyIndex)
//                     }
//                 }

//                 // Apply ordering if specified
//                 if (orderType != "none" && distributionType == "zipf") {
//                     // For Zipf, we can order by frequency (asc or desc)
//                     // Since frequency is based on rank, we can sort selectedKeys by their rank
//                     val keyToRank = keyRanks.zipWithIndex.toMap // Map key index to rank
//                     val sortedKeys = selectedKeys.sortWith { (a, b) =>
//                         val aIndex = keys.indexOf(a)
//                         val bIndex = keys.indexOf(b)
//                         val aRank = keyToRank(aIndex)
//                         val bRank = keyToRank(bIndex)
//                         if (orderType == "asc") aRank < bRank else aRank > bRank
//                     }
//                     for (i <- 0 until kv_per_mapper) {
//                         arrBuffer += ((sortedKeys(i), 1))
//                     }
//                 } else {
//                     // No ordering or uniform distribution
//                     for (i <- 0 until kv_per_mapper) {
//                         arrBuffer += ((selectedKeys(i), 1))
//                     }
//                 }

//                 arrBuffer.toIterable
//             }.persist
//             println(myData.count)

//             val counts = myData.reduceByKey(_ + _, num_reducer)
//             // counts.collect.foreach(println)

//             val result = counts.collect()
//             val writer = new PrintWriter(s"/home/sjq/target/result_${cnt}.txt")
//             result.foreach { case (key, value) =>
//                 writer.println(s"($key,$value)")
//             }
//             writer.close()

//             myData.unpersist(blocking = true)
//             cnt = cnt + 1
//         }

//         // Clean up broadcasts
//         broadcastKeys.unpersist()
//         if (distributionType == "zipf") {
//             broadcastZipfProbs.unpersist()
//             broadcastKeyRanks.unpersist()
//             broadcastCumulativeProbs.unpersist()
//         }

//         sc.stop()
//         } catch {
//             case e: NumberFormatException =>
//                 println(s"Error: Invalid number format in arguments - ${e.getMessage}")
//                 System.exit(1)
//             case e: IllegalArgumentException =>
//                 println(s"Error: Invalid argument - ${e.getMessage}")
//                 System.exit(1)
//             case e: Exception =>
//                 println(s"Unexpected error: ${e.getMessage}")
//                 e.printStackTrace()
//                 System.exit(1)
//         }
//      }
// }

// class AGGRPartitioner(partitions: Int) extends Partitioner {
//     require(partitions >= 0, s"Number of partitions ($partitions) cannot be negative.")
//     def numPartitions: Int = partitions

//     def getPartition(key: Any): Int = {
//         key.asInstanceOf[Int] % numPartitions
//     }

//     override def equals(other: Any): Boolean = other match {
//         case a: AGGRPartitioner =>
//             a.numPartitions == numPartitions
//         case _ =>
//             false
//     }

//     override def hashCode: Int = numPartitions
// }

/* Legacy Version */
/* WordCount.scala */
import java.io.PrintWriter
import java.util.Random
import org.apache.spark.{SparkConf, SparkContext, Partitioner}

object WordCount {
    def main(args: Array[String]) {
        val num_worker         = args(0).toInt
        val mapper_per_worker  = args(1).toInt
        val reducer_per_worker = args(2).toInt
        val kv_per_mapper      = args(3).toInt
        val total_key          = args(4).toInt
        val num_mapper         = num_worker * mapper_per_worker
        val num_reducer        = num_worker * reducer_per_worker

        val cf = new SparkConf().setAppName("Word Count")
        val sc = new SparkContext(cf)

        var cnt = 0
        while(cnt < 1) {
            val myData = sc.parallelize(0 until num_mapper, num_mapper).flatMap { p =>
                var arr = new Array[(Int, Int)](kv_per_mapper)
                for (loop <- 0 until kv_per_mapper) {
                    arr(loop) = (loop % total_key, 1)
                }
                arr
            }.persist
            println(myData.count)

            val counts = myData.reduceByKey(_ + _, num_reducer)
            // counts.collect.foreach(println)

            val result = counts.collect()
            val writer = new PrintWriter(s"/home/sjq/target/result_${cnt}.txt")
            result.foreach { case (key, value) =>
                writer.println(s"($key,$value)")
            }
            writer.close()

            myData.unpersist(blocking = true)
            cnt = cnt + 1
        }

        // while(true) {
            
        // }
        sc.stop()
     }
}

class AGGRPartitioner(partitions: Int) extends Partitioner {
    require(partitions >= 0, s"Number of partitions ($partitions) cannot be negative.")
    def numPartitions: Int = partitions

    def getPartition(key: Any): Int = {
        key.asInstanceOf[Int] % numPartitions
    }

    override def equals(other: Any): Boolean = other match {
        case a: AGGRPartitioner =>
            a.numPartitions == numPartitions
        case _ =>
            false
    }

    override def hashCode: Int = numPartitions
}
