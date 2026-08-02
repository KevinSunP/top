/* WordCount.scala */
import java.io.PrintWriter
import scala.util.Random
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

        val cf = new SparkConf().setAppName("Word Count").set("spark.driver.maxResultSize", "8g")
        val sc = new SparkContext(cf)

        val randIntGenerator : Random = new Random(seed = 123L)

        var cnt = 0
        while(cnt < 1) {
            val myData = sc.parallelize(0 until num_mapper, num_mapper).flatMap { p =>
                var arr = new Array[(Int, Int)](kv_per_mapper)
                for (loop <- 0 until kv_per_mapper) {
                    arr(loop) = (randIntGenerator.nextInt(total_key), 1)
                }
                arr
            }.persist
            println(myData.count)

            val counts = myData.sortByKey(true)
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

        while(true) {
            
        }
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
