import org.apache.spark.SparkConf
import org.apache.spark.sql.{Dataset, SparkSession}

object WordCount {
    def main(args: Array[String]): Unit = {
    
        val num_worker         = args(0).toInt
        val mapper_per_worker  = args(1).toInt
        val reducer_per_worker = args(2).toInt
        val kv_per_mapper      = args(3).toInt
        val total_key          = args(4).toInt
        val num_mapper         = num_worker * mapper_per_worker
        val num_reducer        = num_worker * reducer_per_worker

    val conf: SparkConf = new SparkConf().setAppName(this.getClass.getSimpleName.stripSuffix("$")).setMaster("local")
    val spark: SparkSession = SparkSession
        .builder()
        .config(conf)
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._
    val fileDS: Dataset[String] = spark.read.textFile("/home/sjq/words.txt")
    //val df: DataFrame = spark.read.text()//string,double,Person    没有办法在不确定类型的情况下切分，df.flatMap(_.split)
    val wordDS: Dataset[String] = fileDS.flatMap(_.split("\\s+"))
    wordDS.printSchema()
    wordDS.show()


    wordDS.groupBy("value").count().orderBy('count.desc).show()
    wordDS.groupBy("value").count().orderBy($"count".desc).show()
  

    wordDS.createOrReplaceTempView("table_count") 
    val  sql: String =
      """
        |select  value,count(value) as count_value
        |from   table_count
        |group by  value
        |order by  count_value  desc
        |""".stripMargin
    spark.sql(sql).show()


    wordDS.createOrReplaceGlobalTempView("global_table_view")
    spark.sql("select * from global_temp.global_table_view").show()
    spark.newSession().sql("select * from global_temp.global_table_view").show()
    spark.newSession().sql("select value,count(value) as count_value from  global_temp.global_table_view group by value order by count_value desc").show()
    
    spark.stop()
  }
}
