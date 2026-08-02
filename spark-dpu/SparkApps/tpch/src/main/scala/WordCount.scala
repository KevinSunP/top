import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession, SaveMode}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

// TPC-H table schemas
case class Customer(
  c_custkey: Long,    // primary key
  c_name: String,
  c_address: String,
  c_nationkey: Long,
  c_phone: String,
  c_acctbal: Double,
  c_mktsegment: String,
  c_comment: String)

case class Lineitem(
  l_orderkey: Long,   // primary key
  l_partkey: Long,
  l_suppkey: Long,
  l_linenumber: Long, // primary key
  l_quantity: Double,
  l_extendedprice: Double,
  l_discount: Double,
  l_tax: Double,
  l_returnflag: String,
  l_linestatus: String,
  l_shipdate: String,
  l_commitdate: String,
  l_receiptdate: String,
  l_shipinstruct: String,
  l_shipmode: String,
  l_comment: String)

case class Nation(
  n_nationkey: Long,    // primary key
  n_name: String,
  n_regionkey: Long,
  n_comment: String)

case class Order(
  o_orderkey: Long,   // primary key
  o_custkey: Long,
  o_orderstatus: String,
  o_totalprice: Double,
  o_orderdate: String,
  o_orderpriority: String,
  o_clerk: String,
  o_shippriority: Long,
  o_comment: String)

case class Part(
  p_partkey: Long,    // primary key
  p_name: String,
  p_mfgr: String,
  p_brand: String,
  p_type: String,
  p_size: Long,
  p_container: String,
  p_retailprice: Double,
  p_comment: String)

case class Partsupp(
  ps_partkey: Long,   // primary key
  ps_suppkey: Long,   // primary key
  ps_availqty: Long,
  ps_supplycost: Double,
  ps_comment: String)

case class Region(
  r_regionkey: Long,    // primary key
  r_name: String,
  r_comment: String)

case class Supplier(
  s_suppkey: Long,    // primary key
  s_name: String,
  s_address: String,
  s_nationkey: Long,
  s_phone: String,
  s_acctbal: Double,
  s_comment: String)

object WordCount {

    def main(args: Array[String]): Unit = {
    
        val num_worker         = args(0).toInt
        val mapper_per_worker  = args(1).toInt
        val reducer_per_worker = args(2).toInt
        val kv_per_mapper      = args(3).toInt
        val total_key          = args(4).toInt
        val num_mapper         = num_worker * mapper_per_worker
        val num_reducer        = num_worker * reducer_per_worker

    val conf: SparkConf = new SparkConf().setAppName(this.getClass.getSimpleName.stripSuffix("$")).set("spark.sql.shuffle.partitions", "32") // .setMaster("local")
    val spark: SparkSession = SparkSession
        .builder()
        .config(conf)
        .getOrCreate()
    spark.sparkContext.setLogLevel("INFO")

    val scale_factor = 1

    val inputDir = s"/home/sjq/tpch-s-${scale_factor}/"

    import spark.implicits._

    val dfMap = Map(
    "customer" -> spark.read.textFile(inputDir + "/customer.tbl*").map(_.split('|')).map(p =>
      Customer(p(0).trim.toLong, p(1).trim, p(2).trim, p(3).trim.toLong, p(4).trim, p(5).trim.toDouble, p(6).trim, p(7).trim)).toDF(),

    "lineitem" -> spark.read.textFile(inputDir + "/lineitem.tbl*").map(_.split('|')).map(p =>
      Lineitem(p(0).trim.toLong, p(1).trim.toLong, p(2).trim.toLong, p(3).trim.toLong, p(4).trim.toDouble, p(5).trim.toDouble, p(6).trim.toDouble, p(7).trim.toDouble, p(8).trim, p(9).trim, p(10).trim, p(11).trim, p(12).trim, p(13).trim, p(14).trim, p(15).trim)).toDF(),

    "nation" -> spark.read.textFile(inputDir + "/nation.tbl*").map(_.split('|')).map(p =>
      Nation(p(0).trim.toLong, p(1).trim, p(2).trim.toLong, p(3).trim)).toDF(),

    "region" -> spark.read.textFile(inputDir + "/region.tbl*").map(_.split('|')).map(p =>
      Region(p(0).trim.toLong, p(1).trim, p(2).trim)).toDF(),

    "order" -> spark.read.textFile(inputDir + "/orders.tbl*").map(_.split('|')).map(p =>
      Order(p(0).trim.toLong, p(1).trim.toLong, p(2).trim, p(3).trim.toDouble, p(4).trim, p(5).trim, p(6).trim, p(7).trim.toLong, p(8).trim)).toDF(),

    "part" -> spark.read.textFile(inputDir + "/part.tbl*").map(_.split('|')).map(p =>
      Part(p(0).trim.toLong, p(1).trim, p(2).trim, p(3).trim, p(4).trim, p(5).trim.toLong, p(6).trim, p(7).trim.toDouble, p(8).trim)).toDF(),

    "partsupp" -> spark.read.textFile(inputDir + "/partsupp.tbl*").map(_.split('|')).map(p =>
      Partsupp(p(0).trim.toLong, p(1).trim.toLong, p(2).trim.toLong, p(3).trim.toDouble, p(4).trim)).toDF(),

    "supplier" -> spark.read.textFile(inputDir + "/supplier.tbl*").map(_.split('|')).map(p =>
      Supplier(p(0).trim.toLong, p(1).trim, p(2).trim, p(3).trim.toLong, p(4).trim, p(5).trim.toDouble, p(6).trim)).toDF()
  )

  // for implicits
  val customer = dfMap.get("customer").get
  val lineitem = dfMap.get("lineitem").get
  val nation = dfMap.get("nation").get
  val region = dfMap.get("region").get
  val order = dfMap.get("order").get
  val part = dfMap.get("part").get
  val partsupp = dfMap.get("partsupp").get
  val supplier = dfMap.get("supplier").get

  dfMap.foreach {
    case (key, value) => value.createOrReplaceTempView(key)
  }

  // Q6
  // val ans = lineitem.filter($"l_shipdate" >= "1994-01-01" && $"l_shipdate" < "1995-01-01" && $"l_discount" >= 0.05 && $"l_discount" <= 0.07 && $"l_quantity" < 24)
  //     .agg(sum($"l_extendedprice" * $"l_discount"))

  // Q3
  val decrease = udf { (x: Double, y: Double) => x * (1 - y) }

    val fcust = customer.filter($"c_mktsegment" === "BUILDING")
    val forders = order.filter($"o_orderdate" < "1995-03-15")
    val flineitems = lineitem.filter($"l_shipdate" > "1995-03-15")

    val ans = fcust.join(forders, $"c_custkey" === forders("o_custkey"))
      .select($"o_orderkey", $"o_orderdate", $"o_shippriority")
      .join(flineitems, $"o_orderkey" === flineitems("l_orderkey"))
      .select($"l_orderkey",
        decrease($"l_extendedprice", $"l_discount").as("volume"),
        $"o_orderdate", $"o_shippriority")
      .groupBy($"l_orderkey", $"o_orderdate", $"o_shippriority")
      .agg(sum($"volume").as("revenue"))
      .sort($"revenue".desc, $"o_orderdate")
      // .limit(10)

  // Q3-0
  // val decrease = udf { (x: Double, y: Double) => x * (1 - y) }

  //   val fcust = customer.filter($"c_mktsegment" === "BUILDING")
  //   val forders = order.filter($"o_orderdate" < "1995-03-15")
  //   val flineitems = lineitem.filter($"l_shipdate" > "1995-03-15")

  //   val ans = fcust.join(forders, $"c_custkey" === forders("o_custkey"))
  //     .select($"o_orderkey", $"o_orderdate", $"o_shippriority")
  //     .join(flineitems, $"o_orderkey" === flineitems("l_orderkey"))
  //     .select($"l_orderkey",
  //       decrease($"l_extendedprice", $"l_discount").as("volume"),
  //       $"o_orderdate", $"o_shippriority")

  // Q3-1 (1 shuffle)
  // val q3DF = spark.read.json(s"/home/sjq/tpch-s-${scale_factor}/Q3-1.json")
  // // q3DF.printSchema()
  // val ans = q3DF.groupBy($"l_orderkey", $"o_orderdate", $"o_shippriority")
  //     .agg(sum($"volume").as("revenue"))
  //     .sort($"revenue".desc, $"o_orderdate")

  // Q3-2 (1 shuffle)
  // val q3DF = spark.read.json(s"/home/sjq/tpch-s-${scale_factor}/Q3-2.json")
  // // q3DF.printSchema()
  // val ans = q3DF.sort($"revenue".desc, $"o_orderdate")

    ans.show()
    // ans.coalesce(1).write.format("json").mode(SaveMode.Overwrite).save("/home/sjq/answer.json")

    // val nationDF = spark.sparkContext
    //   .textFile("/home/sjq/TPC-H V3.0.1/dbgen/nation.tbl")
    //   .map(_.split('|'))
    //   .map(attributes => Nation(attributes(0).trim.toLong, attributes(1).trim, attributes(2).trim.toLong, attributes(3).trim))
    //   .toDF()

    // nationDF.createOrReplaceTempView("nation")

    // val results = spark.sql("SELECT * FROM nation")
    // results.show()

    while(true){

    }

    spark.stop()
  }
}
