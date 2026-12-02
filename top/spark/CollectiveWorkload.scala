package org.apache.spark.shuffle.top

import java.io.{File, PrintWriter}
import org.apache.spark.{SparkConf, SparkContext, TaskContext}

/** Executor-owned contributors avoid waiting for other tasks in the same executor. */
object CollectiveWorkload {
  def main(args: Array[String]): Unit = {
    require(args.length==5,"Usage: CollectiveWorkload config input-prefix output-prefix first-epoch rounds")
    val config=args(0);val input=args(1);val output=args(2);val first=args(3).toLong;val rounds=args(4).toInt
    require(first>=0 && rounds>0 && first<=Long.MaxValue-rounds)
    val conf=new SparkConf().setAppName("TOP tensor collective").set("spark.top.placement.enforce","true")
    require(!TopWorkload.enabled(conf),"Collectives use their dedicated native entry point")
    val ranks = TopWorkload.hosts(conf).length
    val localPartitions = TopWorkload.Partitions / ranks
    TopWorkload.configure(conf)
    val sc=new SparkContext(conf)
    try {
      for(epoch <- first until first+rounds) {
        sc.setJobGroup("collective",s"Complete tensor iteration $epoch")
        val start=System.nanoTime()
        val reports=TopWorkload.owned(sc.parallelize(0 until 32,32)).mapPartitions { _ =>
          val partition=TaskContext.getPartitionId()
          if(partition % localPartitions != 0)Iterator.empty
          else {
            val rank=partition / localPartitions
            Iterator(TopCollectiveNative.run(config,rank,epoch,s"$input.$rank.bin",s"$output.$rank.$epoch.bin"))
          }
        }.collect()
        require(reports.length == ranks)
        val file=new File(s"$output.$epoch.json");Option(file.getParentFile).foreach(_.mkdirs())
        val writer=new PrintWriter(file)
        try writer.println(s"""{"epoch":$epoch,"action_seconds":${(System.nanoTime()-start)/1e9},"participants":[${reports.mkString(",")}]}""") finally writer.close()
      }
    } finally sc.stop()
  }
}
