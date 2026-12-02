package org.apache.spark.scheduler

import org.apache.spark.SparkContext
import org.apache.spark.shuffle.top.TopWorkload
import org.apache.spark.scheduler.cluster.StandaloneSchedulerBackend

/** Strict ownership uses Spark's normal offer bookkeeping and standalone backend. */
class TopClusterManager extends ExternalClusterManager {
  override def canCreate(url: String): Boolean = url.startsWith("top://")
  override def createTaskScheduler(sc: SparkContext, url: String): TaskScheduler =
    new TopTaskScheduler(sc)
  override def createSchedulerBackend(sc: SparkContext, url: String,
      scheduler: TaskScheduler): SchedulerBackend =
    new StandaloneSchedulerBackend(scheduler.asInstanceOf[TaskSchedulerImpl], sc,
      Array("spark://" + url.stripPrefix("top://")))
  override def initialize(scheduler: TaskScheduler, backend: SchedulerBackend): Unit =
    scheduler.asInstanceOf[TaskSchedulerImpl].initialize(backend)
}

class TopTaskScheduler(sc: SparkContext) extends TaskSchedulerImpl(sc) {
  @volatile private var lostExecutor = false
  override def executorLost(id: String, reason: ExecutorLossReason): Unit = {
    lostExecutor = true
    super.executorLost(id, reason)
    sc.cancelAllJobs()
  }
  override private[scheduler] def createTaskSetManager(set: TaskSet, failures: Int): TaskSetManager = {
    require(!lostExecutor, "TOP executor failure requires a fresh application")
    val hosts = TopWorkload.hosts(sc.conf)
    val localPartitions = TopWorkload.Partitions / hosts.length
    set.tasks.foreach { task =>
      require(task.partitionId >= 0 && task.partitionId < 32, "TOP partition outside topology")
      val owner = hosts(task.partitionId / localPartitions)
      require(task.preferredLocations.nonEmpty && task.preferredLocations.forall(_.host == owner),
        s"Partition ${task.partitionId} requires sole owner $owner: ${task.preferredLocations}")
    }
    new TaskSetManager(this, set, 1) {
      override def resourceOffer(execId: String, host: String,
          locality: TaskLocality.Value): Option[TaskDescription] = {
        if(locality == TaskLocality.NO_PREF || !hosts.contains(host)) None
        else super.resourceOffer(execId, host, TaskLocality.NODE_LOCAL)
      }
      override def executorLost(id: String, host: String, reason: ExecutorLossReason): Unit =
        abort(s"TOP executor $id on $host was lost: $reason")
    }
  }
}
