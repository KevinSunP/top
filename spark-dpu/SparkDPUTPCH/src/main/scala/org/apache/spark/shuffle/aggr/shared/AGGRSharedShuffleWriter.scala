/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.shuffle.aggr.shared

import java.io.{FileWriter}
import java.nio.ByteBuffer
import java.time.{Instant, ZoneId}
import java.time.format.DateTimeFormatter

import Array._

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.scheduler.MapStatus
import org.apache.spark.shuffle.ShuffleWriter
import org.apache.spark.shuffle.aggr.AGGRSharedShuffleHandle
import org.apache.spark.shuffle.aggr.DPDK
import org.apache.spark.shuffle.aggr.JavaSerializerInt
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.util.collection.ExternalSorter

class AGGRSharedShuffleWriter[K, V](
    handle: AGGRSharedShuffleHandle[K, V],
    mapId: Int,
    context: TaskContext,
    jSerializer: JavaSerializerInt)
  extends ShuffleWriter[K, V] with Logging {
  private val batch_size = 8192
  private val dep = handle.dependency
  private val partitioner = dep.partitioner
  private val blockManager = SparkEnv.get.blockManager
  private val numPartitions = partitioner.numPartitions
  private var stopping = false
  private var mapStatus: MapStatus = null
  private val writeMetrics = context.taskMetrics().shuffleWriteMetrics
  private var sorter: ExternalSorter[K, V, _] = null

  def printLog(fileName : String, content : String) {
    // val writer = new FileWriter(s"/home/sjq/target/${fileName}.txt", true)
    // val curTime = Instant.now()
    //                 .atZone(ZoneId.of("Asia/Shanghai"))
    //                 .format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH:mm:ss:SSS"))
    // writer.write(s"[${curTime}] ${content}\n")
    // writer.close()
  }

  override def write(records: Iterator[Product2[K, V]]): Unit = {
    if (!records.hasNext) {
      val partitionLengths = new Array[Long](numPartitions)
      mapStatus = MapStatus(blockManager.shuffleServerId, partitionLengths)
    } else {
      var startTime = System.nanoTime()
      var kv_counter = 0
      var kv_total = 0
      var bytes_written = 0
      // val kv_buff = new Array[Product2[Int, UnsafeRow]](batch_size)
      val key_buff = new Array[Int](batch_size)
      val val_buff = new Array[Byte](batch_size * 64)  // allowing max row size 64 Bytes
      val size_buff = new Array[Int](batch_size)
      var val_offset = 0

      /* Print shuffle info of each writer */
      val writer = new FileWriter(s"/home/sjq/target/writeOutput/${mapId}.txt", true)
      writer.write("[ShuffleWrite Start]")
      writer.write("\nshuffleID: " + dep.shuffleId)
      writer.write("\nmapId: " + mapId)
      writer.write("\ndep.mapSideCombine: " + dep.mapSideCombine)
      writer.write("\ndep.aggreggator: " + dep.aggregator)
      writer.write("\ndep.partitioner: " + dep.partitioner)
      writer.write("\ndep.keyOrdering: " + dep.keyOrdering)
      writer.write("\ndep.serializer: " + dep.serializer)

      /* [Int, Int] */
      // val int_records = records.asInstanceOf[Iterator[Product2[Int, Int]]]
      // /* val int_records = if (dep.mapSideCombine) {
      //   sorter = new ExternalSorter[K, V, V](
      //     context, dep.aggregator, Some(dep.partitioner), dep.keyOrdering, jSerializer)
      //   sorter.insertAll(records)
      //   sorter.iterator.asInstanceOf[Iterator[Product2[Int, Int]]]
      // } else {
      //   records.asInstanceOf[Iterator[Product2[Int, Int]]]
      // } */

      // while (int_records.hasNext) {
      //   val record = int_records.next()
      //   kv_buff(kv_counter) = record._1
      //   kv_counter = kv_counter + 1
      //   kv_buff(kv_counter) = record._2
      //   kv_counter = kv_counter + 1

      //   if (kv_counter == batch_size) {
      //       DPDK.ipc_write(mapId, numPartitions, kv_buff, batch_size)
      //       kv_total = kv_total + batch_size
      //       kv_counter = 0
      //   }
      // }
      // if (kv_counter != 0) {
      //   DPDK.ipc_write(mapId, numPartitions, kv_buff, kv_counter)
      //   kv_total = kv_total + kv_counter
      // }

      /* [Int, UnsafeRow] */
      val row_records = records.asInstanceOf[Iterator[Product2[Int, UnsafeRow]]]
      var batch_count = 0
      writer.write(s"\n[Batch ${batch_count}]")
      while (row_records.hasNext) {
        val record = row_records.next()
        val r_key = record._1
        val r_numField = record._2.numFields
        val r_size = record._2.getSizeInBytes
        val r_string = record._2.toString
        val r_bytes = record._2.getBytes

        // writer.write("\nRecord: " + kv_counter)
        // writer.write(" |K: " + r_key)
        // writer.write(" |numFields: " + r_numField)
        // writer.write(" |sizeInBytes: " + r_size)
        // writer.write(" |toString: " + r_string)

        // kv_buff(kv_counter) = record
        key_buff(kv_counter) = r_key
        Array.copy(r_bytes, 0, val_buff, val_offset, r_size)
        size_buff(kv_counter) = r_size
        kv_counter = kv_counter + 1
        val_offset = val_offset + r_size
        bytes_written = bytes_written + 4 + r_size

        if (kv_counter == batch_size) {
            // NOTE: This is a synchronized function call of C++ library, buffer will remain valid
            DPDK.ipc_write(handle.shuffleId, mapId, numPartitions,
              key_buff, val_buff, size_buff, batch_size)
            kv_total = kv_total + batch_size
            kv_counter = 0
            val_offset = 0
            batch_count = batch_count + 1
            writer.write(s"\n[Batch ${batch_count}]")
        }
      }
      if (kv_counter != 0) {
        DPDK.ipc_write(handle.shuffleId, mapId, numPartitions,
          key_buff, val_buff, size_buff, kv_counter)
        kv_total = kv_total + kv_counter
      }

      writer.close();

      var stopTime = System.nanoTime()
      // writeMetrics.incWriteTime(stopTime - startTime)
      writeMetrics.incBytesWritten(bytes_written)
      writeMetrics.incRecordsWritten(kv_total)

      val partitionLengths = DPDK.ipc_lengths(handle.shuffleId, mapId, numPartitions)
      mapStatus = MapStatus(blockManager.shuffleServerId, partitionLengths)
    }
  }

  override def stop(success: Boolean): Option[MapStatus] = {
    try {
      if (stopping) {
        return None
      }
      stopping = true
      if (success) {
        return Option(mapStatus)
      } else {
        return None
      }
    } finally {
      // Clean up our sorter, which may have its own intermediate files
      if (sorter != null) {
        val startTime = System.nanoTime()
        sorter.stop()
        writeMetrics.incWriteTime(System.nanoTime - startTime)
        sorter = null
      }
    }
  }
}

