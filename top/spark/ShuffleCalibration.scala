package org.apache.spark.shuffle.top

import java.io.File
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.SparkContext

/** End calibration after the application's normal shuffle materialization. */
object ShuffleCalibration {
  def finish(sc: SparkContext, path: String, fields: (String, Any)*): Boolean = {
    if(!sc.getConf.getBoolean("spark.top.calibration.shuffleOnly", false)) return false
    val json = new ObjectMapper()
    val report = json.createObjectNode()
    fields.foreach { case (key, value) => report.set(key, json.valueToTree[JsonNode](value)) }
    report.put("validation", "skipped").put("measurement_scope", "shuffle-calibration")
    TopWorkload.complete(sc)
    json.writerWithDefaultPrettyPrinter().writeValue(new File(path), report)
    println("TOP_RESULT " + report.toString)
    true
  }
}
