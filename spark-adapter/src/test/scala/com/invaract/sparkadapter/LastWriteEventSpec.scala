// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files
import scala.collection.JavaConverters._

/** What is reported of a write that the job ends right after, as most jobs do: Spark reports it while the application is stopping. */
class LastWriteEventSpec extends AnyFunSuite {
  test("the last write of a job is reported with its table's warehouse, as any other") {
    val dir = Files.createTempDirectory("last-write")
    val events = dir.resolve("events.jsonl")
    val notify = dir.resolve("notify.properties")
    Files.write(notify, s"sink.enabled=true\nsink.class=com.invaract.verification.notification.FileNotificationSink\nsink.property.path=${events.toString.replace('\\', '/')}\n".getBytes("UTF-8"))
    val contract = dir.resolve("contract.yaml")
    Files.write(contract, s"""id: last_write\nversion: "1.0.0"\noutputs:\n  - { name: out, location: "${dir.resolve("warehouse/t").toString.replace('\\', '/')}" }\n""".getBytes("UTF-8"))
    val spark = SparkSession.builder().master("local[1]").appName("LastWriteEventSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", dir.resolve("warehouse").toUri.toString)
      .config("spark.sql.extensions", classOf[InvaractSparkSessionExtension].getName)
      .config("spark.invaract.contract", contract.toString).config("spark.invaract.notifyConfig", notify.toString).getOrCreate()
    try spark.range(3).write.saveAsTable("t")
    finally spark.stop()
    // the table's: Spark also reports the insert into its files, which name no table
    val writes = Files.readAllLines(events).asScala.filter(e => e.contains("\"eventType\": \"WRITE\"") && e.contains("\"catalogName\""))
    assert(writes.nonEmpty)
    assert(writes.forall(_.contains("\"warehouse\": \"file:")), writes.mkString("\n"))
  }

  test("the session a plan is of is known once its application has stopped, and only while it is asked about") {
    val spark = SparkSession.builder().master("local[1]").appName("LastWriteEventSpec").config("spark.ui.enabled", "false").getOrCreate()
    val other = spark.newSession()
    assert(SparkAdapterListener.withActiveSession(other)(SparkAdapterListener.activeSession) eq other)
    assert(SparkAdapterListener.withActiveSession(other) {
      SparkAdapterListener.withActiveSession(spark)(assert(SparkAdapterListener.activeSession eq spark))
      SparkAdapterListener.activeSession
    } eq other, "put back when one is asked about within another")
    SparkSession.setActiveSession(spark)
    assert(SparkAdapterListener.activeSession eq spark, "Spark's own, otherwise")
    spark.stop()
    assert(SparkAdapterListener.withActiveSession(other)(SparkAdapterListener.activeSession) eq other)
  }
}
