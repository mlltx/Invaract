// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.notification.{NotificationEvent, NotificationSink, TestNotificationSink, WriteEvent}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}

/** A stream's writes reported as it runs (`StreamingProgressReporter`): its first micro-batch's at once, then at most one
  * report per interval with the rows written since, and the rest when the query ends; every row counted once. Each test
  * runs a real stream over three files, one file per micro-batch. */
class StreamingProgressReporterSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private var source: Path = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[1]").appName("StreamingProgressReporterSpec")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    source = Files.createTempDirectory("streaming-progress-source")
    val s = spark
    import s.implicits._
    // three files of 1, 2 and 3 rows: three micro-batches at one file each
    Seq(1, 2, 3).foreach(n => (1 to n).map(i => (i.toLong, n.toLong)).toDF("id", "n").coalesce(1).write.mode("append").parquet(source.toString))
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  private def input: DataFrame = spark.readStream.schema("id long, n long").option("maxFilesPerTrigger", "1").parquet(source.toString)

  /** Runs a stream of the three files into a Parquet sink, reported to `sink` every `interval` ms; returns its path. */
  private def run(sink: NotificationSink, interval: Long): String = {
    val out = Files.createTempDirectory("streaming-progress-out").resolve("out").toString
    val reporter = new StreamingProgressReporter(spark, sink, Some("c@1.0.0"), interval)
    spark.streams.addListener(reporter)
    try {
      val q = input.writeStream.format("parquet").option("checkpointLocation", out + "-checkpoint")
        .trigger(Trigger.AvailableNow()).start(out)
      q.awaitTermination()
      settle(sink) // the streaming listener bus is asynchronous: let it hand the last events over
    } finally spark.streams.removeListener(reporter)
    out
  }

  /** Waits until `sink` has seen no new event for a second (at most 20 seconds): the listener bus has drained. */
  private def settle(sink: NotificationSink): Unit = {
    def count = sink match { case t: TestNotificationSink => t.events.size; case _ => 0 }
    val deadline = System.currentTimeMillis() + 20000
    var last = -1
    while ({ val now = count; val moving = now != last; last = now; moving } && System.currentTimeMillis() < deadline) Thread.sleep(1000)
  }

  private def writes(sink: TestNotificationSink) = sink.events.collect { case w: WriteEvent => w }

  test("the first micro-batch's write at once, the rest, summed, when the query ends: every row once") {
    val sink = new TestNotificationSink
    val out = run(sink, interval = Long.MaxValue)
    val reported = writes(sink)
    assert(reported.map(_.rowCount) == List(Some(1L), Some(5L)), reported.map(_.rowCount))
    assert(reported.forall(w => w.location.replace('\\', '/').endsWith(out.replace('\\', '/').split('/').takeRight(2).mkString("/"))), reported.map(_.location))
    assert(reported.forall(w => w.format.contains("parquet") && w.saveMode.contains("append") && w.contract.contains("c@1.0.0")))
    assert(reported.head.schema.map(_.name) == List("id", "n"))
    assert(reported.forall(_.metadata.get("streaming").contains(true)) && reported.forall(_.job.isDefined))
  }

  test("with no interval, each micro-batch that wrote rows, as it ends") {
    val sink = new TestNotificationSink
    run(sink, interval = 0L)
    assert(writes(sink).map(_.rowCount) == List(Some(1L), Some(2L), Some(3L)))
  }

  test("a foreachBatch stream is not reported here: its function's writes are batch writes, reported as such") {
    val sink = new TestNotificationSink
    val reporter = new StreamingProgressReporter(spark, sink, None, 0L)
    spark.streams.addListener(reporter)
    try {
      val dir = Files.createTempDirectory("streaming-progress-fb").toString
      input.writeStream.foreachBatch((batch: DataFrame, _: Long) => batch.write.mode("append").parquet(dir + "/out"))
        .option("checkpointLocation", dir + "/checkpoint").trigger(Trigger.AvailableNow()).start().awaitTermination()
      settle(sink)
    } finally spark.streams.removeListener(reporter)
    assert(writes(sink).isEmpty)
  }

  test("a sink that fails never fails the query, and installing twice reports once") {
    val failing = new NotificationSink { def publish(event: NotificationEvent): Unit = throw new IllegalStateException("down") }
    run(failing, interval = 0L) // completes
    val sink = new TestNotificationSink
    val session = spark.newSession()
    StreamingProgressReporter.installFor(session, sink, None)
    StreamingProgressReporter.installFor(session, sink, None)
    val out = Files.createTempDirectory("streaming-progress-twice").toString
    session.readStream.schema("id long, n long").option("maxFilesPerTrigger", "1").parquet(source.toString)
      .writeStream.format("parquet").option("checkpointLocation", out + "/checkpoint").trigger(Trigger.AvailableNow())
      .start(out + "/out").awaitTermination()
    settle(sink)
    assert(writes(sink).map(_.rowCount.getOrElse(0L)).sum == 6L, "each row once, by one reporter")
  }
}
