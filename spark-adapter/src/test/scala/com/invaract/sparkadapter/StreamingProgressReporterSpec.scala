// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.notification.{NotificationEvent, NotificationSink, TestNotificationSink, WriteEvent}
import org.apache.spark.TestListenerBus
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQueryListener, Trigger}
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
      TestListenerBus.drain(spark.sparkContext)
    } finally spark.streams.removeListener(reporter)
    out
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

  test("a stream that has ended before Spark hands over its progress is reported, and so is its next run") {
    // Spark calls a listener on a thread of its own, which on a busy machine is behind the stream: here, both runs end first
    val sink = new TestNotificationSink
    val reporter = new StreamingProgressReporter(spark, sink, None, 0L)
    val late = new java.util.concurrent.ConcurrentLinkedQueue[() => Unit]()
    val listener = new StreamingQueryListener {
      override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit = reporter.onQueryStarted(e)
      override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit = late.add(() => reporter.onQueryProgress(e))
      override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit = late.add(() => reporter.onQueryTerminated(e))
    }
    val dir = Files.createTempDirectory("streaming-progress-late").toString
    val s = spark
    import s.implicits._
    def runOver(rows: Long*): Unit = {
      rows.map(i => (i, i)).toDF("id", "n").coalesce(1).write.mode("append").parquet(dir + "/in")
      spark.readStream.schema("id long, n long").parquet(dir + "/in").writeStream.format("parquet")
        .option("checkpointLocation", dir + "/checkpoint").trigger(Trigger.AvailableNow()).start(dir + "/out").awaitTermination()
    }
    spark.streams.addListener(listener)
    try {
      runOver(1L, 2L)
      runOver(3L, 4L, 5L) // the same query, by its checkpoint, in a second run
      TestListenerBus.drain(spark.sparkContext)
    } finally spark.streams.removeListener(listener)
    assert(sink.events.isEmpty)
    late.forEach(deliver => deliver())
    assert(writes(sink).map(_.rowCount) == List(Some(2L), Some(3L)))
    assert(writes(sink).forall(_.location.replace('\\', '/').endsWith("/out")), writes(sink).map(_.location))
  }

  test("a foreachBatch stream is not reported here: its function's writes are batch writes, reported as such") {
    val sink = new TestNotificationSink
    val reporter = new StreamingProgressReporter(spark, sink, None, 0L)
    spark.streams.addListener(reporter)
    try {
      val dir = Files.createTempDirectory("streaming-progress-fb").toString
      input.writeStream.foreachBatch((batch: DataFrame, _: Long) => batch.write.mode("append").parquet(dir + "/out"))
        .option("checkpointLocation", dir + "/checkpoint").trigger(Trigger.AvailableNow()).start().awaitTermination()
      TestListenerBus.drain(spark.sparkContext)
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
    TestListenerBus.drain(spark.sparkContext)
    assert(writes(sink).map(_.rowCount.getOrElse(0L)).sum == 6L, "each row once, by one reporter")
  }
}
