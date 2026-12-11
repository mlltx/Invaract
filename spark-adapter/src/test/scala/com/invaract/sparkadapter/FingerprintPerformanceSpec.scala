// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.fingerprint.{LiteralPolicy, TransformationFingerprinter}
import com.invaract.verification.VerificationOptions
import com.invaract.verification.notification.{ContractValidationEvent, NotificationEvent, NotificationJson, NotificationSink}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files
import scala.collection.mutable.ListBuffer

/** What `computeFingerprint` costs a job, measured on real Spark write plans (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md,
  * "Performance"). The fingerprint is computed on the job's thread, before the write, as part of the check, so the cost
  * that matters is the check's time with it on against the same check with it off, and how much it adds to the event.
  *
  * It runs only when asked (`INVARACT_MEASURE_PERFORMANCE=true sbt "testOnly *FingerprintPerformanceSpec"`): real
  * writes of up to a thousand columns take a while, and mutation testing reruns the suite per mutant. What keeps the cost
  * linear runs everywhere: `ScaleSpec` in ir and fingerprint. The figures it prints are the design document's; its
  * bounds are loose, holding the design (no plan costs seconds, a self-referencing chain is not exponential), not one
  * machine's speed.
  */
class FingerprintPerformanceSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private val captured = ListBuffer.empty[LogicalPlan]
  private lazy val dir = Files.createTempDirectory("fingerprint-perf")

  override def beforeAll(): Unit = if (asked) {
    spark = SparkSession.builder().master("local[1]").appName("FingerprintPerformanceSpec")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
      .withExtensions(_.injectCheckRule(_ => plan => if (WriteCommandSupport.combined.isDefinedAt(plan)) captured.synchronized(captured += plan)))
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  /** A table of `width` long columns, `k0`..`k{width-1}`, written once and read back: a job's input. */
  private def input(name: String, width: Int): DataFrame = {
    val path = dir.resolve(name).toString
    if (!Files.exists(dir.resolve(name)))
      spark.range(4).select((0 until width).map(i => (col("id") + i).as(s"k$i")): _*).write.parquet(path)
    spark.read.parquet(path)
  }

  /** The analyzed plan of `df`'s write, as Spark hands it to a check rule (the write is planned, then run on 4 rows). */
  private def writePlan(name: String, df: DataFrame): (LogicalPlan, String) = {
    val path = dir.resolve(s"out-$name").toString
    captured.synchronized(captured.clear())
    df.write.mode("overwrite").parquet(path)
    (captured.synchronized(captured.last), path)
  }

  /** The median of `runs` timings of `f`, in microseconds, after `warmup` untimed ones. */
  private def median(warmup: Int, runs: Int)(f: => Unit): Long = {
    (1 to warmup).foreach(_ => f)
    val times = (1 to runs).map { _ => val t = System.nanoTime(); f; (System.nanoTime() - t) / 1000 }.sorted
    times(times.size / 2)
  }

  final case class Measured(shape: String, outputs: Int, write: Long, checkOff: Long, checkOn: Long, fingerprint: Long, eventOff: Int, eventOn: Int,
      json: Long, withManifest: Long, eventManifest: Int, manifestNodes: Int) {
    def line: String =
      f"| $shape | $outputs | ${write / 1000.0}%.1f | ${checkOff / 1000.0}%.2f | ${checkOn / 1000.0}%.2f | ${fingerprint / 1000.0}%.2f | $eventOff | $eventOn | ${json / 1000.0}%.2f | ${withManifest / 1000.0}%.2f | $eventManifest | $manifestNodes |"
  }

  /** Keeps what it is given: a sink that costs the check nothing, so the timings are the check's own (the suite's
    * TestNotificationSink validates every event against the JSON Schema, which a real sink does not). */
  private final class Recording extends NotificationSink {
    @volatile var last: Option[ContractValidationEvent] = None
    def publish(event: NotificationEvent): Unit = event match { case e: ContractValidationEvent => last = Some(e); case _ => () }
  }

  /** The whole check (the rule `forContract` returns) with fingerprinting off and on, the fingerprint alone, the
    * validation event's size each way, and the time to write the event as JSON (what a file or HTTP sink adds). */
  private def measure(shape: String, df: DataFrame, warmup: Int = 3, runs: Int = 9): Measured = {
    val (plan, path) = writePlan(shape.replaceAll("[^a-z0-9]+", "-"), df)
    // what Spark itself spends on the write, with no check installed: analysis, optimization, planning, and writing 4 rows
    val write = median(1, 3)(df.write.mode("overwrite").parquet(path))
    val contract = ContractParser.parse(
      s"""id: perf
         |version: "1.0.0"
         |outputs:
         |  - { name: out, location: "${path.replace('\\', '/')}" }
         |""".stripMargin)
    def rule(fingerprinting: Boolean, sink: NotificationSink) =
      ContractEnforcementRule.forContract(contract, VerificationOptions(computeFingerprint = fingerprinting), sink)(spark)
    val (offSink, onSink) = (new Recording, new Recording)
    val (withoutIt, withIt) = (rule(fingerprinting = false, offSink), rule(fingerprinting = true, onSink))
    val translated = SparkPlanAdapter.translate(plan).plan
    val checkOff = median(warmup, runs)(withoutIt(plan))
    val checkOn = median(warmup, runs)(withIt(plan))
    val fingerprint = median(warmup, runs)(TransformationFingerprinter.fingerprint(translated))
    // the manifest (spark.invaract.fingerprintManifest): the fingerprint with it, and the event that carries it
    val manifestSink = new Recording
    ContractEnforcementRule.forContract(contract, VerificationOptions(fingerprintManifest = Some(LiteralPolicy.Numeric)), manifestSink)(spark)(plan)
    val withManifest = median(warmup, runs)(TransformationFingerprinter.fingerprint(translated, None, None, Some(LiteralPolicy.Numeric)))
    val manifestEvent = manifestSink.last.get
    val (offEvent, onEvent) = (offSink.last.get, onSink.last.get)
    def size(e: ContractValidationEvent) = NotificationJson.toJson(e).getBytes("UTF-8").length
    val json = median(warmup, runs)(NotificationJson.toJson(onEvent))
    Measured(shape, onEvent.fingerprints.fold(0)(_.outputs.size), write, checkOff, checkOn, fingerprint, size(offEvent), size(onEvent), json,
      withManifest, size(manifestEvent), manifestEvent.fingerprints.flatMap(_.manifest).fold(0)(_.nodes.size))
  }

  private val results = ListBuffer.empty[Measured]

  private val asked = sys.env.get("INVARACT_MEASURE_PERFORMANCE").contains("true")

  private def shape(name: String)(df: => DataFrame): Unit = test(s"cost: $name") {
    assume(asked, "INVARACT_MEASURE_PERFORMANCE=true measures")
    val m = measure(name, df)
    results += m
    info(m.line)
    assert(m.outputs > 0, "a fingerprint was computed")
    assert(m.eventOn > m.eventOff, "the fingerprint is in the event")
    assert(m.eventManifest > m.eventOn && m.manifestNodes > 0, "the manifest is in the event")
  }

  private def joinedWide(width: Int): DataFrame = {
    val a = input(s"a$width", width)
    val b = input(s"b$width", width).select((0 until width).map(i => col(s"k$i").as(s"j$i")): _*)
    a.join(b, a("k0") === b("j0")).filter(col("k1") > 0)
      .select((0 until width).map(i => (col(s"k$i") * 2 + col(s"j$i")).as(s"out$i")): _*)
  }

  shape("typical: filter, join, aggregate (5 columns)") {
    val facts = input("facts", 6)
    val dims = input("dims", 3).select(col("k0").as("d0"), col("k1").as("region"))
    facts.filter(col("k1") > 0).join(dims, col("k0") === col("d0"))
      .groupBy("region").agg(sum("k2").as("total"), avg("k3").as("mean"), max("k4").as("top"), countDistinct("k5").as("n"))
  }
  shape("wide: join and project, 100 columns")(joinedWide(100))
  shape("wide: join and project, 1000 columns")(joinedWide(1000))
  shape("deep: 200 chained withColumn") {
    (1 to 200).foldLeft(input("deep", 4)) { (df, i) => df.withColumn(s"k${i % 4}", col(s"k${i % 4}") + col(s"k${(i + 1) % 4}")) }
  }
  shape("self-referencing: v = v + v, 22 times") {
    (1 to 22).foldLeft(input("self", 1).withColumnRenamed("k0", "v")) { (df, _) => df.withColumn("v", col("v") + col("v")) }
  }
  shape("union of 50 branches") {
    val base = input("u", 4)
    (1 until 50).foldLeft(base.select((col("k0") * 0).as("v"), col("k1"))) { (df, i) => df.union(base.select((col("k0") * i).as("v"), col("k1"))) }
  }
  shape("star join of 20 tables") {
    val fact = input("star", 21)
    (1 to 20).foldLeft(fact) { (df, i) =>
      val dim = input(s"dim$i", 2).select(col("k0").as(s"d$i"), col("k1").as(s"attr$i"))
      df.join(dim, col(s"k$i") === col(s"d$i"), "left")
    }.select((col("k0") +: (1 to 20).map(i => col(s"attr$i"))): _*)
  }

  test("no fingerprint takes seconds, and a self-referencing chain is not exponential") {
    assume(asked && results.nonEmpty, "INVARACT_MEASURE_PERFORMANCE=true measures")
    info("| Job | Output columns | Spark's write, no check (ms) | Check, off (ms) | Check, on (ms) | Fingerprint alone (ms) | Event, off (bytes) | Event, on (bytes) | Event as JSON (ms) | Fingerprint with manifest (ms) | Event with manifest (bytes) | Manifest nodes |")
    results.foreach(m => info(m.line))
    results.foreach { m =>
      // loose: a fingerprint is never more than a few seconds, even instrumented on a busy runner
      assert(m.fingerprint < 5000000L, s"${m.shape}: the fingerprint took ${m.fingerprint / 1000} ms")
    }
    val self = results.find(_.shape.startsWith("self-referencing")).get
    val deep = results.find(_.shape.startsWith("deep")).get
    // 2^22 copies of the bottom definition, if anything inlined it as a tree: shared once instead (Merkle, per node)
    assert(self.fingerprint < deep.fingerprint * 20 + 200000L, s"v = v + v, 22 times, took ${self.fingerprint / 1000} ms")
  }
}
