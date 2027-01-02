// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.{ContractInference, ContractViolationException, DryRunPolicy, OrgPolicyLayers, VerificationOptions, ViolationType}
import com.invaract.verification.notification.{ContractInferenceEvent, ContractValidationEvent, DryRunSummaryEvent, InferenceStatus, JobInfo, NotificationEvent, NotificationSink}
import com.invaract.contract.{Contract, ContractParser}
import com.invaract.ir
import com.invaract.sparkadapter.ContractEnforcementRule.InferenceOutcome
import com.invaract.verification.notification._

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{LeafCommand, LogicalPlan}
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}
import scala.collection.mutable

/** A `Command` Invaract has no translation for and has not safe-listed - the shape
  * real enforcement fails closed on (`UNVERIFIABLE_WRITE`).
  */
case class UnrecognizedWriteCommand() extends LeafCommand {
  override def output: Seq[Attribute] = Nil
}

/** A sink recording events, plus every `flush` timeout it was handed. */
private[sparkadapter] class FlushRecordingSink extends TestNotificationSink {
  val flushes: mutable.ListBuffer[Long] = mutable.ListBuffer.empty[Long]
  override def flush(timeoutMs: Long): Unit = synchronized(flushes += timeoutMs)
}

/** `DryRunReporter` against a real `local[*]` `SparkSession` - the same "real Spark over a
  * mock" discipline as `ContractInferenceSpec`, whose check-rule wiring this mirrors.
  */
class DryRunReporterSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private var scratchDir: Path = _

  @volatile private var current: Option[DryRunReporter] = None
  private val capturedPlans = mutable.ListBuffer.empty[LogicalPlan]

  private val job = JobInfo(
    runId = Some("app-1"),
    name = Some("orders app"),
    jobId = Some("nightly_orders"),
    attributes = Map("team" -> "data-eng")
  )
  private val fixedClock: () => Long = () => 42L

  // About the contract (-> extensions, and every event's `metadata`), as opposed to `job.attributes`, about one run.
  private val contractMetadata = Map("owner" -> "orders-team", "source_system" -> "crm")

  override def beforeAll(): Unit = {
    scratchDir = Files.createTempDirectory("invaract-dryrun-reporter-test")
    spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("DryRunReporterSpec")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .withExtensions { ext =>
        ext.injectCheckRule { _ => (plan: LogicalPlan) =>
          capturedPlans.synchronized(capturedPlans += plan)
          current.foreach(_.check(plan))
        }
      }
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    spark.stop()
    capturedPlans.clear() // held until the last suite has run otherwise (ConnectorSpecBase)
  }

  private def reporterFor(
      sink: NotificationSink,
      jobInfo: JobInfo = job,
      options: VerificationOptions = ConnectorSpecBase.lenient,
      infer: (LogicalPlan, CheckpointRegistry) => Option[InferenceOutcome] = null,
      contractMetadata: Map[String, String] = Map.empty,
      policy: DryRunPolicy = DryRunPolicy.Unset
  ): DryRunReporter = new DryRunReporter(sink, jobInfo, options, fixedClock, Option(infer), contractMetadata, policy)

  private def withReporter[T](reporter: DryRunReporter)(body: => T): T = {
    current = Some(reporter)
    try body
    finally current = None
  }

  private def writeTo(name: String, df: => org.apache.spark.sql.Dataset[_]): String = {
    val path = scratchDir.resolve(name).toString
    df.write.mode("overwrite").parquet(path)
    path
  }

  private def inferenceEvents(sink: TestNotificationSink): List[ContractInferenceEvent] =
    sink.events.collect { case e: ContractInferenceEvent => e }

  private def summaryOf(sink: TestNotificationSink): DryRunSummaryEvent =
    sink.events.collect { case e: DryRunSummaryEvent => e }.last

  /** A real `InferenceOutcome.Inferred`, from a real write, for tests that then alter it. */
  private def realInferred(): InferenceOutcome.Inferred = {
    capturedPlans.synchronized(capturedPlans.clear())
    writeTo("real_inferred.parquet", spark.range(3).withColumn("doubled", col("id") * 2))
    val plans = capturedPlans.synchronized(capturedPlans.toList)
    plans.flatMap(p => ContractEnforcementRule.inferOutcome(p, None)).collectFirst {
      case i: InferenceOutcome.Inferred => i
    }.getOrElse(fail("no recognized write was captured"))
  }

  private def reportingAn(outcome: InferenceOutcome): (FlushRecordingSink, ContractInferenceEvent) = {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink, infer = (_, _) => Some(outcome))
    reporter.check(spark.range(1).queryExecution.analyzed)
    (sink, inferenceEvents(sink).head)
  }

  test("a draft's fingerprint carries the code of the functions the write calls (the code level)") {
    def codeOf(factor: Int) = {
      val sink = new TestNotificationSink
      val twice = udf((x: Long) => x * factor)
      withReporter(reporterFor(sink))(writeTo(s"coded_$factor.parquet", spark.range(3).withColumn("v", twice(col("id")))))
      inferenceEvents(sink).head.fingerprints.getOrElse(fail("no fingerprint"))
    }
    val (two, three) = (codeOf(2), codeOf(3))
    assert(two.code.get.functions.exists(_.contains("(ScalaUDF) jvm:")), two.code.get.functions)
    assert(two.code.get.fingerprint != three.code.get.fingerprint, "the captured factor")
    assert(two.logic == three.logic)
  }

  test("a plain write publishes one INFERRED event carrying the draft, its self-check, a fingerprint and the job") {
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink, contractMetadata = contractMetadata)
    val path = withReporter(reporter)(writeTo("plain.parquet", spark.range(5).withColumn("doubled", col("id") * 2)))

    val events = inferenceEvents(sink)
    assert(events.size == 1, s"expected exactly one event, got ${events.map(_.status)}")
    val event = events.head
    assert(event.eventType == "CONTRACT_INFERENCE")
    assert(event.status == InferenceStatus.Inferred)
    assert(event.reason.isEmpty)
    assert(event.selfCheck.contains("PASSED"))
    assert(event.selfCheckViolations.isEmpty)
    assert(event.diagnostics.isEmpty)
    assert(event.fingerprints.isDefined)
    assert(event.job == job)
    assert(event.timestamp == 42L)
    assert(event.metadata == contractMetadata, "metadata is the contract's metadata, not the run's")
    assert(event.job.attributes == Map("team" -> "data-eng"), "the run's own facts stay on job.attributes")

    val draft = ContractParser.parse(event.contractYaml.getOrElse(fail("no contract in an INFERRED event")))
    assert(draft.outputs.map(_.schema.fields.map(_.name)) == List(List("id", "doubled")))
    assert(event.writeLocation.contains(draft.outputs.head.location))
    assert(draft.outputs.head.location.endsWith("plain.parquet"), s"$path vs ${draft.outputs.head.location}")
  }

  test("with guaranteedRules, a draft declares the rules the job's code guarantees, and its own write passes it") {
    def draftOf(options: VerificationOptions, name: String) = {
      val sink = new TestNotificationSink
      withReporter(reporterFor(sink, options = options))(
        writeTo(name, spark.range(5).select(col("id").as("n"), when(col("id") > 2, "OPEN").otherwise("CLOSED").as("status")).filter("n > 0")))
      val List(event) = inferenceEvents(sink)
      assert(event.selfCheck.contains("PASSED"), event)
      ContractParser.parse(event.contractYaml.get).outputs.head.schema.fields.map(f => (f.name, f.nullable, f.constraints.map(com.invaract.verification.GuaranteedRules.asYaml)))
    }
    assert(draftOf(ContractEnforcementRule.DefaultOptions.copy(guaranteedRules = true), "ruled.parquet") ==
      List(("n", false, List("{ type: range, gte: 1 }")), ("status", false, List("{ type: oneOf, values: [CLOSED, OPEN] }"))))
    assert(draftOf(ContractEnforcementRule.DefaultOptions, "unruled.parquet") == List(("n", false, Nil), ("status", false, Nil)))
  }

  test("re-observing a draft already published publishes nothing more, and is counted once") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink)
    withReporter(reporter)(writeTo("dedupe.parquet", spark.range(3)))
    val before = inferenceEvents(sink).size
    assert(before == 1)

    val writePlan = capturedPlans.synchronized(capturedPlans.toList).filter(p => WriteCommandSupport.combined.isDefinedAt(p)).last
    reporter.check(writePlan)
    reporter.check(writePlan)
    assert(inferenceEvents(sink).size == before)

    reporter.finish()
    assert(summaryOf(sink).statusCounts == Map(InferenceStatus.Inferred -> 1L))
  }

  test("finish merges every draft of the job into one contract named for the job") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink, contractMetadata = contractMetadata)
    withReporter(reporter) {
      writeTo("merge_a.parquet", spark.range(3).withColumn("a", col("id")))
      writeTo("merge_b.parquet", spark.range(3).withColumn("b", col("id")))
    }
    reporter.finish()

    val summary = summaryOf(sink)
    assert(summary.eventType == "DRY_RUN_SUMMARY")
    assert(summary.statusCounts == Map(InferenceStatus.Inferred -> 2L))
    assert(summary.mergeStatus == "MERGED")
    assert(summary.mergeConflicts.isEmpty)
    assert(summary.job == job)
    assert(summary.timestamp == 42L)
    assert(summary.metadata == contractMetadata)
    val merged = ContractParser.parse(summary.mergedContractYaml.getOrElse(fail("no merged contract")))
    assert(merged.id == "nightly_orders")
    assert(merged.extensions == contractMetadata, "the merged contract keeps the metadata every draft carried")
    assert(merged.outputs.map(_.location.split('/').last).toSet == Set("merge_a.parquet", "merge_b.parquet"))
  }

  test("two writes to one location that give a column different types are reported as a CONFLICT, never guessed at") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink)
    withReporter(reporter) {
      writeTo("conflict.parquet", spark.range(3).withColumn("a", col("id")))
      writeTo("conflict.parquet", spark.range(3).withColumn("a", col("id").cast("string")))
    }
    reporter.finish()

    val summary = summaryOf(sink)
    assert(summary.statusCounts == Map(InferenceStatus.Inferred -> 2L))
    assert(summary.mergeStatus == "CONFLICT")
    assert(summary.mergedContractYaml.isEmpty)
    assert(summary.mergeConflicts.size == 1)
    assert(summary.mergeConflicts.head.contains("conflict.parquet") && summary.mergeConflicts.head.contains("column 'a' (long and string)"))
    assert(summary.selfCheckCounts == Map("PASSED" -> 2L) && summary.mergeNotes.isEmpty)
  }

  test("two writes to one location with different columns are one contract, with a note of what it does not require") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink)
    withReporter(reporter) {
      writeTo("columns.parquet", spark.range(3).withColumn("a", col("id")))
      writeTo("columns.parquet", spark.range(3))
    }
    reporter.finish()
    val summary = summaryOf(sink)
    assert(summary.mergeStatus == "MERGED" && summary.mergeNotes.size == 1 && summary.mergeNotes.head.contains("does not require 'a'"))
    val fields = ContractParser.parse(summary.mergedContractYaml.get).outputs.head.schema.fields
    assert(fields.map(f => f.name -> f.required) == List("id" -> true, "a" -> false))
  }

  test("a job that wrote nothing reports NO_WRITES_OBSERVED, and a plain query is not a write") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink)
    withReporter(reporter) {
      assert(spark.range(3).count() == 3L)
    }
    assert(sink.events.isEmpty, "a read/count is not write-shaped: nothing to report until the summary")
    reporter.finish()

    val summary = summaryOf(sink)
    assert(summary.statusCounts == Map(InferenceStatus.NoWritesObserved -> 1L))
    assert(summary.mergeStatus == "NO_DRAFTS")
    assert(summary.mergedContractYaml.isEmpty)
    assert(summary.mergeConflicts.isEmpty)
    assert(sink.events.size == 1)
  }

  test("finish publishes once, flushes the sink once with the bounded timeout, and is idempotent") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink)
    reporter.finish()
    reporter.finish()
    assert(sink.events.collect { case e: DryRunSummaryEvent => e }.size == 1)
    assert(sink.flushes.toList == List(DryRunReporter.FlushTimeoutMs))
    assert(DryRunReporter.FlushTimeoutMs == 10000L)
  }

  test("an unrecognized, un-safe-listed Command is reported SKIPPED_UNRECOGNIZED, once, with no draft") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink)
    val plan = UnrecognizedWriteCommand()
    reporter.check(plan)
    reporter.check(plan)

    val event = inferenceEvents(sink).head
    assert(inferenceEvents(sink).size == 1)
    assert(event.status == InferenceStatus.SkippedUnrecognized)
    assert(event.reason.exists(_.contains("UnrecognizedWriteCommand")))
    assert(event.reason.exists(_.contains("UNVERIFIABLE_WRITE")))
    assert(event.contractYaml.isEmpty)
    assert(event.selfCheck.isEmpty)
    assert(event.selfCheckViolations.isEmpty)
    assert(event.diagnostics.isEmpty)
    assert(event.fingerprints.isEmpty)
    assert(event.writeLocation.isEmpty)

    reporter.finish()
    val summary = summaryOf(sink)
    assert(summary.statusCounts == Map(InferenceStatus.SkippedUnrecognized -> 1L), "a skipped write is a write observed")
    assert(summary.mergeStatus == "NO_DRAFTS")
  }

  test("a Command real enforcement safe-lists is not reported") {
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink)
    val plan = spark.sql("SHOW TABLES").queryExecution.analyzed
    assert(FailClosedCommands.isKnownSafe(plan), s"${plan.getClass.getName} was expected to be safe-listed")
    reporter.check(plan)
    assert(sink.events.isEmpty)
  }

  test("an exception during inference becomes an INFERENCE_ERROR event instead of reaching the job") {
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink, infer = (_, _) => throw new RuntimeException("boom"))
    val plan = spark.range(1).queryExecution.analyzed
    reporter.check(plan)
    reporter.check(plan)

    val event = inferenceEvents(sink).head
    assert(inferenceEvents(sink).size == 1, "the same failure is reported once")
    assert(event.status == InferenceStatus.InferenceError)
    assert(event.reason.contains("RuntimeException: boom"))
    assert(event.contractYaml.isEmpty)
    assert(event.selfCheck.isEmpty)
  }

  test("a failure after inference (here: while classifying the draft) is contained and reported the same way") {
    val real = realInferred()
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink, infer = (_, _) => Some(real.copy(translated = real.translated.copy(plan = null))))
    reporter.check(spark.range(1).queryExecution.analyzed) // must not throw
    assert(inferenceEvents(sink).map(_.status) == List(InferenceStatus.InferenceError))
  }

  test("a StackOverflowError during inference is contained too") {
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink, infer = (_, _) => throw new StackOverflowError())
    reporter.check(spark.range(1).queryExecution.analyzed)
    assert(inferenceEvents(sink).map(_.status) == List(InferenceStatus.InferenceError))
  }

  test("a sink that throws never reaches the job, from check or from finish, and the next event is still tried") {
    val published = mutable.ListBuffer.empty[NotificationEvent]
    val sink = new NotificationSink {
      override def publish(event: NotificationEvent): Unit = {
        published += event
        throw new IllegalStateException("sink down")
      }
      override def flush(timeoutMs: Long): Unit = throw new IllegalStateException("flush down")
    }
    val reporter = reporterFor(sink)
    withReporter(reporter)(writeTo("sink_down.parquet", spark.range(2))) // must not throw
    reporter.finish() // must not throw
    assert(published.exists(_.isInstanceOf[ContractInferenceEvent]))
    assert(published.exists(_.isInstanceOf[DryRunSummaryEvent]))
  }

  test("a checkpoint resolution that had to guess makes the draft INFERRED_DEGRADED, and says why") {
    val real = realInferred()
    val guess = Diagnostic(CheckpointRegistry.ResolutionDiagnosticType, "picked the most recent of 2 candidate plans")
    val altered = real.copy(translated = real.translated.copy(diagnostics = List(guess)))
    val (_, event) = reportingAn(altered)

    assert(event.status == InferenceStatus.InferredDegraded)
    assert(event.reason.contains("picked the most recent of 2 candidate plans"))
    assert(event.diagnostics == List("picked the most recent of 2 candidate plans"))
    assert(event.contractYaml.isDefined, "a degraded draft is still published, so it can be reviewed")
  }

  test("an ordinary translation gap (an opaque node) does NOT degrade a draft: its inputs and schemas are exact") {
    val real = realInferred()
    assert(real.translated.diagnostics.nonEmpty, "premise: spark.range already translates with a diagnostic")
    val (_, event) = reportingAn(real)
    assert(event.status == InferenceStatus.Inferred)
    assert(event.diagnostics.isEmpty)
  }

  test("a write-shape diagnostic and an unresolved checkpoint boundary each degrade the draft") {
    val real = realInferred()
    val withWriteDiagnostic = real.copy(writeInfo = real.writeInfo.copy(diagnostic = Some(Diagnostic("Write", "approximate"))))
    val (_, byWrite) = reportingAn(withWriteDiagnostic)
    assert(byWrite.status == InferenceStatus.InferredDegraded)
    assert(byWrite.diagnostics == List("Write: approximate"))

    val withUnknown =
      real.copy(translated = real.translated.copy(plan = ir.UnknownPlan("opaque", sourceType = "LogicalRDD")))
    val (_, byUnknown) = reportingAn(withUnknown)
    assert(byUnknown.status == InferenceStatus.InferredDegraded)
    assert(byUnknown.diagnostics.exists(d => d.contains("(LogicalRDD)") && d.contains("unresolved")))

    val otherNode = real.copy(translated = real.translated.copy(plan = ir.UnknownPlan("opaque", sourceType = "Range")))
    assert(reportingAn(otherNode)._2.status == InferenceStatus.Inferred, "only a lineage boundary degrades")
  }

  test("the same caveat from two sources is listed once") {
    val real = realInferred()
    val altered = real.copy(
      translated = real.translated.copy(diagnostics = List(Diagnostic(CheckpointRegistry.ResolutionDiagnosticType, "Write: approximate"))),
      writeInfo = real.writeInfo.copy(diagnostic = Some(Diagnostic("Write", "approximate")))
    )
    val (_, event) = reportingAn(altered)
    assert(event.diagnostics == List("Write: approximate"))
  }

  test("a draft that fails verification against its own write reports selfCheck FAILED with the violations") {
    val real = realInferred()
    val moved = real.contract.copy(outputs = real.contract.outputs.map(_.copy(location = "/somewhere/else")))
    val (_, event) = reportingAn(real.copy(contract = moved))

    assert(event.selfCheck.contains("FAILED"))
    assert(event.selfCheckViolations.exists(_.violationType == ViolationType.OutputLocationMismatch))
    assert(event.status == InferenceStatus.Inferred, "self-check is its own field; it does not downgrade the status")
  }

  test("a structurally invalid draft reports selfCheck INVALID") {
    val real = realInferred()
    val (_, event) = reportingAn(real.copy(contract = real.contract.copy(outputs = Nil)))
    assert(event.selfCheck.contains("INVALID"))
    assert(event.selfCheckViolations.map(_.violationType) == List(ViolationType.InvalidContract))
    assert(event.selfCheckViolations.head.message.contains("outputs"))
  }

  test("a self-check that itself throws reports selfCheck ERROR and says so in diagnostics") {
    val real = realInferred()
    val (_, event) = reportingAn(real.copy(plan = Unreadable()))
    assert(event.selfCheck.contains("ERROR"))
    assert(event.selfCheckViolations.isEmpty)
    assert(event.diagnostics.exists(_.startsWith("self-check threw")))
    assert(event.contractYaml.isDefined)
  }

  test("the self-check verifies under the options enforcement would use") {
    val real = realInferred()
    val narrowed = real.contract.copy(outputs = real.contract.outputs.map(o => o.copy(schema = o.schema.copy(fields = o.schema.fields.take(1)))))
    val outcome = real.copy(contract = narrowed)

    val (_, lenient) = {
      val sink = new TestNotificationSink
      val r = reporterFor(sink, options = ConnectorSpecBase.lenient, infer = (_, _) => Some(outcome))
      r.check(spark.range(1).queryExecution.analyzed)
      (sink, inferenceEvents(sink).head)
    }
    assert(lenient.selfCheck.contains("PASSED"))

    val strictSink = new TestNotificationSink
    val strict = reporterFor(
      strictSink,
      options = ConnectorSpecBase.lenient.copy(rejectUndeclaredFields = true),
      infer = (_, _) => Some(outcome)
    )
    strict.check(spark.range(1).queryExecution.analyzed)
    val strictEvent = inferenceEvents(strictSink).head
    assert(strictEvent.selfCheck.contains("FAILED"))
    assert(strictEvent.selfCheckViolations.exists(_.violationType == ViolationType.UndeclaredOutputColumn))
  }

  private def policy(yaml: String): DryRunPolicy = DryRunPolicy(OrgPolicyLayers(List(com.invaract.contract.OrgPolicyParser.parse(yaml))), None)

  private val ownerRequired = policy("version: \"1.0\"\npolicies:\n  - id: owner-required\n    type: require_extension\n    key: owner\n")

  test("a draft the organizational policy would refuse fails its self-check, and contract metadata can satisfy it") {
    def selfCheck(metadata: Map[String, String]): ContractInferenceEvent = {
      val sink = new TestNotificationSink
      reporterFor(sink, infer = (_, _) => Some(realInferred()), contractMetadata = metadata, policy = ownerRequired).check(spark.range(1).queryExecution.analyzed)
      inferenceEvents(sink).head
    }
    val refused = selfCheck(Map.empty)
    assert(refused.selfCheck.contains("FAILED") && refused.selfCheckViolations.map(_.violationType) == List(ViolationType.OrgPolicyViolation))
    assert(refused.status == InferenceStatus.Inferred, "the draft itself is sound")
    assert(selfCheck(Map("owner" -> "orders")).selfCheck.contains("PASSED"))
  }

  test("a DELETE of every row fails its self-check when the policy adds forbid_unconditional_delete") {
    val delete = org.apache.spark.sql.catalyst.plans.logical.DeleteFromTable(
      spark.range(1).queryExecution.analyzed, org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral)
    val sink = new TestNotificationSink
    val injected = policy("version: \"1.0\"\ninject:\n  rules:\n    - type: forbid_unconditional_delete\n")
    reporterFor(sink, infer = (_, _) => Some(realInferred().copy(plan = delete)), policy = injected).check(spark.range(1).queryExecution.analyzed)
    assert(inferenceEvents(sink).head.selfCheckViolations.map(_.violationType).contains(ViolationType.RuleUnconditionalDelete))
  }

  /** A write of a DataFrame built from an RDD, which enforcement refuses under `rejectUndeclaredInputs` (`RddBackedReadsSpec`). */
  private def writeRddBacked(name: String, options: VerificationOptions, policy: DryRunPolicy = DryRunPolicy.Unset): ContractInferenceEvent = {
    val sink = new TestNotificationSink
    val rows = spark.range(3).toDF("id")
    withReporter(reporterFor(sink, options = options, policy = policy))(writeTo(name, spark.createDataFrame(rows.rdd, rows.schema)))
    inferenceEvents(sink).head
  }

  test("a write built from an RDD fails its self-check, with the refusal enforcement gives it") {
    val event = writeRddBacked("rdd_strict.parquet", ContractEnforcementRule.DefaultOptions)
    assert(event.status == InferenceStatus.Inferred)
    assert(event.selfCheck.contains("FAILED"))

    val draft = ContractParser.parse(event.contractYaml.get)
    val plan = capturedPlans.synchronized(capturedPlans.toList).reverse
      .find(p => ContractEnforcementRule.inferOutcome(p, None).exists {
        case i: InferenceOutcome.Inferred => i.contract.outputs.head.location == draft.outputs.head.location
        case _ => false
      }).getOrElse(fail("the write was not captured"))
    val refused = intercept[ContractViolationException](ContractEnforcementRule.verifyOrThrow(draft, plan, ContractEnforcementRule.DefaultOptions))
    assert(refused.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(event.selfCheckViolations == refused.result.violations)
  }

  test("a write built from an RDD passes its self-check where enforcement lets it through: rejectUndeclaredInputs off") {
    val event = writeRddBacked("rdd_lenient.parquet", ContractEnforcementRule.DefaultOptions.copy(rejectUndeclaredInputs = false))
    assert(event.selfCheck.contains("PASSED"))
    assert(event.selfCheckViolations.isEmpty)
  }

  test("a write built from an RDD: the policy's floor refuses it too, and what the policy finds in the draft is listed first") {
    val lenient = ContractEnforcementRule.DefaultOptions.copy(rejectUndeclaredInputs = false)
    val floor = policy("version: \"1.0\"\ninject:\n  minVerificationOptions:\n    rejectUndeclaredInputs: true\n")
    assert(writeRddBacked("rdd_floor.parquet", lenient, floor).selfCheckViolations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    val both = writeRddBacked("rdd_policy.parquet", ContractEnforcementRule.DefaultOptions, ownerRequired)
    assert(both.selfCheckViolations.map(_.violationType) == List(ViolationType.OrgPolicyViolation, ViolationType.UnverifiableWrite))
  }

  test("a write built from an RDD: the refusal replaces a draft's own violations, but an invalid draft is still that") {
    writeRddBacked("rdd_altered.parquet", ContractEnforcementRule.DefaultOptions)
    val real = capturedPlans.synchronized(capturedPlans.toList).reverse.flatMap(ContractEnforcementRule.inferOutcome(_, None)).collectFirst {
      case i: InferenceOutcome.Inferred if i.contract.outputs.head.location.endsWith("rdd_altered.parquet") => i
    }.getOrElse(fail("the write was not captured"))
    def selfCheckOf(outcome: InferenceOutcome.Inferred): (Option[String], List[String]) = {
      val sink = new TestNotificationSink
      reporterFor(sink, options = ContractEnforcementRule.DefaultOptions, infer = (_, _) => Some(outcome)).check(spark.range(1).queryExecution.analyzed)
      val event = inferenceEvents(sink).head
      (event.selfCheck, event.selfCheckViolations.map(_.violationType))
    }
    val moved = real.contract.copy(outputs = real.contract.outputs.map(_.copy(location = "/somewhere/else")))
    assert(selfCheckOf(real.copy(contract = moved)) == (Some("FAILED"), List(ViolationType.UnverifiableWrite)))
    assert(selfCheckOf(real.copy(contract = real.contract.copy(outputs = Nil))) == (Some("INVALID"), List(ViolationType.InvalidContract)))
  }

  test("the merged contract's id is the job id, else the app name, made safe; else the placeholder") {
    val real = realInferred()
    def mergedIdFor(jobInfo: JobInfo): String = {
      val sink = new TestNotificationSink
      val reporter = reporterFor(sink, jobInfo, infer = (_, _) => Some(real))
      reporter.check(spark.range(1).queryExecution.analyzed)
      reporter.finish()
      ContractParser.parse(summaryOf(sink).mergedContractYaml.get).id
    }
    assert(mergedIdFor(job) == "nightly_orders")
    assert(mergedIdFor(job.copy(jobId = None)) == "orders_app")
    assert(mergedIdFor(job.copy(jobId = None, name = None)) == ContractInference.InferredId)
    assert(mergedIdFor(job.copy(jobId = Some("9 lives/x"))) == "job_9_lives_x")
    assert(mergedIdFor(job.copy(jobId = Some(""))) == ContractInference.InferredId)
  }

  test("the inferred draft carries the contract metadata in its extensions, and the published YAML, the self-check and the merge all see it") {
    val sink = new FlushRecordingSink
    val reporter = reporterFor(sink, contractMetadata = contractMetadata)
    withReporter(reporter)(writeTo("tagged.parquet", spark.range(3)))
    reporter.finish()

    val event = inferenceEvents(sink).head
    val draft = ContractParser.parse(event.contractYaml.get)
    assert(draft.extensions == contractMetadata)
    assert(event.contractYaml.get.contains("owner: orders-team"))
    assert(event.selfCheck.contains("PASSED"), "a tagged draft must still pass its own write")
    assert(ContractParser.parse(summaryOf(sink).mergedContractYaml.get).extensions == contractMetadata)
  }

  test("with no contract metadata the draft's extensions stay empty, exactly as before") {
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink)
    withReporter(reporter)(writeTo("untagged.parquet", spark.range(3)))
    val event = inferenceEvents(sink).head
    assert(ContractParser.parse(event.contractYaml.get).extensions.isEmpty)
    assert(!event.contractYaml.get.contains("extensions"))
    assert(event.metadata.isEmpty)
  }

  test("every event kind carries the contract metadata: inferred, skipped, error and the summary") {
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink, contractMetadata = contractMetadata, infer = (plan, _) =>
      if (plan.isInstanceOf[UnrecognizedWriteCommand]) None else throw new RuntimeException("boom"))
    reporter.check(spark.range(1).queryExecution.analyzed) // inference error
    val skipped = new TestNotificationSink
    val skipper = reporterFor(skipped, contractMetadata = contractMetadata)
    skipper.check(UnrecognizedWriteCommand())
    skipper.finish()

    assert(inferenceEvents(sink).map(_.status) == List(InferenceStatus.InferenceError))
    assert(inferenceEvents(sink).head.metadata == contractMetadata)
    assert(inferenceEvents(skipped).head.status == InferenceStatus.SkippedUnrecognized)
    assert(inferenceEvents(skipped).head.metadata == contractMetadata)
    assert(summaryOf(skipped).metadata == contractMetadata)
  }

  test("metadata given to the contract and metadata given to the run are kept apart, in both directions") {
    val sink = new TestNotificationSink
    val runOnly = job.copy(attributes = Map("run_id" -> "2026-10-04T02:00"))
    val reporter = reporterFor(sink, jobInfo = runOnly, contractMetadata = Map("owner" -> "orders-team"))
    withReporter(reporter)(writeTo("apart.parquet", spark.range(2)))

    val event = inferenceEvents(sink).head
    assert(event.job.attributes == Map("run_id" -> "2026-10-04T02:00"))
    assert(event.metadata == Map("owner" -> "orders-team"))
    val extensions = ContractParser.parse(event.contractYaml.get).extensions
    assert(extensions == Map("owner" -> "orders-team"), "a run id must never end up in a contract that outlives the run")
  }

  test("a draft's metadata reappears on the enforcement events once the draft is promoted: one set of keys links both") {
    val sink = new TestNotificationSink
    val reporter = reporterFor(sink, contractMetadata = contractMetadata)
    capturedPlans.synchronized(capturedPlans.clear())
    withReporter(reporter)(writeTo("promoted.parquet", spark.range(3).withColumn("doubled", col("id") * 2)))
    val draft = ContractParser.parse(inferenceEvents(sink).head.contractYaml.get)
    val writePlan = capturedPlans.synchronized(capturedPlans.toList).filter(p => WriteCommandSupport.combined.isDefinedAt(p)).last

    val enforcement = new TestNotificationSink
    ContractEnforcementRule.verifyOrThrow(draft, writePlan, ConnectorSpecBase.lenient, Some(enforcement), Some("app-9"))

    val validation = enforcement.events.collect { case e: ContractValidationEvent => e }
    assert(validation.map(_.status) == List("PASSED"))
    assert(validation.head.metadata == contractMetadata, "ContractValidationEvent.metadata is the draft's extensions")
  }

  test("contractMetadataOf reads only spark.invaract.contract.metadata.*: not the contract path, not job metadata, not a bare prefix") {
    spark.conf.set(DryRunReporter.ContractMetadataConfPrefix + "owner", "orders-team")
    spark.conf.set(DryRunReporter.ContractMetadataConfPrefix + "source_system", "crm")
    spark.conf.set(DryRunReporter.ContractMetadataConfPrefix, "no-key-after-the-prefix")
    spark.conf.set("spark.invaract.contract", "/some/contract.yaml")
    spark.conf.set(DryRunReporter.JobMetadataConfPrefix + "run_id", "r-1")
    try {
      assert(DryRunReporter.contractMetadataOf(spark) == Map("owner" -> "orders-team", "source_system" -> "crm"))
      assert(DryRunReporter.jobInfoOf(spark).attributes == Map("run_id" -> "r-1"), "and the job's own prefix is untouched by it")
    } finally {
      spark.conf.unset(DryRunReporter.ContractMetadataConfPrefix + "owner")
      spark.conf.unset(DryRunReporter.ContractMetadataConfPrefix + "source_system")
      spark.conf.unset(DryRunReporter.ContractMetadataConfPrefix)
      spark.conf.unset("spark.invaract.contract")
      spark.conf.unset(DryRunReporter.JobMetadataConfPrefix + "run_id")
    }
    assert(DryRunReporter.contractMetadataOf(spark).isEmpty)
  }

  test("contractMetadataOf: spark.invaract.contractMetadata gives the same facts as on every engine; a per-key setting wins") {
    spark.conf.set("spark.invaract.contractMetadata", "owner=platform, source=erp")
    spark.conf.set(DryRunReporter.ContractMetadataConfPrefix + "owner", "orders-team")
    try assert(DryRunReporter.contractMetadataOf(spark) == Map("owner" -> "orders-team", "source" -> "erp"))
    finally spark.conf.unset(DryRunReporter.ContractMetadataConfPrefix + "owner")
    try assert(DryRunReporter.contractMetadataOf(spark) == Map("owner" -> "platform", "source" -> "erp"))
    finally spark.conf.unset("spark.invaract.contractMetadata")
    spark.conf.set("spark.invaract.contractMetadata", "owner")
    try {
      val refused = intercept[IllegalArgumentException](DryRunReporter.contractMetadataOf(spark)).getMessage
      assert(refused == "'spark.invaract.contractMetadata' must be comma-separated key=value pairs ('owner' is not key=value), not 'owner'.")
    } finally spark.conf.unset("spark.invaract.contractMetadata")
  }

  test("jobInfoOf describes the session, its stable job id, and only the metadata-prefixed conf") {
    spark.conf.set(DryRunReporter.JobIdConfKey, "  stable_job  ")
    spark.conf.set(DryRunReporter.JobMetadataConfPrefix + "team", "data-eng")
    spark.conf.set(DryRunReporter.JobMetadataConfPrefix + "dag", "orders_nightly")
    spark.conf.set(DryRunReporter.JobMetadataConfPrefix, "no-key-after-the-prefix")
    spark.conf.set("spark.invaract.secret", "do-not-leak")
    try {
      val info = DryRunReporter.jobInfoOf(spark)
      val sc = spark.sparkContext
      assert(info.runId.contains(sc.applicationId))
      assert(info.name.contains("DryRunReporterSpec"))
      assert(info.jobId.contains("stable_job"))
      assert(info.engine.contains("spark"))
      assert(info.engineVersion.contains(sc.version))
      assert(info.engineDetails == Map("master" -> sc.master, "deployMode" -> sc.deployMode))
      assert(info.user.contains(sc.sparkUser))
      assert(info.startTimeMs.contains(sc.startTime))
      assert(info.attributes == Map("team" -> "data-eng", "dag" -> "orders_nightly"))
    } finally {
      spark.conf.unset(DryRunReporter.JobIdConfKey)
      spark.conf.unset(DryRunReporter.JobMetadataConfPrefix + "team")
      spark.conf.unset(DryRunReporter.JobMetadataConfPrefix + "dag")
      spark.conf.unset(DryRunReporter.JobMetadataConfPrefix)
      spark.conf.unset("spark.invaract.secret")
    }
  }

  test("a blank job id is no job id") {
    spark.conf.set(DryRunReporter.JobIdConfKey, "   ")
    try assert(DryRunReporter.jobInfoOf(spark).jobId.isEmpty)
    finally spark.conf.unset(DryRunReporter.JobIdConfKey)
  }
}

/** A plan that cannot even say what its columns are. */
private final case class Unreadable() extends org.apache.spark.sql.catalyst.plans.logical.LeafNode {
  def output: Seq[org.apache.spark.sql.catalyst.expressions.Attribute] = throw new IllegalStateException("no columns")
}
