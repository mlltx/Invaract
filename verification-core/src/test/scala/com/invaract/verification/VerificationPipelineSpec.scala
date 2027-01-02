// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractParser, LogicalSchema}
import com.invaract.contract.LogicalType.{IntegerType, LongType}
import com.invaract.ir.{ColumnRef, ColumnReference, DatasetRef, DeleteScope, Join, JoinType, Literal, NamedExpr, Plan, Project, Read, RowMutation, UnknownPlan, Write}
import com.invaract.verification.notification.{ContractValidationEvent, JobInfo, NotificationEvent, NotificationSink, TestNotificationSink}

import org.scalatest.funsuite.AnyFunSuite

/** `VerificationPipeline` is what every engine adapter calls once it has translated an operation, so
  * it is tested here with hand-built `ir` plans and `LogicalSchema`s - no engine at all. That is the
  * point of the SPI: if this passes, nothing Spark-shaped was needed to get a verdict, a published
  * event and a rejection. (`spark-adapter`'s own specs prove the same path end to end through a real
  * Spark job.)
  */
class VerificationPipelineSpec extends AnyFunSuite {

  private val contract: Contract = ContractParser.parse(
    """id: pipe
      |version: "1.0.0"
      |inputs:
      |  - name: src
      |    location: in/orders
      |    type: SOURCE
      |    schema:
      |      fields:
      |        - name: id
      |          type: long
      |          required: true
      |        - name: amount
      |          type: integer
      |outputs:
      |  - name: out
      |    location: out/report
      |    type: DATA_ASSET
      |    derivedFrom: [src]
      |    schema:
      |      fields:
      |        - name: id
      |          type: long
      |          required: true
      |        - name: total
      |          type: integer
      |          required: true
      |""".stripMargin
  )

  private val orders = "in/orders"

  private def col(name: String) = ColumnReference(ColumnRef(name, Some(orders)))

  private val goodPlan: Plan =
    Write(DatasetRef("out/report"), Project(Read(DatasetRef(orders)), List(NamedExpr("id", col("id")), NamedExpr("total", col("amount")))))

  private val inputSchema = Cols().add("id", LongType, nullable = false).add("amount", IntegerType)
  // A field declared `required: true` is non-nullable unless it says otherwise.
  private val goodOutput = Cols().add("id", LongType, nullable = false).add("total", IntegerType, nullable = false)

  private def checked(
      plan: Plan = goodPlan,
      output: LogicalSchema = goodOutput,
      rowMutation: Option[MutationClassification] = None,
      boundaries: Set[String] = Set.empty,
      notes: List[String] = Nil,
      configuration: Option[Set[String]] = None
  ) = CheckedWrite(plan, List(orders -> inputSchema.toLogical), output, caseSensitive = false, rowMutation, boundaries, notes,
    configuration = configuration)

  private def validationEvents(sink: TestNotificationSink): List[ContractValidationEvent] =
    sink.events.collect { case e: ContractValidationEvent => e }

  // --- verifyWrite -----------------------------------------------------------------------------

  test("verifyWrite: a conforming write passes and publishes a PASSED event naming the contract") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(sink), Some("app-1"))
    val events = validationEvents(sink)
    assert(events.map(_.status) == List("PASSED"))
    assert(events.head.contract == "pipe@1.0.0")
    assert(events.head.violations.isEmpty)
    assert(events.head.runId.contains("app-1"))
  }

  test("verifyWrite: with no sink a passing write just returns, and a failing one still throws") {
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions())
    intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols().add("id", LongType, nullable = false)), VerificationOptions())
    }
  }

  // --- evaluateWrite and reject ------------------------------------------------------------------

  test("evaluateWrite: verifyWrite's verdict, publishing nothing and throwing nothing, pass or fail") {
    val passed = VerificationPipeline.evaluateWrite(contract, checked(), VerificationOptions(), None)
    assert(passed.passed && passed.violations.isEmpty && passed.contract == "pipe@1.0.0")
    val failed = VerificationPipeline.evaluateWrite(contract, checked(output = Cols().add("id", LongType, nullable = false)), VerificationOptions(), None)
    assert(!failed.passed)
    assert(failed.violations.map(_.violationType) == List(ViolationType.MissingOutputField))
    // the same verdict verifyWrite reaches and publishes
    val sink = new TestNotificationSink
    intercept[ContractViolationException](
      VerificationPipeline.verifyWrite(contract, checked(output = Cols().add("id", LongType, nullable = false)), VerificationOptions(), Some(sink))
    )
    assert(validationEvents(sink).head.violations == failed.violations)
  }

  test("evaluateWrite: with runtimeDataQuality on, each data check with a failing row is a violation at the write's location") {
    val check = DataCheck("total", com.invaract.contract.InterpretedFieldConstraint.Range(Some(BigDecimal(0)), None, None, None))
    val found = List(DataCheckResult(check, 2, List("-1", "-5")), DataCheckResult(check.copy(field = "id"), 0))
    val on = VerificationOptions(runtimeDataQuality = true)
    val result = VerificationPipeline.evaluateWrite(contract, checked().copy(dataChecks = found), on, None)
    assert(!result.passed)
    assert(result.violations.map(v => (v.violationType, v.column, v.location)) == List((ViolationType.RuntimeDataQualityViolation, Some("total"), Some("out/report"))))
    // off, what the adapter found is not judged; on with nothing failing, the write passes
    assert(VerificationPipeline.evaluateWrite(contract, checked().copy(dataChecks = found), VerificationOptions(), None).passed)
    assert(VerificationPipeline.evaluateWrite(contract, checked().copy(dataChecks = found.drop(1)), on, None).passed)
  }

  test("evaluateWrite: a capability the adapter declares unsupported is part of the verdict") {
    val noSchemas = CapabilityFixtures.parsed(Map("check.schema" -> (("unsupported", Some("no schemas")))))
    val result = VerificationPipeline.evaluateWrite(contract, checked(), VerificationOptions(), Some(noSchemas))
    assert(result.violations.map(_.violationType) == List(ViolationType.UnsupportedContractFeature))
  }

  test("reject: publishes the result as one FAILED validation for the run and job, then throws it, explained") {
    val sink = new TestNotificationSink
    val result = VerificationResult.of("pipe@1.0.0", List(Violations.undeclaredInput("in/secrets")))
    val ex = intercept[ContractViolationException](
      VerificationPipeline.reject(contract, result, Read(DatasetRef("in/secrets")), Some(sink), Some("run-3"), Some(JobInfo(engine = Some("toy"))))
    )
    assert(ex.result == result)
    assert(ex.getMessage.contains("1. [UNDECLARED_INPUT]") && ex.getMessage.contains("Read(in/secrets)"))
    val events = validationEvents(sink)
    assert(events.map(e => (e.status, e.runId, e.job.flatMap(_.engine))) == List(("FAILED", Some("run-3"), Some("toy"))))
    // with no sink it still throws
    intercept[ContractViolationException](VerificationPipeline.reject(contract, result, Read(DatasetRef("in/secrets")), None, None, None))
  }

  test("verifyWrite with a write key: every event of the check carries it, PASSED or FAILED; without one there is none") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(sink), Some("app-1"), None, None, Some("out/report#1"))
    intercept[ContractViolationException](
      VerificationPipeline.verifyWrite(
        contract, checked(output = Cols().add("id", LongType, nullable = false)), VerificationOptions(), Some(sink), None, None, None, Some("out/report#2")
      )
    )
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(sink))
    assert(validationEvents(sink).map(e => e.status -> e.writeKey) == List("PASSED" -> Some("out/report#1"), "FAILED" -> Some("out/report#2"), "PASSED" -> None))
    assert(validationEvents(sink).head.runId.contains("app-1"))
  }

  test("verifyWrite: a violation throws ContractViolationException, publishes FAILED first, and explains itself") {
    val sink = new TestNotificationSink
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols().add("id", LongType, nullable = false)), VerificationOptions(), Some(sink))
    }
    assert(ex.result.violations.map(_.violationType) == List(ViolationType.MissingOutputField))
    assert(validationEvents(sink).map(_.status) == List("FAILED"))
    // The four things a developer reading only this text needs.
    val text = ex.getMessage
    assert(text.contains("Contract violation: 'pipe@1.0.0' rejected this transformation. Write aborted."))
    assert(text.contains("What the contract expects:"))
    assert(text.contains("input  'src' at in/orders: id: long, amount: integer (optional)"))
    assert(text.contains("output 'out' at out/report (derived from src): id: long, total: integer"))
    assert(text.contains("What the plan contains:") && text.contains("Write("))
    assert(text.contains("Why it violates the contract (1 violation):"))
    assert(text.contains("1. [MISSING_OUTPUT_FIELD]"))
    assert(text.contains("How to correct it:"))
    assert(!text.contains("Fingerprints"))
  }

  test("verifyWrite: more than one violation is reported as 'violations', numbered in order") {
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols()), VerificationOptions())
    }
    assert(ex.result.violations.size == 2)
    assert(ex.getMessage.contains("Why it violates the contract (2 violations):"))
    assert(ex.getMessage.contains("2. [MISSING_OUTPUT_FIELD]"))
  }

  private val twoOutputs = ContractParser.parse(
    """id: pipe2
      |version: "1.0.0"
      |outputs:
      |  - { name: report, location: out/report }
      |  - { name: audit, location: out/audit }
      |""".stripMargin
  )

  test("requireOutputsWritten: a job that writes every declared output goes on, publishing nothing") {
    val sink = new TestNotificationSink
    VerificationPipeline.requireOutputsWritten(twoOutputs, List("file:/w/out/report", "out/audit"), UnknownPlan("job"), Some(sink))
    assert(sink.events.isEmpty)
  }

  test("requireOutputsWritten: a declared output the job never writes refuses the job, publishing one FAILED event first") {
    val sink = new TestNotificationSink
    val job = JobInfo(engine = Some("test"))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.requireOutputsWritten(twoOutputs, List("out/report"), UnknownPlan("the job's writes"), Some(sink), None, Some(job))
    }
    assert(ex.result.violations.map(v => (v.violationType, v.location)) == List((ViolationType.MissingOutput, Some("out/audit"))))
    assert(ex.getMessage.contains("the job never writes declared output 'audit' (out/audit)") && ex.getMessage.contains("the job's writes"))
    assert(validationEvents(sink).map(e => (e.status, e.job.flatMap(_.engine))) == List(("FAILED", Some("test"))))
  }

  test("requireOutputsWritten: an invalid contract is rejected as one, before outputs are looked at") {
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.requireOutputsWritten(ContractParser.parse("id: bad\nversion: \"1.0.0\"\n"), Nil, UnknownPlan("job"))
    }
    assert(ex.result.violations.forall(_.violationType == ViolationType.InvalidContract))
  }

  test("requireSupported: a contract that relies only on what the adapter supports goes on, publishing nothing") {
    val sink = new TestNotificationSink
    VerificationPipeline.requireSupported(contract, VerificationOptions(), CapabilityFixtures.parsed(Map.empty), UnknownPlan("job"), Some(sink))
    assert(sink.events.isEmpty)
  }

  test("requireSupported: one the adapter cannot check is refused before any write, with every unsupported requirement, one FAILED event first") {
    val caps = CapabilityFixtures.parsed(Map(
      "check.location" -> (("unsupported", Some("no locations here"))),
      "check.inputExistence" -> (("unsupported", Some("no reads here")))
    ))
    val sink = new TestNotificationSink
    val job = JobInfo(engine = Some("test"))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.requireSupported(contract, VerificationOptions(), caps, UnknownPlan("the job"), Some(sink), None, Some(job))
    }
    assert(ex.result.violations.map(_.violationType).distinct == List(ViolationType.UnsupportedContractFeature))
    assert(ex.result.violations.size == CapabilityCheck.violations(contract, VerificationOptions(), caps).size && ex.result.violations.size >= 2)
    assert(ex.getMessage.contains("the job"))
    assert(validationEvents(sink).map(e => (e.status, e.job.flatMap(_.engine))) == List(("FAILED", Some("test"))))
  }

  test("requireSupported: an option the adapter declares unsupported is refused too") {
    val caps = CapabilityFixtures.parsed(Map("analysis.staticDataQuality" -> (("unsupported", Some("no proofs here")))))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.requireSupported(contract, VerificationOptions(staticDataQuality = true), caps, UnknownPlan("job"))
    }
    assert(ex.result.violations.map(_.violationType) == List(ViolationType.UnsupportedContractFeature))
    VerificationPipeline.requireSupported(contract, VerificationOptions(), caps, UnknownPlan("job"))
  }

  test("requireSupported: an invalid contract is rejected as one") {
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.requireSupported(ContractParser.parse("id: bad\nversion: \"1.0.0\"\n"), VerificationOptions(), CapabilityFixtures.parsed(Map.empty), UnknownPlan("job"))
    }
    assert(ex.result.violations.forall(_.violationType == ViolationType.InvalidContract))
  }

  test("verifyWrite: an invalid contract is rejected BEFORE the adapter is asked to build the write") {
    val invalid = ContractParser.parse("id: bad\nversion: \"1.0.0\"\n") // no outputs
    var built = false
    val sink = new TestNotificationSink
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(invalid, { built = true; checked() }, VerificationOptions(), Some(sink))
    }
    assert(!built, "the write must not be built (translated, schemas gathered) for a contract that is already invalid")
    assert(ex.result.violations.forall(_.violationType == ViolationType.InvalidContract))
    assert(ex.getMessage.contains("no transformation plan exists yet - contract validation failed before any plan was checked"))
    assert(validationEvents(sink).map(_.status) == List("FAILED"))
  }

  test("verifyWrite: a capability the contract relies on and the adapter declares unsupported rejects an otherwise conforming write, first in the list") {
    val caps = CapabilityFixtures.parsed(Map("check.location" -> (("unsupported", Some("no locations here")))))
    val sink = new TestNotificationSink
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(sink), None, Some(caps))
    }
    assert(ex.result.violations.map(_.violationType) == List(ViolationType.UnsupportedContractFeature))
    assert(ex.result.violations.head.expected.contains("check.location"))
    assert(ex.result.violations.head.message.contains("no locations here"))
    assert(validationEvents(sink).map(_.status) == List("FAILED"))
  }

  test("verifyWrite: an unsupported-capability violation precedes the structural ones") {
    val caps = CapabilityFixtures.parsed(Map("check.location" -> (("unsupported", Some("none")))))
    val wrongOutput = Cols().add("id", LongType, nullable = false)
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = wrongOutput.toLogical), VerificationOptions(), None, None, Some(caps))
    }
    assert(ex.result.violations.map(_.violationType).head == ViolationType.UnsupportedContractFeature)
    assert(ex.result.violations.map(_.violationType).contains(ViolationType.MissingOutputField))
  }

  test("verifyWrite: a partial capability does not block, and no declaration means no capability check") {
    val partial = CapabilityFixtures.parsed(Map("check.location" -> (("partial", Some("some shapes")))))
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), None, None, Some(partial))
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), None, None, None)
  }

  test("verifyWrite: a valid contract's write is built exactly once") {
    var built = 0
    VerificationPipeline.verifyWrite(contract, { built += 1; checked() }, VerificationOptions())
    assert(built == 1)
  }

  test("verifyWrite: a customRuleTypes entry naming a class that does not resolve is an INVALID_CONTRACT rejection") {
    val withBadRule = ContractParser.parse(
      """id: pipe
        |version: "1.0.0"
        |outputs:
        |  - name: out
        |    location: out/report
        |    schema:
        |      fields:
        |        - name: id
        |          type: long
        |rules:
        |  - type: my_rule
        |customRuleTypes:
        |  my_rule: com.example.DoesNotExist
        |""".stripMargin
    )
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(withBadRule, checked(), VerificationOptions())
    }
    assert(ex.result.violations.exists(v => v.violationType == ViolationType.InvalidContract && v.message.contains("com.example.DoesNotExist")))
  }

  // --- DML classification ----------------------------------------------------------------------

  private val forbidDelete = contract.copy(rules = List(com.invaract.contract.ContractRule("forbid_unconditional_delete", Map.empty)))

  test("DML: an Extracted unconditional DELETE under forbid_unconditional_delete is a violation about this write's location") {
    val unconditional = Some(MutationClassification.Extracted(MutationKind.Delete, RowMutation(delete = DeleteScope.Unconditional)))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(forbidDelete, checked(rowMutation = unconditional), VerificationOptions())
    }
    val v = ex.result.violations.find(_.violationType == ViolationType.RuleUnconditionalDelete).get
    assert(v.location.contains("out/report"))
  }

  // An in-place change reads the table it changes. That read is the change itself, not an input the job
  // draws on, so `rejectUndeclaredInputs` must not report it - but a read-modify-write that is NOT a row
  // mutation, and any other dataset read alongside the target, are still real undeclared inputs.
  private val noInputs = contract.copy(inputs = Nil, outputs = contract.outputs.map(_.copy(derivedFrom = None)))
  private val strictInputs = VerificationOptions(rejectUndeclaredInputs = true)
  private val filteredDelete = Some(MutationClassification.Extracted(MutationKind.Delete, RowMutation(delete = DeleteScope.Conditional(Literal(true, "boolean")))))
  private val selfRead: Plan = Write(DatasetRef("out/report"), Read(DatasetRef("out/report")))

  private def undeclaredInputs(result: => Unit): List[String] =
    try { result; Nil }
    catch { case e: ContractViolationException => e.result.violations.filter(_.violationType == ViolationType.UndeclaredInput).map(_.location.getOrElse("")) }

  test("DML: the table an in-place change reads is not an undeclared input") {
    val found = undeclaredInputs(
      VerificationPipeline.verifyWrite(noInputs, checked(plan = selfRead, rowMutation = filteredDelete), strictInputs)
    )
    assert(found == Nil)
  }

  test("DML: the same read-modify-write that is not a row mutation is still an undeclared input") {
    val found = undeclaredInputs(VerificationPipeline.verifyWrite(noInputs, checked(plan = selfRead), strictInputs))
    assert(found == List("out/report"))
  }

  test("DML: an in-place Unverifiable change is in place too, so its own read is not undeclared either") {
    val unverifiable = Some(MutationClassification.Unverifiable(MutationKind.Merge))
    assert(undeclaredInputs(VerificationPipeline.verifyWrite(noInputs, checked(plan = selfRead, rowMutation = unverifiable), strictInputs)) == Nil)
  }

  test("DML: another dataset read alongside the target (a MERGE source) is still an undeclared input") {
    val merge: Plan = Write(DatasetRef("out/report"), Join(Read(DatasetRef("out/report")), Read(DatasetRef("in/other")), JoinType.Inner, None))
    val found = undeclaredInputs(VerificationPipeline.verifyWrite(noInputs, checked(plan = merge, rowMutation = filteredDelete), strictInputs))
    assert(found == List("in/other"))
  }

  test("DML: the target is matched the way every location is, so a file: prefix and separators do not hide it") {
    val prefixed: Plan = Write(DatasetRef("out/report"), Read(DatasetRef("file:out\\report")))
    assert(undeclaredInputs(VerificationPipeline.verifyWrite(noInputs, checked(plan = prefixed, rowMutation = filteredDelete), strictInputs)) == Nil)
  }

  test("DML: a declared input that is the target is still matched, so excluding the self-read cannot make it 'missing'") {
    val targetAsInput = noInputs.copy(inputs = List(com.invaract.contract.Dataset(
      "tbl", "out/report", None, com.invaract.contract.Schema(List(com.invaract.contract.Field("id", "long")))
    )))
    val result = undeclaredInputs(VerificationPipeline.verifyWrite(targetAsInput, checked(plan = selfRead, rowMutation = filteredDelete), strictInputs))
    assert(result == Nil)
  }

  test("DML: an Unverifiable DELETE fails closed only when a declared rule is about DELETE") {
    val unverifiable = Some(MutationClassification.Unverifiable(MutationKind.Delete))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(forbidDelete, checked(rowMutation = unverifiable), VerificationOptions())
    }
    assert(ex.result.violations.map(_.violationType).contains(ViolationType.RuleUnverifiableDml))
    assert(ex.result.violations.find(_.violationType == ViolationType.RuleUnverifiableDml).get.message.contains("DELETE"))
    // The same classification under a contract with no rule about DELETE is nothing to fail closed over.
    VerificationPipeline.verifyWrite(contract, checked(rowMutation = unverifiable), VerificationOptions())
    // And a rule about another kind does not make an Unverifiable DELETE a problem.
    val mergeOnly = contract.copy(rules = List(com.invaract.contract.ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id")))))
    VerificationPipeline.verifyWrite(mergeOnly, checked(rowMutation = unverifiable), VerificationOptions())
  }

  test("DML: names each unverifiable kind (MERGE, UPDATE) in the violation") {
    val rules = List(
      MutationKind.Merge -> com.invaract.contract.ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))),
      MutationKind.Update -> com.invaract.contract.ContractRule("allowed_update_columns", Map("columns" -> java.util.Arrays.asList("total")))
    )
    rules.foreach { case (kind, rule) =>
      val ex = intercept[ContractViolationException] {
        VerificationPipeline.verifyWrite(contract.copy(rules = List(rule)), checked(rowMutation = Some(MutationClassification.Unverifiable(kind))), VerificationOptions())
      }
      assert(ex.result.violations.exists(v => v.violationType == ViolationType.RuleUnverifiableDml && v.message.contains(kind.toString.toUpperCase)), kind)
    }
  }

  // --- lineage boundaries ----------------------------------------------------------------------

  private val behindBoundary: Plan =
    Write(
      DatasetRef("out/report"),
      Project(UnknownPlan("a checkpoint", "SomeBoundary"), List(NamedExpr("id", col("id")), NamedExpr("total", col("amount"))))
    )

  test("lineage boundary: an unread declared input is only 'unverifiable' when the engine declares that node type a boundary") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(plan = behindBoundary, boundaries = Set("SomeBoundary")), VerificationOptions(), Some(sink))
    val event = validationEvents(sink).head
    assert(event.status == "PASSED")
    assert(event.unverifiableInputs.map(_.inputName) == List("src"))
    assert(event.unverifiableInputs.head.unknownNodeTypes == List("SomeBoundary"))

    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(plan = behindBoundary), VerificationOptions())
    }
    assert(ex.result.violations.map(_.violationType).contains(ViolationType.MissingInput))
  }

  // --- fingerprint, data quality, role consistency ---------------------------------------------

  test("computeFingerprint: the published event and the explanation carry the fingerprint; off by default") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(computeFingerprint = true), Some(sink))
    assert(validationEvents(sink).head.fingerprints.isDefined)

    val off = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(off))
    assert(validationEvents(off).head.fingerprints.isEmpty)

    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols()), VerificationOptions(computeFingerprint = true))
    }
    assert(ex.result.fingerprints.isDefined)
    assert(ex.getMessage.contains("Fingerprints (v"))
    val fp = ex.result.fingerprints.get
    assert(ex.getMessage.contains(s"  logic: ${fp.logic.get.value}\n"), "the code's fingerprint, whatever datasets it is run against")
    assert(ex.getMessage.contains(s"  equivalent: ${fp.equivalent.get.value}\n"))
    assert(ex.getMessage.contains(s"  overall: ${fp.overall.value}\n"))
    assert(fp.outputs.nonEmpty)
    assert(ex.getMessage.contains("  outputs:\n"))
    fp.outputs.foreach { case (name, output) => assert(ex.getMessage.contains(s"    $name: ${output.combined.value}\n"), name) }
  }

  test("fingerprintManifest: the manifest is published with the fingerprint, and the explanation says how to use it") {
    val sink = new TestNotificationSink
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols()),
        VerificationOptions(computeFingerprint = true, fingerprintManifest = Some(com.invaract.fingerprint.LiteralPolicy.All)), Some(sink))
    }
    val manifest = ex.result.fingerprints.get.manifest.get
    assert(manifest.literals == com.invaract.fingerprint.LiteralPolicy.All)
    assert(ex.getMessage.contains(s"  manifest: published with the validation event (${manifest.nodes.size} nodes, literals shown: all); " +
      "compare two runs with dev/fingerprint-diff\n"))
    assert(validationEvents(sink).head.fingerprints.flatMap(_.manifest).contains(manifest))
    val without = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols()), VerificationOptions(computeFingerprint = true))
    }
    assert(without.result.fingerprints.get.manifest.isEmpty && !without.getMessage.contains("manifest:"))
  }

  test("fingerprintKey: every hash of the fingerprint is keyed, and the algorithm names the key") {
    val key = com.invaract.fingerprint.FingerprintKey("k" * 32).toOption.get
    def fingerprint(k: Option[com.invaract.fingerprint.FingerprintKey]) = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols()), VerificationOptions(computeFingerprint = true, fingerprintKey = k))
    }.result.fingerprints.get
    assert(fingerprint(Some(key)).overall.algorithm == key.algorithm)
    assert(fingerprint(Some(key)).logic.get.algorithm == key.algorithm)
    assert(fingerprint(None).overall.algorithm == "SHA-256")
    assert(fingerprint(Some(key)).overall.value != fingerprint(None).overall.value)
  }

  test("fingerprintManifest: a literal next to a column the contract classifies is hidden, whatever the literal policy") {
    val tagged = contract.copy(inputs = contract.inputs.map(d => d.copy(schema = d.schema.copy(fields =
      d.schema.fields.map(f => if (f.name == "amount") f.copy(sensitivityTags = Set("financial")) else f)))))
    assert(tagged.inputs.head.schema.fields.exists(_.sensitivityTags == Set("financial")))
    val plan = Write(DatasetRef("out/report"), Project(
      com.invaract.ir.Filter(com.invaract.ir.Filter(Read(DatasetRef(orders)), com.invaract.ir.Comparison(">", col("amount"), Literal(1000, "int"))),
        com.invaract.ir.Comparison(">", col("id"), Literal(5, "int"))),
      List(NamedExpr("id", col("id")), NamedExpr("total", col("amount")))))
    def shown(c: Contract) = {
      val ex = intercept[ContractViolationException] {
        VerificationPipeline.verifyWrite(c, checked(plan = plan, output = Cols()),
          VerificationOptions(computeFingerprint = true, fingerprintManifest = Some(com.invaract.fingerprint.LiteralPolicy.All)))
      }
      val m = ex.result.fingerprints.get.manifest.get
      m.nodes.values.collect { case n if n.tag.contains("Literal") => m.nodes(n.children.head) }.flatMap(_.children.map(m.nodes)).flatMap(_.display).toSet
    }
    assert(shown(tagged) == Set("5"))
    assert(shown(contract) == Set("5", "1000"))
  }

  test("computeFingerprint: the code level is in the explanation, with the functions whose code is not identified") {
    def message(total: com.invaract.ir.Expr) = {
      val plan = Write(DatasetRef("out/report"), Project(Read(DatasetRef(orders)), List(NamedExpr("id", col("id")), NamedExpr("total", total))))
      intercept[ContractViolationException] {
        VerificationPipeline.verifyWrite(contract, checked(plan = plan, output = Cols()), VerificationOptions(computeFingerprint = true))
      }
    }
    val identified = message(com.invaract.ir.UDF(Some("clean"), List(col("amount")), Some("ScalaUDF"), Some("jvm:abc")))
    val code = identified.result.fingerprints.get.code.get
    assert(identified.getMessage.contains(s"  code: ${code.fingerprint.value}\n"))
    assert(!identified.getMessage.contains("code not identified"), "every function identified")
    val unidentified = message(com.invaract.ir.UDF(Some("score"), List(col("amount")), Some("PythonUDF")))
    assert(unidentified.getMessage.contains(
      "    code not identified (a change inside moves no fingerprint): score (PythonUDF)\n"), unidentified.getMessage)
  }

  test("computeFingerprint: the configuration the adapter reports is fingerprinted, and named in the explanation") {
    def message(configuration: Option[Set[String]]) = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols(), configuration = configuration), VerificationOptions(computeFingerprint = true))
    }
    val ex = message(Some(Set("timeZoneId=UTC", "evalMode=ANSI")))
    val c = ex.result.fingerprints.get.configuration.get
    assert(c.settings == List("evalMode=ANSI", "timeZoneId=UTC"))
    assert(ex.getMessage.contains(s"  configuration: ${c.fingerprint.value} (evalMode=ANSI, timeZoneId=UTC)\n"))
    val none = message(Some(Set.empty))
    assert(none.getMessage.contains(s"  configuration: ${none.result.fingerprints.get.configuration.get.fingerprint.value} (no setting)\n"))
    val unreported = message(None)
    assert(unreported.result.fingerprints.get.configuration.isEmpty && !unreported.getMessage.contains("configuration:"))
    val sink = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(configuration = Some(Set("evalMode=LEGACY"))), VerificationOptions(computeFingerprint = true), Some(sink))
    assert(validationEvents(sink).head.fingerprints.get.configuration.get.settings == List("evalMode=LEGACY"), "published as computed")
  }

  test("computeFingerprint: an adapter that declares fingerprints unsupported publishes none, and the write still goes on") {
    def fingerprinted(caps: Option[AdapterCapabilities]): Boolean = {
      val sink = new TestNotificationSink
      VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(computeFingerprint = true), Some(sink), None, caps)
      val Seq(event) = validationEvents(sink)
      assert(event.status == "PASSED", "a fingerprint is not a contract requirement, so its absence never refuses the write")
      event.fingerprints.isDefined
    }
    assert(!fingerprinted(Some(CapabilityFixtures.parsed(Map("analysis.fingerprint" -> (("unsupported", Some("would mislead"))))))))
    assert(fingerprinted(Some(CapabilityFixtures.parsed(Map("analysis.fingerprint" -> (("partial", Some("some shapes"))))))))
    assert(fingerprinted(Some(CapabilityFixtures.parsed(Map.empty))), "a supported declaration computes one")
    assert(fingerprinted(None), "no declaration, no capability check")
  }

  test("computeFingerprint: the warning says which adapter and why, only when a fingerprint was asked for and is not computed") {
    val unsupported = Some(CapabilityFixtures.parsed(Map("analysis.fingerprint" -> (("unsupported", Some("would mislead"))))))
    val on = VerificationOptions(computeFingerprint = true)
    assert(VerificationPipeline.fingerprintSkipped(on, unsupported).contains(
      "computeFingerprint is on, but the toy adapter does not compute fingerprints (would mislead), so this check publishes none"
    ))
    assert(VerificationPipeline.fingerprintSkipped(VerificationOptions(), unsupported).isEmpty, "none asked for, nothing to say")
    assert(VerificationPipeline.fingerprintSkipped(on, Some(CapabilityFixtures.parsed())).isEmpty, "supported: one is computed")
    assert(VerificationPipeline.fingerprintSkipped(on, None).isEmpty)
  }

  test("shownLiteral: NULL, a number or true/false as written; any other value hidden; every value hidden next to a classified column") {
    val sensitive = new com.invaract.fingerprint.SensitiveColumns(_.name == "ssn", Set("Secret"))
    val plain = col("id")
    def shown(l: Literal, whole: com.invaract.ir.Expr = plain) = VerificationPipeline.shownLiteral(sensitive)(l, whole)
    List("integer", "long", "short", "byte", "double", "float", "decimal", "boolean", "LONG").foreach(t => assert(shown(Literal(7, t)) == "7", t))
    assert(shown(Literal(true, "boolean")) == "true")
    List("string" -> "SSN-123", "date" -> 19000, "timestamp" -> 1700000000000L, "binary" -> "x", "int" -> 5).foreach { case (t, v) =>
      assert(shown(Literal(v, t)) == s"<hidden $t>", t)
    }
    assert(shown(Literal(null, "string")) == "NULL", "a null is no value to hide")
    val nextToSsn = com.invaract.ir.Comparison(">", ColumnReference(ColumnRef("ssn")), Literal(100, "integer"))
    assert(shown(Literal(100, "integer"), nextToSsn) == "<hidden integer>")
    assert(shown(Literal(null, "integer"), nextToSsn) == "NULL")
    assert(shown(Literal(5, "integer"), com.invaract.ir.Alias("SECRET", Literal(5, "integer"))) == "<hidden integer>", "written as a classified output, any case")
    assert(shown(Literal(5, "integer"), com.invaract.ir.Alias("other", nextToSsn)) == "<hidden integer>", "an output computed from a classified column")
    assert(shown(Literal(5, "integer"), com.invaract.ir.Alias("other", Literal(5, "integer"))) == "5")
    assert(shown(Literal(5, "integer"), com.invaract.ir.Comparison("<", ColumnReference(ColumnRef("secret")), Literal(5, "integer"))) == "<hidden integer>",
      "compared with a column named as a classified output")
    assert(VerificationPipeline.shownLiteral(com.invaract.fingerprint.SensitiveColumns.None)(Literal(5, "integer"), nextToSsn) == "5", "nothing classified")
  }

  test("explain: the plan in a refusal hides text and dates, and every value next to a column the contract classifies") {
    val tagged = contract.copy(inputs = contract.inputs.map(d => d.copy(schema = d.schema.copy(fields =
      d.schema.fields.map(f => if (f.name == "amount") f.copy(sensitivityTags = Set("financial")) else f)))))
    val plan = Write(DatasetRef("out/report"), Project(
      com.invaract.ir.Filter(
        com.invaract.ir.Filter(Read(DatasetRef(orders)), com.invaract.ir.Comparison(">", col("amount"), Literal(250000, "integer"))),
        com.invaract.ir.BooleanExpr("AND", List(
          com.invaract.ir.Comparison(">", col("id"), Literal(5, "long")),
          com.invaract.ir.Comparison("<>", col("id"), Literal("SSN-123-45-6789", "string"))))),
      List(NamedExpr("id", col("id")), NamedExpr("total", col("amount")))))
    val result = VerificationResult.of("pipe@1.0.0", List(Violations.missingInput(contract.inputs.head, nudgeTowardDerivedFrom = false)))
    val text = VerificationPipeline.explain(tagged, plan, result)
    assert(!text.contains("SSN-123-45-6789") && !text.contains("250000"), text)
    assert(text.contains(s"Filter(in/orders.amount > <hidden integer>)"), text)
    assert(text.contains(s"Filter(in/orders.id > 5 AND in/orders.id <> <hidden string>)"), text)
    assert(VerificationPipeline.explain(contract, plan, result).contains("Filter(in/orders.amount > 250000)"), "nothing classified, a number is shown")
  }

  test("explain: a value next to a column computed from a classified one is hidden too, through any number of steps, and one next to any other column is not") {
    val tagged = contract.copy(inputs = contract.inputs.map(d => d.copy(schema = d.schema.copy(fields =
      d.schema.fields.map(f => if (f.name == "amount") f.copy(sensitivityTags = Set("financial")) else f)))))
    def ref(name: String) = ColumnReference(ColumnRef(name))
    def above(name: String, value: Int) = com.invaract.ir.Comparison(">", ref(name), Literal(value, "integer"))
    val doubled = Project(Read(DatasetRef(orders)), List(
      NamedExpr("id", col("id")), NamedExpr("Doubled", com.invaract.ir.Arithmetic("*", List(col("amount"), Literal(2, "integer")))),
      NamedExpr("next", com.invaract.ir.Arithmetic("+", List(col("id"), Literal(1, "integer"))))))
    val band = Project(com.invaract.ir.Filter(doubled, above("doubled", 250000)), List(
      NamedExpr("id", ref("id")), NamedExpr("next", ref("next")), NamedExpr("band", com.invaract.ir.Arithmetic("/", List(ref("DOUBLED"), Literal(1000, "integer"))))))
    val plan = Write(DatasetRef("out/report"), com.invaract.ir.Filter(com.invaract.ir.Filter(band, above("band", 77)), above("next", 42)))
    val result = VerificationResult.of("pipe@1.0.0", List(Violations.missingInput(contract.inputs.head, nudgeTowardDerivedFrom = false)))
    val text = VerificationPipeline.explain(tagged, plan, result)
    assert(text.contains("Filter(doubled > <hidden integer>)"), text)
    assert(text.contains("Filter(band > <hidden integer>)"), text)
    assert(text.contains("band = (DOUBLED / <hidden integer>)"), text)
    assert(text.contains("Filter(next > 42)") && text.contains(s"next = (in/orders.id + 1)"), "computed from a column no one classified: " + text)
    assert(VerificationPipeline.explain(contract, plan, result).contains("Filter(band > 77)"), "nothing classified, a number is shown")
  }

  test("explain: a fingerprint with no per-output entries prints only the overall hash") {
    val noOutputs = com.invaract.fingerprint.TransformationFingerprinter.fingerprint(Write(DatasetRef("out/report"), Read(DatasetRef(orders))), None)
    val result = VerificationResult.of("pipe@1.0.0", List(Violations.missingInput(contract.inputs.head, nudgeTowardDerivedFrom = false)), fingerprints = Some(noOutputs))
    val text = VerificationPipeline.explain(contract, goodPlan, result)
    assert(text.contains(s"  overall: ${noOutputs.overall.value}\n"))
    if (noOutputs.outputs.isEmpty) assert(!text.contains("  outputs:")) else assert(text.contains("  outputs:\n"))
  }

  test("computeFingerprint: a boundary or a resolution note is disclosed (logged) but never changes the verdict") {
    VerificationPipeline.verifyWrite(contract, checked(plan = behindBoundary, boundaries = Set("SomeBoundary")), VerificationOptions(computeFingerprint = true))
    VerificationPipeline.verifyWrite(contract, checked(notes = List("picked the most recent plan")), VerificationOptions(computeFingerprint = true))
  }

  test("staticDataQuality and roleConsistency each run only when their own option is on, and attach their own results") {
    def run(options: VerificationOptions): ContractValidationEvent = {
      val sink = new TestNotificationSink
      VerificationPipeline.verifyWrite(contract, checked(), options, Some(sink))
      validationEvents(sink).head
    }
    val neither = run(VerificationOptions())
    assert(neither.dataQuality.isEmpty && neither.roleConformance.isEmpty)

    val dqOnly = run(VerificationOptions(staticDataQuality = true))
    assert(dqOnly.dataQuality.nonEmpty && dqOnly.roleConformance.isEmpty)

    val roleOnly = run(VerificationOptions(roleConsistency = true))
    assert(roleOnly.roleConformance.nonEmpty && roleOnly.dataQuality.isEmpty)

    val both = run(VerificationOptions(staticDataQuality = true, roleConsistency = true))
    assert(both.dataQuality.nonEmpty && both.roleConformance.nonEmpty)
    assert(both.status == "PASSED")
  }

  test("unresolvedBoundaryTypes: only declared boundary node types, each once, in first-seen order") {
    val plans = List(UnknownPlan("a", "B2"), UnknownPlan("b", "Other"), UnknownPlan("c", "B1"), UnknownPlan("d", "B2"))
    assert(VerificationPipeline.unresolvedBoundaryTypes(plans, Set("B1", "B2")) == List("B2", "B1"))
    assert(VerificationPipeline.unresolvedBoundaryTypes(plans, Set.empty).isEmpty)
    assert(VerificationPipeline.unresolvedBoundaryTypes(Nil, Set("B1")).isEmpty)
  }

  test("fingerprintCaveat: nothing to disclose is None; each reason, alone and together, is named in the text") {
    val lead = "computeFingerprint: this transformation's fingerprint is stable and deterministic for this exact plan " +
      "but may not reflect everything upstream of a lineage boundary (checkpoint/cache)"
    assert(VerificationPipeline.fingerprintCaveat(Nil, Nil).isEmpty)
    assert(VerificationPipeline.fingerprintCaveat(List("A", "B"), Nil).contains(lead + "; unresolved boundary: A, B"))
    assert(VerificationPipeline.fingerprintCaveat(Nil, List("n1", "n2", "n1")).contains(lead + "; n1 / n2"))
    assert(VerificationPipeline.fingerprintCaveat(List("A"), List("n1")).contains(lead + "; unresolved boundary: A; n1"))
  }

  // --- requireEventDelivery --------------------------------------------------------------------

  /** Keeps what reached `publish` and what reached `deliver` apart; `failure` is what `deliver` throws. */
  private class DeliveryProbe(failure: Option[Exception] = None) extends NotificationSink {
    var published: List[ContractValidationEvent] = Nil
    var delivered: List[ContractValidationEvent] = Nil
    override def publish(event: NotificationEvent): Unit = published :+= event.asInstanceOf[ContractValidationEvent]
    override def deliver(event: NotificationEvent): Unit = {
      failure.foreach(e => throw e)
      delivered :+= event.asInstanceOf[ContractValidationEvent]
    }
  }

  private val requireDelivery = VerificationOptions(requireEventDelivery = true)

  test("requireEventDelivery: a passing write's event is delivered, not just published, and the write goes on; off, it is published") {
    val probe = new DeliveryProbe
    VerificationPipeline.verifyWrite(contract, checked(), requireDelivery, Some(probe), Some("app-1"))
    assert(probe.delivered.map(e => (e.status, e.contract, e.runId)) == List(("PASSED", "pipe@1.0.0", Some("app-1"))))
    assert(probe.published.isEmpty)

    val off = new DeliveryProbe(failure = Some(new IllegalStateException("never asked")))
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(off))
    assert(off.published.map(_.status) == List("PASSED") && off.delivered.isEmpty)
  }

  test("requireEventDelivery: a passing write whose event cannot be delivered is refused, EVENT_NOT_DELIVERED with the sink's reason, published as FAILED") {
    val probe = new DeliveryProbe(failure = Some(new IllegalStateException("endpoint answered 503")))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(), requireDelivery, Some(probe), Some("app-1"), None, None, Some("w1"))
    }
    assert(ex.result.violations.map(v => (v.violationType, v.actual)) == List((ViolationType.EventNotDelivered, Some("endpoint answered 503"))))
    assert(!ex.result.passed && ex.result.contract == "pipe@1.0.0")
    assert(ex.getMessage.contains("1. [EVENT_NOT_DELIVERED]") && ex.getMessage.contains("Write("))
    assert(probe.published.map(e => (e.status, e.writeKey, e.violations.map(_.violationType))) ==
      List(("FAILED", Some("w1"), List(ViolationType.EventNotDelivered))))
  }

  test("requireEventDelivery: a failure with no message is named by its class; with no sink at all, the write is refused too") {
    val nameless = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(), requireDelivery, Some(new DeliveryProbe(failure = Some(new java.io.IOException()))))
    }
    assert(nameless.result.violations.flatMap(_.actual) == List("java.io.IOException"))
    val none = intercept[ContractViolationException](VerificationPipeline.verifyWrite(contract, checked(), requireDelivery, None))
    assert(none.result.violations.flatMap(_.actual) == List("no notification sink is configured"))
  }

  test("requireEventDelivery: a refused write is published as usual and refused for its own violations, not for delivery") {
    val probe = new DeliveryProbe(failure = Some(new IllegalStateException("never asked")))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols().add("id", LongType, nullable = false)), requireDelivery, Some(probe))
    }
    assert(ex.result.violations.map(_.violationType) == List(ViolationType.MissingOutputField))
    assert(probe.published.map(_.status) == List("FAILED") && probe.delivered.isEmpty)
  }

  test("requireEventDelivery: a state change the check allows is refused when its event cannot be delivered, naming the operation") {
    val delivered = new DeliveryProbe
    VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "out/report", goodOutput, caseSensitive = false, requireDelivery, Some(delivered))
    assert(delivered.delivered.map(_.status) == List("PASSED"))

    val probe = new DeliveryProbe(failure = Some(new IllegalStateException("down")))
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "out/report", goodOutput, caseSensitive = false, requireDelivery, Some(probe))
    }
    assert(ex.result.violations.map(_.violationType) == List(ViolationType.EventNotDelivered))
    assert(ex.getMessage.contains("UnknownPlan(CALL x(...))"))
    assert(probe.published.map(_.status) == List("FAILED"))
  }

  // --- verifyStateChange -----------------------------------------------------------------------

  test("verifyStateChange: an operation on a location the contract doesn't declare is not this contract's concern") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "somewhere/else", Cols(), caseSensitive = false, VerificationOptions(), Some(sink))
    assert(validationEvents(sink).map(_.status) == List("PASSED"))
  }

  test("verifyStateChange: the resulting schema at a declared location is checked, and the rejection names the operation") {
    val sink = new TestNotificationSink
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyStateChange(
        contract, "CALL rollback_to_snapshot(...) targeting 'out/report'", "out/report", Cols().add("id", LongType, nullable = false), caseSensitive = false, VerificationOptions(), Some(sink)
      )
    }
    assert(ex.result.violations.map(_.violationType) == List(ViolationType.MissingOutputField))
    assert(ex.getMessage.contains("UnknownPlan(CALL rollback_to_snapshot(...) targeting 'out/report')"))
    assert(validationEvents(sink).map(_.status) == List("FAILED"))
    // a conforming resulting schema passes
    VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "out/report", goodOutput, caseSensitive = false, VerificationOptions())
  }

  test("verifyStateChange: an invalid contract is rejected before anything else") {
    val invalid = ContractParser.parse("id: bad\nversion: \"1.0.0\"\n")
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.verifyStateChange(invalid, "CALL x(...)", "out/report", goodOutput, caseSensitive = false, VerificationOptions())
    }
    assert(ex.result.violations.forall(_.violationType == ViolationType.InvalidContract))
  }

  test("verifyStateChange honours case sensitivity of the resulting schema's column names") {
    val upper = Cols().add("ID", LongType, nullable = false).add("TOTAL", IntegerType, nullable = false)
    VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "out/report", upper, caseSensitive = false, VerificationOptions())
    intercept[ContractViolationException] {
      VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "out/report", upper, caseSensitive = true, VerificationOptions())
    }
  }

  // --- rejectUnverifiableWrite -----------------------------------------------------------------

  private val merge = UnverifiableOperation("MergeIntoCommand", "'MergeIntoCommand' may write data unseen", "Translate it.")

  test("rejectUnverifiableWrite: always throws UNVERIFIABLE_WRITE naming the operation, after publishing FAILED") {
    val sink = new TestNotificationSink
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.rejectUnverifiableWrite(contract, merge, UnknownPlan("a merge"), Some(sink), Some("app-2"))
    }
    assert(ex.result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))
    assert(ex.result.violations.head.message.contains("MergeIntoCommand"))
    assert(ex.result.violations.head.remediation == merge.remediation, "the adapter's remediation, not one the core supplies")
    assert(ex.getMessage.contains("UnknownPlan(a merge)"))
    assert(validationEvents(sink).map(_.status) == List("FAILED"))
    assert(validationEvents(sink).head.runId.contains("app-2"))
    // and without a sink it still throws
    intercept[ContractViolationException] {
      VerificationPipeline.rejectUnverifiableWrite(contract, UnverifiableOperation("X", "x", "r"), UnknownPlan("y"))
    }
  }

  // --- publishValidation -----------------------------------------------------------------------

  test("publishValidation carries the contract's extensions as event metadata and is a no-op without a sink") {
    val withMeta = contract.copy(extensions = Map("team" -> "payments"))
    val sink = new TestNotificationSink
    VerificationPipeline.publishValidation(withMeta, VerificationResult.of("pipe@1.0.0", Nil), Some(sink), None)
    assert(validationEvents(sink).head.metadata == Map("team" -> "payments"))
    VerificationPipeline.publishValidation(withMeta, VerificationResult.of("pipe@1.0.0", Nil), None, None)
  }

  // --- job: which engine and job produced the events ----------------------------------------------

  private val job = JobInfo(runId = Some("run-9"), jobId = Some("orders_nightly"), engine = Some("toy"), engineVersion = Some("1.2"))

  test("job: a passing write's event names the engine and job, and carries no job when none was given") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(sink), job = Some(job))
    assert(validationEvents(sink).map(_.job) == List(Some(job)))
    val bare = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(bare))
    assert(validationEvents(bare).map(_.job) == List(None))
  }

  test("job: a rejected write's FAILED event names the job too") {
    val sink = new TestNotificationSink
    intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(contract, checked(output = Cols().add("id", LongType, nullable = false)), VerificationOptions(), Some(sink), job = Some(job))
    }
    assert(validationEvents(sink).map(e => e.status -> e.job) == List("FAILED" -> Some(job)))
  }

  test("job: the run id is taken from the job when no run id is given, and an explicit run id wins") {
    val fromJob = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(fromJob), job = Some(job))
    assert(validationEvents(fromJob).head.runId.contains("run-9"))
    val explicit = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(explicit), runId = Some("explicit"), job = Some(job))
    assert(validationEvents(explicit).head.runId.contains("explicit"))
    val noRun = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract, checked(), VerificationOptions(), Some(noRun), job = Some(job.copy(runId = None)))
    assert(validationEvents(noRun).head.runId.isEmpty)
  }

  test("job: a state change's event names the job, on a pass and a rejection") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "out/report", goodOutput, caseSensitive = false, VerificationOptions(), Some(sink), job = Some(job))
    intercept[ContractViolationException] {
      VerificationPipeline.verifyStateChange(contract, "CALL x(...)", "out/report", Cols(), caseSensitive = false, VerificationOptions(), Some(sink), job = Some(job))
    }
    assert(validationEvents(sink).map(e => e.status -> e.job) == List("PASSED" -> Some(job), "FAILED" -> Some(job)))
  }

  test("job: an unverifiable write's FAILED event names the job") {
    val sink = new TestNotificationSink
    intercept[ContractViolationException] {
      VerificationPipeline.rejectUnverifiableWrite(contract, merge, UnknownPlan("a merge"), Some(sink), job = Some(job))
    }
    assert(validationEvents(sink).map(_.job) == List(Some(job)))
  }

  test("job: an invalid contract's rejection names the job, on the write path and the state-change path") {
    val invalid = ContractParser.parse("id: bad\nversion: \"1.0.0\"\n")
    val sink = new TestNotificationSink
    intercept[ContractViolationException] {
      VerificationPipeline.verifyWrite(invalid, checked(), VerificationOptions(), Some(sink), job = Some(job))
    }
    intercept[ContractViolationException] {
      VerificationPipeline.verifyStateChange(invalid, "CALL x(...)", "out/report", goodOutput, caseSensitive = false, VerificationOptions(), Some(sink), job = Some(job))
    }
    assert(validationEvents(sink).map(_.job) == List(Some(job), Some(job)))
  }

  // --- plans that share nodes ------------------------------------------------------------------

  // A plan an engine that describes a job as a graph hands over (Beam: a collection read by two branches that
  // later rejoin): 40 steps, each two branches over the same node below, so 2^40 paths from the write to the read.
  private def rejoining(steps: Int): Plan =
    Write(
      DatasetRef("out/report"),
      (1 to steps).foldLeft[Plan](Read(DatasetRef(orders))) { (below, i) =>
        UnknownPlan(s"Flatten $i", "Flatten", List(UnknownPlan(s"Left $i", "ParDo", List(below)), UnknownPlan(s"Right $i", "ParDo", List(below))))
      }
    )

  test("verifyWrite: a plan whose branches rejoin many times is checked node by node, not path by path") {
    val sink = new TestNotificationSink
    val options = VerificationOptions(staticDataQuality = true, roleConsistency = true)
    VerificationPipeline.verifyWrite(contract, checked(plan = rejoining(40)), options, Some(sink))
    assert(validationEvents(sink).map(_.status) == List("PASSED"))
  }

  test("rejectUnverifiableWrite: the explanation of a plan whose branches rejoin draws each shared step once") {
    val ex = intercept[ContractViolationException] {
      VerificationPipeline.rejectUnverifiableWrite(contract, UnverifiableOperation("X", "x", "r"), rejoining(40))
    }
    assert(ex.getMessage.contains("UnknownPlan(Flatten 40)"))
    assert(ex.getMessage.contains(com.invaract.ir.PlanPrinter.ShownAbove))
    assert(ex.getMessage.length < 100000, ex.getMessage.length) // about 25 KB; drawn as a tree it would be 2^40 lines
  }

  test("fingerprintSafely: a fingerprint is a report, so nothing that goes wrong computing it fails the check") {
    import com.invaract.fingerprint.{LiteralPolicy, TransformationFingerprint, TransformationFingerprinter}
    val plan: Plan = Write(DatasetRef("s3://out"), Read(DatasetRef("s3://in")))
    def real(m: Option[LiteralPolicy]): TransformationFingerprint = TransformationFingerprinter.fingerprint(plan, None, None, m)
    val asked = scala.collection.mutable.ListBuffer.empty[Option[LiteralPolicy]]
    def recording(fail: Option[LiteralPolicy] => Option[Throwable])(m: Option[LiteralPolicy]): TransformationFingerprint = {
      asked += m
      fail(m).foreach(e => throw e)
      real(m)
    }
    // computed as asked
    assert(VerificationPipeline.fingerprintSafely(recording(_ => None), Some(LiteralPolicy.Numeric)) == Some(real(Some(LiteralPolicy.Numeric))))
    assert(asked.toList == List(Some(LiteralPolicy.Numeric)), "once, with the manifest")
    // only the manifest fails: the fingerprint without it
    asked.clear()
    val manifestFails = recording(m => m.map(_ => new IllegalStateException("manifest")))(_)
    assert(VerificationPipeline.fingerprintSafely(manifestFails, Some(LiteralPolicy.All)) == Some(real(None)))
    assert(asked.toList == List(Some(LiteralPolicy.All), None))
    // everything fails, a stack overflow included: none, never a thrown check
    asked.clear()
    assert(VerificationPipeline.fingerprintSafely(recording(_ => Some(new StackOverflowError())), Some(LiteralPolicy.All)).isEmpty)
    assert(asked.toList == List(Some(LiteralPolicy.All), None))
    // no manifest asked for and it fails: none, tried once
    asked.clear()
    assert(VerificationPipeline.fingerprintSafely(recording(_ => Some(new RuntimeException())), None).isEmpty)
    assert(asked.toList == List(None))
    // what is not an error of the computation (an interruption, a JVM error) is not swallowed
    intercept[InterruptedException](VerificationPipeline.fingerprintSafely(recording(_ => Some(new InterruptedException())), None))
  }

  test("a rejected write's message never shows a credential its locations carry: it reaches the driver's log and the engine's UI") {
    val message = "UNDECLARED_INPUT: the job read s3a://AKIA123:s3cr3t@bucket/raw and https://h/x.csv?X-Amz-Signature=abc"
    val e = new ContractViolationException(VerificationResult.of("pipe@1.0.0", List(Violations.undeclaredInput("s3a://AKIA123:s3cr3t@bucket/raw"))), message)
    assert(e.getMessage == "UNDECLARED_INPUT: the job read s3a://bucket/raw and https://h/x.csv")
    assert(e.result.violations.nonEmpty, "the result itself is kept as it is, for code that inspects it")
  }
}
