// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, Dataset, Field, FieldConstraint, FieldConstraintType, LogicalType, Schema}
import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** `VerificationOptions.requireProvenConstraints`, on by default: a value constraint an output declares is proven, checked
  * on the data, or the write is refused. */
class RequireProvenConstraintsSpec extends AnyFunSuite {

  private val atMostFive = FieldConstraint(FieldConstraintType.Range, Map("lte" -> 5))

  private def contract(out: List[Field], in: List[Field] = List(Field("amount", "long"))): Contract =
    Contract(
      id = "limits",
      version = com.invaract.contract.ContractVersion(1, 0, 0),
      status = "active",
      inputs = List(Dataset("in", "in", None, Schema(in))),
      outputs = List(Dataset("out", "out/path", None, Schema(out))),
      rules = Nil,
      extensions = Map.empty
    )

  private val constrained = contract(List(Field("amount", "long", constraints = List(atMostFive))))

  private val passthrough = write(ColumnReference(ColumnRef("amount", Some("in"))))

  private def write(amount: Expr): Plan =
    Write(DatasetRef("out/path"), Project(Read(DatasetRef("in")), List(NamedExpr("amount", amount))))

  private def check(
      c: Contract = constrained,
      plan: Plan = passthrough,
      options: VerificationOptions = VerificationOptions(),
      mutation: Option[MutationClassification] = None,
      capabilities: Option[com.invaract.verification.AdapterCapabilities] = None
  ): VerificationResult =
    VerificationPipeline.evaluateWrite(
      c, CheckedWrite(plan, Nil, Cols().add("amount", LogicalType.LongType), caseSensitive = false, mutation, Set.empty), options, capabilities)

  private def types(result: VerificationResult) = result.violations.map(_.violationType)

  test("by default, a constraint nothing proves or checks refuses the write, naming the field and the constraint") {
    val result = check()
    assert(!result.passed && types(result) == List(ViolationType.DataQualityUnproven))
    val List(violation) = result.violations
    assert(violation.column.contains("amount") && violation.expected.contains("<= 5") && violation.location.contains("out/path"))
    assert(violation.message.contains("amount") && violation.message.contains("<= 5"))
  }

  test("a constraint the job's logic proves passes; one it proves broken is a violation, not also unproven") {
    assert(check(plan = write(Literal(3L, "long"))).passed)
    assert(types(check(plan = write(Literal(9L, "long")))) == List(ViolationType.DataQualityViolation))
  }

  test("the same constraint declared on the input the column comes from proves it") {
    val trusted = contract(List(Field("amount", "long", constraints = List(atMostFive))), in = List(Field("amount", "long", constraints = List(atMostFive))))
    assert(check(trusted).passed)
  }

  test("requireProvenConstraints off writes it; a proven violation is then refused only when the analysis was asked for") {
    val relaxed = VerificationOptions(requireProvenConstraints = false)
    assert(check(options = relaxed).passed)
    assert(check(plan = write(Literal(9L, "long")), options = relaxed).passed)
    val analysed = relaxed.copy(staticDataQuality = true)
    assert(check(options = analysed).passed)
    assert(types(check(plan = write(Literal(9L, "long")), options = analysed)) == List(ViolationType.DataQualityViolation))
  }

  test("what goes unchecked is said, naming each field and constraint and the setting") {
    assert(
      VerificationPipeline.uncheckedConstraints(List("amount" -> "<= 5", "code" -> "LENGTH = 3"), Some("out/path")) ==
        "Invaract: NOT CHECKED: the write to out/path goes ahead although nothing shows it meets amount (<= 5), code (LENGTH = 3), " +
        "as requireProvenConstraints is false.")
    assert(VerificationPipeline.uncheckedConstraints(List("a" -> "<= 1"), None).contains("the write to an output"))
  }

  test("the warning is given only with the requirement off and something unchecked") {
    val one = List("amount" -> "<= 5")
    val off = VerificationOptions(requireProvenConstraints = false)
    assert(VerificationPipeline.uncheckedWarning(off, one, Some("out/path")) == Some(VerificationPipeline.uncheckedConstraints(one, Some("out/path"))))
    assert(VerificationPipeline.uncheckedWarning(off, Nil, Some("out/path")).isEmpty, "nothing unchecked")
    assert(VerificationPipeline.uncheckedWarning(VerificationOptions(), one, Some("out/path")).isEmpty, "required: a violation, not a warning")
    assert(VerificationPipeline.uncheckedWarning(VerificationOptions(), Nil, None).isEmpty)
  }

  test("a write is said to go ahead only when it does, not when something else refuses it") {
    val off = VerificationOptions(requireProvenConstraints = false)
    def said(c: Contract) = Stderr.of(assert(check(c, options = off).passed == (c eq constrained)))
    assert(said(constrained).contains("NOT CHECKED") && !said(contract(List(Field("amount", "string", constraints = List(atMostFive))))).contains("NOT CHECKED"))
  }

  test("data checked at run time needs no proof") {
    val runtime = VerificationOptions(runtimeDataQuality = true)
    assert(!runtime.mustProveConstraints && VerificationOptions().mustProveConstraints)
    assert(!VerificationOptions(requireProvenConstraints = false).mustProveConstraints)
    assert(check(options = runtime).passed)
  }

  test("a DELETE adds no values; an UPDATE or MERGE whose plan cannot be analysed is refused") {
    val read = Read(DatasetRef("out/path"))
    val change = Write(DatasetRef("out/path"), read)
    def of(kind: MutationKind) = Some(MutationClassification.Unverifiable(kind))
    assert(!types(check(plan = change, mutation = of(MutationKind.Delete))).contains(ViolationType.DataQualityUnproven))
    assert(types(check(plan = change, mutation = of(MutationKind.Update))).contains(ViolationType.DataQualityUnproven))
    assert(types(check(plan = change, mutation = of(MutationKind.Merge))).contains(ViolationType.DataQualityUnproven))
  }

  test("a compaction reads only the table it rewrites and adds no values, so it needs neither an input nor a proof") {
    val rewrite = Write(DatasetRef("out/path"), Read(DatasetRef("out/path")))
    def evaluate(inPlace: Boolean) = VerificationPipeline.evaluateWrite(
      constrained,
      CheckedWrite(rewrite, Nil, Cols().add("amount", LogicalType.LongType), caseSensitive = false, None, Set.empty, rewritesInPlace = inPlace),
      VerificationOptions(rejectUndeclaredInputs = true), None)
    assert(types(evaluate(inPlace = false)).contains(ViolationType.UndeclaredInput))
    assert(types(evaluate(inPlace = false)).contains(ViolationType.DataQualityUnproven))
    assert(!types(evaluate(inPlace = true)).contains(ViolationType.UndeclaredInput))
    assert(!types(evaluate(inPlace = true)).contains(ViolationType.DataQualityUnproven))
  }

  test("a write that reads its target only to add what it does not have needs no input for that, and its values are still to be proven") {
    val target = Read(DatasetRef("out/path"))
    def evaluate(plan: Plan, compares: Boolean) = types(VerificationPipeline.evaluateWrite(
      constrained,
      CheckedWrite(Write(DatasetRef("out/path"), plan), Nil, Cols().add("amount", LogicalType.LongType), caseSensitive = false, None, Set.empty, comparesWithTarget = compares),
      VerificationOptions(rejectUndeclaredInputs = true), None))
    assert(evaluate(target, compares = false).contains(ViolationType.UndeclaredInput))
    assert(!evaluate(target, compares = true).contains(ViolationType.UndeclaredInput))
    assert(evaluate(target, compares = true).contains(ViolationType.DataQualityUnproven))
    assert(evaluate(Read(DatasetRef("elsewhere")), compares = true).contains(ViolationType.UndeclaredInput), "only its target")
  }

  test("an output with no value constraints is not analysed: nullable false alone is the schema check's business") {
    val plain = contract(List(Field("amount", "long", nullable = false)))
    val result = check(plain)
    assert(!types(result).contains(ViolationType.DataQualityUnproven) && result.dataQuality.isEmpty)
    assert(StaticDataQualityVerifier.unproven(plain, "out/path", Nil).isEmpty)
  }

  test("unproven lists nested constraints by path, and only those no result decides") {
    val nested = contract(List(
      Field("amount", "long", constraints = List(atMostFive)),
      Field("address", "struct", properties = List(Field("zip", "string", constraints = List(FieldConstraint(FieldConstraintType.Length, Map("exact" -> 5))))))
    ))
    assert(StaticDataQualityVerifier.unproven(nested, "out/path", Nil) == List("amount" -> "<= 5", "address.zip" -> "LENGTH = 5"))
    def result(verdict: DataQualityVerdict) = List(DataQualityCheckResult("amount", "<= 5", verdict))
    List(DataQualityVerdict.Guaranteed, DataQualityVerdict.Violated).foreach { v =>
      assert(StaticDataQualityVerifier.unproven(nested, "out/path", result(v)) == List("address.zip" -> "LENGTH = 5"), v)
    }
    List(DataQualityVerdict.NotGuaranteed, DataQualityVerdict.NotStaticallyVerifiable).foreach { v =>
      assert(StaticDataQualityVerifier.unproven(nested, "out/path", result(v)).map(_._1) == List("amount", "address.zip"), v)
    }
    assert(StaticDataQualityVerifier.unproven(nested, "elsewhere", Nil).isEmpty, "not the output written")
  }

  test("an engine whose plans cannot be analysed refuses the contract as unsupported, without a second finding") {
    val result = check(capabilities = Some(withoutStaticAnalysis))
    assert(types(result) == List(ViolationType.UnsupportedContractFeature))
    assert(result.violations.head.message.contains("requireProvenConstraints"))
    assert(check(options = VerificationOptions(requireProvenConstraints = false), capabilities = Some(withoutStaticAnalysis)).passed)
  }

  test("rejectUndeclaredOutputFields refuses a column written that is not declared, and not one only read") {
    val plain = contract(List(Field("amount", "long")))
    def evaluate(read: List[(String, com.invaract.contract.LogicalSchema)], written: Cols, options: VerificationOptions) =
      types(VerificationPipeline.evaluateWrite(plain, CheckedWrite(passthrough, read, written, caseSensitive = false, None, Set.empty), options, None))
    val extraRead = List("in" -> Cols().add("amount", LogicalType.LongType).add("unused", LogicalType.LongType).toLogical)
    val declared = Cols().add("amount", LogicalType.LongType)
    val extraWritten = Cols().add("amount", LogicalType.LongType).add("extra", LogicalType.LongType)
    val writes = VerificationOptions(rejectUndeclaredOutputFields = true)
    assert(evaluate(extraRead, declared, writes) == Nil)
    assert(evaluate(extraRead, extraWritten, writes) == List(ViolationType.UndeclaredOutputColumn))
    assert(evaluate(extraRead, declared, VerificationOptions(rejectUndeclaredFields = true)) == List(ViolationType.UndeclaredInputColumn))
    assert(evaluate(extraRead, extraWritten, VerificationOptions()) == Nil)
  }

  private def withoutStaticAnalysis: AdapterCapabilities = {
    val entries = Capability.all.map { c =>
      val status = if (c == Capability.AnalysisStaticDataQuality) "unsupported\n    note: no expressions" else "supported"
      s"  ${c.id}:\n    status: $status"
    }
    AdapterCapabilities.parse(s"adapter: toy\nengine: toy 1\nenforcement:\n  point: in-engine-blocking\ncapabilities:\n${entries.mkString("\n")}\n").fold(errors => fail(errors.mkString("; ")), identity)
  }
}
