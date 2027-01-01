// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract._
import com.invaract.ir._
import com.invaract.verification.notification.TestNotificationSink
import org.scalatest.funsuite.AnyFunSuite

/** `nullable: false` on an output is met by a column the engine's schema allows nulls in, when the job's logic rules them out. */
class ProvenNullabilitySpec extends AnyFunSuite {
  import DataQualityRulesFixture._

  private val required = contract(List(Field("id", "long", nullable = false)))
  private def notNull(c: String): Expr = Function("ISNOTNULL", List(col(c)))
  private def filtered(condition: Expr): Plan = Write(DatasetRef("out"), Project(Filter(orders, condition), List(NamedExpr("id", col("id")))))

  private def types(plan: Plan, c: Contract = required, options: VerificationOptions = VerificationOptions(), capabilities: Option[AdapterCapabilities] = None,
                    mutation: Option[MutationClassification] = None, inPlace: Boolean = false, schema: LogicalSchema = Cols().add("id", LogicalType.LongType, nullable = true)): List[String] =
    evaluated(plan, c, options, capabilities, mutation, inPlace, schema).violations.map(_.violationType)
  private def evaluated(plan: Plan, c: Contract, options: VerificationOptions, capabilities: Option[AdapterCapabilities] = None,
                        mutation: Option[MutationClassification] = None, inPlace: Boolean = false, schema: LogicalSchema = Cols().add("id", LogicalType.LongType, nullable = true)) =
    VerificationPipeline.evaluateWrite(c, CheckedWrite(plan, Nil, schema, caseSensitive = false, mutation, Set.empty, rewritesInPlace = inPlace), options, capabilities)

  private val mismatch = List(ViolationType.OutputFieldNullabilityMismatch)

  test("a filter that rules nulls out is enough; one on another column, or none, is not") {
    assert(types(filtered(notNull("id"))).isEmpty && types(filtered(Comparison(">", col("id"), lit(0)))).isEmpty)
    assert(types(filtered(notNull("other"))) == mismatch && types(write("id" -> col("id"))) == mismatch)
  }

  test("only the column that is proven is let through, and only its nullability") {
    val two = contract(List(Field("id", "long", nullable = false), Field("name", "string", nullable = false)))
    val plan = Write(DatasetRef("out"), Project(Filter(orders, notNull("id")), List(NamedExpr("id", col("id")), NamedExpr("name", col("name")))))
    val schema = Cols().add("id", LogicalType.StringType, nullable = true).add("name", LogicalType.StringType, nullable = true)
    val found = evaluated(plan, two, VerificationOptions(), schema = schema).violations.map(v => v.violationType -> v.column.get)
    assert(found == List(ViolationType.OutputFieldTypeMismatch -> "id", ViolationType.OutputFieldNullabilityMismatch -> "name"))
  }

  test("a row-level change, a compaction, and an engine whose expressions are not seen keep to the schema") {
    val plan = filtered(notNull("id"))
    assert(types(plan, mutation = Some(MutationClassification.Unverifiable(MutationKind.Merge))) == mismatch)
    assert(types(plan, inPlace = true) == mismatch)
    val opaque = CapabilityFixtures.parsed(Map("analysis.staticDataQuality" -> (("unsupported", Some("opaque")))))
    assert(types(plan, capabilities = Some(opaque)) == mismatch)
    assert(types(plan, capabilities = Some(CapabilityFixtures.parsed(Map.empty))).isEmpty)
  }

  test("guaranteedRules lists what the contract does not declare, off by default, and never for a change that is not the rows written") {
    val plan = write("id" -> lit(1))
    val c = contract(List(Field("id", "long")))
    val on = VerificationOptions(guaranteedRules = true)
    val rules = List(GuaranteedRule("id", "nullable: false"), GuaranteedRule("id", "{ type: equals, value: 1 }"))
    assert(evaluated(plan, c, on).undeclaredRules == rules && evaluated(plan, c, on).passed && evaluated(plan, c, VerificationOptions()).undeclaredRules.isEmpty)
    assert(evaluated(plan, c, on, mutation = Some(MutationClassification.Unverifiable(MutationKind.Merge))).undeclaredRules.isEmpty)
    val opaque = CapabilityFixtures.parsed(Map("analysis.staticDataQuality" -> (("unsupported", Some("opaque")))))
    assert(evaluated(plan, c, on, Some(opaque)).undeclaredRules.isEmpty && evaluated(plan, c, on, Some(opaque)).passed)
    assert(VerificationPipeline.guaranteedRulesSkipped(on, Some(opaque)).exists(_.contains("cannot tell which rules")))
    assert(VerificationPipeline.guaranteedRulesSkipped(VerificationOptions(), Some(opaque)).isEmpty && VerificationPipeline.guaranteedRulesSkipped(on, None).isEmpty)
    assert(VerificationPipeline.guaranteedRulesSkipped(on, Some(CapabilityFixtures.parsed(Map.empty))).isEmpty)
  }

  test("with no sink, the undeclared rules are one log line, said once") {
    def result(rules: GuaranteedRule*) = VerificationResult.of("c@1.0.0", Nil, undeclaredRules = rules.toList)
    val rules = Seq(GuaranteedRule("id", "nullable: false"), GuaranteedRule("note", "{ type: equals, value: \"a\nb\" }"))
    assert(VerificationPipeline.undeclaredRulesText(result(rules: _*), Some("/out")).contains("Invaract: the job's code guarantees rules that contract " +
      "c@1.0.0 does not declare for /out: id: nullable: false; note: { type: equals, value: \"a\\nb\" }"))
    assert(VerificationPipeline.undeclaredRulesText(result(rules.head), None).exists(_.contains("declare for an output: id")))
    assert(VerificationPipeline.undeclaredRulesText(result(), fail("the location is worked out only for a line that is logged")).isEmpty)

    val said = new VerificationPipeline.SaidOnce(3)
    assert(said.firstTime("a") && !said.firstTime("a") && said.firstTime("b") && said.firstTime("c") && !said.firstTime("a"))
    assert(said.firstTime("d") && said.firstTime("a"), "forgotten once there are three newer, so that what is remembered is bounded")
    assert(!said.firstTime("d") && !said.firstTime("c"))
  }

  test("a check with no sink logs the undeclared rules, and one with a sink or with guaranteedRules off does not") {
    /** The lines of a first check of a write, and of a second. */
    def logged(options: VerificationOptions, sink: Option[TestNotificationSink]): List[List[String]] = {
      // a contract of its own, as this process logs each line once
      val c = contract(List(Field("id", "long"))).copy(id = s"undeclared_${java.util.UUID.randomUUID}")
      def check() = VerificationPipeline.verifyWrite(c, CheckedWrite(write("id" -> lit(1)), Nil, Cols().add("id", LogicalType.LongType, nullable = false), caseSensitive = false, None, Set.empty), options, sink, None)
      List.fill(2)(Stderr.of(check()).split("\n").filter(_.contains(c.id)).toList)
    }
    val on = VerificationOptions(guaranteedRules = true)
    val List(List(line), Nil) = logged(on, None)
    assert(line.contains("WARN") && line.contains("does not declare for out: id: nullable: false; id: { type: equals, value: 1 }"))
    assert(logged(on, Some(new TestNotificationSink)).flatten.isEmpty && logged(VerificationOptions(), None).flatten.isEmpty)
  }

  test("a refusal says why") {
    val limited = contract(List(field("id", "long", range("lte" -> 5))))
    val broken = evaluated(write("id" -> lit(9)), limited, VerificationOptions()).violations.map(_.message)
    assert(broken.size == 1 && broken.head.endsWith("or can write none that meets it: the job writes 9"), broken)
    val open = evaluated(write("id" -> col("id")), limited, VerificationOptions()).violations.map(_.message)
    assert(open.size == 1 && open.head.endsWith("but nothing shows that it does: nothing in the job limits its values"), open)
  }

  test("the published event carries the undeclared rules") {
    val sink = new TestNotificationSink
    VerificationPipeline.verifyWrite(contract(List(Field("id", "long"))), CheckedWrite(write("id" -> lit(1)), Nil, Cols().add("id", LogicalType.LongType), caseSensitive = false, None, Set.empty),
      VerificationOptions(guaranteedRules = true), Some(sink))
    val json = com.invaract.verification.notification.NotificationJson.toJson(sink.events.head)
    assert(json.contains("\"undeclaredRules\"") && json.contains("{ type: equals, value: 1 }"), json)
  }
}
