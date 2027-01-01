// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract._
import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** The rules a job's code guarantees and its contract does not declare, and the same declared in a dry run's draft. */
class GuaranteedRulesSpec extends AnyFunSuite {
  import DataQualityRulesFixture._

  private def undeclared(c: Contract, plan: Plan): List[String] = GuaranteedRules.undeclared(c, PlanFacts.of(plan)).map(r => s"${r.field} ${r.rule}")
  private def of(value: Expr, fieldType: String): List[String] = undeclared(contract(List(Field("x", fieldType))), write("x" -> value)).map(_.stripPrefix("x "))

  test("each kind of rule, as a contract declares it: the values, else the range, else the length") {
    assert(of(lit("GBP"), "string") == List("nullable: false", "{ type: equals, value: GBP }"))
    assert(of(choose(lit("B"), lit("A")), "string") == List("nullable: false", "{ type: oneOf, values: [A, B] }"))
    assert(of(choose(lit(10), lit(9)), "long") == List("nullable: false", "{ type: oneOf, values: [9, 10] }"))
    assert(of(Function("ABS", List(col("amount"))), "double") == List("{ type: range, gte: 0 }"))
    assert(of(Function("LEAST", List(Function("GREATEST", List(col("amount"), lit(0.5))), lit(2))), "double") == List("nullable: false", "{ type: range, gte: 0.5, lte: 2 }"))
    assert(of(Function("SUBSTRING", List(col("code"), lit(1), lit(3))), "string") == List("{ type: length, max: 3 }"))
    assert(of(Function("MD5", List(col("code"))), "string") == List("{ type: length, exact: 32 }"))
  }

  test("an integer's bounds are whole, and a strict one stays strict on a double") {
    def filtered(fieldType: String) = undeclared(contract(List(Field("x", fieldType, nullable = false))),
      Write(DatasetRef("out"), Project(Filter(orders, Comparison(">", col("n"), lit(0))), List(NamedExpr("x", col("n"))))))
    assert(filtered("integer") == List("x { type: range, gte: 1 }") && filtered("double") == List("x { type: range, gt: 0 }"))
  }

  test("a filter on a text's length gives both its bounds, and one no text can pass gives none") {
    def filtered(conditions: Expr*) = undeclared(contract(List(Field("code", "string", nullable = false))),
      Write(DatasetRef("out"), Project(conditions.foldLeft(orders)(Filter(_, _)), List(NamedExpr("code", col("code"))))))
    def size(op: String, n: Int) = Comparison(op, Function("LENGTH", List(col("code"))), lit(n))
    assert(filtered(size(">=", 4), size("<=", 12)) == List("code { type: length, min: 4, max: 12 }"))
    assert(filtered(size(">=", 4)) == List("code { type: length, min: 4 }") && filtered(size("=", 4)) == List("code { type: length, exact: 4 }"))
    assert(filtered(size(">=", 5), size("<=", 3)).isEmpty)
    assert(of(Function("LPAD", List(col("code"), lit(0), lit("0"))), "string") == List("{ type: length, exact: 0 }"))
  }

  test("a number a contract could only spell inexactly gives no rule, and leaves a bound that it can") {
    val long = Literal(BigDecimal("0.12345678901234567890"), "decimal")
    assert(of(long, "decimal(20,20)") == List("nullable: false"))
    assert(of(choose(long, Literal(BigDecimal(1), "decimal")), "decimal(21,20)") == List("nullable: false", "{ type: range, lte: 1 }"))
  }

  test("nothing is listed where the code guarantees nothing worth a rule") {
    assert(of(col("amount"), "double").isEmpty && of(opaque(), "double").isEmpty && of(Literal(null, "string"), "string").isEmpty)
    assert(of(choose(lit(true), lit(false)), "boolean") == List("nullable: false"), "both values of a boolean are all of them")
    assert(of(Conditional((1 to 20).toList.map(i => (Comparison("=", col("n"), lit(i)), lit(i))), Some(lit(0))), "long") == List("nullable: false", "{ type: range, gte: 0, lte: 20 }"), "21 values")
    assert(of(Conditional((1 to 19).toList.map(i => (Comparison("=", col("n"), lit(i)), lit(i))), Some(lit(0))), "long").last.startsWith("{ type: oneOf"), "20 values")
    assert(undeclared(contract(List(Field("x", "string"))), Project(orders, List(NamedExpr("x", lit("a"))))).isEmpty, "not a write")
    assert(undeclared(contract(List(Field("y", "string"))), write("x" -> lit("a"))).isEmpty, "only fields the contract declares")
  }

  test("what the contract declares is not listed again, and a declared list of values rules the rest out") {
    def left(field: Field, value: Expr) = undeclared(contract(List(field)), write(field.name -> value))
    assert(left(Field("x", "string", nullable = false), lit("A")) == List("x { type: equals, value: A }"))
    assert(left(field("x", "string", oneOf("A", "B")), lit("A")) == List("x nullable: false"))
    assert(left(field("x", "string", equalTo("A")), Function("MD5", List(col("code")))).isEmpty)
    assert(left(field("x", "double", range("gte" -> -5)), Function("ABS", List(col("amount")))).isEmpty)
    assert(left(field("x", "string", length("max" -> 50)), choose(lit("AB"), lit("CD"))) == List("x nullable: false", "x { type: oneOf, values: [AB, CD] }"))
  }

  test("a rule an input's declaration gives is not the job's, and is not listed") {
    val c = contract(List(Field("x", "double")), in = List(field("amount", "double", range("gte" -> 0))))
    assert(undeclared(c, write("x" -> col("amount"))).isEmpty)
  }

  test("a classified column's values are not listed; that it is never null is") {
    val c = contract(List(Field("x", "string", sensitivityTags = Set("pii"))))
    assert(undeclared(c, write("x" -> lit("bob"))) == List("x nullable: false"))
  }

  test("a text YAML would read as something else is quoted, on one line, and reads back as it was") {
    Seq("O'Neil \"x\"", "yes", "NO", "2024-01-31", "", "a: b", "tab\there", "line\nbreak", "\\", "12", "é ü", "next\u2028line", "null").foreach { text =>
      val yaml = GuaranteedRules.asYaml(equalTo(text))
      assert(!yaml.contains("\n") && yaml.contains("\""), yaml)
      val parsed = ContractParser.parse(
        s"""id: a
           |version: "1.0.0"
           |outputs:
           |  - { name: o, location: x, schema: { fields: [ { name: f, type: string, constraints: [ $yaml ] } ] } }
           |""".stripMargin)
      assert(parsed.outputs.head.schema.fields.head.constraints == List(equalTo(text)), yaml)
    }
    assert(GuaranteedRules.asYaml(equalTo("GB-ENG_1")) == "{ type: equals, value: GB-ENG_1 }")
  }

  test("a draft with the rules declared is one its own write is guaranteed to meet, written out and read back") {
    val fields = List("status" -> "string", "amount" -> "double", "code" -> "string", "n" -> "long", "free" -> "double").map { case (n, t) => Field(n, t) }
    val plan = write("status" -> choose(lit("OPEN"), lit("yes")), "amount" -> Function("GREATEST", List(col("amount"), lit(0.25))),
      "code" -> Function("LPAD", List(col("code"), lit(5), lit("0"))), "n" -> lit(3), "free" -> col("free"))
    val draft = GuaranteedRules.declaredIn(contract(fields), plan)
    assert(draft.outputs.head.schema.fields.map(f => (f.name, f.nullable, f.constraints.size)) ==
      List(("status", false, 1), ("amount", false, 1), ("code", true, 1), ("n", false, 1), ("free", true, 0)))
    val read = ContractParser.parse(ContractParser.write(draft))
    assert(ContractValidator.validate(read).isValid)
    val verdicts = StaticDataQualityVerifier.verify(read, plan)
    assert(verdicts.size == 7 && verdicts.forall(_.verdict == DataQualityVerdict.Guaranteed), verdicts)
    assert(GuaranteedRules.undeclared(read, PlanFacts.of(plan)).isEmpty)
    assert(GuaranteedRules.declaredIn(contract(List(Field("x", "long"))), orders) == contract(List(Field("x", "long"))), "not a write")
  }
}
