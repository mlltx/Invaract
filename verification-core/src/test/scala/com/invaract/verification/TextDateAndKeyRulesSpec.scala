// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract._
import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** `noneOf`, `pattern`, a `range` of dates and `unique`: their verdicts, the reasons, whose guarantee, and the same as undeclared rules. */
class TextDateAndKeyRulesSpec extends AnyFunSuite {
  import DataQualityRulesFixture._
  import DataQualityVerdict._

  private def noneOf(vs: Any*) = FieldConstraint(FieldConstraintType.NoneOf, Map("values" -> java.util.Arrays.asList(vs: _*)))
  private def pattern(regex: String) = FieldConstraint(FieldConstraintType.Pattern, Map("regex" -> regex))
  private def unique(others: String*) = FieldConstraint(FieldConstraintType.Unique, if (others.isEmpty) Map.empty else Map("with" -> java.util.Arrays.asList(others: _*)))
  private def fieldRange(bounds: (String, Any)*) = FieldConstraint(FieldConstraintType.FieldRange, bounds.toMap)
  private def date(day: String) = Literal(java.time.LocalDate.parse(day).toEpochDay.toInt, "date")
  private def out(input: Plan, columns: (String, Expr)*): Plan = Write(DatasetRef("out"), Project(input, columns.map { case (n, e) => NamedExpr(n, e) }.toList))
  private def kept(condition: Expr, columns: (String, Expr)*): Plan = out(Filter(orders, condition), columns: _*)
  private def isNull(c: String) = Function("ISNULL", List(col(c)))
  private def either(a: Expr, b: Expr) = BooleanExpr("OR", List(a, b))

  private def judge(plan: Plan, fields: List[Field], in: List[Field] = Nil): List[DataQualityCheckResult] = {
    val c = contract(fields, in)
    val withEvidence = StaticDataQualityVerifier.verifyWithEvidence(c, PlanFacts.of(plan))
    assert(withEvidence.map(r => (r.field, r.constraint, r.verdict)) == StaticDataQualityVerifier.verify(c, plan).map(r => (r.field, r.constraint, r.verdict)))
    withEvidence
  }
  private def one(plan: Plan, field: Field, in: List[Field] = Nil): (DataQualityVerdict, String) = {
    val List(r) = judge(plan, List(field), in)
    (r.verdict, r.reason.get)
  }
  private def undeclared(plan: Plan, fields: Field*): List[String] = GuaranteedRules.undeclared(contract(fields.toList), PlanFacts.of(plan)).map(r => s"${r.field} ${r.rule}")

  // --- noneOf ----------------------------------------------------------------------------------

  test("noneOf: kept out by a filter or by what the column can hold; broken by a constant; else unproven") {
    val rule = field("x", "string", noneOf("N/A", "TEST"))
    def not(vs: String*) = vs.map(v => Comparison("!=", col("status"), lit(v)): Expr).reduce((a, b) => BooleanExpr("AND", List(a, b)))
    assert(one(kept(not("N/A", "TEST"), "x" -> col("status")), rule) == (Guaranteed -> "the job keeps out N/A, TEST"))
    assert(one(kept(not("N/A"), "x" -> col("status")), rule)._1 == NotGuaranteed)
    assert(one(write("x" -> choose(lit("A"), lit("B"))), rule) == (Guaranteed -> "the job lets it hold only one of: a hidden text of 1 characters"))
    assert(one(write("x" -> choose(lit("A"), lit("TEST"))), rule) == (Violated -> "the job writes TEST"))
    assert(one(write("x" -> lit("N/A")), rule)._1 == Violated)
    assert(one(write("x" -> col("status")), rule) == (NotGuaranteed -> "nothing in the job limits its values"))
    assert(one(write("x" -> opaque(col("status"))), rule)._1 == NotStaticallyVerifiable)
    assert(judge(write("x" -> lit("A")), List(rule)).map(_.constraint) == List("NOT IN (N/A, TEST)"))
  }

  test("noneOf: of a list the job keeps to, all allowed, some, or none") {
    val rule = field("x", "string", noneOf("N/A", "TEST"))
    def among(vs: String*) = one(kept(Function("IN", col("status") :: vs.toList.map(v => lit(v))), "x" -> col("status")), rule)._1
    assert(among("A", "B") == Guaranteed && among("A", "TEST") == NotGuaranteed && among("N/A", "TEST") == Violated)
  }

  test("noneOf compares numbers by value, and a range can be what rules one out") {
    val notZero = field("x", "decimal(10,2)", noneOf(0))
    assert(one(kept(Comparison(">", col("amount"), lit(0)), "x" -> col("amount")), notZero)._1 == Guaranteed)
    assert(one(kept(Comparison(">=", col("amount"), lit(0)), "x" -> col("amount")), notZero)._1 == NotGuaranteed)
    assert(one(write("x" -> Literal(BigDecimal("0.00"), "decimal")), notZero) == (Violated -> "the job writes 0"))
  }

  test("noneOf of values the input declares kept out is the input's guarantee") {
    val List(r) = judge(write("x" -> col("status")), List(field("x", "string", noneOf("N/A"))), List(field("status", "string", noneOf("TEST", "N/A"))))
    assert(r.verdict == Guaranteed && r.guaranteedBy.contains("input") && r.inputs == List("orders.status"))
  }

  // --- pattern ---------------------------------------------------------------------------------

  test("pattern: the same filter, or every value the column can hold matching it; broken by a constant that does not") {
    val code = "^[A-Z]{3}-[0-9]+$"
    val rule = field("x", "string", pattern(code))
    def like(r: String) = Function("RLIKE", List(col("code"), lit(r)))
    assert(one(kept(like(code), "x" -> col("code")), rule) == (Guaranteed -> "the job lets it hold only texts that match the pattern"))
    assert(one(kept(like("^[A-Z]{3}"), "x" -> col("code")), rule) == (NotGuaranteed -> "the job lets it hold only texts that match a pattern of its own"))
    assert(one(write("x" -> choose(lit("ABC-1"), lit("XYZ-22"))), rule)._1 == Guaranteed)
    assert(one(write("x" -> choose(lit("ABC-1"), lit("nope"))), rule) == (Violated -> "the job writes a hidden text of 4 characters"))
    def among(vs: String*) = one(kept(Function("IN", col("code") :: vs.toList.map(v => lit(v))), "x" -> col("code")), rule)._1
    assert(among("ABC-1", "XYZ-2") == Guaranteed && among("ABC-1", "nope") == NotGuaranteed && among("nope", "no") == Violated)
    assert(one(write("x" -> lit("nope")), rule)._1 == Violated && one(write("x" -> col("code")), rule)._1 == NotGuaranteed && one(write("x" -> opaque()), rule)._1 == NotStaticallyVerifiable)
    assert(judge(write("x" -> lit("ABC-1")), List(rule)).map(_.constraint) == List(s"MATCHES '$code'"))
  }

  test("a classified column's pattern is not said to be the contract's") {
    val rule = field("x", "string", pattern("^a")).copy(sensitivityTags = Set("pii"))
    assert(one(kept(Function("RLIKE", List(col("code"), lit("^a"))), "x" -> col("code")), rule) == (Guaranteed -> "the job lets it hold only texts that match a pattern of its own"))
  }

  // --- a range of dates ------------------------------------------------------------------------

  test("a range of dates: kept by a filter, each bound at its day; broken by a constant outside it") {
    val rule = field("x", "date", range("gte" -> "2024-01-01", "lt" -> "2025-01-01"))
    def from(op: String, day: String) = Comparison(op, col("day"), date(day))
    def both(a: Expr, b: Expr) = kept(BooleanExpr("AND", List(a, b)), "x" -> col("day"))
    assert(one(both(from(">=", "2024-01-01"), from("<", "2025-01-01")), rule) == (Guaranteed -> "the job lets it hold only dates >= 2024-01-01 and < 2025-01-01"))
    assert(one(both(from(">", "2023-12-31"), from("<=", "2024-12-31")), rule)._1 == Guaranteed, "the same days")
    assert(one(both(from(">", "2023-12-30"), from("<=", "2024-12-31")), rule)._1 == NotGuaranteed && one(both(from(">=", "2024-01-01"), from("<=", "2025-01-01")), rule)._1 == NotGuaranteed)
    assert(one(kept(from(">=", "2025-01-01"), "x" -> col("day")), rule)._1 == Violated)
    assert(one(write("x" -> date("2024-02-29")), rule)._1 == Guaranteed && one(write("x" -> date("2025-01-01")), rule)._1 == Violated)
    assert(one(write("x" -> choose(date("2024-02-29"), date("1900-01-01"))), rule)._1 == Violated && one(write("x" -> col("day")), rule)._1 == NotGuaranteed)
    assert(judge(write("x" -> col("day")), List(rule)).map(_.constraint) == List(">= 2024-01-01 and < 2025-01-01"))
    assert(judge(write("x" -> col("day")), List(field("x", "date", range("gt" -> "2024-01-01", "lte" -> "2024-06-30")))).map(_.constraint) == List("> 2024-01-01 and <= 2024-06-30"))
  }

  test("nothing of a classified date is shown") {
    val rule = field("x", "date", range("gte" -> "1900-01-01")).copy(sensitivityTags = Set("pii"))
    assert(one(kept(Comparison(">=", col("day"), date("1950-05-01")), "x" -> col("day")), rule) == (Guaranteed -> "the job lets it hold only a hidden range of dates"))
  }

  test("a fieldRange of two dates, from their ranges or from how one is worked out") {
    val fields = List(Field("a", "date"), field("b", "date", fieldRange("gte" -> "a")))
    def verdict(a: Expr, b: Expr) = { val List(r) = judge(write("a" -> a, "b" -> b), fields); r.verdict }
    assert(verdict(date("2024-01-01"), date("2024-01-02")) == Guaranteed && verdict(date("2024-01-02"), date("2024-01-02")) == Guaranteed && verdict(date("2024-01-03"), date("2024-01-02")) == Violated)
    assert(verdict(col("day"), Function("DATE_ADD", List(col("day"), lit(30)))) == Guaranteed && verdict(col("day"), Function("DATE_ADD", List(col("day"), lit(-1)))) == NotGuaranteed)
    val strict = List(Field("a", "date"), field("b", "date", fieldRange("gt" -> "a")))
    assert(judge(write("a" -> date("2024-01-02"), "b" -> date("2024-01-02")), strict).map(_.verdict) == List(Violated))
  }

  // --- unique ----------------------------------------------------------------------------------

  private val perCustomer = Aggregate(orders, List(col("customer"), col("day")), List(NamedExpr("customer", col("customer")), NamedExpr("day", col("day")), NamedExpr("n", AggregateCall("COUNT", lit(1)))))
  private def o(c: String) = ColumnReference(ColumnRef(c))

  test("unique: what the job groups by, all of it; never broken by design, only unproven") {
    val plan = out(perCustomer, "customer" -> o("customer"), "day" -> o("day"), "n" -> o("n"))
    def verdict(rule: FieldConstraint) = one(plan, field("customer", "string", rule))
    assert(verdict(unique("day")) == (Guaranteed -> "the job writes one row for each") && verdict(unique("n", "day"))._1 == Guaranteed)
    assert(verdict(unique()) == (NotGuaranteed -> "the job can write more than one row with the same value") && verdict(unique("n"))._1 == NotGuaranteed)
    assert(judge(plan, List(field("customer", "string", unique("day")))).map(_.constraint) == List("UNIQUE WITH (day)"))
    assert(judge(plan, List(field("customer", "string", unique()))).map(_.constraint) == List("UNIQUE"))
    assert(one(write("x" -> opaque(col("id"))), field("x", "string", unique()))._1 == NotStaticallyVerifiable)
    assert(one(write("x" -> Literal(null, "string")), field("x", "string", unique())) == (Guaranteed -> "it is null in every row, and a null breaks no rule"))
  }

  test("unique is not judged inside a struct") {
    val nested = Field("s", "struct", properties = List(field("id", "string", unique())))
    assert(one(out(perCustomer, "s" -> StructConstruct(List("id" -> o("customer")))), nested)._1 == NotStaticallyVerifiable)
  }

  test("unique that rests on an input's own key is the input's guarantee, naming the key") {
    def guarantor(plan: Plan, in: Field*) = { val List(r) = judge(plan, List(field("x", "long", unique())), in.toList); (r.verdict, r.guaranteedBy, r.inputs) }
    assert(guarantor(write("x" -> col("id")), field("id", "long", unique())) == ((Guaranteed, Some("input"), List("orders.id"))))
    assert(guarantor(write("x" -> col("id")), field("id", "long"), field("other", "long", unique()))._1 == NotGuaranteed)
    assert(guarantor(write("x" -> col("id")), field("id", "long", unique("line")))._1 == NotGuaranteed)
    val grouped = out(Aggregate(orders, List(col("id")), List(NamedExpr("id", col("id")))), "x" -> o("id"))
    assert(guarantor(grouped, field("id", "long", unique())) == ((Guaranteed, Some("job"), Nil)))
  }

  // --- as undeclared rules ---------------------------------------------------------------------

  test("undeclared: values kept out, a pattern, dates, and the key, each as a contract declares it") {
    assert(undeclared(kept(either(Comparison("!=", col("status"), lit("N/A")), isNull("status")), "x" -> col("status")), field("x", "string")) == List("x { type: noneOf, values: [\"N/A\"] }"))
    assert(undeclared(kept(either(Function("RLIKE", List(col("code"), lit("^[A-Z]+$"))), isNull("code")), "x" -> col("code")), field("x", "string")) == List("x { type: pattern, regex: \"^[A-Z]+$\" }"))
    val recent = kept(either(Comparison(">=", col("day"), date("2024-01-01")), isNull("day")), "x" -> col("day"))
    assert(undeclared(recent, field("x", "date")) == List("x { type: range, gte: \"2024-01-01\" }") && undeclared(recent, field("x", "timestamp")).isEmpty, "a range of dates is of a date")
    val plan = out(perCustomer, "n" -> o("n"), "customer" -> o("customer"), "day" -> o("day"))
    assert(undeclared(plan, field("n", "long", range("gte" -> 0)), field("customer", "string"), field("day", "date")) == List("n nullable: false", "customer { type: unique, with: [day] }"))
  }

  test("undeclared: values a range already rules out, or too many of them, are not listed") {
    def kinds(conditions: Expr*) = undeclared(kept(conditions.reduce((a, b) => BooleanExpr("AND", List(a, b))), "x" -> col("n")), Field("x", "long", nullable = false))
    assert(kinds(Comparison("!=", col("n"), lit(-1)), Comparison(">", col("n"), lit(0))) == List("x { type: range, gte: 1 }"))
    assert(kinds(Comparison("!=", col("n"), lit(5)), Comparison(">", col("n"), lit(0))) == List("x { type: range, gte: 1 }", "x { type: noneOf, values: [5] }"))
    def without(n: Int) = kinds((1 to n).map(i => Comparison("!=", col("n"), lit(i * 7)): Expr): _*)
    assert(without(20).size == 1 && without(21).isEmpty)
  }

  test("undeclared: a classified column's values and pattern are not listed, its being a key is; a declared key is not listed again") {
    val plan = out(Aggregate(Filter(orders, Comparison("!=", col("email"), lit("x"))), List(col("email")), List(NamedExpr("email", col("email")))), "email" -> o("email"))
    val email = Field("email", "string", sensitivityTags = Set("pii"))
    assert(undeclared(plan, email) == List("email nullable: false", "email { type: unique }"))
    assert(undeclared(plan, email.copy(constraints = List(unique()))) == List("email nullable: false"))
    assert(undeclared(plan, email.copy(constraints = List(equalTo("x")))) == List("email nullable: false", "email { type: unique }"), "one value says nothing of how many rows")
  }

  test("undeclared: a key of more than five columns is not listed") {
    def keyed(n: Int) = {
      val names = (1 to n).map(i => s"k$i").toList
      undeclared(out(Aggregate(orders, names.map(col), names.map(k => NamedExpr(k, col(k)))), names.map(k => k -> o(k)): _*), names.map(k => Field(k, "string")): _*)
    }
    assert(keyed(5) == List("k1 { type: unique, with: [k2, k3, k4, k5] }") && keyed(6).isEmpty)
    assert(undeclared(Write(DatasetRef("out"), Limit(orders, 1)), Field("x", "string")).isEmpty, "one row at most is no key")
  }

  test("a draft that declares them is one its own write is guaranteed to meet, written out and read back") {
    val plan = out(Aggregate(Filter(orders, BooleanExpr("AND", List(Comparison("!=", col("customer"), lit("TEST")), Comparison("<", col("day"), date("2030-01-01")), Function("RLIKE", List(col("code"), lit("^\\d+$")))))),
      List(col("customer"), col("day"), col("code")), List("customer", "day", "code").map(c => NamedExpr(c, col(c)))), "customer" -> o("customer"), "day" -> o("day"), "code" -> o("code"))
    val draft = GuaranteedRules.declaredIn(contract(List(Field("customer", "string"), Field("day", "date"), Field("code", "string"))), plan)
    val read = ContractParser.parse(ContractParser.write(draft))
    val checked = ContractValidator.validate(read)
    assert(checked.isValid, checked)
    val verdicts = StaticDataQualityVerifier.verify(read, plan)
    assert(verdicts.map(_.constraint) == List("NOT NULL", "NOT IN (TEST)", "UNIQUE WITH (day, code)", "NOT NULL", "NOT NULL", "MATCHES '^\\d+$'") && verdicts.forall(_.verdict == Guaranteed), verdicts)
    // the date may be this run's own, so the draft leaves it for a person to add
    assert(GuaranteedRules.undeclared(read, PlanFacts.of(plan)).map(r => r.field -> r.rule) == List("day" -> "{ type: range, lt: \"2030-01-01\" }"))
  }

  test("a rule whose constants may be one run's own, or carry a credential, does not last") {
    import scala.collection.JavaConverters._
    def lasts(kind: String, properties: (String, Any)*) = GuaranteedRules.lasts(FieldConstraint(kind, properties.toMap))
    assert(lasts("equals", "value" -> "EU") && lasts("range", "gte" -> 0L, "lt" -> 100L) && lasts("oneOf", "values" -> List("a", "b").asJava) && lasts("length", "max" -> 10))
    assert(!lasts("equals", "value" -> "2026-12-31") && !lasts("range", "gte" -> 0L, "lt" -> 1767225600L) && !lasts("oneOf", "values" -> List("a", "2026-12-31").asJava))
    assert(!lasts("equals", "value" -> "https://u:p@host/x"))
    assert(lasts("unique", "with" -> List("run_2026-12-31").asJava), "the names of columns, which are the same every run")
  }
}
