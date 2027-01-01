// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract._
import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** What a static data-quality verdict says besides itself: why, and whose guarantee it is. */
class EvidenceSpec extends AnyFunSuite {
  import DataQualityRulesFixture._

  private def results(out: List[Field], columns: (String, Expr)*)(implicit in: List[Field] = Nil): List[DataQualityCheckResult] =
    StaticDataQualityVerifier.verifyWithEvidence(contract(out, in), PlanFacts.of(write(columns: _*)))

  private def reason(field: Field, value: Expr)(implicit in: List[Field] = Nil): String = {
    val List(result) = results(List(field), field.name -> value)
    result.reason.get
  }

  test("a violated rule names the constant the job writes, a text by its length alone unless the rule itself names it") {
    assert(reason(field("x", "long", range("gte" -> 0)), lit(-1)) == "the job writes -1")
    assert(reason(field("x", "string", oneOf("A", "B")), choose(lit("A"), lit("secret"))) == "the job writes a hidden text of 6 characters")
    assert(reason(field("x", "string", length("exact" -> 2)), choose(lit("abc"), lit("de"))) == "the job writes a hidden text of 3 characters")
    assert(reason(field("x", "boolean", equalTo(true)), lit(false)) == "the job writes false")
    assert(reason(field("x", "long", oneOf(1, 2)), choose(lit(4), lit(3))) == "the job writes 3, 4")
  }

  test("a rule no value can meet says what the values are held to") {
    val negative = Filter(orders, Comparison("<", col("amount"), lit(0)))
    val plan = Write(DatasetRef("out"), Project(negative, List(NamedExpr("amount", col("amount")))))
    val List(result) = StaticDataQualityVerifier.verifyWithEvidence(contract(List(field("amount", "double", range("gte" -> 0)))), PlanFacts.of(plan))
    assert(result.verdict == DataQualityVerdict.Violated && result.reason.contains("the job lets it hold only values < 0"))
  }

  test("a guaranteed or unproven rule says what the job lets the field hold") {
    assert(reason(field("x", "string", oneOf("A", "B", "C")), choose(lit("A"), lit("B"))) == "the job lets it hold only one of: A, B")
    assert(reason(field("x", "string", equalTo("A")), lit("A")) == "the job lets it hold only A")
    assert(reason(field("x", "double", range("gte" -> 0, "lte" -> 9)), Function("GREATEST", List(col("amount"), lit(0)))) == "the job lets it hold only values >= 0")
    assert(reason(field("x", "string", length("max" -> 3)), Function("SUBSTRING", List(col("code"), lit(1), lit(3)))) == "the job lets it hold only texts of LENGTH <= 3")
    assert(reason(field("x", "double", range("gte" -> 0)), col("amount")) == "nothing in the job limits its values")
    assert(reason(field("x", "double", range("gte" -> 0)), opaque(col("amount"))) == "it comes from something Invaract does not look inside, such as a UDF")
    assert(reason(field("x", "double", range("gte" -> 0)), Literal(null, "double")) == "it is null in every row, and a null breaks no rule")
  }

  test("a number is shown as people write it, whatever its scale") {
    def bounded(low: String, high: String) = Function("LEAST", List(Function("GREATEST", List(col("amount"), Literal(BigDecimal(low), "decimal"))), Literal(BigDecimal(high), "decimal")))
    assert(reason(field("x", "decimal(10,2)", range("gte" -> 0)), bounded("0.00", "100.00")) == "the job lets it hold only values >= 0 and <= 100")
    assert(reason(field("x", "decimal(10,2)", equalTo(1)), Literal(BigDecimal("2.50"), "decimal")) == "the job writes 2.5")
    val strict = Filter(Filter(orders, Comparison(">", col("amount"), lit(1))), Comparison("<", col("amount"), lit(9)))
    val List(r) = StaticDataQualityVerifier.verifyWithEvidence(contract(List(field("amount", "double", range("gte" -> 0)))),
      PlanFacts.of(Write(DatasetRef("out"), Project(strict, List(NamedExpr("amount", col("amount")))))))
    assert(r.reason.contains("the job lets it hold only values > 1 and < 9"))
  }

  test("nullable: false says whether a row can be null") {
    def required(value: Expr) = reason(Field("x", "long", nullable = false), value)
    assert(required(lit(1)) == "no row the job writes leaves it null" && required(col("amount")) == "it can be null")
    assert(required(Literal(null, "long")) == "it is null in every row" && required(opaque()).startsWith("it comes from something"))
  }

  test("a rule between two fields says how the job relates them") {
    val fields = List(field("a", "long"), field("b", "long", FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "a"))))
    def why(a: Expr, b: Expr) = results(fields, "a" -> a, "b" -> b).map(r => r.verdict.toString -> r.reason.get)
    assert(why(lit(1), lit(2)) == List("Guaranteed" -> "the job compares the two fields, works one out from the other, or keeps their ranges apart"))
    assert(why(lit(3), lit(2)) == List("Violated" -> "the ranges of the two fields rule it out"))
    assert(why(col("amount"), lit(2)) == List("NotGuaranteed" -> "nothing in the job relates the two fields"))
    assert(why(opaque(), lit(2)) == List("NotStaticallyVerifiable" -> "it comes from something Invaract does not look inside, such as a UDF"))
  }

  test("nothing of a classified column's values is shown, whether the output says so or the input it is made from") {
    val tagged = field("x", "long", range("gte" -> 0)).copy(sensitivityTags = Set("pii"))
    assert(reason(tagged, lit(-1)) == "the job writes a hidden value")
    assert(reason(tagged, Function("GREATEST", List(col("amount"), lit(5)))) == "the job lets it hold only a hidden range")
    assert(reason(field("x", "string", oneOf("A", "B")).copy(sensitivityTags = Set("pii")), lit("A")) == "the job lets it hold only a hidden value")
    val in = List(Field("amount", "double", sensitivityTags = Set("pii")))
    assert(reason(field("x", "double", range("gte" -> 0)), Function("GREATEST", List(col("amount"), lit(5))))(in) == "the job lets it hold only a hidden range")
    assert(reason(field("x", "double", range("gte" -> 0)), lit(5))(in) == "the job lets it hold only 5", "not made from the classified column")
    // one tagged column among others, and among inputs that have none
    val amount = Field("amount", "double", sensitivityTags = Set("pii"))
    val notNegative = field("x", "double", range("gte" -> 0))
    val value = Function("GREATEST", List(col("amount"), lit(5)))
    assert(reason(notNegative, value)(List(Field("code", "string"), amount)) == "the job lets it hold only a hidden range")
    val one = contract(List(notNegative), List(Field("code", "string"), amount))
    val plain = Dataset("plain", "raw.plain", None, Schema(List(Field("id", "long"))))
    List(plain :: one.inputs, one.inputs :+ plain).foreach { inputs =>
      assert(StaticDataQualityVerifier.verifyWithEvidence(one.copy(inputs = inputs), PlanFacts.of(write("x" -> value))).flatMap(_.reason) == List("the job lets it hold only a hidden range"))
    }
  }

  test("a classified column stays hidden in whatever case its name is written, and when the tag is on a field inside it") {
    val pii = Set("pii")
    val hidden = "the job lets it hold only a hidden range"
    val x = field("x", "double", range("gte" -> 0))
    def atLeastFive(e: Expr) = Function("GREATEST", List(e, lit(5)))
    def written(as: String, e: Expr, in: Field, out: Field = x) =
      StaticDataQualityVerifier.verifyWithEvidence(contract(List(out), List(in)), PlanFacts.of(write(as -> atLeastFive(e)))).flatMap(_.reason)
    val amount = Field("amount", "double", sensitivityTags = pii)
    assert(written("x", col("AMOUNT"), amount) == List(hidden), "the code's spelling of the input column")
    assert(written("X", col("amount"), amount) == List(hidden), "the code's spelling of the output column")
    assert(written("X", col("plain"), Field("plain", "double"), x.copy(sensitivityTags = pii)) == List(hidden), "the contract tags the output itself")
    val who = Field("who", "struct", properties = List(Field("salary", "double", sensitivityTags = pii), Field("age", "double")))
    assert(written("x", StructField(col("who"), "salary"), who) == List(hidden))
    assert(written("x", StructField(col("who"), "age"), who) == List("the job lets it hold only values >= 5"), "another field of the same struct")
    assert(GuaranteedRules.undeclared(contract(List(Field("x", "double")), List(amount)), PlanFacts.of(write("x" -> atLeastFive(col("AMOUNT"))))).map(_.rule) == List("nullable: false"))
  }

  test("a constraint of a type nothing checks has no reason") {
    val List(result) = results(List(field("x", "string", FieldConstraint("freshness", Map("within" -> "1d")))), "x" -> lit("a"))
    assert(result.reason.isEmpty && result.guaranteedBy.isEmpty)
  }

  test("a guarantee is the job's when its code ensures it with nothing trusted of an input, and otherwise the input's, naming the columns") {
    implicit val in: List[Field] = List(field("amount", "double", range("gte" -> 0)), field("other", "double", range("gte" -> 0)), Field("code", "string"))
    val wanted = field("x", "double", range("gte" -> 0))
    def by(value: Expr) = { val List(r) = results(List(wanted), "x" -> value); (r.verdict.toString, r.guaranteedBy, r.inputs) }
    assert(by(Function("ABS", List(col("amount")))) == (("Guaranteed", Some("job"), Nil)))
    assert(by(col("amount")) == (("Guaranteed", Some("input"), List("orders.amount"))))
    assert(by(Arithmetic("+", List(col("amount"), col("other")))) == (("Guaranteed", Some("input"), List("orders.amount", "orders.other"))))
    assert(by(Function("COALESCE", List(col("amount"), Function("ABS", List(col("free")))))) == (("Guaranteed", Some("input"), List("orders.amount"))))
    // `other` feeds the value too, and its rule is not needed: abs already does what it says
    assert(by(Function("COALESCE", List(Function("ABS", List(col("other"))), col("amount")))) == (("Guaranteed", Some("input"), List("orders.amount"))))
    // either would do, so neither can be singled out
    assert(by(Function("GREATEST", List(col("amount"), col("other")))) == (("Guaranteed", Some("input"), List("orders.amount", "orders.other"))))
    assert(by(col("free")) == (("NotGuaranteed", None, Nil)))
  }

  test("past twenty input columns with rules, each is named, not only those the guarantee needs") {
    def named(count: Int): List[String] = {
      val spare = (1 until count).map(i => f"c$i%02d").toList
      implicit val in: List[Field] = field("amount", "double", range("gte" -> 0)) :: spare.map(field(_, "double", range("gte" -> 0)))
      val value = Function("COALESCE", spare.map(c => Function("ABS", List(col(c)))) :+ col("amount"))
      results(List(field("x", "double", range("gte" -> 0))), "x" -> value).head.inputs
    }
    assert(named(20) == List("orders.amount") && named(21).size == 21)
  }

  test("whose guarantee it is takes a few analyses of the plan, however many columns have rules") {
    def ref(i: Int) = ColumnRef(f"c$i%04d", Some("in"))
    // each result rests on a column and the next one, as `c1 + c2` does: no two neighbours can be taken away together
    val columns = 1000
    val neighbours = (1 to columns).map(i => (s"f$i", ">= 0") -> Set(ref(i), ref(i % columns + 1))).toMap
    var passes = List.empty[Set[ColumnRef]]
    val needed = new StaticDataQualityVerifier.Needed(neighbours, without => { passes ::= without; neighbours.collect { case (k, cs) if (cs intersect without).isEmpty => k }.toSet })
    assert(needed.of("f7" -> ">= 0").toSet == Set(ref(7), ref(8)) && passes.size <= 3, passes.size)
    assert(passes.flatten.toSet.size == columns && passes.forall(p => neighbours.values.forall(cs => (cs intersect p).size <= 1)))
  }

  test("a result with one candidate, or more than there are analyses for, needs none: each is named") {
    def ref(i: Int) = ColumnRef(s"c$i", Some("in"))
    val many = (1 to 30).map(ref).toSet
    val needed = new StaticDataQualityVerifier.Needed(Map(("one", "r") -> Set(ref(99)), ("many", "r") -> many), _ => fail("nothing to find out"))
    assert(needed.of("one" -> "r") == List(ref(99)) && needed.of("many" -> "r").toSet == many && needed.of("unknown" -> "r").isEmpty)
    // one column more than there are passes, each pair of them together in some result: the last is tried by none
    val all = (1 to StaticDataQualityVerifier.MostPasses + 1).map(ref)
    val pairs = (for (a <- all; b <- all if a.name < b.name) yield (s"${a.name}-${b.name}", "r") -> Set(a, b)).toMap
    var tried = 0
    val crowded = new StaticDataQualityVerifier.Needed(pairs, without => { tried += 1; pairs.collect { case (k, cs) if !cs.contains(all.head) || !without(all.head) => k }.toSet })
    val left = pairs.keys.toList.map(k => pairs(k) -> crowded.of(k).toSet)
    assert(tried == StaticDataQualityVerifier.MostPasses)
    assert(left.forall { case (cs, named) => named == cs || named == Set(all.head) } && left.exists(_._2 == Set(all.head)), left.take(3))
  }

  test("a rule between two fields rests on the inputs of both") {
    implicit val in: List[Field] = List(field("amount", "double", range("lte" -> 1)), field("other", "double", range("gte" -> 1)), field("free", "double", range("gte" -> 1)))
    val fields = List(field("a", "double"), field("b", "double", FieldConstraint(FieldConstraintType.FieldRange, Map("gte" -> "a"))))
    val List(r) = results(fields, "a" -> col("amount"), "b" -> col("other"))
    assert(r.guaranteedBy.contains("input") && r.inputs == List("orders.amount", "orders.other"))
  }

  test("a result's JSON has the reason, the guarantor and the inputs only when there are any") {
    val bare = DataQualityCheckResult("x", ">= 0", DataQualityVerdict.NotGuaranteed)
    assert(bare.toMap == Map("field" -> "x", "constraint" -> ">= 0", "verdict" -> "NotGuaranteed"))
    assert(bare.copy(reason = Some("why"), guaranteedBy = Some("input"), inputs = List("orders.amount")).toMap ==
      bare.toMap ++ Map("reason" -> "why", "guaranteedBy" -> "input", "inputs" -> List("orders.amount")))
  }
}

/** One input, `orders`, and one output, `out`. */
object DataQualityRulesFixture {
  val orders: Plan = Read(DatasetRef("in/orders"))
  def col(name: String): Expr = ColumnReference(ColumnRef(name, Some("in/orders")))
  def lit(v: Any): Expr = Literal(v, v match { case _: String => "string"; case _: Boolean => "boolean"; case _: Double => "double"; case _ => "integer" })
  def choose(a: Expr, b: Expr): Expr = Conditional(List((Comparison(">", col("free"), lit(1)), a)), Some(b))

  def opaque(args: Expr*): Expr = UDF(Some("f"), args.toList)

  def field(name: String, fieldType: String, constraints: FieldConstraint*): Field = Field(name, fieldType, constraints = constraints.toList)
  def equalTo(v: Any): FieldConstraint = FieldConstraint(FieldConstraintType.Equals, Map("value" -> v))
  def oneOf(vs: Any*): FieldConstraint = FieldConstraint(FieldConstraintType.OneOf, Map("values" -> java.util.Arrays.asList(vs: _*)))
  def range(bounds: (String, Any)*): FieldConstraint = FieldConstraint(FieldConstraintType.Range, bounds.toMap)
  def length(bounds: (String, Any)*): FieldConstraint = FieldConstraint(FieldConstraintType.Length, bounds.toMap)

  def contract(out: List[Field], in: List[Field] = Nil): Contract =
    Contract("rules", ContractVersion(1, 0, 0), "active", List(Dataset("orders", "in/orders", None, Schema(in))), List(Dataset("out", "out", None, Schema(out))), Nil, Map.empty)
  def write(columns: (String, Expr)*): Plan = Write(DatasetRef("out"), Project(orders, columns.map { case (n, e) => NamedExpr(n, e) }.toList))
}
