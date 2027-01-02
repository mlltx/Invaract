// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractParser, LogicalField, LogicalSchema, LogicalType}
import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** Which columns of its inputs a draft requires: those its write is seen to use, and no others. Held here on plans built by hand;
  * `DryRunRoundTripSpec` (spark-adapter) holds it on real jobs. */
class ColumnUseSpec extends AnyFunSuite {
  private def columns(names: String*) = LogicalSchema(names.toList.map(LogicalField(_, LogicalType.LongType, nullable = true)))
  private val wide = columns("a", "b", "c", "d")
  private def read(at: String, alias: Option[String] = None) = Read(DatasetRef(at), alias)
  private def col(name: String, of: String*) = ColumnReference(ColumnRef(name, of.headOption))
  private def same(l: Expr, r: Expr) = Comparison("=", l, r)
  private val one = Literal(1L, "long")
  private def select(input: Plan, names: String*) = Project(input, names.toList.map(n => NamedExpr(n, col(n))))
  private def writing(input: Plan) = Write(DatasetRef("/out"), input, None, None)

  private def draft(input: Plan, output: Seq[String], inputs: (String, LogicalSchema)*): Contract =
    ContractInference.infer(InferredWrite("/out", None, None, columns(output: _*)), inputs.toList, writing(input))
  private def needed(c: Contract): List[String] = c.inputs.map(i => i.location.stripPrefix("/") + ":" + i.schema.fields.filter(_.required).map(_.name).mkString)

  test("a column is needed when it reaches the output, or decides its rows; the rest keep their type and are not required") {
    val t = read("/t")
    def of(input: Plan, output: String*) = needed(draft(input, output, "/t" -> wide))
    assert(of(select(t, "a"), "a") == List("t:a"))
    assert(of(Project(t, List(NamedExpr("z", Arithmetic("+", List(col("a"), col("c")))))), "z") == List("t:ac"))
    assert(of(select(Filter(t, same(col("b"), one)), "a"), "a") == List("t:ab"))
    assert(of(select(Sort(t, List(SortOrder(col("c")))), "a"), "a") == List("t:ac"))
    assert(of(Aggregate(t, List(col("d")), List(NamedExpr("n", AggregateCall("sum", col("a"))))), "n") == List("t:ad"))
    assert(of(select(Window(t, List(NamedExpr("rn", Function("row_number", Nil))), List(col("b")), List(SortOrder(col("c")))), "a", "rn"), "a", "rn") == List("t:abc"))
    assert(of(Project(t, List(NamedExpr("z", Conditional(List(same(col("b"), one) -> col("a")), None)))), "z") == List("t:ab"))
    // an exploded list decides how many rows there are, whether what it gives is kept or not
    assert(of(select(Generate(t, Function("explode", List(col("d"))), List("x")), "a"), "a") == List("t:ad"))
    assert(of(select(t, "a"), "a", "b") == List("t:a"), "an output column the plan does not give comes from no input")
    val fields = draft(select(t, "a"), Seq("a"), "/t" -> wide).inputs.head.schema.fields
    assert(fields.map(f => (f.name, f.fieldType, f.required, f.nullable)) == List(("a", "long", true, true), ("b", "long", false, true), ("c", "long", false, true), ("d", "long", false, true)))
    assert(draft(select(t, "a"), Seq("a"), "/t" -> wide).outputs.head.schema.fields.forall(_.required))
  }

  test("a plan that passes a read's columns on without naming them needs those the output has") {
    assert(needed(draft(read("/t"), Seq("a", "B"), "/t" -> wide)) == List("t:ab"))
    assert(needed(draft(Filter(read("/t"), same(col("d"), one)), Seq("a"), "/t" -> wide)) == List("t:ad"))
    assert(needed(draft(Union(List(read("/t"), read("/u"))), Seq("a"), "/t" -> wide, "/u" -> wide)) == List("t:a", "u:a"))
  }

  test("each input needs its own columns: told apart by alias, by which has the column, and not at all where the plan does not say") {
    val joined = Join(read("/t", Some("l")), read("/u", Some("r")), JoinType.Inner, Some(same(col("a", "l"), col("b", "r"))))
    assert(needed(draft(Project(joined, List(NamedExpr("c", col("c", "l")), NamedExpr("d", col("d", "r")))), Seq("c", "d"), "/t" -> wide, "/u" -> wide)) == List("t:ac", "u:bd"))
    val bare = Join(read("/t"), read("/u"), JoinType.Inner, Some(same(col("a"), col("x"))))
    assert(needed(draft(select(bare, "c"), Seq("c"), "/t" -> wide, "/u" -> columns("x", "y"))) == List("t:ac", "u:x"))
    // one alias for two places: either may be meant
    val unclear = Join(read("/t", Some("s")), read("/u", Some("s")), JoinType.Inner, Some(same(col("a", "s"), one)))
    assert(needed(draft(Project(unclear, List(NamedExpr("z", col("b", "s")))), Seq("z"), "/t" -> wide, "/u" -> wide)) == List("t:ab", "u:ab"))
    assert(needed(draft(select(read("file:/t"), "a"), Seq("a"), "/t" -> wide)) == List("t:a"))
  }

  test("where the plan does not show what becomes of an input, it needs the columns the output has too") {
    // beneath a step nobody can see into, which another input is not
    val hidden = Join(UnknownPlan("a function over rows", "MapPartitions", List(Filter(read("/t"), same(col("d"), one)))), read("/u", Some("u")), JoinType.Inner, Some(same(col("k"), col("b", "u"))))
    val seen = draft(Project(hidden, List(NamedExpr("a", col("a")), NamedExpr("C", col("c", "u")))), Seq("a", "C"), "/t" -> wide, "/u" -> columns("b", "c", "x"))
    assert(needed(seen) == List("t:acd", "u:bc"))
    // no plan of the job's code at all, as for a Python job
    assert(needed(draft(UnknownPlan("the job's code"), Seq("B", "z"), "/t" -> wide, "/u" -> columns("y"))) == List("t:b", "u:"))
    // what a database's own query computes names none of its tables' columns
    def queried(name: Option[String]) = Project(read("/t"), List(NamedExpr("a", UDF(name, Nil)), NamedExpr("z", UDF(None, List(col("c"))))))
    assert(needed(draft(queried(None), Seq("a", "z"), "/t" -> wide)) == List("t:ac"))
    assert(needed(draft(queried(Some("today")), Seq("a", "z"), "/t" -> wide)) == List("t:c"))
  }

  test("the plan that tells how inputs are used may be another than the write's, which says what the write is") {
    val plan = writing(select(read("/t"), "a", "b", "c", "d"))
    val inferred = ContractInference.infer(InferredWrite("/out", None, None, columns("a")), List("/t" -> wide), plan, usage = writing(select(read("/t"), "a")))
    assert(needed(inferred) == List("t:a"))
    assert(needed(ContractInference.infer(InferredWrite("/out", None, None, columns("a")), List("/t" -> wide), plan)) == List("t:abcd"))
  }

  test("several reads of one place, and several writes of one run, need what any of them does; two runs what both do") {
    val twice = Join(read("/in/2026-12-30", Some("l")), read("/in/2026-12-31", Some("r")), JoinType.Inner, Some(same(col("a", "l"), col("b", "r"))))
    val days = draft(Project(twice, List(NamedExpr("c", col("c", "r")))), Seq("c"), "/in/2026-12-30" -> wide, "/in/2026-12-31" -> wide)
    assert(needed(days) == List("in/{yyyy-MM-dd}:abc"))

    def writes(name: String) = draft(select(read("/t"), name), Seq(name), "/t" -> wide)
    def merged(runs: List[Contract]*) = needed(ContractParser.parse(DryRunSummary.merge(runs.toList, "j").yaml.get))
    assert(merged(List(writes("a"), writes("b"))) == List("t:ab"))
    assert(merged(List(writes("a")), List(writes("a"), writes("b"))) == List("t:a"))
  }

  test("a column one read of a place lacked is not required because another write needs it") {
    val narrow = columns("a")
    val both = draft(Union(List(read("/in/2026-12-30"), read("/in/2026-12-31"))), Seq("a", "b"), "/in/2026-12-30" -> narrow, "/in/2026-12-31" -> wide)
    assert(needed(both) == List("in/{yyyy-MM-dd}:a"))
    assert(both.inputs.head.description.exists(_.endsWith("Observed: not every read of it has 'b', 'c', 'd'.")), both.inputs.head.description)
    val other = draft(select(read("/in/2026-12-31"), "a", "b"), Seq("a", "b"), "/in/2026-12-31" -> wide)
    assert(needed(other) == List("in/{yyyy-MM-dd}:ab"))
    assert(needed(ContractParser.parse(DryRunSummary.merge(List(List(both, other)), "j").yaml.get)) == List("in/{yyyy-MM-dd}:a"))
  }
}
