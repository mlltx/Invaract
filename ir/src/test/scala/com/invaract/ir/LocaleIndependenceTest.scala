package com.invaract.ir

import java.util.Locale

import org.scalatest.funsuite.AnyFunSuite

/** What a plan means does not depend on the machine's language: under a Turkish default locale `"I".toLowerCase` is `ı`,
  * so a name with an `I` in it is only recognised when it is lowercased with a fixed locale.
  */
class LocaleIndependenceTest extends AnyFunSuite {

  private def inTurkish[A](body: => A): A = {
    val before = Locale.getDefault
    Locale.setDefault(new Locale("tr", "TR"))
    try {
      assert("I".toLowerCase != "i", "the default locale in force is not one that shows the difference")
      body
    } finally Locale.setDefault(before)
  }

  test("a numeric type name is recognised in any case whatever the machine's language") {
    assert(inTurkish(NumericLiterals.isNumeric("INTEGER")))
    assert(!inTurkish(NumericLiterals.isNumeric("STRING")))
  }

  test("an aggregate that reveals no value is recognised whatever the machine's language") {
    val read = Read(DatasetRef("in"), None)
    val plan = Aggregate(read, Nil, List(NamedExpr("n", AggregateCall("APPROX_COUNT_DISTINCT", ColumnReference(ColumnRef("card"))))))
    val here = Lineage.traceDetailed(plan)
    assert(inTurkish(Lineage.traceDetailed(plan)) == here)
  }

  test("a column, a day and a key are told by name whatever the machine's language, and a name that only folds alike proves nothing") {
    def column(name: String) = ColumnReference(ColumnRef(name))
    def one(name: String) = Comparison("=", column(name), Literal("1", "integer"))
    assert(inTurkish(ConstantValues.dayIn(Literal(1, "DATE"))).contains(BigDecimal(1)))
    assert(inTurkish(ConstantValues.dayIn(Cast(Literal("1970-01-02", "string"), "DATE", Some("string")))).contains(BigDecimal(1)))

    val input = Project(Read(DatasetRef("in"), None), List(NamedExpr("ID", column("ID")), NamedExpr("x", column("x"))))
    def first(name: String) = Window(input, List(NamedExpr(name, Function("ROW_NUMBER", Nil))), List(column("id")))
    def key(plan: Plan) = new PropertyAnalysis.Analysis(plan, Map.empty).uniqueKey(List("ID"))
    assert(inTurkish(key(Filter(first("PICK"), one("pick")))).contains(Set("ID")))
    assert(key(Filter(Window(first("pick"), List(NamedExpr("p\u0131ck", Function("RANK", Nil))), Nil), one("pick"))).isEmpty)
  }
}
