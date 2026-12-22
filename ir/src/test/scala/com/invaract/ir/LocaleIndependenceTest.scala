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
}
