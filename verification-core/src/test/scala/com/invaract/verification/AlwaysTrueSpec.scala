// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

class AlwaysTrueSpec extends AnyFunSuite {

  private def int(v: Int) = Literal(v, "integer")
  private def text(v: String) = Literal(v, "string")
  private def eq(l: Expr, r: Expr) = Comparison("=", l, r)
  private def and(es: Expr*) = BooleanExpr("AND", es.toList)
  private def or(es: Expr*) = BooleanExpr("OR", es.toList)
  private def not(e: Expr) = BooleanExpr("NOT", List(e))
  private val yes = Literal(true, "boolean")
  private val no = Literal(false, "boolean")
  private val id = ColumnReference(ColumnRef("id", Some("t")))
  private val byRow = Comparison(">", id, int(5))
  private val nothing = Literal(null, "boolean")

  private def always(e: Expr): Unit = assert(AlwaysTrue.holds(e), e)
  /** Neither always true nor always false: a `NOT` of it is not always true either. */
  private def undecided(e: Expr): Unit = assert(!AlwaysTrue.holds(e) && !AlwaysTrue.holds(not(e)), e)
  private def never(e: Expr): Unit = assert(!AlwaysTrue.holds(e) && AlwaysTrue.holds(not(e)), e)

  test("constants: true is, false is not, NULL is neither") {
    always(yes)
    never(no)
    undecided(nothing)
    undecided(byRow)
    undecided(Function("ISNOTNULL", List(id)))
  }

  test("AND, OR and NOT combine what is known: one decisive operand settles it, otherwise every operand must be known") {
    always(and(yes, yes)); never(and(yes, no)); undecided(and(yes, byRow)); never(and(byRow, no))
    always(or(no, yes)); never(or(no, no)); undecided(or(no, byRow)); always(or(byRow, yes))
    always(not(no)); never(not(yes)); always(not(not(yes)))
    undecided(and(yes, nothing)); undecided(or(no, nothing))
  }

  test("numbers compare by value, each operator on both sides of equal") {
    val truths = Map("=" -> (false, true, false), "<=>" -> (false, true, false), "!=" -> (true, false, true),
      "<" -> (true, false, false), "<=" -> (true, true, false), ">" -> (false, false, true), ">=" -> (false, true, true))
    truths.foreach { case (operator, (less, same, more)) =>
      List(1 -> less, 2 -> same, 3 -> more).foreach { case (left, expected) =>
        val c = Comparison(operator, int(left), int(2))
        if (expected) always(c) else never(c)
      }
    }
    undecided(Comparison("~", int(1), int(1)))
  }

  test("every numeric type is a number, whatever class the engine holds it in; NaN, a NULL and a date are not") {
    List("byte", "short", "integer", "long", "float", "double", "decimal").foreach(t => always(eq(Literal(7, t), int(7))))
    always(eq(Literal(new Object { override def toString = "1.50" }, "decimal"), Literal(1.5, "double")))
    undecided(eq(Literal(Double.NaN, "double"), Literal(Double.NaN, "double")))
    undecided(eq(Literal(null, "integer"), Literal(null, "integer")))
    undecided(eq(Literal(19000, "date"), Literal(19000, "date")))
  }

  test("text is compared for equality only") {
    always(eq(text("a"), text("a"))); never(eq(text("a"), text("b")))
    always(Comparison("<=>", text("a"), text("a"))); never(Comparison("<=>", text("a"), text("b")))
    always(Comparison("!=", text("a"), text("b"))); never(Comparison("!=", text("a"), text("a")))
    undecided(Comparison("<", text("a"), text("b")))
    undecided(eq(text("1"), int(1)))
    undecided(eq(Literal("a", "binary"), text("a"))); undecided(eq(text("a"), Literal("a", "binary")))
  }

  test("a cast is seen through only where the type cast to holds the value exactly") {
    def cast(e: Expr, t: String) = eq(Cast(e, t), e)
    List("int", "integer", "bigint", "long", "double", "decimal", "decimal(1,0)", "decimal(10,0)", "decimal(11,1)", "decimal(3, 2)").foreach(t => always(cast(int(1), t)))
    List("tinyint", "smallint", "float", "string", "boolean").foreach(t => undecided(cast(int(1), t)))
    // too big for the type
    always(cast(int(99), "decimal(2,0)")); undecided(cast(int(100), "decimal(2,0)")); undecided(cast(int(100), "decimal(4,2)")); always(cast(int(100), "decimal(5,2)"))
    val pastInt = Literal(Int.MaxValue + 1L, "long")
    undecided(cast(pastInt, "int")); undecided(cast(pastInt, "double")); always(cast(pastInt, "bigint"))
    undecided(cast(Literal(BigDecimal(Long.MaxValue) + 1, "decimal"), "bigint"))
    // or with more decimals than it keeps
    val half = Literal(1.5, "double")
    undecided(cast(half, "int")); undecided(cast(half, "bigint")); undecided(cast(half, "decimal(10,0)")); always(cast(half, "decimal(2,1)"))
    undecided(cast(text("1"), "int"))
    // 1 = 1.0, as Spark writes it
    always(eq(Cast(Cast(int(1), "decimal(1,0)"), "decimal(2,1)"), Literal(BigDecimal("1.0"), "decimal")))
  }

  test("a column is null-safely equal to itself; plainly equal only where it is not null") {
    always(Comparison("<=>", id, id))
    undecided(eq(id, id))
    undecided(Comparison("<=>", id, ColumnReference(ColumnRef("other", Some("t")))))
    undecided(Comparison("<=>", id, int(1)))
  }
}
