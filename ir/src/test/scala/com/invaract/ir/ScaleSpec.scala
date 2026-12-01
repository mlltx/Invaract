// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** A walk's cost grows with the plan, not with its square: a projection of many columns, each looked up by name and
  * each walked through the trampoline once (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, "Performance"). The bound is
  * loose - many times what a linear walk takes, even under mutation testing's instrumented code - and far below what
  * the quadratic walks took (a scan of every column per reference, and a trampoline continuation one deeper per column:
  * over a minute for this plan). */
class ScaleSpec extends AnyFunSuite {
  private val width = 20000
  private val read = Read(DatasetRef("in"))
  private val wide = Project(Project(read, (0 until width).map(i => NamedExpr(s"c$i", ColumnReference(ColumnRef(s"k$i", Some("in"))))).toList),
    (0 until width).map(i => NamedExpr(s"out$i", Arithmetic("+", List(ColumnReference(ColumnRef(s"C$i")), Literal(i, "integer"))))).toList)

  private def seconds[A](f: => A): (A, Double) = { val t = System.nanoTime(); val a = f; (a, (System.nanoTime() - t) / 1e9) }

  test("a projection of 20,000 columns, each referring to one below it by another case, traces in linear time") {
    val (lineage, took) = seconds(Lineage.trace(wide))
    assert(lineage.size == width)
    assert(lineage.head.output.name == "out0" && lineage.last.output.name == s"out${width - 1}", "the columns in their order")
    assert(lineage(7).sources == Set(ColumnRef("k7", Some("in"))), "C7 means c7, which is k7")
    assert(took < 20, s"took $took s")
  }

  test("a projection of 20,000 columns, each referring to one below it, is analysed in linear time (names matched exactly)") {
    val exact = Project(Project(read, (0 until width).map(i => NamedExpr(s"c$i", ColumnReference(ColumnRef(s"k$i", Some("in"))))).toList),
      (0 until width).map(i => NamedExpr(s"out$i", ColumnReference(ColumnRef(s"c$i")))).toList)
    val axioms = Map(ColumnRef("k7", Some("in")) -> ColumnPropertyState.Unknown.copy(notNull = NullabilityFact.Proven))
    val (properties, took) = seconds(PropertyAnalysis.analyze(exact, axioms))
    assert(properties.size == width)
    assert(properties(7).state.notNull == NullabilityFact.Proven && properties(8).state.notNull == NullabilityFact.Unknown, "out7 is k7, through c7")
    assert(took < 20, s"took $took s")
  }
}
