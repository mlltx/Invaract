// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** A fingerprint's cost grows with the plan, not with its square (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md,
  * "Performance"): a table of 20,000 columns, joined and projected, every column resolved by name and canonicalised
  * through the trampoline. The bound is loose - many times what it takes, even instrumented - and far below what the
  * quadratic walks took (a scan of every column per reference, a trampoline continuation one deeper per element, a
  * `String.format` per hashed byte: minutes for this plan). */
class ScaleSpec extends AnyFunSuite {
  private val width = 20000

  test("the fingerprint of a 20,000-column join and projection is computed in linear time, and is the same twice") {
    def col(name: String, scope: String) = ColumnReference(ColumnRef(name, Some(scope)))
    val joined = Join(Read(DatasetRef("in/a")), Read(DatasetRef("in/b")), JoinType.Inner, Some(Comparison("=", col("k0", "in/a"), col("j0", "in/b"))))
    val plan = Write(DatasetRef("out"), Project(Filter(joined, Comparison(">", col("k1", "in/a"), Literal(0, "integer"))),
      (0 until width).map(i => NamedExpr(s"out$i", Arithmetic("+", List(Arithmetic("*", List(col(s"K$i", "in/a"), Literal(2, "integer"))), col(s"j$i", "in/b"))))).toList), None, None)
    val start = System.nanoTime()
    val fp = TransformationFingerprinter.fingerprint(plan)
    val took = (System.nanoTime() - start) / 1e9
    assert(fp.outputs.size == width)
    assert(fp.outputs("out0").expression != fp.outputs("out1").expression)
    assert(took < 60, s"took $took s")
    assert(TransformationFingerprinter.fingerprint(plan) == fp)
  }
}
