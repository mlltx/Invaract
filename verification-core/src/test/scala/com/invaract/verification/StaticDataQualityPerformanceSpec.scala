// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** The static data-quality check runs on the job's driver before each write, so its cost has to grow with a table's width and a query's
  * depth, not with their product squared: a thousand columns, each with a rule on the input and on the output, through twenty steps. It takes
  * about a quarter of a second; before it did, twenty-three. The limit leaves room for a slow machine. */
class StaticDataQualityPerformanceSpec extends AnyFunSuite {
  import DataQualityRulesFixture._

  test("a thousand columns with rules, each resting on two inputs, take seconds at most") {
    val columns = (1 to 1000).toList
    def ruled(i: Int) = field(s"c$i", "double", range("gte" -> 0))
    val sums = Project(orders, columns.map(i => NamedExpr(s"c$i", Arithmetic("+", List(col(s"c$i"), col(s"c${i % 1000 + 1}"))))))
    val plan = (1 to 19).foldLeft(sums: Plan)((p, _) => Project(p, columns.map(i => NamedExpr(s"c$i", ColumnReference(ColumnRef(s"c$i"))))))
    val rules = contract(columns.map(ruled), columns.map(ruled))
    val facts = PlanFacts.of(Write(DatasetRef("out"), plan))

    StaticDataQualityVerifier.verifyWithEvidence(contract(List(ruled(1)), List(ruled(1), ruled(2))), facts) // the classes loaded
    val start = System.nanoTime
    val results = StaticDataQualityVerifier.verifyWithEvidence(rules, facts)
    val seconds = (System.nanoTime - start) / 1e9
    assert(results.size == 1000 && results.forall(r => r.guaranteedBy.contains("input") && r.inputs.size == 2), results.headOption)
    assert(seconds < 5, s"took $seconds s")
  }
}
