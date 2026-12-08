// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.crosscheck

import org.scalatest.funsuite.AnyFunSuite

/** `columnLineage.datasetLineageEnabled=false` (docs/OPENLINEAGE.md, section 2.4), on real Spark jobs: the columns that
  * shape the whole output (a filter's, a join's, a grouping's, a sort's), which DataHub's converter ignores where Invaract
  * puts them by default (the column lineage facet's `dataset` list), are given to every output column, and so reach
  * DataHub as upstreams of each, with their transformation type. Each job runs with Invaract, openlineage-spark and
  * DataHub's agent capturing it, every one of them with its setting of that name `false` (the agent reads
  * openlineage-spark's): Invaract's events, put through DataHub's converter as `LineageCrossCheckSpec` puts them, are held
  * to the same lineage as DataHub's agent's, and Invaract to openlineage-spark, on the jobs they agree on by default. */
class DataHubIndirectSpec extends AnyFunSuite {
  private lazy val fixture = Fixture.create()

  /** Each job's output columns, and the sources that shape its whole output with their type, as the baseline has them
    * (`* <~` lines of crosscheck-baseline.txt). */
  private val expected: List[(String, List[String], List[(String, String, String)])] = List(
    ("filter", List("id"), List(("orders", "amount", "FILTER"))),
    ("inner-join", List("amount", "id", "name"), List(("customers", "customer_id", "JOIN"), ("orders", "customer_id", "JOIN"))),
    ("group-by", List("customer_id", "n", "top", "total"), List(("orders", "customer_id", "GROUP_BY"))),
    ("sort-limit", List("id"), List(("orders", "amount", "SORT")))
  )

  /** The jobs Invaract agrees with openlineage-spark on by default (inner-join differs: openlineage-spark also reports
    * the optimizer's isnotnull filter on the join keys). */
  private val agreeWithOpenLineageSpark = Set("filter", "group-by", "sort-limit")

  for ((id, columns, shaping) <- expected) test(s"$id: every output column has the columns that shape the output, in DataHub as in Invaract's events") {
    val job = Corpus.jobs.find(_.id == id).get
    val observed = Harness.run(job, fixture, perColumnIndirect = true)
    assert(observed.refused.isEmpty)
    val in = Harness.slashes(fixture.root.resolve("inputs"))
    def ds(input: String) = Ds("file", s"$in/$input")

    // Invaract's own events: on each column, none for the whole output
    assert(observed.invaract.indirect.keySet.forall(_.field.isDefined), s"no whole-output lineage: ${observed.invaract.indirect.keySet}")
    for (c <- columns; (input, source, kind) <- shaping) {
      val edge = Indirect(Some(c), ds(input), source)
      assert(observed.invaract.indirect.get(edge).exists(_.contains(s"INDIRECT/$kind")), s"$edge in ${observed.invaract.indirect}")
    }

    // as DataHub ingests them: an upstream of each column, with its type among the column's operations
    val inDataHub = observed.invaractInDataHub
    for (c <- columns; (input, source, kind) <- shaping) {
      val edge = Direct(c, Ds("file", s"$in/$input"), source)
      assert(inDataHub.direct.get(edge).exists(_.contains(s"INDIRECT:$kind")), s"$edge in ${inDataHub.direct}")
    }

    // the same in DataHub as DataHub's own agent with openlineage-spark's setting of the same name
    assert(Comparison.against(Reference.DataHub, observed, in).isEmpty, Comparison.against(Reference.DataHub, observed, in).mkString("\n"))
    if (agreeWithOpenLineageSpark(id))
      assert(Comparison.against(Reference.OpenLineageSpark, observed, in).isEmpty, Comparison.against(Reference.OpenLineageSpark, observed, in).mkString("\n"))
  }
}
