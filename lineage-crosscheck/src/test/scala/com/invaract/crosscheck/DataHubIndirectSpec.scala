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
    val observed = Harness.run(Corpus.jobs.find(_.id == id).get, fixture, perColumnIndirect = true)
    assert(observed.refused.isEmpty)
    // Invaract's own events: on each column, none for the whole output
    assert(observed.invaract.indirect.keySet.forall(_.field.isDefined), s"no whole-output lineage: ${observed.invaract.indirect.keySet}")
    for (c <- columns; (input, source, kind) <- shaping) {
      val ds = Ds("file", fixture.at(input))
      val indirect = Indirect(Some(c), ds, source)
      assert(observed.invaract.indirect.get(indirect).exists(_.contains(s"INDIRECT/$kind")), s"$indirect in ${observed.invaract.indirect}")
      // as DataHub ingests them: an upstream of each column, its type among the column's operations
      val upstream = Direct(c, ds, source)
      assert(observed.invaractInDataHub.direct.get(upstream).exists(_.contains(s"INDIRECT:$kind")), s"$upstream in ${observed.invaractInDataHub.direct}")
    }

    // the same in DataHub as DataHub's own agent with openlineage-spark's setting of the same name, and the same as
    // openlineage-spark; on a join, but for the isnotnull filter Spark's optimizer adds on its keys, which
    // openlineage-spark, and so the agent, also report (the corpus's note on inner-join)
    val in = Harness.slashes(fixture.root.resolve("inputs"))
    if (agreeWithOpenLineageSpark(id)) {
      assert(Comparison.against(Reference.DataHub, observed, in).isEmpty, Comparison.against(Reference.DataHub, observed, in).mkString("\n"))
      assert(Comparison.against(Reference.OpenLineageSpark, observed, in).isEmpty, Comparison.against(Reference.OpenLineageSpark, observed, in).mkString("\n"))
    } else {
      val (ours, theirs) = (observed.invaractInDataHub, observed.dataHub)
      assert((ours.inputs, ours.output, ours.direct.keySet) == ((theirs.inputs, theirs.output, theirs.direct.keySet)))
      assert(ours.direct.forall { case (edge, ops) => theirs.direct(edge) -- ops == Set("INDIRECT:FILTER") && ops.subsetOf(theirs.direct(edge)) },
        s"Invaract ${ours.direct}, the agent ${theirs.direct}")
    }
  }
}
