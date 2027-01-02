// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.LogicalSchema
import com.invaract.ir.{ColumnRef, ColumnReference, Lineage, NamedExpr, Plan, Project, Read, Union, Write}

import java.util.Locale

/** Which columns of its inputs a write needs, so that a draft requires those and no others: a team upstream that drops a column this
  * job does not use has not broken it.
  *
  * A column is needed when the plan shows it reaching an output column, or deciding which rows there are (a filter, a join, a grouping,
  * a sort, a window, an exploded list). Where the plan does not show what is done with an input (it is read beneath a step Invaract
  * cannot see into, or not in the plan at all, as with a Python job, whose code is no plan), a column is needed when the output has one
  * of its name. One that is used there some other way is then not required; but a job that asks for a column that is gone fails by
  * itself, before it writes, and one that copies all it reads leaves it out of its output, where it is required.
  *
  * Names are compared ignoring case, and one that could be of several inputs is needed of each: a column is required too often rather
  * than too seldom.
  *
  * @param inputs each read's location and columns, as `ContractInference.infer` is given them
  */
private[verification] final class ColumnUse(plan: Plan, inputs: List[(String, LogicalSchema)], output: LogicalSchema) {
  private def place(location: String): String = StructuralVerifier.normalizeLocation(location)
  private def key(column: String): String = column.toLowerCase(Locale.ROOT)

  private val facts = PlanFacts.of(plan)
  private val columnsAt: Map[String, Set[String]] =
    inputs.groupBy(i => place(i._1)).map { case (at, reads) => at -> reads.flatMap(_._2.fields.map(_.name)).toSet }

  /** Every column that reaches one `plan` gives, or decides its rows. */
  private def reaching(plan: Plan): (Set[String], Set[ColumnRef]) = {
    val found = Lineage.traceDetailed(plan, (read: Read) => columnsAt.get(place(read.dataset.location)))
    found.columns.map(c => key(c.lineage.output.name)).toSet ->
      (found.columns.flatMap(c => c.lineage.sources ++ c.indirect.map(_.source)) ++ found.indirect.map(_.source)).toSet
  }

  private val used: Set[ColumnRef] = {
    val query = plan match {
      case write: Write => write.input
      case other        => other
    }
    val (given, sources) = reaching(query)
    // a plan that passes a read's columns on without naming them gives none: each is asked for by its name
    val passedOn = output.fields.map(_.name).filterNot(name => given(key(name))).map(name => NamedExpr(name, ColumnReference(ColumnRef(name))))
    val asked = (if (passedOn.isEmpty) Nil else List(Project(query, passedOn))) ++
      facts.generates.map(g => Project(g.input, List(NamedExpr("generated", g.generator))))
    sources ++ asked.flatMap(reaching(_)._2)
  }

  private val readAt: Set[String] = facts.reads.map(r => place(r.dataset.location)).toSet
  private val (placed, unplaced) = {
    val named = used.toList.map(ref => ref.qualifier.map(q => place(facts.locationResolver(q))).filter(readAt) -> key(ref.name))
    (named.collect { case (Some(at), name) => at -> name }.toSet, named.collect { case (None, name) => name }.toSet)
  }

  /** The reads whose every use the plan shows. */
  private val inSight: Set[String] = readAt -- PlanFacts.of(Union(facts.unknownPlans ++ facts.opaqueProjects)).reads.map(r => place(r.dataset.location))
  private val written: Set[String] = output.fields.map(f => key(f.name)).toSet

  def needs(location: String, column: String): Boolean = {
    val at = place(location)
    val name = key(column)
    placed(at -> name) || unplaced(name) || (!inSight(at) && written(name))
  }
}
