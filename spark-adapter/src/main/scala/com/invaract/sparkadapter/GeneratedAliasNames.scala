// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** The names `SparkPlanAdapter` gives the aliases Spark's analyzer adds of its own, so that no name it translates
  * carries Spark's expression ids. */
private[sparkadapter] object GeneratedAliasNames {
  /** Spark's expression id as an expression's `toString` writes it after a column's name: `#431`, with `L` after a long
    * column's and `-T<ms>ms` after an event-time column's (`amount#12L`, `ts#3-T60000ms`). */
  private val ExprIdMarker = "#(\\d+)L?(?:-T\\d+ms)?".r

  /** The names to give the aliases Spark's analyzer adds of its own, keyed by the alias's expression id.
    *
    * The analyzer names an alias it adds by its expression's `toString`: an aggregate that `HAVING` or `ORDER BY` uses
    * but the query does not select becomes `max(status#431) AS max(status#431)`. `#431` is the column's expression id,
    * which Spark numbers from one counter for the whole JVM, so the same query gets another name each time it is
    * analyzed after other queries; a fingerprint, which hashes column names, was then never the same twice. Each such
    * alias is named as its expression reads without the ids (`max(status)`); when two of one plan would have the same
    * name (two `status` columns of a join), they are told apart by their order in the plan (`max(status)#0`,
    * `max(status)#1`, as `SparkPlanAdapter.disambiguateByKey` numbers reads), which is the same for the same query. An alias is the analyzer's when every id in its name is
    * the id of a column its own expression reads: a name a job chose does not carry Spark's ids of its own columns. Or
    * when its name is what its expression reads as, whatever the ids: in a query that reads a table twice (a subquery, a
    * self-join) the analyzer gives one read's columns new ids, and leaves the old ones in the names it made before. */
  def of(plan: LogicalPlan): Map[Long, String] = {
    val named = scala.collection.mutable.LinkedHashMap.empty[Long, String]
    plan.collectWithSubqueries { case node => node }.foreach(_.expressions.foreach(_.foreach {
      case a: Alias if !named.contains(a.exprId.id) && isGeneratedName(a) => named(a.exprId.id) = withoutIds(a.name)
      case _ =>
    }))
    SparkPlanAdapter.disambiguateByKey(named.toSeq.map { case (id, name) => name -> Seq(id) })
  }

  private def isGeneratedName(a: Alias): Boolean = {
    val ids = ExprIdMarker.findAllMatchIn(a.name).map(_.group(1).toLong).toSet
    ids.nonEmpty && (ids.subsetOf(a.child.references.map(_.exprId.id).toSet) || withoutIds(a.name) == withoutIds(a.child.toString))
  }

  private def withoutIds(text: String): String = ExprIdMarker.replaceAllIn(text, "")
}
