package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.analysis.{SQLFunctionNode, SQLScalarFunction}
import org.apache.spark.sql.catalyst.expressions.{Between, CommonExpressionRef, Expression, With}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** What a function written in SQL does (`CREATE FUNCTION ... RETURN <query or expression>`). Spark puts it in the plan where the
  * function is called, below a node that only names the function, and removes that node when it optimises the query. */
private[sparkadapter] object SqlFunctionBody {
  def of(plan: LogicalPlan): Option[LogicalPlan] = plan match {
    case f: SQLFunctionNode => Some(f.child)
    case _                  => None
  }

  /** The same for an expression, and for the two that Spark 4 has and Spark 3 writes out in full where they are used: `BETWEEN`, which
    * is two comparisons, and an expression that names a part of itself it uses twice (`BETWEEN`'s and `NULLIF`'s first argument). Left
    * as they are they would be functions of unknown meaning: a range they show would not be proven, and the same query would have
    * another fingerprint than on Spark 3.5. */
  def of(call: Expression): Option[Expression] = call match {
    case f: SQLScalarFunction => Some(f.child)
    case b: Between           => Some(b.replacement)
    case w: With =>
      val named = w.defs.map(d => d.id -> d.child).toMap
      Some(w.child.transform { case r: CommonExpressionRef if named.contains(r.id) => named(r.id) })
    case _ => None
  }
}
