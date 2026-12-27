package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.analysis.{SQLFunctionNode, SQLScalarFunction}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** What a function written in SQL does (`CREATE FUNCTION ... RETURN <query or expression>`). Spark puts it in the plan where the
  * function is called, below a node that only names the function, and removes that node when it optimises the query. */
private[sparkadapter] object SqlFunctionBody {
  def of(plan: LogicalPlan): Option[LogicalPlan] = plan match {
    case f: SQLFunctionNode => Some(f.child)
    case _                  => None
  }

  def of(call: Expression): Option[Expression] = call match {
    case f: SQLScalarFunction => Some(f.child)
    case _                    => None
  }
}
