package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** Functions written in SQL (`CREATE FUNCTION ... RETURN <query or expression>`) are new in Spark 4: Spark 3 has none to look inside. */
private[sparkadapter] object SqlFunctionBody {
  def of(plan: LogicalPlan): Option[LogicalPlan] = None
  def of(call: Expression): Option[Expression] = None
}
