package com.invaract.sparkadapter

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** Where the values of a session's SQL variables came from: Spark 3 has none. */
private[sparkadapter] final class SqlVariableSources {
  def observe(plan: LogicalPlan): Unit = ()
  def inlined(plan: LogicalPlan): LogicalPlan = plan
}

private[sparkadapter] object SqlVariableSources {
  def in(session: SparkSession): SqlVariableSources = new SqlVariableSources
  def usesUnfollowed(plan: LogicalPlan): Boolean = false
}
