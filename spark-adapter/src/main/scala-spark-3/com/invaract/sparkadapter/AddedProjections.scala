package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** What Spark 4 adds of its own to the query of a write, and Spark 3 does not. */
private[sparkadapter] object AddedProjections {
  def removedFromInsert(query: LogicalPlan): LogicalPlan = query
  def removedFromRowLevelWrite(query: LogicalPlan): LogicalPlan = query
}
