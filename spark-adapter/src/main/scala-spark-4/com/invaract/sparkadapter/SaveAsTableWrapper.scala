package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** Spark 4 runs a `saveAsTable`'s create and insert commands inside a command that writes nothing itself. */
private[sparkadapter] object SaveAsTableWrapper {
  private val ClassName = "org.apache.spark.sql.execution.command.SaveAsV1TableCommand" // private to Spark, so by name

  def among(plans: List[LogicalPlan]): List[LogicalPlan] = plans.filter(_.getClass.getName == ClassName)
}
