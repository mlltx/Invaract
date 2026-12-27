package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** Spark 4 runs a `saveAsTable`'s create and insert commands inside a command that writes nothing itself. Spark 3 has no such command. */
private[sparkadapter] object SaveAsTableWrapper {
  def among(plans: List[LogicalPlan]): List[LogicalPlan] = Nil
}
