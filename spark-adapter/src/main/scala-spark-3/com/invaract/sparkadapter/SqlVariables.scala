package com.invaract.sparkadapter

import com.invaract.verification.UnverifiableOperation
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** SQL variables (`DECLARE VARIABLE`, `SET VARIABLE`) are new in Spark 4. */
private[sparkadapter] object SqlVariables {
  def refusal(plan: LogicalPlan): Option[UnverifiableOperation] = None
  def isHarmless(plan: LogicalPlan): Boolean = false
  val Unfollowed: UnverifiableOperation = UnverifiableOperation("", "", "")
}
