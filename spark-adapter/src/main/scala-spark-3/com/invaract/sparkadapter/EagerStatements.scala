package com.invaract.sparkadapter

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** Statements Spark runs while it is still analysing them, before any check rule sees them: there are none on Spark 3.
  * `src/main/scala-spark-4` has what Spark 4 needs. */
private[sparkadapter] object EagerStatements {
  def isOne(plan: LogicalPlan): Boolean = false

  def checkFirst(extensions: SparkSessionExtensions): Unit = ()

  def checkedFirst(session: SparkSession): Boolean = true
}
