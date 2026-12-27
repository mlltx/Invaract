package com.invaract.sparkadapter

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.QueryPlanningTracker
import org.apache.spark.sql.catalyst.plans.logical.{ExecutableDuringAnalysis, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule

import scala.util.Try

/** Statements Spark 4 runs while it is still analysing them (`CALL`), before any check rule sees them: a check rule is given only
  * what the procedure returned. So each is analysed once beforehand in the form `EXPLAIN` uses, which resolves it and does not
  * run it. That analysis ends with the session's check rules, Invaract's among them, and one that refuses the statement stops it.
  */
private[sparkadapter] object EagerStatements {
  def isOne(plan: LogicalPlan): Boolean = plan.isInstanceOf[ExecutableDuringAnalysis]

  /** Hint rules are the first an extension can add. A resolution rule is too late: Spark's own runs the procedure before it. */
  def checkFirst(extensions: SparkSessionExtensions): Unit = extensions.injectHintResolutionRule(new CheckFirst(_))

  /** Whether `session` was given `checkFirst`. */
  def checkedFirst(session: SparkSession): Boolean =
    Try {
      // both are Spark's own (private[sql]), so by reflection
      val extensions = session.getClass.getMethod("extensions").invoke(session)
      val rules = extensions.getClass.getMethod("buildHintResolutionRules", classOf[SparkSession]).invoke(extensions, session)
      rules.asInstanceOf[Seq[_]].exists(_.isInstanceOf[CheckFirst])
    }.getOrElse(false)

  private final class CheckFirst(session: SparkSession) extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = {
      plan.foreach {
        case statement: ExecutableDuringAnalysis =>
          val unrun = statement.stageForExplain()
          // equal when the statement is already in that form: an EXPLAIN's, or this rule's own
          if (unrun != statement) session.sessionState.analyzer.executeAndCheck(unrun, new QueryPlanningTracker)
        case _ => ()
      }
      plan
    }
  }
}
