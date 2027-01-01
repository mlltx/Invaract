package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.util.RowDeltaUtils
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}

/** What Spark 4 adds of its own to the query of a write, and Spark 3 does not. A write is translated without it, so that a job's
  * fingerprints do not say its logic changed when only Spark did.
  */
private[sparkadapter] object AddedProjections {

  /** The query of an insert into an existing table. Spark 4 puts a projection on top that copies every column under its own name
    * (`Project [id#0 AS id#14, amount#1 AS amount#15]`), below the one that adds a static partition's columns if there is one.
    * It adds it to every such insert, so when a job has a projection like it of its own, that one is still there below. */
  def removedFromInsert(query: LogicalPlan): LogicalPlan = query match {
    case p: Project if copiesEveryColumn(p) => p.child
    case Project(columns, copy: Project) if copiesEveryColumn(copy) && columns.take(copy.output.size).map(_.exprId) == copy.output.map(_.exprId) =>
      Project(copy.child.output ++ columns.drop(copy.output.size), copy.child)
    case _ => query
  }

  /** `Project [id#0 AS id#14, amount#1 AS amount#15]` on a query of `id#0, amount#1`: the same columns, in the same order. */
  private def copiesEveryColumn(p: Project): Boolean = {
    val copied = p.projectList.collect { case Alias(a: Attribute, name) if a.name == name => a.exprId }
    copied.nonEmpty && copied.size == p.projectList.size && copied == p.child.output.map(_.exprId)
  }

  /** The query of a row-level write (`ReplaceData`). Spark 4 adds a column that says which operation each row is for, for an UPDATE
    * in a projection of its own. */
  def removedFromRowLevelWrite(query: LogicalPlan): LogicalPlan = query match {
    case Project(columns, child) if columns.exists(_.name == RowDeltaUtils.OPERATION_COLUMN) =>
      val written = columns.filterNot(_.name == RowDeltaUtils.OPERATION_COLUMN)
      if (written == child.output) child else Project(written, child)
    case _                                                                 => query
  }
}
