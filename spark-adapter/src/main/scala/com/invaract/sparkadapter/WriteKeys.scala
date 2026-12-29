// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.Locations
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.AnalysisContext
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisOnlyCommand, LogicalPlan}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.SQLExecution

import java.util.concurrent.atomic.AtomicLong
import scala.util.Try

/** The rows, bytes and files of a write, as far as Spark counts them. */
private[sparkadapter] final case class WriteCounts(rows: Option[Long], bytes: Option[Long], files: Option[Long]) {
  def orElse(other: WriteCounts): WriteCounts = WriteCounts(rows.orElse(other.rows), bytes.orElse(other.bytes), files.orElse(other.files))
}

/** Which write a check is of (docs/SPARK_ADAPTER_HARDENING_PLAN.md, H-16), published as
  * `ContractValidationEvent.writeKey`. Spark analyzes a statement, then, while running it, the commands it runs inside
  * it: a `saveAsTable` is checked as the table's creation and again as the insert that fills it, a Delta
  * `CREATE TABLE ... AS SELECT` three times. Every check must still run (a nested write that fails is blocked), so the
  * events are not dropped; they carry one key, and a consumer counts writes by key.
  *
  * A check made while a checked write is executing, of a write to the same place, is of that write: Spark runs a
  * command inside `SQLExecution.withNewExecutionId`, which records the command's plan against the execution id it puts
  * on the thread (an inheritable local property), so the plan of the write a nested check runs inside is found from the
  * thread (and the outermost execution's, which Spark records too), and the key is kept on that plan (a tree node tag,
  * which lives and dies with the plan). Any other check - a
  * second write to the same place, a write a `foreachBatch` function makes in each batch - gets a new key. One more
  * repeat happens before anything runs: a V2 `CREATE TABLE ... AS SELECT` is checked as analyzed and again as the copy
  * the analyzer marks analyzed, both on the same thread (`markedTwin`).
  */
private[sparkadapter] object WriteKeys {

  /** The write a checked plan is: its key, the names it answers to (`LocationMatching.namesOf`), and the write it was run by, when it is
    * one a statement runs inside its own (the insert that fills a new table). */
  private[sparkadapter] final class CheckedWrite(val key: String, val names: List[String], val runBy: Option[CheckedWrite]) {

    /** What Spark counted for a write this one ran: the statement's own node counts nothing. */
    @volatile private[sparkadapter] var counted: Option[WriteCounts] = None

    /** The statement itself. */
    def statement: CheckedWrite = runBy.fold(this)(_.statement)
  }

  private val Tag = TreeNodeTag[CheckedWrite]("invaract.writeKey")

  /** The write `plan` was checked as, if it was. */
  def of(plan: LogicalPlan): Option[CheckedWrite] = plan.getTagValue(Tag)

  /** The command Spark 4 runs a `saveAsTable`'s create and insert commands inside; Spark 3 has none. Private to Spark, so by name. */
  private val SaveAsTableWrapper = "org.apache.spark.sql.execution.command.SaveAsV1TableCommand"

  private val counter = new AtomicLong()

  /** The key for the write `plan` (the plan the check rule was given) answering to `names`: the key of the checked write
    * whose execution this check runs inside, when that write answers to one of the same names; otherwise a new one,
    * `<canonical first name>#<n>`. Recorded on `plan`, for the checks of the writes it runs in turn. */
  def keyFor(plan: LogicalPlan, names: List[String]): String = {
    val canonical = names.map(Locations.canonical)
    val write = markedTwin(plan)
      .orElse(enclosing.iterator.flatMap(of).find(_.names.exists(canonical.contains)).map(e => new CheckedWrite(e.key, canonical, Some(e))))
      .getOrElse(new CheckedWrite(s"${canonical.headOption.getOrElse("")}#${counter.incrementAndGet()}", canonical, None))
    plan.setTagValue(Tag, write)
    // it writes nothing itself, so it has no key of its own for the next command inside it to find
    enclosing.filter(_.getClass.getName == SaveAsTableWrapper).foreach(_.setTagValue(Tag, write))
    plan match {
      case c: AnalysisOnlyCommand if !c.isAnalyzed => unmarked.set(Some((c, write)))
      case _                                       => ()
    }
    write.key
  }

  // The last command checked on this thread before the analyzer marked it analyzed.
  private val unmarked = new ThreadLocal[Option[(AnalysisOnlyCommand, CheckedWrite)]] {
    override def initialValue(): Option[(AnalysisOnlyCommand, CheckedWrite)] = None
  }

  /** A `CREATE TABLE ... AS SELECT` (any `AnalysisOnlyCommand`) is checked twice before it runs: as analyzed, then as
    * the copy the analyzer marks analyzed (`markAsAnalyzed`). The second is the same statement: the first's write,
    * when `plan` is exactly the first marked. */
  private def markedTwin(plan: LogicalPlan): Option[CheckedWrite] = plan match {
    case c: AnalysisOnlyCommand if c.isAnalyzed =>
      val twin = unmarked.get.collect {
        case (first, write) if Try(first.markAsAnalyzed(AnalysisContext.get) == c).toOption.contains(true) => write
      }
      unmarked.set(None)
      twin
    case _ => None
  }

  /** The plans of the SQL executions the current thread is running inside: the innermost, then the outermost (a
    * connector can run a write inside an execution of its own, as Delta's `CREATE TABLE ... AS SELECT` does). */
  private def enclosing: List[LogicalPlan] =
    Try(SparkAdapterListener.activeSession).toOption.toList.flatMap { session =>
      List(SQLExecution.EXECUTION_ID_KEY, SQLExecution.EXECUTION_ROOT_ID_KEY).flatMap { property =>
        Option(session.sparkContext.getLocalProperty(property))
          .flatMap(id => Try(Option(SQLExecution.getQueryExecution(id.toLong))).toOption.flatten)
          .map(_.logical)
      }
    }
}
