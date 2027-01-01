// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.LogText
import org.apache.spark.sql.catalyst.{AliasIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.plans.logical.{Command, LogicalPlan, SubqueryAlias}
import org.slf4j.LoggerFactory

import java.lang.reflect.{InvocationTargetException, Method}
import scala.util.Try
import scala.util.control.ControlThrowable

/** `df.write.mode("overwrite").saveAsTable("t")` over an existing table, on Spark 3 (docs/SPARK_ADAPTER.md, "A table replaced by
  * saveAsTable"). Spark 3 drops the old table before it plans the write that makes the new one, so refusing that write would leave no
  * table at all. The write is rehearsed before the drop: planned as Spark is about to plan it, checked, and not run.
  */
private[sparkadapter] object TableReplacements {
  private val logger = LoggerFactory.getLogger(getClass)
  private val WriterClass = "org.apache.spark.sql.DataFrameWriter"

  /** Spark 4 replaces the table within the write. */
  private val dropsFirst = BuiltFor.SPARK.startsWith("3.")

  /** What ends a rehearsal, once the write has been checked and before it is run: with `why`, when it is refused. */
  private final class Rehearsed(val why: Option[Throwable]) extends ControlThrowable

  private val rehearsing = new ThreadLocal[Boolean]

  /** Whether the write being checked on this thread is one Spark has yet to make. */
  def isRehearsing: Boolean = rehearsing.get

  /** `check`, that also checks a write that replaces a table before Spark drops it.
    *
    * @param rehearse the same check, telling nobody: the write that passes is checked, and reported, when Spark makes it
    * @param write    makes the write that is replacing the table, asked for on its thread; `None` where that cannot be had */
  def checkedBeforeDrop(
      rehearse: LogicalPlan => Unit,
      check: LogicalPlan => Unit,
      write: () => Option[TableIdentifier => Unit] = () => writeOnStack
  ): LogicalPlan => Unit =
    if (!dropsFirst) check
    else plan =>
      if (isRehearsing && plan.isInstanceOf[Command]) {
        // refused, and reported as any refused write is
        throw new Rehearsed(Try(rehearse(plan)).failed.toOption.map(refusal => Try(check(plan)).failed.getOrElse(refusal)))
      } else {
        if (!isRehearsing) replacedBy(plan).foreach(rehearseReplacing(_, write()))
        check(plan)
      }

  /** The table `plan` reads, if this is the read Spark makes of a table it is about to drop, to see that the job does not read it. */
  private def replacedBy(plan: LogicalPlan): Option[TableIdentifier] = plan match {
    case SubqueryAlias(AliasIdentifier(table, catalog :+ database), _) if savingAsTable => Some(TableIdentifier(table, Some(database), catalog.lastOption))
    case _                                                                              => None
  }

  /** Whether `saveAsTable` is what asked for the plan being checked: a write it has begun is planned from another method of the
    * writer's, which is then the nearest. */
  private def savingAsTable: Boolean =
    Thread.currentThread.getStackTrace.find(_.getClassName == WriterClass).exists(_.getMethodName == "saveAsTable")

  private def rehearseReplacing(table: TableIdentifier, write: Option[TableIdentifier => Unit]): Unit = write match {
    case Some(replace) =>
      rehearsing.set(true)
      try replace(table)
      catch {
        case e: InvocationTargetException => e.getCause match {
          case done: Rehearsed => done.why.foreach(throw _)
          case _               => () // Spark cannot plan the write, which it says itself when it makes it
        }
      } finally rehearsing.remove()
    case None =>
      logger.warn(LogText.oneLine(s"Invaract: Spark is about to drop ${table.unquotedString} and write it anew, and Invaract cannot check that write " +
        "before the drop on this Java. If the contract refuses it, the old table is gone. insertInto and INSERT OVERWRITE are checked first."))
  }

  /** `createTable`, which plans and makes the write, of the writer whose `saveAsTable` is running on this thread. The writer is `this`
    * in that method: Java gives the values in a running method only by a class of its own, `java.lang.LiveStackFrame`. */
  private[sparkadapter] def writeOnStack: Option[TableIdentifier => Unit] = Try {
    val frame = Class.forName("java.lang.LiveStackFrame")
    val locals = accessible(frame.getDeclaredMethod("getLocals"))
    val walker = accessible(frame.getDeclaredMethod("getStackWalker")).invoke(null).asInstanceOf[StackWalker]
    walker.walk[Option[AnyRef]] { frames =>
      val saving = frames.filter(_.getClassName == WriterClass).findFirst
      if (saving.isPresent) locals.invoke(saving.get).asInstanceOf[Array[AnyRef]].find(v => v != null && v.getClass.getName == WriterClass) else None
    }.map { writer =>
      val createTable = accessible(writer.getClass.getDeclaredMethod("createTable", classOf[TableIdentifier]))
      (table: TableIdentifier) => { createTable.invoke(writer, table); () }
    }
  }.toOption.flatten

  private def accessible(method: Method): Method = { method.setAccessible(true); method }
}
