// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.LogText
import com.invaract.contract.Contract
import com.invaract.ir.{UnknownPlan, Write}
import com.invaract.verification.{ConfigSource, ContractViolationException, InvaractConf, OutputChecker, VerificationPipeline}
import com.invaract.verification.notification.{JobInfo, NotificationSink}
import org.apache.spark.SparkContext
import org.apache.spark.scheduler.SparkListener
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/** Spark's half of `check.outputsWritten`: a declared output the job never writes (docs/SPARK_ADAPTER.md, "Declared outputs
  * never written").
  *
  * Spark checks each write as it runs, from that write's own plan, and builds no plan of the whole job: when one write is
  * checked, a later one has no plan yet, and the driver code may never get to it. So whether every declared output was
  * written is known only when the job ends. Each write the enforcement rule checks is recorded here, and when the
  * application ends a declared output none of them landed on is reported - one `MISSING_OUTPUT` each, in a FAILED
  * validation event and in the driver's log. The writes have happened by then; nothing is blocked. With
  * `spark.invaract.failOnMissingOutput=true` the driver also exits with status `ExitStatus`, so whatever runs the job (a
  * scheduler, a CI step) sees it fail and does not go on to what depends on it.
  *
  * One record per application and contract, shared by every session that enforces that contract, so a job that writes
  * through two sessions is judged on both.
  */
private[sparkadapter] final class DeclaredOutputs(
    contract: Contract,
    sink: Option[NotificationSink],
    applicationId: Option[String],
    job: Option[JobInfo]
) {
  /** Each write recorded: where it landed, and every name it answers to (`LocationMatching.namesOf`). */
  private val written = new ConcurrentLinkedQueue[(String, List[String])]()
  private var outcome: Option[Option[ContractViolationException]] = None
  private var ended = false
  /** What `finish` and `end` hold: a lock of their own, so nothing outside this class can block them by locking the object. */
  private val lock = new Object

  /** A write the enforcement rule checked, wherever it landed. */
  def record(location: String): Unit = written.add(location -> List(location))

  /** A write the enforcement rule checked: a declared output naming its table counts as written, as one naming its
    * location does (`OutputChecker.namesOf`). */
  def record(write: Write): Unit = written.add(write.dataset.location -> OutputChecker.namesOf(write))

  /** The locations recorded so far, each once, in the order first written. */
  def locations: List[String] = written.asScala.toList.map(_._1).distinct

  /** Every name the recorded writes answer to, each once. */
  private def names: List[String] = written.asScala.toList.flatMap(_._2).distinct

  /** Whether every declared output was written, decided once: the first call publishes the FAILED validation (when one
    * is due) and later calls return the same answer without publishing again. */
  def finish(): Option[ContractViolationException] = lock.synchronized {
    if (outcome.isEmpty) outcome = Some(check())
    end()
    outcome.get
  }

  /** Tells the sink the run is over (`NotificationSink.endRun`), once: a sink keeping state per run (OpenLineage) publishes
    * its end. After `finish`, so a MISSING_OUTPUT it reports is part of the run; on its own for a job that already failed. */
  def end(): Unit = lock.synchronized {
    if (!ended) {
      ended = true
      sink.foreach(_.endRun(job))
    }
  }

  private def check(): Option[ContractViolationException] = {
    val writes = locations
    try {
      VerificationPipeline.requireOutputsWritten(
        contract, names, UnknownPlan(s"the job's writes: ${if (writes.isEmpty) "none" else writes.mkString(", ")}", "SparkApplication"), sink, applicationId, job
      )
      None
    } catch { case e: ContractViolationException => Some(e) }
  }
}

private[sparkadapter] object DeclaredOutputs {
  private val logger = LoggerFactory.getLogger(classOf[DeclaredOutputs])

  /** The driver's exit status with `spark.invaract.failOnMissingOutput=true` when a declared output was never written. */
  val ExitStatus = 1

  /** Runs after Spark's own shutdown (its hooks run at 40 and the file systems close at 10, highest first). */
  private val ShutdownHookPriority = 0

  private final case class Attached(outputs: DeclaredOutputs, listener: SparkListener, hook: Option[Runnable])

  /** The records of the applications still running. An application's leave when it ends: this lives as long as the JVM, so a
    * record left here would keep a stopped `SparkContext`, and everything it holds, in memory for good (docs/SPARK_ADAPTER.md,
    * "Declared outputs never written"). What the exit hook needs afterwards, it holds itself. */
  private val byJob = new ConcurrentHashMap[(SparkContext, Contract, Option[ConnectClient]), Attached]()

  /** The Spark Connect client whose writes alone are judged against the contract: `None` when the application is the job, and for a
    * server started with the contract, whose outputs its clients may write between them. */
  private def judgedAlone(session: SparkSession): Option[ConnectClient] =
    if (PinnedSettings.inForce || LaunchSettings.fixed(session).isDefined) None else SparkJobs.clientOf(session)

  /** The record for `session`'s application and `contract`, created and attached on first use: a listener reports at
    * application end, and with `failOnMissingOutput` a shutdown hook turns a report into the exit status. For an application
    * that has already stopped, a record attached to nothing: no write of it can run, and its end has been and gone. */
  def forJob(
      session: SparkSession,
      contract: Contract,
      sink: Option[NotificationSink],
      applicationId: Option[String],
      job: Option[JobInfo],
      halt: Int => Unit = status => Runtime.getRuntime.halt(status)
  ): DeclaredOutputs = {
    val client = judgedAlone(session)
    val key = (session.sparkContext, contract, client)
    // a client that is not judged alone still has a run of its own to end; what its server is judged on is the server's
    val shared = client.isEmpty && SparkJobs.clientOf(session).isDefined
    if (shared) sink.foreach(s => SparkJobs.onEnd(session, SparkJobs.clientOf(session))(() => s.endRun(job)))
    def fresh = new DeclaredOutputs(contract, sink, applicationId, if (shared) job.map(_ => DryRunReporter.jobInfoOf(session, None)) else job)
    Option(byJob.get(key)).map(_.outputs).getOrElse {
      if (session.sparkContext.isStopped) fresh else byJob.computeIfAbsent(key, _ => attach(session, contract, client, fresh, halt)).outputs
    }
  }

  private def attach(session: SparkSession, contract: Contract, client: Option[ConnectClient], outputs: DeclaredOutputs, halt: Int => Unit): Attached = {
    val sc = session.sparkContext
    val listener = SparkJobs.onEnd(session, client) { () =>
      try report(outputs)
      finally byJob.remove((sc, contract, client))
    }
    // not for one client of a server: its exit status is the server's
    val hook = if (client.isEmpty && failOnMissingOutput(session)) Some(exitHook(outputs, halt)) else None
    hook.foreach(h => org.apache.hadoop.util.ShutdownHookManager.get().addShutdownHook(h, ShutdownHookPriority))
    Attached(outputs, listener, hook)
  }

  /** At shutdown, after Spark has stopped: the application-end report (made now if it never came) decides the exit status. */
  private[sparkadapter] def exitHook(outputs: DeclaredOutputs, halt: Int => Unit): Runnable = () =>
    if (report(outputs).isDefined) {
      logger.error(s"Invaract: exiting with status $ExitStatus because the job never wrote an output its contract declares (spark.invaract.failOnMissingOutput)")
      halt(ExitStatus)
    }

  private def failOnMissingOutput(session: SparkSession): Boolean =
    ConfigSource.flag(SparkConfigSource(session), InvaractConf.FailOnMissingOutput)

  /** Decides `outputs` (once) and logs a declared output never written; never throws into Spark's listener bus. */
  private[sparkadapter] def report(outputs: DeclaredOutputs): Option[ContractViolationException] =
    try {
      val missing = outputs.finish()
      missing.foreach(e => logger.error(s"Invaract: ${e.getMessage}"))
      missing
    } catch {
      case NonFatal(e) =>
        logger.warn(LogText.oneLine(s"Invaract could not check that every declared output was written: $e"))
        None
    }

  /** Ends the job for every contract `sc` enforces, as application end does, and forgets them: what a caller running
    * several jobs on one application (the conformance kit) uses between them. */
  def finishAll(sc: SparkContext): List[ContractViolationException] = detach(sc).flatMap(a => report(a.outputs))

  /** Whether an exit hook waits on any contract `sc` enforces (`failOnMissingOutput` was set). */
  private[sparkadapter] def exitHookAttached(sc: SparkContext): Boolean =
    byJob.asScala.exists { case ((context, _, _), attached) => (context eq sc) && attached.hook.isDefined }

  /** The application of every record held, one entry per contract it enforces. */
  private[sparkadapter] def trackedApplications: List[SparkContext] = byJob.keySet.asScala.toList.map(_._1)

  /** Forgets every contract `sc` enforces without judging it (a job that already failed), ending its run. */
  def discardAll(sc: SparkContext): Unit = detach(sc).foreach(a => a.outputs.end())

  private def detach(sc: SparkContext): List[Attached] = {
    val keys = byJob.keySet.asScala.filter(_._1 eq sc).toList
    keys.flatMap(k => Option(byJob.remove(k))).map { a =>
      sc.removeSparkListener(a.listener)
      a.hook.foreach(h => org.apache.hadoop.util.ShutdownHookManager.get().removeShutdownHook(h))
      a
    }
  }
}
