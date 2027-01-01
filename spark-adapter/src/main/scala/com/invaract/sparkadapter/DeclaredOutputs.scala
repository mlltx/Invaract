// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.LogText
import com.invaract.contract.Contract
import com.invaract.ir.{UnknownPlan, Write}
import com.invaract.verification.{ConfigSource, ContractViolationException, InvaractConf, LocationMatching, OutputChecker, VerificationPipeline}
import com.invaract.verification.notification.{JobInfo, NotificationSink}
import org.apache.spark.SparkContext
import org.apache.spark.scheduler.SparkListener
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

import java.util.concurrent.ConcurrentHashMap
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
  // What `check` needs of the writes and no more: an application can go on writing for months (a Spark Connect server, a stream).
  private val written = new Object
  private var unwritten = contract.outputs
  private var matched = List.empty[String] // for each declared output written, the names of the first write that landed on it
  private val shown = scala.collection.mutable.LinkedHashSet.empty[String]
  private var outcome: Option[Option[ContractViolationException]] = None
  private var ended = false
  /** What `finish` and `end` hold: a lock of their own, so nothing outside this class can block them by locking the object. */
  private val lock = new Object

  /** A write the enforcement rule checked, wherever it landed. */
  def record(location: String): Unit = record(location, List(location))

  /** A write the enforcement rule checked: a declared output naming its table counts as written, as one naming its
    * location does (`OutputChecker.namesOf`). */
  def record(write: Write): Unit = record(write.dataset.location, OutputChecker.namesOf(write))

  private def record(location: String, answersTo: List[String]): Unit = written.synchronized {
    if (shown.size <= DeclaredOutputs.MaxShown) shown += location // one more than the message names, to tell that there were more
    val (found, still) = unwritten.partition(o => LocationMatching.matchesAny(o.location, answersTo))
    // the first write of all counts wherever it landed: a contract with one output is not missing it (`OutputChecker.unwrittenOutputs`)
    if (found.nonEmpty || matched.isEmpty) matched = matched ++ answersTo
    unwritten = still
  }

  /** The first locations recorded (at most `MaxShown`), each once, in the order first written. */
  def locations: List[String] = written.synchronized(shown.toList).take(DeclaredOutputs.MaxShown)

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
    val (all, names) = written.synchronized((shown.toList, matched))
    val writes = all.take(DeclaredOutputs.MaxShown) ++ (if (all.size > DeclaredOutputs.MaxShown) List("...") else Nil)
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

  /** How many of the places a job wrote to the message about a missing output names. */
  val MaxShown = 50

  /** The driver's exit status with `spark.invaract.failOnMissingOutput=true` when a declared output was never written. */
  val ExitStatus = 1

  /** Runs after Spark's own shutdown (its hooks run at 40 and the file systems close at 10, highest first). */
  private val ShutdownHookPriority = 0

  /** Runs before Spark's own shutdown (`yarnExitHook`). */
  private val BeforeSparkPriority = 50

  private final case class Attached(outputs: DeclaredOutputs, listener: SparkListener, hook: Option[Runnable])

  /** The records of the applications still running. An application's leave when it ends: this lives as long as the JVM, so a
    * record left here would keep a stopped `SparkContext`, and everything it holds, in memory for good (docs/SPARK_ADAPTER.md,
    * "Declared outputs never written"). What the exit hook needs afterwards, it holds itself. */
  private val byJob = new ConcurrentHashMap[(SparkContext, Contract, Option[ConnectClient]), Attached]()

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
    val connected = SparkJobs.clientOf(session)
    // The Spark Connect client whose writes alone are judged against the contract: none for a server started with the contract, whose
    // outputs its clients may write between them.
    val client = connected.filterNot(_ => SparkConfigSource.fixedForApplication(session))
    val key = (session.sparkContext, contract, client)
    // a client that is not judged alone still has a run of its own to end; what its server is judged on is the server's
    val shared = connected.isDefined && client.isEmpty
    if (shared) sink.foreach(s => SparkJobs.onEnd(session, connected)(() => s.endRun(job)))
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
    val hook = if (client.isEmpty && failOnMissingOutput(session)) Some(exitHookFor(sc, outputs, halt)) else None
    hook.foreach { case (h, priority) => org.apache.hadoop.util.ShutdownHookManager.get().addShutdownHook(h, priority) }
    Attached(outputs, listener, hook.map(_._1))
  }

  /** At shutdown, after Spark has stopped: the application-end report (made now if it never came) decides the exit status. */
  private[sparkadapter] def exitHook(outputs: DeclaredOutputs, halt: Int => Unit): Runnable = () =>
    if (report(outputs).isDefined) {
      logger.error(s"Invaract: exiting with status $ExitStatus because the job never wrote an output its contract declares (spark.invaract.failOnMissingOutput)")
      halt(ExitStatus)
    }

  /** The exit hook for the application `sc`, and when in the shutdown it runs. */
  private[sparkadapter] def exitHookFor(sc: SparkContext, outputs: DeclaredOutputs, halt: Int => Unit): (Runnable, Int) =
    if (sc.master == "yarn" && sc.deployMode == "cluster") (yarnExitHook(sc, outputs, YarnMaster.running, halt), BeforeSparkPriority)
    else (exitHook(outputs, halt), ShutdownHookPriority)

  /** The same for a driver that runs inside YARN's application master (cluster mode): what becomes of the job is not its
    * process's exit status but what Spark's own shutdown tells YARN, which is that a `main` that returned succeeded. So this
    * comes before that shutdown, ends the application as it would, and tells YARN first that the job failed, and why. YARN
    * does not run it again, as it does a job that throws: this one's other writes are done, and would be done twice. A job
    * that is failing anyway is left to Spark. Where the master cannot be reached the driver halts, which YARN takes for a
    * failure too. */
  private[sparkadapter] def yarnExitHook(sc: SparkContext, outputs: DeclaredOutputs, master: Option[YarnMaster], halt: Int => Unit): Runnable = {
    val context = new java.lang.ref.WeakReference(sc) // a hook is kept until the JVM ends: this must not keep a stopped context
    () =>
      if (!master.exists(_.failing)) {
        Option(context.get).foreach(_.stop())
        if (!report(outputs).forall(missing => master.exists(_.fail(s"Invaract: ${missing.getMessage}")))) exitHook(outputs, halt).run()
      }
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

/** Spark's application master for YARN, which the driver runs inside in cluster mode, reached by reflection: Spark keeps it to itself. */
private[sparkadapter] final class YarnMaster(master: AnyRef) {

  /** Whether it already has a failure to tell YARN of. */
  def failing: Boolean = WriteCommandSupport.reflectivePrivateField(master, "exitCode").exists(_ != Integer.valueOf(0))

  /** Tells YARN that the application failed and why, which ends it there: YARN shows `reason` to whoever submitted the job and
    * does not run it again. Whether that could be done. */
  def fail(reason: String): Boolean = scala.util.Try {
    val unregister = master.getClass.getMethods.find(m => m.getName == "unregister" && m.getParameterCount == 2).get
    unregister.invoke(master, unregister.getParameterTypes.head.getField("FAILED").get(null), reason)
  }.isSuccess
}

private[sparkadapter] object YarnMaster {
  /** The one in this process, if there is one. */
  def running: Option[YarnMaster] = scala.util.Try {
    val name = "org.apache.spark.deploy.yarn.ApplicationMaster"
    val companion = Class.forName(name + "$").getField("MODULE$").get(null)
    new YarnMaster(java.util.Objects.requireNonNull(companion.getClass.getMethod(name.replace('.', '$') + "$$master").invoke(companion)))
  }.toOption
}
