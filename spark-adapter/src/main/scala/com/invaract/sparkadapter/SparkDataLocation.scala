// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.Contract
import com.invaract.verification.{
  AttachSetup, ConfigSource, ContractReference, ContractViolationException, DataLocationCheck, ExecutionEnvironment, InvaractConf, LogText, Violation
}
import com.invaract.verification.notification.{JobInfo, NotificationSink}
import org.apache.hadoop.util.ShutdownHookManager
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

/** Where a Spark job may run (`DataLocationCheck`), checked twice: when the driver starts, before the application has asked
  * its cluster for an executor or a session exists (`atDriverStart`, from `InvaractSparkPlugin`), and when enforcement is
  * installed on a session (`atSessionStart`, from `ContractEnforcementRule`), which every way of attaching Invaract reaches.
  *
  * A refusal is an exception, which a job's own code can catch and carry on from, without Spark, to an ordinary end. So a
  * refused driver is also made to exit with `ExitStatus`, and whatever runs the job sees it fail.
  */
private[sparkadapter] object SparkDataLocation {
  private val logger = LoggerFactory.getLogger(SparkDataLocation.getClass)

  private val FlushTimeoutMs = 10000L

  /** The exit status of a driver whose job may not be run here, whatever the job's own code did about it. */
  val ExitStatus = 1

  /** Runs after Spark's own shutdown, as `DeclaredOutputs`' does. */
  private val ShutdownHookPriority = 0

  private val lock = new Object
  private var exitHook: Option[Runnable] = None

  /** Makes this driver exit with `ExitStatus`, however its job ends. What `sink` still holds is sent first: the halt ends
    * the JVM without waiting for it. */
  private def failDriver(sink: Option[NotificationSink]): Unit = lock.synchronized {
    if (exitHook.isEmpty) {
      val hook = exitingHook(sink, status => Runtime.getRuntime.halt(status))
      ShutdownHookManager.get().addShutdownHook(hook, ShutdownHookPriority)
      exitHook = Some(hook)
    }
  }

  private[sparkadapter] def exitingHook(sink: Option[NotificationSink], halt: Int => Unit): Runnable = () => {
    logger.error(s"Invaract: exiting with status $ExitStatus because this job was refused for where it may run, whatever its own code did about it.")
    try sink.foreach(_.flush(FlushTimeoutMs))
    finally halt(ExitStatus)
  }

  /** Lets this JVM exit as it otherwise would, and says whether it was going to be made to fail: for a JVM that outlives the
    * applications it refuses (the tests). */
  private[sparkadapter] def forgetRefusal(): Boolean = lock.synchronized {
    val refused = exitHook.isDefined
    exitHook.foreach(ShutdownHookManager.get().removeShutdownHook(_))
    exitHook = None
    refused
  }

  /** Where the job runs, as the platform says: read only from the pinned settings (`PinnedSettings`), since a job's own code
    * can set any `spark.invaract.*` value and a job must not be able to describe its own surroundings. */
  private def environment(config: ConfigSource): Either[String, ExecutionEnvironment] = {
    val setting = config.describe(InvaractConf.ExecutionEnvironment)
    if (!PinnedSettings.inForce)
      Left(s"'$setting' is believed only from the settings file the driver's ${PinnedSettings.EnvVar} environment variable names, and there is none")
    else
      config.get(InvaractConf.ExecutionEnvironment).map(_.trim).filter(_.nonEmpty)
        .toRight(s"the settings file ${PinnedSettings.EnvVar} names does not set '$setting'")
        .flatMap(path => ExecutionEnvironment.load(path))
  }

  private def violations(contract: Contract, config: ConfigSource): List[Violation] = {
    val found = DataLocationCheck.evaluate(contract, config, environment(config))
    if (found.isEmpty) contract.dataLocationPolicy.foreach { policy =>
      logger.info(LogText.oneLine(s"Invaract: contract '${contract.id}@${contract.version}' may run here, under data location policy '$policy'."))
    }
    found
  }

  /** Installs enforcement on a session with `install`, which applies the organizational policy and returns the contract to
    * enforce, then refuses it if it may not be run here. Judged first, so that the driver is made to fail whichever of the
    * two refuses: a contract that had to name a policy and does not is refused by the organizational policy, along with
    * whatever else that finds wrong. */
  def atSessionStart[T](session: SparkSession, contract: Contract, sink: Option[NotificationSink], runId: Option[String], job: Option[JobInfo])(install: => T): T = {
    // one client of a Spark Connect server, with a contract of its own, does not decide how the server exits
    def failJob(): Unit = if (SparkJobs.clientOf(session).isEmpty || SparkConfigSource.fixedForApplication(session)) failDriver(sink)
    val found =
      try violations(contract, SparkConfigSource(session))
      catch {
        case NonFatal(e) =>
          if (contract.dataLocationPolicy.isDefined) failJob()
          throw e
      }
    if (found.nonEmpty) failJob()
    val installed = install
    DataLocationCheck.enforce(contract, found, sink, runId, job)
    installed
  }

  /** Stops the application, by throwing, when the contract it is attached to may not be run here. Only where the platform has
    * pinned an environment to judge by: without one the session's check refuses a contract that needs it, and a platform that
    * uses none of this has nothing read at start-up. Dry-run mode, which never stops a job, is not checked.
    *
    * A contract or policy that cannot be read stops the application too: whether the job may run here is not known. */
  def atDriverStart(sc: SparkContext): Unit = {
    val config = SparkConfigSource(sc)
    if (PinnedSettings.inForce && config.get(InvaractConf.ExecutionEnvironment).isDefined && !ConfigSource.flag(config, InvaractConf.DryRun))
      try config.get(InvaractConf.Contract).foreach(judgeAtDriverStart(sc, config, _))
      catch {
        case NonFatal(e) => // refused, or a contract or policy that could not be read
          failDriver(None)
          throw e
      }
  }

  private def judgeAtDriverStart(sc: SparkContext, config: ConfigSource, reference: String): Unit = {
    val contract = ContractReference.resolve(reference, config)
    val found = violations(contract, config)
    if (found.nonEmpty) {
      // the application never starts, so its sink is opened, used and ended here
      val sink = AttachSetup.strictSink(config)
      val job = Some(DryRunReporter.jobInfoOf(sc, sc.getConf.getAll.toMap, config))
      try DataLocationCheck.enforce(contract, found, sink, job.flatMap(_.runId), job)
      catch {
        case refused: ContractViolationException =>
          sink.foreach { s => s.endRun(job); s.flush(FlushTimeoutMs) }
          throw refused
      }
    }
  }
}
