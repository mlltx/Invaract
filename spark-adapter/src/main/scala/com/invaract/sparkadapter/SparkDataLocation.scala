// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.Contract
import com.invaract.verification.{
  AttachSetup, ConfigSource, ContractReference, ContractViolationException, DataLocationCheck, ExecutionEnvironment, InvaractConf, LogText, Violation
}
import com.invaract.verification.notification.{JobInfo, NotificationSink}
import org.apache.spark.SparkContext
import org.slf4j.LoggerFactory

/** Where a Spark job may run (`DataLocationCheck`), checked twice: when the driver starts, before the application has asked
  * its cluster for an executor or a session exists (`atDriverStart`, from `InvaractSparkPlugin`), and when enforcement is
  * installed on a session (`atSessionStart`, from `ContractEnforcementRule`), which every way of attaching Invaract reaches.
  */
private[sparkadapter] object SparkDataLocation {
  private val logger = LoggerFactory.getLogger(SparkDataLocation.getClass)

  private val FlushTimeoutMs = 10000L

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

  def atSessionStart(contract: Contract, config: ConfigSource, sink: Option[NotificationSink], runId: Option[String], job: Option[JobInfo]): Unit =
    DataLocationCheck.enforce(contract, violations(contract, config), sink, runId, job)

  /** Stops the application, by throwing, when the contract it is attached to may not be run here. Only where the platform has
    * pinned an environment to judge by: without one the session's check refuses a contract that needs it, and a platform that
    * uses none of this has nothing read at start-up. Dry-run mode, which never stops a job, is not checked.
    *
    * A contract or policy that cannot be read stops the application too: whether the job may run here is not known. */
  def atDriverStart(sc: SparkContext): Unit = {
    val config = SparkConfigSource(sc)
    if (PinnedSettings.inForce && config.get(InvaractConf.ExecutionEnvironment).isDefined && !ConfigSource.flag(config, InvaractConf.DryRun))
      config.get(InvaractConf.Contract).foreach { reference =>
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
}
