// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.Properties

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.invaract.contract.{Contract, DataLocationPolicy, DataLocationPolicyRef, OrgPolicy, OrgPolicyEvaluator, PolicyType}
import com.invaract.ir
import com.invaract.verification.notification.{JobInfo, NotificationSink}

/** Where a job runs, as the platform that runs it describes the environment: what a contract's data location policy is
  * judged against. */
final case class ExecutionEnvironment(hostingEnvironment: String, jurisdiction: String, processingRegion: String)

object ExecutionEnvironment {

  private val Hosting = "hostingEnvironment"
  private val Jurisdiction = "jurisdiction"
  private val Region = "processingRegion"
  private val Keys = List(Hosting, Jurisdiction, Region)

  /** The environment described by the `.properties` file at `path`, or why it describes none. Every key is required and none
    * other is accepted: a file that says less, or something else, than what is judged is not evidence of where a job runs. */
  def load(path: String): Either[String, ExecutionEnvironment] =
    try {
      val properties = new Properties()
      val in = Files.newBufferedReader(Paths.get(path), UTF_8)
      try properties.load(in)
      finally in.close()
      val values = properties.asScala.map { case (k, v) => k -> v.trim }
      val missing = Keys.filter(k => values.getOrElse(k, "").isEmpty)
      val unknown = (values.keySet -- Keys).toList.sorted
      if (missing.nonEmpty) Left(s"the environment file '$path' gives no ${missing.mkString(", ")}")
      else if (unknown.nonEmpty) Left(s"the environment file '$path' has unknown key(s) ${unknown.mkString(", ")} (known: ${Keys.mkString(", ")})")
      else Right(ExecutionEnvironment(values(Hosting), values(Jurisdiction), values(Region)))
    } catch {
      case NonFatal(e) => Left(s"the environment file '$path' could not be read ($e)")
    }
}

/** Whether a job may run where it runs: its contract's `dataLocationPolicy`, looked up in the organization's policies and
  * held to the environment the platform describes (docs/DATA_LOCATION_POLICY_PLAN.md).
  *
  * There are two answers. Whatever cannot be established - a policy nobody defined, an environment nobody described - is a
  * refusal (`DATA_LOCATION_UNVERIFIABLE`), never a pass. A contract that names no policy may run anywhere, unless the
  * organization requires every contract to name one (`require_data_location_policy`).
  */
object DataLocationCheck {

  /** What refuses the job: nothing when it may run. Every attribute is judged, so one answer names everything wrong.
    * @param layers the organizational policy's layers, which define the policies
    * @param environment where the job runs, or why that is not known */
  def decide(contract: Contract, layers: List[OrgPolicy], environment: Either[String, ExecutionEnvironment]): List[Violation] =
    contract.dataLocationPolicy.fold(noneNamed(contract, layers))(judgeNamed(_, layers, environment))

  /** The organization's rules that every contract name a policy, which this one breaks: those that block, and do not exempt it. */
  private def noneNamed(contract: Contract, layers: List[OrgPolicy]): List[Violation] = {
    val rules = layers.map(l => l.copy(policies = l.policies.filter(_.ruleType == PolicyType.RequireDataLocationPolicy)))
    OrgPolicyEvaluator.evaluateLayers(contract, rules).enforceViolations.map(VerificationSetup.toViolation(contract, _))
  }

  private def judgeNamed(ref: DataLocationPolicyRef, layers: List[OrgPolicy], environment: Either[String, ExecutionEnvironment]): List[Violation] =
    layers.flatMap(_.dataLocationPolicies).filter(_.ref == ref) match {
      case List(policy) =>
        environment.fold(why => List(Violations.dataLocationUnverifiable(ref, s"where this job runs is not known: $why")), judge(policy, _))
      case Nil => List(Violations.dataLocationUnverifiable(ref, "no organizational policy this job is given defines it"))
      case _   => List(Violations.dataLocationUnverifiable(ref, "the organizational policy defines it more than once"))
    }

  private def judge(policy: DataLocationPolicy, environment: ExecutionEnvironment): List[Violation] =
    List(
      ("hosting environment", policy.hostingEnvironments, environment.hostingEnvironment),
      ("jurisdiction", policy.jurisdictions, environment.jurisdiction),
      ("processing region", policy.processingRegions, environment.processingRegion)
    ).collect {
      case (attribute, permitted, actual) if !DataLocationPolicy.permits(permitted, actual) =>
        Violations.dataLocationMismatch(policy.ref, attribute, permitted, actual)
    }

  /** `decide`, with the policies the settings name. */
  def evaluate(contract: Contract, config: ConfigSource, environment: => Either[String, ExecutionEnvironment]): List[Violation] =
    decide(contract, VerificationSetup.validOrgPolicyLayers(config).map(_._2), environment)

  /** Refuses the job for `violations`, if there are any: a FAILED validation is published to `sink`, then
    * `ContractViolationException` thrown. */
  def enforce(contract: Contract, violations: List[Violation], sink: Option[NotificationSink], runId: Option[String], job: Option[JobInfo]): Unit =
    if (violations.nonEmpty) {
      val result = VerificationResult.of(s"${contract.id}@${contract.version}", violations)
      VerificationPipeline.publishValidation(contract, result, sink, runId, job)
      val plan = ir.UnknownPlan("no transformation plan exists yet - the job was refused for where it may run")
      throw new ContractViolationException(result, VerificationPipeline.explain(contract, plan, result, headline(contract)))
    }

  private def headline(contract: Contract): String =
    if (contract.dataLocationPolicy.isEmpty) VerificationSetup.orgPolicyHeadline(contract)
    else s"Contract '${contract.id}@${contract.version}' may not be run here: its data location policy refuses this job."
}
