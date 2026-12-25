// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, OrgPolicy, OrgPolicyEvaluator}
import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

/** The organizational policy a dry run holds each draft to, so a platform sees what its policy would refuse before enforcement
  * is on. A dry run never stops a job: a policy that cannot be used, which enforcement refuses to start with, is `problem` here,
  * said once in the log and in every self-check.
  *
  * @param layers  the configured policy layers, base first; empty when none is configured or `problem` is set.
  * @param problem why the configured policy could not be used. */
private[invaract] final case class DryRunPolicy(layers: List[OrgPolicy], problem: Option[String]) {

  /** `options` raised to the policy's floor, as enforcement raises them. */
  def govern(options: VerificationOptions): VerificationOptions = layers.foldLeft(options)(VerificationSetup.applyMinVerificationOptions)

  /** `draft` with the rules the policy adds to every contract. */
  def govern(draft: Contract): Contract = OrgPolicyEvaluator.applyInjectedRulesFromLayers(draft, layers)

  /** What the policy finds in `draft`: the violations enforcement would refuse it for, and what its `warn` rules say. */
  def findings(draft: Contract): (List[Violation], List[String]) = {
    val governed = govern(draft)
    val evaluation = OrgPolicyEvaluator.evaluateLayers(governed, layers)
    (evaluation.enforceViolations.map(VerificationSetup.toViolation(governed, _)),
      evaluation.warnViolations.map(v => s"organizational policy warning: ${VerificationSetup.toViolation(governed, v).message}"))
  }
}

private[invaract] object DryRunPolicy {
  private val logger = LoggerFactory.getLogger(classOf[DryRunPolicy])

  /** No policy is configured. */
  val Unset: DryRunPolicy = DryRunPolicy(Nil, None)

  /** The policy `config` names. Never throws. */
  def of(config: ConfigSource): DryRunPolicy =
    try DryRunPolicy(VerificationSetup.checkedOrgPolicyLayers(config), None)
    catch {
      case NonFatal(e) =>
        val problem = s"the organizational policy could not be used, so drafts are not checked against it, and enforcement would refuse to start: ${e.getMessage}"
        logger.warn(LogText.oneLine(s"Invaract dry run: $problem"))
        DryRunPolicy(Nil, Some(problem))
    }
}
