// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

/** The organizational policy a dry run holds each draft to, so a platform sees what its policy would refuse before enforcement
  * is on. A dry run never stops a job: a policy that cannot be used, which enforcement refuses to start with, is `problem` here,
  * said once in the log and in every self-check.
  *
  * @param policy  the policy, with no layers when none is configured or `problem` is set.
  * @param problem why the configured policy could not be used. */
private[invaract] final case class DryRunPolicy(policy: OrgPolicyLayers, problem: Option[String])

private[invaract] object DryRunPolicy {
  private val logger = LoggerFactory.getLogger(classOf[DryRunPolicy])

  /** No policy is configured. */
  val Unset: DryRunPolicy = DryRunPolicy(OrgPolicyLayers(Nil), None)

  /** The policy `config` names. Never throws. */
  def of(config: ConfigSource): DryRunPolicy =
    try DryRunPolicy(VerificationSetup.checkedOrgPolicyLayers(config), None)
    catch {
      case NonFatal(e) =>
        val problem = s"the organizational policy could not be used, so drafts are not checked against it, and enforcement would refuse to start: ${e.getMessage}"
        logger.warn(LogText.oneLine(s"Invaract dry run: $problem"))
        Unset.copy(problem = Some(problem))
    }
}
