// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, OrgPolicy, OrgPolicyEvaluator, PolicyViolation}

/** The organizational policy layers a job runs under, base first, and what they do to its contract and options: the one place
  * that decides it, for enforcement (`VerificationSetup.enforceOrgPolicy`) and for a dry run (`DryRunPolicy`) alike. */
private[invaract] final case class OrgPolicyLayers(layers: List[OrgPolicy]) {

  /** `options` raised to the layers' floor. */
  def govern(options: VerificationOptions): VerificationOptions = layers.foldLeft(options)(VerificationSetup.applyMinVerificationOptions)

  /** `contract` with the rules the layers add to every contract. */
  def govern(contract: Contract): Contract = OrgPolicyEvaluator.applyInjectedRulesFromLayers(contract, layers)

  /** What the layers find in `governed` (a contract `govern` returned): what an `enforce` rule refuses it for, and what a
    * `warn` rule only reports. */
  def evaluate(governed: Contract): (List[Violation], List[Violation]) = {
    val evaluation = OrgPolicyEvaluator.evaluateLayers(governed, layers)
    (evaluation.enforceViolations.map(toViolation(governed, _)), evaluation.warnViolations.map(toViolation(governed, _)))
  }

  private def toViolation(contract: Contract, violation: PolicyViolation): Violation = {
    val location = violation.dataset.flatMap(name => (contract.inputs ++ contract.outputs).find(_.name == name)).map(_.location)
    Violations.orgPolicy(violation.message, violation.remediation, location, violation.policyId)
  }
}
