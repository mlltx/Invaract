// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

import java.time.LocalDate

/** `require_data_location_policy`: an organization in which no contract may leave out where its job may run. */
class RequireDataLocationPolicyTest extends AnyFunSuite {

  private val now = LocalDate.of(2026, 1, 1)

  private def contract(policy: Option[DataLocationPolicyRef]) =
    Contract("sales", ContractVersion(1, 0, 0), "active", Nil, Nil, Nil, Map.empty, dataLocationPolicy = policy)
  private val named = contract(Some(DataLocationPolicyRef("uk", 1)))
  private val unnamed = contract(None)

  private def policy(rule: String, more: String = ""): OrgPolicy =
    OrgPolicyParser.parse(s"""version: "1.0"\npolicies: [ { id: say-where, type: require_data_location_policy$rule } ]\n$more""")

  test("a contract that names no policy is a violation of the contract as a whole, saying what to add; one that does is not") {
    assert(OrgPolicyEvaluator.evaluate(named, policy(""), now).allViolations.isEmpty)
    OrgPolicyEvaluator.evaluate(unnamed, policy(", description: Know where data goes."), now) match {
      case OrgPolicyEvaluation(List(v), Nil) =>
        assert(v.policyId == "say-where" && v.ruleType == "require_data_location_policy" && v.dataset.isEmpty)
        assert(v.message == "organizational policy 'say-where' (Know where data goes.) requires contract 'sales' to name a data location policy, " +
          "saying where its job may run, but it names none.")
        assert(v.remediation.startsWith("Add 'dataLocationPolicy: <id>@<version>' to the contract"))
      case other => fail(s"expected one enforced violation: $other")
    }
  }

  test("it is off without the rule, only reported in warn mode, and can exempt a contract until a date") {
    assert(OrgPolicyEvaluator.evaluate(unnamed, OrgPolicy("1.0"), now).allViolations.isEmpty)
    val warned = OrgPolicyEvaluator.evaluate(unnamed, policy(", mode: warn"), now)
    assert(warned.enforceViolations.isEmpty && warned.warnViolations.size == 1)
    val exempting = policy("", "exemptions: [ { contractId: sales, policyIds: [say-where], reason: moving, reviewBy: \"2026-02-01\" } ]\n")
    assert(OrgPolicyEvaluator.evaluate(unnamed, exempting, now).allViolations.isEmpty)
    assert(OrgPolicyEvaluator.evaluate(unnamed, exempting, LocalDate.of(2026, 2, 2)).enforceViolations.size == 1)
  }

  test("it takes no properties: one that seems to turn it off is an error, and 'scope', which does nothing, a warning") {
    assert(OrgPolicyValidator.validate(policy("")).issues.isEmpty)
    OrgPolicyValidator.validate(policy(", enabled: false")).errors match {
      case List(e) => assert(e.path == "policies[0]" && e.message.contains("takes no properties - remove the rule to turn it off"))
      case other   => fail(s"expected one error: $other")
    }
    val scoped = OrgPolicyValidator.validate(policy(", scope: outputs"))
    assert(scoped.isValid && scoped.warnings.exists(_.message.contains("no effect on require_data_location_policy")))
  }
}
