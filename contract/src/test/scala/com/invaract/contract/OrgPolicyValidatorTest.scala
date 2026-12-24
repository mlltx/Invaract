// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

import java.time.LocalDate

class OrgPolicyValidatorTest extends AnyFunSuite {

  private val requireCatalog = PolicyRule("catalog-required", PolicyType.RequireCatalog, Map.empty)

  test("a well-formed policy with no issues is valid") {
    val policy = OrgPolicy("1.0", List(requireCatalog))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.errors.isEmpty)
  }

  test("an empty version is an Error") {
    val result = OrgPolicyValidator.validate(OrgPolicy(""))
    assert(!result.isValid)
    assert(result.errors.exists(_.path == "version"))
  }

  test("a policy rule with an empty id is an Error") {
    val policy = OrgPolicy("1.0", List(PolicyRule("", PolicyType.RequireCatalog, Map.empty)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("Policy id must not be empty")))
  }

  test("a policy rule with an empty type is an Error") {
    val policy = OrgPolicy("1.0", List(PolicyRule("x", "", Map.empty)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("Policy type must not be empty")))
  }

  test("a known policy type with malformed properties is an Error, not silently accepted") {
    // require_field with no 'name' property - interpret returns None
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireField, Map.empty)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("an unrecognized policy type is not an Error - recorded, not interpreted - but is a Warning") {
    val policy = OrgPolicy("1.0", List(PolicyRule("custom", "some_future_type", Map("x" -> "y"))))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.warnings.exists(_.message.contains("will never be evaluated")))
  }

  test("require_extension with no 'key' property is an Error, not silently accepted") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireExtension, Map.empty)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("require_extension with a 'key' property is valid") {
    val policy = OrgPolicy("1.0", List(PolicyRule("owner-required", PolicyType.RequireExtension, Map("key" -> "owner"))))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_extension with a non-default scope is a Warning, since scope has no effect on it") {
    val policy = OrgPolicy(
      "1.0",
      List(PolicyRule("owner-required", PolicyType.RequireExtension, Map("key" -> "owner"), scope = PolicyScope.Outputs))
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid, "a Warning, not an Error - the rule still evaluates correctly")
    assert(result.warnings.exists(_.message.contains("no effect on require_extension")))
  }

  test("require_extension with a 'when' condition is also a Warning, for the same reason as scope") {
    val policy = OrgPolicy(
      "1.0",
      List(PolicyRule("owner-required", PolicyType.RequireExtension, Map("key" -> "owner"), when = Some(PolicyCondition("pii"))))
    )
    assert(OrgPolicyValidator.validate(policy).warnings.exists(_.message.contains("no effect on require_extension")))
  }

  test("require_extension with the default scope (All) and no 'when' triggers no warning") {
    val policy = OrgPolicy("1.0", List(PolicyRule("owner-required", PolicyType.RequireExtension, Map("key" -> "owner"))))
    assert(OrgPolicyValidator.validate(policy).warnings.isEmpty)
  }

  test("the scope/when warning is specific to require_extension - an ordinary dataset-scoped rule triggers nothing") {
    val policy = OrgPolicy(
      "1.0",
      List(PolicyRule("catalog-required", PolicyType.RequireCatalog, Map.empty, scope = PolicyScope.Outputs))
    )
    assert(OrgPolicyValidator.validate(policy).warnings.isEmpty)
  }

  test("require_format with no 'formats' property is an Error, not silently accepted") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireFormat, Map.empty)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("require_format with an empty 'formats' list is an Error") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireFormat, Map("formats" -> List.empty[String]))))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("require_format with a 'formats' property is valid") {
    val policy = OrgPolicy("1.0", List(PolicyRule("delta-only", PolicyType.RequireFormat, Map("formats" -> "delta"))))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_dataset_description is valid with no properties at all") {
    val policy = OrgPolicy("1.0", List(PolicyRule("described", PolicyType.RequireDatasetDescription, Map.empty)))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_dataset_type is valid with no 'types' property at all - unlike require_format, absence just means any declared type satisfies it") {
    val policy = OrgPolicy("1.0", List(PolicyRule("typed", PolicyType.RequireDatasetType, Map.empty)))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_dataset_type with a well-formed 'types' list is valid") {
    val policy = OrgPolicy("1.0", List(PolicyRule("output-typed", PolicyType.RequireDatasetType, Map("types" -> List("DATA_ASSET", "CONTROL")))))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_dataset_type with an empty 'types' list is an Error") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireDatasetType, Map("types" -> List.empty[String]))))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("require_dataset_type with an unrecognized type name in 'types' is an Error") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireDatasetType, Map("types" -> List("NOT_REAL")))))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("forbid_control_sensitivity_tags is valid with no 'tags' property at all - it falls back to the default pii/financial set") {
    val policy = OrgPolicy("1.0", List(PolicyRule("control-no-pii", PolicyType.ForbidControlSensitivityTags, Map.empty)))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("forbid_control_sensitivity_tags with a well-formed 'tags' list is valid") {
    val policy = OrgPolicy(
      "1.0",
      List(PolicyRule("control-no-restricted", PolicyType.ForbidControlSensitivityTags, Map("tags" -> List("restricted", "hr"))))
    )
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("forbid_control_sensitivity_tags with a scalar 'tags' value is valid") {
    val policy = OrgPolicy("1.0", List(PolicyRule("control-no-hr", PolicyType.ForbidControlSensitivityTags, Map("tags" -> "hr"))))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("forbid_control_sensitivity_tags with an empty 'tags' list is an Error") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.ForbidControlSensitivityTags, Map("tags" -> List.empty[String]))))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("require_control_registration is valid with no properties at all - defaults requireRegistration to true") {
    val policy = OrgPolicy("1.0", List(PolicyRule("control-registry", PolicyType.RequireControlRegistration, Map.empty)))
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_control_registration with a boolean 'requireRegistration' property is valid") {
    val policy = OrgPolicy(
      "1.0",
      List(PolicyRule("control-registry", PolicyType.RequireControlRegistration, Map("requireRegistration" -> java.lang.Boolean.FALSE)))
    )
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_control_registration with a non-boolean 'requireRegistration' property is an Error") {
    val policy = OrgPolicy(
      "1.0",
      List(PolicyRule("bad", PolicyType.RequireControlRegistration, Map("requireRegistration" -> "not-a-boolean")))
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("a controlTables entry with an empty location is an Error") {
    val policy = OrgPolicy("1.0", controlTables = List(ControlTableRegistration(location = "", owner = "data-platform-team")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("location must not be empty")))
  }

  test("a controlTables entry with an empty owner is an Error") {
    val policy = OrgPolicy("1.0", controlTables = List(ControlTableRegistration(location = "control.watermark", owner = "")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("owner must not be empty")))
  }

  test("two controlTables entries at the same normalized location is an Error") {
    val policy = OrgPolicy(
      "1.0",
      controlTables = List(
        ControlTableRegistration(location = "control/watermark", owner = "team-a"),
        ControlTableRegistration(location = "control\\watermark", owner = "team-b")
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("Duplicate controlTables location")))
  }

  test("a controlTables entry with a past reviewBy is a Warning, not an Error") {
    val now = LocalDate.of(2026, 1, 2)
    val policy = OrgPolicy(
      "1.0",
      controlTables = List(ControlTableRegistration(location = "control.watermark", owner = "team-a", reviewBy = Some(LocalDate.of(2026, 1, 1))))
    )
    val result = OrgPolicyValidator.validate(policy, now)
    assert(result.isValid)
    assert(result.warnings.exists(_.message.contains("no longer counts as registered")))
  }

  test("controlTables with entries but no require_control_registration policy attached is a Warning") {
    val policy = OrgPolicy("1.0", controlTables = List(ControlTableRegistration(location = "control.watermark", owner = "team-a")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.warnings.exists(_.message.contains("purely documentary")))
  }

  test("controlTables with entries AND a require_control_registration policy attached produces no 'documentary' warning") {
    val policy = OrgPolicy(
      "1.0",
      policies = List(PolicyRule("control-registry", PolicyType.RequireControlRegistration, Map.empty)),
      controlTables = List(ControlTableRegistration(location = "control.watermark", owner = "team-a"))
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.warnings.exists(_.message.contains("purely documentary")))
  }

  test("controlTables with entries AND only a require_registered_control_type policy produces no 'documentary' warning") {
    val policy = OrgPolicy(
      "1.0",
      policies = List(PolicyRule("registered-control-type", PolicyType.RequireRegisteredControlType, Map.empty)),
      controlTables = List(ControlTableRegistration(location = "control.watermark", owner = "team-a"))
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid && result.warnings.isEmpty)
  }

  test("require_registered_control_type with no controlTables in its document is a Warning naming the rule") {
    val policy = OrgPolicy(
      "1.0",
      policies = List(
        PolicyRule("described", PolicyType.RequireDatasetDescription, Map.empty),
        PolicyRule("registered-control-type", PolicyType.RequireRegisteredControlType, Map.empty)
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    val List(warning) = result.warnings
    assert(warning.path == "policies[1]")
    assert(warning.message.contains("'registered-control-type'") && warning.message.contains("no controlTables in this document"))
  }

  test("require_control_registration with no controlTables is not warned about: it still refuses every CONTROL dataset") {
    val policy = OrgPolicy("1.0", List(PolicyRule("control-registry", PolicyType.RequireControlRegistration, Map.empty)))
    assert(OrgPolicyValidator.validate(policy).warnings.isEmpty)
  }

  test("an empty controlTables list produces no 'documentary' warning either") {
    val policy = OrgPolicy("1.0")
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.warnings.exists(_.message.contains("purely documentary")))
  }

  test("require_extension_if with no 'ifKey'/'thenKey' properties is an Error, not silently accepted") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireExtensionIf, Map.empty)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("require_extension_if with only 'ifKey' (missing 'thenKey') is an Error") {
    val policy = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireExtensionIf, Map("ifKey" -> "status"))))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("malformed or missing properties")))
  }

  test("require_extension_if with 'ifKey' and 'thenKey' is valid") {
    val policy = OrgPolicy(
      "1.0",
      List(PolicyRule("sunset-if-deprecated", PolicyType.RequireExtensionIf, Map("ifKey" -> "status", "thenKey" -> "sunsetDate")))
    )
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("require_extension_if with a non-default scope is a Warning, since scope has no effect on it") {
    val policy = OrgPolicy(
      "1.0",
      List(
        PolicyRule(
          "sunset-if-deprecated",
          PolicyType.RequireExtensionIf,
          Map("ifKey" -> "status", "thenKey" -> "sunsetDate"),
          scope = PolicyScope.Outputs
        )
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid, "a Warning, not an Error - the rule still evaluates correctly")
    assert(result.warnings.exists(_.message.contains("no effect on require_extension_if")))
  }

  test("duplicate policy ids are an Error") {
    val policy = OrgPolicy(
      "1.0",
      List(
        PolicyRule("dup", PolicyType.RequireCatalog, Map.empty),
        PolicyRule("dup", PolicyType.RequireCatalog, Map.empty)
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("Duplicate policy id 'dup'")))
  }

  test("an exemption is valid when it references a real policy id, has a contractId and a reason") {
    val policy = OrgPolicy(
      "1.0",
      List(requireCatalog),
      exemptions = List(PolicyExemption("some_contract", List("catalog-required"), "legacy"))
    )
    assert(OrgPolicyValidator.validate(policy).isValid)
  }

  test("an exemption with an empty contractId is an Error") {
    val policy = OrgPolicy("1.0", List(requireCatalog), exemptions = List(PolicyExemption("", List("catalog-required"), "reason")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("contractId must not be empty")))
  }

  test("an exemption with no policyIds is an Error") {
    val policy = OrgPolicy("1.0", List(requireCatalog), exemptions = List(PolicyExemption("c", Nil, "reason")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("at least one policyId")))
  }

  test("an exemption referencing an unknown policy id is an Error") {
    val policy = OrgPolicy("1.0", List(requireCatalog), exemptions = List(PolicyExemption("c", List("does-not-exist"), "reason")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("unknown policy id 'does-not-exist'")))
  }

  test("an exemption with an empty reason is an Error") {
    val policy = OrgPolicy("1.0", List(requireCatalog), exemptions = List(PolicyExemption("c", List("catalog-required"), "")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("reason must not be empty")))
  }

  test("an exemption whose reviewBy is exactly 'now' is not expired - a Warning is not raised at the boundary") {
    val now = LocalDate.of(2026, 1, 1)
    val policy = OrgPolicy(
      "1.0",
      List(requireCatalog),
      exemptions = List(PolicyExemption("c", List("catalog-required"), "reason", Some(now)))
    )
    val result = OrgPolicyValidator.validate(policy, now)
    assert(!result.warnings.exists(_.message.contains("already passed")))
  }

  test("an exemption whose reviewBy is one day before 'now' is a Warning, not an Error") {
    val now = LocalDate.of(2026, 1, 2)
    val policy = OrgPolicy(
      "1.0",
      List(requireCatalog),
      exemptions = List(PolicyExemption("c", List("catalog-required"), "reason", Some(now.minusDays(1))))
    )
    val result = OrgPolicyValidator.validate(policy, now)
    assert(result.isValid) // still no Errors
    assert(result.warnings.exists(_.message.contains("already passed")))
  }

  test("an exemption with no reviewBy never triggers the expiry warning") {
    val policy = OrgPolicy("1.0", List(requireCatalog), exemptions = List(PolicyExemption("c", List("catalog-required"), "reason", None)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.warnings.isEmpty)
  }

  // -- customPolicyTypes -----------------------------------------------------

  private val lowercaseIdEvaluatorClass = classOf[ContractIdMustBeLowercaseEvaluator].getName

  test("a customPolicyTypes entry naming a resolvable class is valid, no issues") {
    val rule = PolicyRule("id-lowercase", "require_lowercase_id", Map.empty)
    val policy = OrgPolicy("1.0", List(rule), customPolicyTypes = Map("require_lowercase_id" -> lowercaseIdEvaluatorClass))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("a customPolicyTypes entry with an empty class name is an Error") {
    val rule = PolicyRule("id-lowercase", "require_lowercase_id", Map.empty)
    val policy = OrgPolicy("1.0", List(rule), customPolicyTypes = Map("require_lowercase_id" -> ""))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("class name must not be empty")))
  }

  test("a customPolicyTypes entry naming a class with no public no-arg constructor is an Error") {
    val rule = PolicyRule("id-lowercase", "require_lowercase_id", Map.empty)
    val policy = OrgPolicy(
      "1.0",
      List(rule),
      customPolicyTypes = Map("require_lowercase_id" -> classOf[NoNoArgConstructorCustomPolicyEvaluator].getName)
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(e => e.path == "customPolicyTypes.require_lowercase_id" && e.message.contains("could not be resolved")))
  }

  test("a customPolicyTypes entry naming a class that doesn't implement CustomPolicyEvaluator is an Error") {
    val rule = PolicyRule("id-lowercase", "require_lowercase_id", Map.empty)
    val policy = OrgPolicy(
      "1.0",
      List(rule),
      customPolicyTypes = Map("require_lowercase_id" -> classOf[NotACustomPolicyEvaluator].getName)
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.isValid)
  }

  test("a customPolicyTypes entry naming a class that doesn't exist is an Error") {
    val rule = PolicyRule("id-lowercase", "require_lowercase_id", Map.empty)
    val policy = OrgPolicy(
      "1.0",
      List(rule),
      customPolicyTypes = Map("require_lowercase_id" -> "com.invaract.contract.NoSuchClassAtAll")
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.isValid)
  }

  test("a customPolicyTypes entry colliding with a built-in PolicyType is a Warning, not an Error") {
    val policy = OrgPolicy(
      "1.0",
      List(requireCatalog),
      customPolicyTypes = Map(PolicyType.RequireCatalog -> lowercaseIdEvaluatorClass)
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.warnings.exists(w => w.path == s"customPolicyTypes.${PolicyType.RequireCatalog}" && w.message.contains("dead")))
  }

  test("a rule referencing a ruleType with a valid customPolicyTypes entry produces no 'will never be evaluated' warning") {
    val rule = PolicyRule("id-lowercase", "require_lowercase_id", Map.empty)
    val policy = OrgPolicy("1.0", List(rule), customPolicyTypes = Map("require_lowercase_id" -> lowercaseIdEvaluatorClass))
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.warnings.exists(_.message.contains("will never be evaluated")))
  }

  // -- typeGuarantees ----------------------------------------------------------

  private val alwaysConformsCheckClass = classOf[AlwaysConformsTypeGuaranteeCheck].getName

  test("a typeGuarantees.enabled entry naming a built-in TypeGuaranteeType is valid, no issues") {
    val policy = OrgPolicy("1.0", typeGuarantees = TypeGuaranteeConfig(enabled = List(TypeGuaranteeType.DataAssetSchemaConsistency)))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("a typeGuarantees.enabled entry naming a resolvable customTypeGuaranteeTypes class is valid, no issues") {
    val policy = OrgPolicy(
      "1.0",
      typeGuarantees = TypeGuaranteeConfig(
        enabled = List("my_custom_check"),
        customTypeGuaranteeTypes = Map("my_custom_check" -> alwaysConformsCheckClass)
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("a typeGuarantees.enabled entry with an empty string is an Error") {
    val policy = OrgPolicy("1.0", typeGuarantees = TypeGuaranteeConfig(enabled = List("")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("typeGuarantees.enabled entry must not be empty")))
  }

  test("a typeGuarantees.enabled entry naming neither a built-in nor a customTypeGuaranteeTypes check is a Warning, not an Error") {
    val policy = OrgPolicy("1.0", typeGuarantees = TypeGuaranteeConfig(enabled = List("some_future_check")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(result.warnings.exists(w => w.path == "typeGuarantees.enabled[0]" && w.message.contains("will never be evaluated")))
  }

  test("a customTypeGuaranteeTypes entry with an empty class name is an Error") {
    val policy = OrgPolicy("1.0", typeGuarantees = TypeGuaranteeConfig(customTypeGuaranteeTypes = Map("my_custom_check" -> "")))
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(_.message.contains("typeGuarantees.customTypeGuaranteeTypes class name must not be empty")))
  }

  test("a customTypeGuaranteeTypes entry naming a class with no public no-arg constructor is an Error") {
    val policy = OrgPolicy(
      "1.0",
      typeGuarantees = TypeGuaranteeConfig(
        customTypeGuaranteeTypes = Map("my_custom_check" -> classOf[NoNoArgConstructorTypeGuaranteeCheck].getName)
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.errors.exists(e => e.path == "typeGuarantees.customTypeGuaranteeTypes.my_custom_check" && e.message.contains("could not be resolved")))
  }

  test("a customTypeGuaranteeTypes entry naming a class that doesn't implement TypeGuaranteeCheck is an Error") {
    val policy = OrgPolicy(
      "1.0",
      typeGuarantees = TypeGuaranteeConfig(
        customTypeGuaranteeTypes = Map("my_custom_check" -> classOf[NotATypeGuaranteeCheck].getName)
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.isValid)
  }

  test("a customTypeGuaranteeTypes entry naming a class that doesn't exist is an Error") {
    val policy = OrgPolicy(
      "1.0",
      typeGuarantees = TypeGuaranteeConfig(customTypeGuaranteeTypes = Map("my_custom_check" -> "com.invaract.contract.NoSuchClassAtAll"))
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.isValid)
  }

  test("a customTypeGuaranteeTypes entry colliding with a built-in TypeGuaranteeType is a Warning, not an Error") {
    val policy = OrgPolicy(
      "1.0",
      typeGuarantees = TypeGuaranteeConfig(
        customTypeGuaranteeTypes = Map(TypeGuaranteeType.DataAssetSchemaConsistency -> alwaysConformsCheckClass)
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(result.isValid)
    assert(
      result.warnings.exists(w =>
        w.path == s"typeGuarantees.customTypeGuaranteeTypes.${TypeGuaranteeType.DataAssetSchemaConsistency}" && w.message.contains("dead")
      )
    )
  }

  test("an enabled check with a valid customTypeGuaranteeTypes entry produces no 'will never be evaluated' warning") {
    val policy = OrgPolicy(
      "1.0",
      typeGuarantees = TypeGuaranteeConfig(
        enabled = List("my_custom_check"),
        customTypeGuaranteeTypes = Map("my_custom_check" -> alwaysConformsCheckClass)
      )
    )
    val result = OrgPolicyValidator.validate(policy)
    assert(!result.warnings.exists(_.message.contains("will never be evaluated")))
  }

  // -- validateLayers (policy layering/inheritance) --------------------------

  test("validateLayers with no layers at all is valid, with no issues") {
    val result = OrgPolicyValidator.validateLayers(Nil)
    assert(result.isValid)
    assert(result.issues.isEmpty)
  }

  test("validateLayers with well-formed, non-overlapping layers is valid") {
    val orgWide = OrgPolicy("1.0", List(requireCatalog))
    val buOverlay = OrgPolicy("1.0", List(PolicyRule("bu-owner-required", PolicyType.RequireExtension, Map("key" -> "owner"))))
    val result = OrgPolicyValidator.validateLayers(List("org-wide" -> orgWide, "bu-overlay" -> buOverlay))
    assert(result.isValid)
    assert(result.warnings.isEmpty)
  }

  test("validateLayers surfaces each layer's own issues, path-prefixed with the caller-supplied label") {
    val orgWide = OrgPolicy("1.0", List(requireCatalog))
    val brokenOverlay = OrgPolicy("1.0", List(PolicyRule("bad", PolicyType.RequireField, Map.empty))) // missing required 'name'
    val result = OrgPolicyValidator.validateLayers(List("org-wide" -> orgWide, "bu-overlay" -> brokenOverlay))
    assert(!result.isValid)
    assert(result.errors.exists(e => e.path == "bu-overlay: policies[0]" && e.message.contains("malformed or missing properties")))
  }

  test("validateLayers: a policy id repeated across layers is a Warning, not an Error") {
    val orgWide = OrgPolicy("1.0", List(requireCatalog)) // id "catalog-required"
    val buOverlay = OrgPolicy("1.0", List(requireCatalog)) // same id, independent rule
    val result = OrgPolicyValidator.validateLayers(List("org-wide" -> orgWide, "bu-overlay" -> buOverlay))
    assert(result.isValid, "a Warning, not an Error - each layer still evaluates independently, no shadowing")
    assert(result.warnings.exists(w => w.path == "layers" && w.message.contains("'catalog-required'") && w.message.contains("more than one layer")))
  }

  test("validateLayers: a policy id unique to each layer triggers no cross-layer warning") {
    val orgWide = OrgPolicy("1.0", List(requireCatalog))
    val buOverlay = OrgPolicy("1.0", List(PolicyRule("bu-owner-required", PolicyType.RequireExtension, Map("key" -> "owner"))))
    val result = OrgPolicyValidator.validateLayers(List("org-wide" -> orgWide, "bu-overlay" -> buOverlay))
    assert(!result.warnings.exists(_.message.contains("more than one layer")))
  }

  test("validateLayers: an exemption naming an id from a different layer is reported as an unknown policy id, not silently allowed") {
    val orgWide = OrgPolicy("1.0", List(requireCatalog)) // id "catalog-required", owned by layer 0
    val buOverlay = OrgPolicy(
      "1.0",
      exemptions = List(PolicyExemption("some_contract", List("catalog-required"), "the BU wants this exempted"))
    )
    val result = OrgPolicyValidator.validateLayers(List("org-wide" -> orgWide, "bu-overlay" -> buOverlay))
    assert(!result.isValid)
    assert(result.errors.exists(e => e.path == "bu-overlay: exemptions[0]" && e.message.contains("unknown policy id 'catalog-required'")))
  }

  private def warningsFor(yaml: String): List[String] = {
    val result = OrgPolicyValidator.validate(OrgPolicyParser.parse("version: \"1.0\"\npolicies:\n" + yaml))
    assert(result.isValid, result.errors)
    result.warnings.map(_.toString)
  }

  test("properties nested under 'properties:' are a Warning saying where to write them: the rule runs with its defaults") {
    val warnings = warningsFor(
      """  - id: ok
        |    type: require_catalog
        |  - id: no-restricted
        |    type: forbid_control_sensitivity_tags
        |    properties:
        |      tags: [restricted]
        |""".stripMargin)
    assert(warnings == List(
      "[Warning] policies[1]: 'properties' is not a property forbid_control_sensitivity_tags reads, so it has no effect on policy " +
        "'no-restricted' (it reads 'tags'). Write a rule's properties next to 'type', not under a key of their own."
    ))
  }

  test("a property a built-in type does not read is a Warning each, in order, suggesting the one it is close to") {
    val warnings = warningsFor(
      """  - id: hive-only
        |    type: require_catalog
        |    zzz: 1
        |    tecnology: hive
        |    scpe: outputs
        |""".stripMargin)
    assert(warnings.map(_.split(" is not a property").head) == List("scpe", "tecnology", "zzz").map(k => s"[Warning] policies[0]: '$k'"))
    assert(warnings(0).endsWith("Did you mean 'scope'?") && warnings(1).endsWith("Did you mean 'technology'?"))
    assert(warnings(2).endsWith("(it reads 'technology')."), "nothing is close to it, so nothing is suggested")
  }

  test("a type that takes no properties says so") {
    assert(warningsFor("  - id: d\n    type: require_dataset_description\n    min: 3\n").head.contains("(it takes none)."))
  }

  test("every property a built-in type reads, with every common key, draws no Warning") {
    val warnings = warningsFor(
      """  - { id: a, type: require_catalog, technology: hive, description: d, scope: outputs, mode: warn, when: { sensitivityTag: pii } }
        |  - { id: b, type: require_field, name: f, fieldType: long }
        |  - { id: c, type: field_naming_convention, pattern: "[a-z]+" }
        |  - { id: d, type: require_extension, key: owner, value: x }
        |  - { id: e, type: require_format, formats: [delta] }
        |  - { id: f, type: require_dataset_description }
        |  - { id: g, type: require_extension_if, ifKey: a, ifValue: b, thenKey: c, thenValue: d }
        |  - { id: h, type: require_dataset_type, types: [SOURCE] }
        |  - { id: i, type: forbid_control_sensitivity_tags, tags: [pii] }
        |  - { id: j, type: require_control_registration, requireRegistration: false }
        |  - { id: k, type: require_absolute_location, catalogs: [spark_catalog] }
        |""".stripMargin)
    assert(warnings.isEmpty, warnings)
  }

  test("what each built-in type reads is listed for every type, so a new one cannot be left out") {
    assert(PolicyType.PropertiesOf.keySet == PolicyType.All)
  }

  test("a custom type's properties are its own: no Warning about them") {
    val rule = PolicyRule("x", "my_type", Map("properties" -> 1, "anything" -> 2))
    val issues = OrgPolicyValidator.validate(OrgPolicy("1.0", List(rule))).issues
    assert(!issues.exists(_.message.contains("is not a property")), issues)
  }
}
