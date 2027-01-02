// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, Dataset, Field, RuleType}

/** Which `Capability`s a contract relies on, and what to do when the engine adapter has declared
  * one of them unsupported.
  *
  * This is the guard against the quietest failure a second engine could introduce: a contract that
  * declares a catalog requirement, a rule, a nested type or a format, run through an adapter that
  * simply does not check it - the write passes and the requirement was never looked at. With each
  * adapter's `AdapterCapabilities` declared completely and consulted here, that case is a loud
  * `UNSUPPORTED_CONTRACT_FEATURE` rejection instead.
  *
  * Only a capability that `enforcesContract` and is declared `Unsupported` blocks. `Partial` is
  * documented in the matrix but never blocks on its own (the adapter still checks what it can, and
  * fails closed where it cannot, e.g. `RULE_UNVERIFIABLE_DML`); the non-enforcing capabilities
  * (fingerprint, reporting, ...) never block.
  */
object CapabilityCheck {

  /** The capabilities `contract` (run with `options`) relies on, each with a short reason, in the
    * vocabulary's order. Includes the non-enforcing ones (fingerprint, sensitivity propagation) so a
    * report can show everything a contract asks of an adapter; `violations` filters to what blocks.
    */
  def required(contract: Contract, options: VerificationOptions): List[(Capability, String)] = {
    val datasets: List[Dataset] = contract.inputs ++ contract.outputs
    val fields: List[Field] = datasets.flatMap(d => allFields(d.schema.fields))
    val ruleTypes = contract.rules.map(_.ruleType).toSet

    def when(cond: Boolean, capability: Capability, why: => String): List[(Capability, String)] =
      if (cond) List(capability -> why) else Nil

    val firstNested = fields.find(f => f.isStruct || f.fieldType.contains("<"))
    val firstSensitive = fields.find(_.sensitivityTags.nonEmpty)
    val firstConstrained = contract.outputs.flatMap(_.schema.fields).find(_.constraints.nonEmpty)
    val firstPartitioned = contract.outputs.find(_.partitionKeys.nonEmpty)
    val firstWithCsv = datasets.find(_.csv.exists(_.declared.nonEmpty))
    val firstOutputFormat = contract.outputs.find(_.format.isDefined)
    val firstInputFormat = contract.inputs.find(_.format.isDefined)

    List(
      when(contract.inputs.nonEmpty, Capability.CheckInputExistence, s"it declares ${contract.inputs.size} input(s)"),
      // Every dataset declares a location, and a write is always checked against one.
      when(datasets.nonEmpty, Capability.CheckLocation, "it declares dataset locations"),
      when(fields.nonEmpty, Capability.CheckSchema, "it declares field schemas"),
      when(firstNested.isDefined, Capability.CheckNestedTypes, firstNested.map(f => s"field '${f.name}' has a nested type").getOrElse("")),
      when(firstOutputFormat.isDefined, Capability.CheckFormat, firstOutputFormat.map(o => s"output '${o.name}' declares a format").getOrElse("")),
      when(firstInputFormat.isDefined, Capability.CheckInputFormat, firstInputFormat.map(i => s"input '${i.name}' declares a format").getOrElse("")),
      when(contract.outputs.exists(_.saveMode.isDefined), Capability.CheckSaveMode, "an output declares a save mode"),
      when(firstPartitioned.isDefined, Capability.CheckPartitioning, firstPartitioned.map(o => s"output '${o.name}' declares partition keys").getOrElse("")),
      when(firstWithCsv.isDefined, Capability.CheckCsvOptions, firstWithCsv.map(d => s"dataset '${d.name}' declares CSV options").getOrElse("")),
      when(datasets.exists(_.catalog.isDefined), Capability.CheckCatalogRegistration, "a dataset declares a catalog requirement"),
      when(options.runtimeDataQuality && firstConstrained.isDefined, Capability.CheckRuntimeDataQuality,
        firstConstrained.map(f => s"runtimeDataQuality is enabled and output field '${f.name}' declares constraints").getOrElse("")),
      when((ruleTypes & RuleType.DmlTypes).nonEmpty, Capability.RulesDml, s"it declares DML rule(s): ${(ruleTypes & RuleType.DmlTypes).toList.sorted.mkString(", ")}"),
      when((ruleTypes & RuleType.PlanShapeTypes).nonEmpty, Capability.RulesPlanShape, s"it declares transformation-shape rule(s): ${(ruleTypes & RuleType.PlanShapeTypes).toList.sorted.mkString(", ")}"),
      when(contract.customRuleTypes.nonEmpty, Capability.RulesCustom, s"it declares custom rule type(s): ${contract.customRuleTypes.keys.toList.sorted.mkString(", ")}"),
      when(options.staticDataQuality, Capability.AnalysisStaticDataQuality, "staticDataQuality is enabled"),
      when(!options.staticDataQuality && options.mustProveConstraints && firstConstrained.isDefined, Capability.AnalysisStaticDataQuality,
        firstConstrained.map(f => s"output field '${f.name}' declares constraints, which requireProvenConstraints wants shown to hold (set it to false to write them " +
          "unchecked, or turn runtimeDataQuality on where the engine has it)").getOrElse("")),
      when(options.roleConsistency, Capability.AnalysisRoleConsistency, "roleConsistency is enabled"),
      when(options.fingerprintRequested, Capability.AnalysisFingerprint, "computeFingerprint is enabled"),
      when(firstSensitive.isDefined, Capability.AnalysisSensitivityPropagation, firstSensitive.map(f => s"field '${f.name}' carries sensitivity tags").getOrElse("")),
      when(contract.dataLocationPolicy.isDefined, Capability.PolicyDataLocation, s"it names data location policy '${contract.dataLocationPolicy.mkString}'")
    ).flatten
  }

  /** One `UNSUPPORTED_CONTRACT_FEATURE` per required, contract-enforcing capability `capabilities`
    * declares `Unsupported`, in vocabulary order. Empty for an adapter that supports (or partially
    * supports) everything the contract needs.
    */
  def violations(contract: Contract, options: VerificationOptions, capabilities: AdapterCapabilities): List[Violation] =
    required(contract, options).collect {
      case (capability, why) if capability.enforcesContract && capabilities.supportOf(capability) == Support.Unsupported =>
        Violations.unsupportedContractFeature(capabilities.adapter, capability, why, capabilities.entryOf(capability).note)
    }

  private def allFields(fields: List[Field]): List[Field] = fields.flatMap(f => f :: allFields(f.properties))
}
