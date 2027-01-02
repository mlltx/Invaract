// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractParser, ContractVersion, Dataset, Field, Schema}
import com.invaract.verification.notification.{InferenceStatus, JobInfo, MergeStatus}
import org.scalatest.funsuite.AnyFunSuite

class DryRunSummarySpec extends AnyFunSuite {

  private def schema(fields: (String, String)*) = Schema(fields.toList.map { case (n, t) => Field(n, t, required = true, nullable = true) })

  private def draft(inputLocation: String, outputLocation: String, outputSchema: Schema): Contract =
    Contract(
      "inferred_contract",
      ContractVersion(0, 1, 0),
      "draft",
      List(Dataset("input", inputLocation, None, schema("id" -> "long"))),
      List(Dataset("output", outputLocation, Some("parquet"), outputSchema, derivedFrom = Some(List("input")))),
      Nil,
      Map.empty
    )

  private val job = JobInfo(name = Some("nightly orders"), engine = Some("beam"))

  test("drafts that agree merge into one contract named after the job, with the status counts and the job") {
    val e = DryRunSummary.event(
      Map(InferenceStatus.Inferred -> 2L),
      List(draft("/in/orders", "/out/a", schema("id" -> "long")), draft("/in/orders", "/out/b", schema("id" -> "long"))),
      job,
      42L,
      Map("team" -> "sales")
    )
    assert(e.mergeStatus == MergeStatus.Merged && e.mergeConflicts.isEmpty)
    val merged = ContractParser.parse(e.mergedContractYaml.get)
    assert(merged.id == "nightly_orders" && merged.outputs.map(_.location) == List("/out/a", "/out/b"))
    assert(e.statusCounts == Map(InferenceStatus.Inferred -> 2L))
    assert(e.job == job && e.timestamp == 42L && e.metadata == Map("team" -> "sales"))
  }

  test("drafts that disagree about one location are a conflict, and no contract is guessed at") {
    val e = DryRunSummary.event(
      Map(InferenceStatus.Inferred -> 2L),
      List(draft("/in/orders", "/out/a", schema("id" -> "long")), draft("/in/orders", "/out/a", schema("id" -> "string"))),
      job,
      0L,
      Map.empty
    )
    assert(e.mergeStatus == MergeStatus.Conflict && e.mergedContractYaml.isEmpty && e.mergeConflicts.nonEmpty)
  }

  test("no drafts is NO_DRAFTS, and a job that wrote nothing recognised says so in its counts") {
    val none = DryRunSummary.event(Map.empty, Nil, job, 0L, Map.empty)
    assert(none.mergeStatus == MergeStatus.NoDrafts && none.mergedContractYaml.isEmpty && none.mergeConflicts.isEmpty)
    assert(none.statusCounts == Map(InferenceStatus.NoWritesObserved -> 1L))
    val skipped = DryRunSummary.event(Map(InferenceStatus.SkippedUnrecognized -> 1L), Nil, job, 0L, Map.empty)
    assert(skipped.statusCounts == Map(InferenceStatus.SkippedUnrecognized -> 1L))
  }

  test("the merged contract's id is the job's stable identity, made safe for a contract id") {
    assert(DryRunSummary.mergedContractId(JobInfo(jobId = Some("orders.daily-v2"), name = Some("ignored"))) == "orders.daily-v2")
    assert(DryRunSummary.mergedContractId(JobInfo(name = Some("my job/2024"))) == "my_job_2024")
    assert(DryRunSummary.mergedContractId(JobInfo(name = Some("2024 run"))) == "job_2024_run", "an id starts with a letter")
    assert(DryRunSummary.mergedContractId(JobInfo(name = Some("_x"))) == "job__x")
    assert(DryRunSummary.mergedContractId(JobInfo()) == ContractInference.InferredId)
    assert(DryRunSummary.mergedContractId(JobInfo(name = Some(""))) == ContractInference.InferredId)
  }
}

class DryRunSelfCheckSpec extends AnyFunSuite {
  import com.invaract.contract.{LogicalField, LogicalSchema, LogicalType}
  import com.invaract.ir.{DatasetRef, Read, Write}
  import com.invaract.verification.notification.SelfCheckStatus

  private val draft = ContractParser.parse(
    """id: inferred_contract
      |version: 0.1.0
      |status: draft
      |inputs:
      |  - { name: input, location: /in/orders, schema: { fields: [ { name: id, type: long } ] } }
      |outputs:
      |  - { name: output, location: /out/report, format: parquet, schema: { fields: [ { name: id, type: long } ] } }
      |""".stripMargin)
  private val columns = LogicalSchema(List(LogicalField("id", LogicalType.LongType, nullable = true)))
  private def plan(out: String) = Write(DatasetRef(out), Read(DatasetRef("/in/orders")), Some("parquet"))
  private def check(c: Contract, out: String = "/out/report") =
    held(DryRunPolicy.Unset, c, out)
  private def held(policy: DryRunPolicy, c: Contract = draft, out: String = "/out/report", mutation: Option[MutationClassification] = None,
                   options: VerificationOptions = VerificationOptions(), refusal: VerificationOptions => Option[UnverifiableOperation] = _ => None) =
    DryRunSelfCheck.of(ContractParser.write(c), _ => written(out, mutation), options, None, policy, (_, o) => refusal(o))
  private def written(out: String, mutation: Option[MutationClassification] = None) =
    CheckedWrite(plan(out), List("/in/orders" -> columns), columns, caseSensitive = true, mutation, Set.empty)

  test("a draft its own write passes is PASSED, with nothing to report") {
    assert(check(draft) == ((SelfCheckStatus.Passed, Nil, Nil)))
  }

  test("a draft its own write would not pass is FAILED, with the violations") {
    val (status, violations, notes) = check(draft, "/out/elsewhere")
    assert(status == SelfCheckStatus.Failed && violations.map(_.violationType) == List(ViolationType.OutputLocationMismatch) && notes.isEmpty)
  }

  test("a draft that is not a valid contract is INVALID, naming what is wrong, and is not verified") {
    val (status, violations, _) = check(draft.copy(id = ""))
    assert(status == SelfCheckStatus.Invalid && violations.nonEmpty && violations.forall(_.violationType == ViolationType.InvalidContract))
  }

  test("a self-check that throws is ERROR, with what it threw, never an exception into the job") {
    val (status, violations, notes) = DryRunSelfCheck.of(ContractParser.write(draft), _ => null, VerificationOptions(), None, DryRunPolicy.Unset)
    assert(status == SelfCheckStatus.Error && violations.isEmpty && notes.exists(_.startsWith("self-check threw NullPointerException")))
  }

  test("an output schema whose conversion throws is ERROR too") {
    val (status, _, notes) =
      DryRunSelfCheck.of(ContractParser.write(draft), _ => throw new IllegalStateException("no schema"), VerificationOptions(), None, DryRunPolicy.Unset)
    assert(status == SelfCheckStatus.Error && notes == List("self-check threw IllegalStateException: no schema"))
  }

  // --- the organizational policy ---

  private def policyOf(yaml: String): DryRunPolicy = {
    val file = java.nio.file.Files.createTempFile("invaract-policy", ".yaml")
    java.nio.file.Files.write(file, yaml.getBytes("UTF-8"))
    DryRunPolicy.of(ConfigSource.fromMap(Map(InvaractConf.OrgPolicy -> file.toString)))
  }
  private val ownerRequired = "version: \"1.0\"\npolicies:\n  - id: owner-required\n    type: require_extension\n    key: owner\n"

  test("a draft the policy would refuse is FAILED with ORG_POLICY_VIOLATION, beside what its own write breaks") {
    val policy = policyOf(ownerRequired)
    assert(policy.problem.isEmpty)
    val (status, violations, notes) = held(policy)
    assert(status == SelfCheckStatus.Failed && notes.isEmpty)
    assert(violations.map(_.violationType) == List(ViolationType.OrgPolicyViolation) && violations.head.message.contains("owner"))
    assert(held(policy, out = "/out/elsewhere")._2.map(_.violationType) == List(ViolationType.OrgPolicyViolation, ViolationType.OutputLocationMismatch))
  }

  test("contract metadata satisfies a policy that asks for it") {
    assert(held(policyOf(ownerRequired), DryRunReporting.tagged(draft, Map("owner" -> "orders"))) == ((SelfCheckStatus.Passed, Nil, Nil)))
  }

  test("a warn policy is a note, and the draft still passes") {
    val (status, violations, notes) = held(policyOf(ownerRequired + "    mode: warn\n"))
    assert(status == SelfCheckStatus.Passed && violations.isEmpty)
    assert(notes.size == 1 && notes.head.startsWith("organizational policy warning: ") && notes.head.contains("owner"))
  }

  test("the rules a policy adds are checked, about the row-level change and about the plan") {
    import com.invaract.ir.{DeleteScope, RowMutation}
    val policy = policyOf("version: \"1.0\"\ninject:\n  rules:\n    - type: forbid_unconditional_delete\n    - type: required_filter_columns\n      columns: [id]\n")
    val delete = MutationClassification.Extracted(MutationKind.Delete, RowMutation(delete = DeleteScope.Unconditional))
    val found = held(policy, mutation = Some(delete))
    assert(found._1 == SelfCheckStatus.Failed)
    assert(found._2.map(_.violationType).toSet == Set(ViolationType.RuleUnconditionalDelete, ViolationType.RuleRequiredFilterColumnsViolation))
    assert(held(policy)._2.map(_.violationType) == List(ViolationType.RuleRequiredFilterColumnsViolation))
    val unverifiable = held(policy, mutation = Some(MutationClassification.Unverifiable(MutationKind.Delete)))
    assert(unverifiable._2.map(_.violationType).contains(ViolationType.RuleUnverifiableDml))
  }

  test("a policy's verification floor is what the draft is held to") {
    val policy = policyOf("version: \"1.0\"\ninject:\n  minVerificationOptions:\n    rejectUndeclaredFields: true\n")
    val narrower = draft.copy(outputs = draft.outputs.map(o => o.copy(schema = Schema(List(Field("total", "long", required = false, nullable = true))))))
    val lenient = VerificationOptions(rejectUndeclaredFields = false)
    assert(held(DryRunPolicy.Unset, narrower, options = lenient)._1 == SelfCheckStatus.Passed)
    assert(held(policy, narrower, options = lenient)._2.map(_.violationType) == List(ViolationType.UndeclaredOutputColumn))
  }

  test("a policy that cannot be used never throws: a draft that would pass is ERROR with the reason, one that would fail is still FAILED") {
    val missing = DryRunPolicy.of(ConfigSource.fromMap(Map(InvaractConf.OrgPolicy -> "/no/such/policy.yaml")))
    assert(missing.policy.layers.isEmpty && missing.problem.exists(p => p.contains("could not be used") && p.contains("policy.yaml")))
    assert(held(missing) == ((SelfCheckStatus.Error, Nil, missing.problem.toList)))
    val failed = held(missing, out = "/out/elsewhere")
    assert(failed._1 == SelfCheckStatus.Failed && failed._3 == missing.problem.toList)
    // parses, but enforcement refuses it: an option this engine does not know
    assert(policyOf("version: \"1.0\"\ninject:\n  minVerificationOptions:\n    noSuchOption: true\n").problem.exists(_.contains("noSuchOption")))
  }

  test("a write the adapter refuses is FAILED with that refusal in place of its own violations, after the policy's, under the policy's floor") {
    val operation = UnverifiableOperation("Hidden", "this write reads a hidden source", "Read it openly.")
    def refusal(options: VerificationOptions) = if (options.rejectUndeclaredInputs) Some(operation) else None
    val floor = policyOf(ownerRequired + "inject:\n  minVerificationOptions:\n    rejectUndeclaredInputs: true\n")
    assert(held(DryRunPolicy.Unset, refusal = refusal)._1 == SelfCheckStatus.Passed)
    val (status, violations, _) = held(floor, out = "/out/elsewhere", refusal = refusal)
    assert(status == SelfCheckStatus.Failed && violations.map(_.violationType) == List(ViolationType.OrgPolicyViolation, ViolationType.UnverifiableWrite))
    assert(violations.last == Violations.unverifiableWrite(operation, "inferred_contract@0.1.0"))
    assert(held(DryRunPolicy.Unset, draft.copy(id = ""), refusal = _ => Some(operation))._1 == SelfCheckStatus.Invalid)
    val unusable = DryRunPolicy.Unset.copy(problem = Some("unreadable"))
    assert(held(unusable, refusal = _ => Some(operation))._1 == SelfCheckStatus.Failed, "refused whatever the policy says")
  }

  test("no policy configured is no policy, and no problem") {
    assert(DryRunPolicy.of(ConfigSource.empty) == DryRunPolicy.Unset)
  }

  test("the log lists what was found under its heading, and nothing when nothing was") {
    assert(DryRunReporting.findingsText("Found:", Nil, Nil) == "")
    val violation = Violations.unconditionalDeleteRule()
    assert(DryRunReporting.findingsText("Found:", List(violation), List("a note")) == s"\nFound:\n  - [${violation.violationType}] ${violation.message}\n  - a note")
  }

  test("only the Python package's jobs have datasets named by their contract") {
    assert(DryRunSummary.namesDatasets(Some("pythonio")))
    assert(!List(None, Some("spark"), Some("beam"), Some("beam-python")).exists(DryRunSummary.namesDatasets))
  }
}
