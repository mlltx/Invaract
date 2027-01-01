// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import com.invaract.verification.{AdapterCapabilities, Capability, CapabilityCheck, OutputChecker, ViolationType}

import org.scalatest.funsuite.AnyFunSuite

/** The kit tested against itself: the reference adapter (built on the SPI, no engine) must pass
  * every scenario - which proves the scenarios are consistent - and deliberately dishonest adapters
  * must be caught, which proves the kit can fail.
  */
class ConformanceKitSpec extends AnyFunSuite with QuickLineageRetries {

  // --- the catalogue itself -----------------------------------------------------------------------

  test("scenario ids are unique") {
    val ids = Scenarios.all.map(_.id)
    assert(ids.distinct == ids)
  }

  test("every capability is either the focus of a scenario or listed, with a reason, as not covered - never both, never neither") {
    val everything = Capability.all.toSet
    val covered = Scenarios.covered
    val uncovered = Scenarios.notCovered.keySet
    assert(covered.intersect(uncovered).isEmpty, s"both covered and listed as not covered: ${covered.intersect(uncovered).map(_.id)}")
    assert((covered ++ uncovered) == everything, s"neither: ${(everything -- covered -- uncovered).map(_.id)}")
    assert(Scenarios.notCovered.values.forall(_.trim.nonEmpty))
  }

  test("attested and gaps are disjoint, and together are exactly notCovered") {
    assert(Scenarios.attested.keySet.intersect(Scenarios.gaps.keySet).isEmpty)
    assert(Scenarios.notCovered == (Scenarios.attested ++ Scenarios.gaps))
    assert(Scenarios.attested.nonEmpty)
  }

  test("a report lists an adapter's unchecked claims as attested (a job cannot check them) or gaps (the kit cannot yet)") {
    val claims = declaring(Map("config.zeroCodeInstall" -> (("supported", None)), "policy.organizational" -> (("partial", Some("one policy layer")))))
    val report = Conformance.evaluate(new ReferenceAdapter(claims))
    assert(report.unverifiedClaims.toSet == Set(Capability.ConfigZeroCodeInstall, Capability.PolicyOrganizational))
    assert(report.attestedClaims.toSet == Set(Capability.ConfigZeroCodeInstall, Capability.PolicyOrganizational))
    // The kit has no gap today: every capability a job can show is shown by a scenario.
    assert(Scenarios.gaps.isEmpty && report.gapClaims.isEmpty)
  }

  // Capabilities no contract "relies on" (they describe what the engine reports, not what a contract asks for).
  // Lineage, sensitivity and boundary resolution describe what an adapter's translation preserves, not what a contract asks for.
  private val notDerivable = Set(
    Capability.ReportingNotifications, Capability.AnalysisFunctionCatalog, Capability.FailClosedUnverifiableWrites,
    Capability.LineageColumnLevel, Capability.AnalysisSensitivityPropagation, Capability.LineageBoundaryResolution
  )

  test("a scenario's focus is something its own contract or operations actually exercise") {
    Scenarios.all.foreach { s =>
      // a contract declaring an output the job never writes is what check.outputsWritten is about
      val unwritten = OutputChecker.unwrittenOutputs(s.contract.outputs, s.job.writtenLocations).nonEmpty
      // a job attached through configuration relies on what its configuration points at
      val attached: Set[Capability] = s.attach match {
        case Some(_: Attachment.Registry)    => Set(Capability.ConfigContractRegistry)
        case Some(_: Attachment.OpenLineage) => Set(Capability.ReportingOpenLineage)
        case Some(_)                         => Set(Capability.ConfigLocationRefs)
        case None                         => Set.empty
      }
      val relied = CapabilityCheck.required(s.contract, s.options).map(_._1).toSet ++ attached ++
        (if (unwritten) Set(Capability.CheckOutputsWritten) else Set.empty)
      s.focus.foreach { c =>
        assert(
          relied.contains(c) || s.operations.contains(c) || notDerivable.contains(c),
          s"scenario '${s.id}' names '${c.id}' as its focus, but nothing in it relies on that capability"
        )
      }
    }
  }

  test("the settings check catches a setting the engine never reads, and leaves out only the ones declared inapplicable") {
    val values = Settings.distinct
    assert(values.keySet == com.invaract.verification.InvaractConf.All.toSet && values.values.toSet.size == values.size)
    val reads = com.invaract.verification.ConfigSource.fromMap(values)
    assert(Settings.unreachable(reads, values, Set.empty) == Nil)
    val losesTwo = com.invaract.verification.ConfigSource.fromMap(values - "locationUrl" - "jobId")
    assert(Settings.unreachable(losesTwo, values, Set.empty) == List("locationUrl", "jobId"))
    assert(Settings.unreachable(losesTwo, values, Set("jobId")) == List("locationUrl"))
    // a setting read back with another value is not reached either
    val garbles = com.invaract.verification.ConfigSource.fromMap(values + ("contract" -> "something else"))
    assert(Settings.unreachable(garbles, values, Set.empty) == List("contract"))
    // a setting the kit gave no value (one left out as inapplicable) is not reached unless it is declared inapplicable
    assert(Settings.unreachable(reads, values - "orgPolicy", Set.empty) == List("orgPolicy"))
  }

  test("a run that wrote no validation events reads as a pass with nothing published, which the notification checks then catch") {
    val nowhere = java.nio.file.Files.createTempDirectory("invaract-kit-").resolve("events.jsonl")
    assert(Attached.outcomeOf(nowhere) == ScenarioOutcome.Passed(Nil, eventEngines = Nil))
  }

  test("an attached scenario takes no options, expectations of analyses or analyses in code, and only one can be stopped") {
    val attached = Scenarios.all.find(_.attach.isDefined).get
    val plain = Scenarios.all.find(s => s.attach.isEmpty && s.expect == Expectation.Pass).get
    assert(attached.copy(id = "copy").attach == attached.attach) // its own shape constructs
    intercept[IllegalArgumentException](attached.copy(options = com.invaract.verification.VerificationOptions(rejectUndeclaredFields = true)))
    intercept[IllegalArgumentException](attached.copy(expectNonDeterministic = Some(Set.empty)))
    intercept[IllegalArgumentException](attached.copy(analysis = Analysis(unverifiableInputs = Some(Set.empty))))
    intercept[IllegalArgumentException](plain.copy(expect = Expectation.Stopped(Set("x"))))
    assert(plain.copy(attach = attached.attach, expect = Expectation.Stopped(Set("x"))).attach.isDefined)
  }

  // --- the reference adapter: no engine, the SPI only --------------------------------------------

  private val reference = new ReferenceAdapter

  test("the reference adapter conforms to every scenario, skipping none") {
    val report = Conformance.evaluate(reference)
    assert(report.failures.map(r => r.scenario.id -> r.verdict) == Nil)
    assert(report.skipped == Nil)
    assert(report.conforming.size == Scenarios.all.size)
  }

  test("the reference adapter's declaration parses and names itself") {
    assert(ReferenceAdapter.declared.adapter == "reference")
  }

  test("the reference adapter's claims the kit cannot verify are exactly its supported capabilities outside the catalogue") {
    // It declares only what the scenarios cover as supported, so nothing is left unverified.
    assert(Conformance.unverifiedClaims(reference.capabilities) == Nil)
  }

  // --- the kit must be able to fail --------------------------------------------------------------

  /** Wraps an adapter, changing what it is handed or what it reports - a stand-in for a real adapter's bug. */
  private class Tampered(
      val delegate: ConformanceAdapter,
      contractOf: com.invaract.contract.Contract => com.invaract.contract.Contract = identity,
      outcomeOf: ScenarioOutcome => ScenarioOutcome = identity
  ) extends ConformanceAdapter {
    override def capabilities: AdapterCapabilities = delegate.capabilities
    override def run(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, o: com.invaract.verification.VerificationOptions): ScenarioOutcome =
      outcomeOf(delegate.run(id, contractOf(c), j, o))
    override def translation(id: String, j: ScenarioJob): Option[com.invaract.ir.Plan] = delegate.translation(id, j)
    // a job attached through configuration is never handed its contract, so tampering with `run` cannot reach it
    override def attached(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, settings: Map[String, String]): Option[AttachedRun] =
      delegate.attached(id, c, j, settings)
    override def bundlesRegistryClient: Boolean = delegate.bundlesRegistryClient
  }

  private def failingIds(adapter: ConformanceAdapter): Set[String] = Conformance.evaluate(adapter).failures.map(_.scenario.id).toSet

  /** The scenarios whose contract is handed to the adapter in code (`run`): the ones a tampered `run` can affect. */
  private val handed = Scenarios.all.filter(_.attach.isEmpty)

  test("an adapter that claims check.format but never checks it is caught on exactly the format scenario that needs it") {
    val liar = new Tampered(reference, contractOf = c => c.copy(outputs = c.outputs.map(_.copy(format = None))))
    assert(failingIds(liar) == Set("output-format-mismatch"))
  }

  test("an adapter that lets an untranslatable write through unchecked is caught on exactly the fail-closed scenario") {
    val letsItThrough = new Tampered(
      reference,
      outcomeOf = {
        case r: ScenarioOutcome.Rejected if r.violationTypes == Set(com.invaract.verification.ViolationType.UnverifiableWrite) => ScenarioOutcome.Passed(Nil)
        case other => other
      }
    )
    assert(failingIds(letsItThrough) == Set("untranslatable-write-fails-closed"))
  }

  test("an adapter that declares fail-closed unsupported has the scenario skipped, not failed") {
    val caps = declaring(Map("failClosed.unverifiableWrites" -> (("unsupported", Some("not implemented")))))
    val report = Conformance.evaluate(new ReferenceAdapter(caps))
    assert(report.skipped.map(_.scenario.id) == List("untranslatable-write-fails-closed"))
    assert(report.failures.isEmpty)
  }

  test("an adapter that claims check.saveMode but never checks it is caught") {
    val liar = new Tampered(reference, contractOf = c => c.copy(outputs = c.outputs.map(_.copy(saveMode = None))))
    assert(failingIds(liar) == Set("output-save-mode-mismatch"))
  }

  test("an adapter that lets everything through is caught on every scenario that expects a rejection") {
    val permissive = new Tampered(reference, outcomeOf = o => ScenarioOutcome.Passed(o.statuses, o.nonDeterministicColumns, o.dataQuality, o.roles, o.unverifiableInputs))
    val expectingReject = handed.filter(_.expect.isInstanceOf[Expectation.Reject]).map(_.id).toSet
    assert(failingIds(permissive) == expectingReject)
  }

  test("an adapter that blocks everything is caught on every scenario that expects a pass") {
    val paranoid = new Tampered(reference, outcomeOf = o => ScenarioOutcome.Rejected(Set(ViolationType.MissingOutput), o.statuses))
    val expectingPass = handed.filter(_.expect == Expectation.Pass).map(_.id).toSet
    val expectingOtherReject = handed.filter(s => s.expect == Expectation.Reject(Set(ViolationType.MissingOutput))).map(_.id).toSet
    assert(failingIds(paranoid) == handed.map(_.id).toSet -- expectingOtherReject)
    assert(expectingPass.subsetOf(failingIds(paranoid)))
  }

  test("an adapter that claims notifications but publishes none is caught on every scenario") {
    val silent = new Tampered(reference, outcomeOf = {
      case p: ScenarioOutcome.Passed   => p.copy(statuses = Nil)
      case r: ScenarioOutcome.Rejected => r.copy(statuses = Nil)
    })
    assert(failingIds(silent) == handed.map(_.id).toSet)
  }

  test("an adapter that throws instead of reporting a verdict is a divergence, not a crash of the kit") {
    val crashing = new ConformanceAdapter {
      override def capabilities: AdapterCapabilities = reference.capabilities
      override def run(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, o: com.invaract.verification.VerificationOptions): ScenarioOutcome =
        throw new IllegalStateException("engine exploded")
      override def attached(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, settings: Map[String, String]): Option[AttachedRun] =
        throw new IllegalStateException("engine exploded")
    }
    val report = Conformance.evaluate(crashing)
    assert(report.failures.size == Scenarios.all.size)
    assert(report.failures.forall(_.verdict.asInstanceOf[ScenarioVerdict.Diverges].reason.contains("engine exploded")))
  }

  test("an adapter whose engine function names never reach the catalog is caught: its generated id is not reported non-deterministic") {
    val forgetsAliases = new Tampered(reference, outcomeOf = {
      case p: ScenarioOutcome.Passed   => p.copy(nonDeterministicColumns = Set.empty)
      case r: ScenarioOutcome.Rejected => r.copy(nonDeterministicColumns = Set.empty)
    })
    assert(failingIds(forgetsAliases) == Set("fingerprint-flags-a-generated-id"))
  }

  test("an adapter that flags everything non-deterministic is caught on the deterministic job too") {
    val overeager = new Tampered(reference, outcomeOf = {
      case p: ScenarioOutcome.Passed   => p.copy(nonDeterministicColumns = Set("id", "total", "token"))
      case r: ScenarioOutcome.Rejected => r
    })
    assert(failingIds(overeager) == Set("fingerprint-flags-nothing-for-a-deterministic-job", "fingerprint-flags-a-generated-id"))
  }

  test("an adapter that exposes no translation diverges on exactly the scenarios that read the plan, and nowhere else") {
    val noPlan = new Tampered(reference) {
      override def translation(id: String, j: ScenarioJob): Option[com.invaract.ir.Plan] = None
    }
    assert(failingIds(noPlan) == Scenarios.all.filter(_.analysis.needsTranslation).map(_.id).toSet)
    assert(Scenarios.all.exists(_.analysis.needsTranslation))
  }

  // --- honest declarations are held to what they say -----------------------------------------------

  private def declaring(overrides: Map[String, (String, Option[String])]): AdapterCapabilities = {
    val base = scala.io.Source.fromInputStream(getClass.getClassLoader.getResourceAsStream("reference/invaract-capabilities-reference.yaml"), "UTF-8").mkString
    val lines = base.split("\n").toList
    val rewritten = new StringBuilder
    var skip = false
    lines.foreach { line =>
      val key = line.trim.stripSuffix(":")
      if (line.startsWith("  ") && !line.startsWith("    ") && line.trim.endsWith(":")) {
        overrides.get(key) match {
          case Some((status, note)) =>
            rewritten.append(s"  $key:\n    status: $status\n")
            note.foreach(n => rewritten.append(s"    note: $n\n"))
            skip = true
          case None => rewritten.append(line + "\n"); skip = false
        }
      } else if (!skip) rewritten.append(line + "\n")
    }
    AdapterCapabilities.parse(rewritten.toString).fold(e => throw new AssertionError(e.mkString("; ")), identity)
  }

  // --- per-write read attribution -----------------------------------------------------------------

  private val partialInputs = declaring(Map("check.inputExistence" -> (("partial", Some("which reads fed a write is not known")))))

  test("an adapter that cannot attribute reads to a write is held to a scenario's violations except the missing input attribution shows") {
    val stray = scenario("an-undeclared-second-write-is-blocked")
    assert(stray.expect == Expectation.Reject(Set(ViolationType.OutputLocationMismatch, ViolationType.MissingInput)))
    assert(Conformance.expectationFor(stray, partialInputs) == Right(Conformance.Expected.RejectExactly(Set(ViolationType.OutputLocationMismatch))))
    assert(Conformance.expectationFor(stray, ReferenceAdapter.declared) == Right(Conformance.Expected.RejectExactly(stray.expect.asInstanceOf[Expectation.Reject].violationTypes)))
  }

  test("an excuse belongs to its capability: another capability declared partial excuses nothing") {
    val stray = scenario("an-undeclared-second-write-is-blocked")
    val otherPartial = declaring(Map("check.format" -> (("partial", Some("only some formats")))))
    assert(Conformance.expectationFor(stray, otherPartial) == Right(Conformance.Expected.RejectExactly(stray.expect.asInstanceOf[Expectation.Reject].violationTypes)))
  }

  test("only the scenarios listed for per-write read attribution are relaxed, and only their missing input") {
    assert(Scenarios.partialExcuses.keySet.subsetOf(Scenarios.all.map(_.id).toSet))
    assert(Scenarios.partialExcuses.values.forall(e => e.why.trim.nonEmpty && e.violationTypes.nonEmpty))
    // a missing input that is not about attribution is still required of an adapter declaring check.inputExistence partial
    val notRead = scenario("declared-input-not-read")
    assert(Conformance.expectationFor(notRead, partialInputs) == Right(Conformance.Expected.RejectExactly(Set(ViolationType.MissingInput))))
    // the relaxed scenario still has to be blocked
    Scenarios.all.filter(s => Scenarios.partialExcuses.contains(s.id)).foreach { s =>
      assert(Conformance.expectationFor(s, partialInputs).exists(_ != Conformance.Expected.Pass), s.id)
    }
  }

  // --- partial refusals ---------------------------------------------------------------------------

  test("a scenario a partial adapter may refuse as unverifiable: either answer conforms for it, neither for anyone else") {
    assert(Scenarios.partialRefusals.keySet.subsetOf(Scenarios.all.map(_.id).toSet))
    assert(Scenarios.partialRefusals.values.forall(_.why.trim.nonEmpty))
    val silentPartial = declaring(Map(
      "check.partitioning" -> (("partial", Some("some writes state no save mode"))),
      "reporting.notifications" -> (("unsupported", Some("publishes nothing")))
    ))
    val overwrite = scenario("partition-overwrite-mode-mismatch")
    val types = overwrite.expect.asInstanceOf[Expectation.Reject].violationTypes
    val expected = Conformance.expectationFor(overwrite, silentPartial).fold(r => fail(r), identity)
    assert(expected == Conformance.Expected.RejectExactlyOrUnverifiable(types))
    def verdict(outcome: ScenarioOutcome) = Conformance.judge(expected, outcome, silentPartial, None, Analysis(), 1)
    assert(verdict(new RecordingSink().rejected(types)) == ScenarioVerdict.Conforms)
    assert(verdict(new RecordingSink().rejected(Set(ViolationType.UnverifiableWrite))) == ScenarioVerdict.Conforms)
    assert(verdict(new RecordingSink().rejected(types + ViolationType.UnverifiableWrite)).isInstanceOf[ScenarioVerdict.Diverges], "alone")
    assert(verdict(new RecordingSink().rejected(Set(ViolationType.OutputLocationMismatch))).isInstanceOf[ScenarioVerdict.Diverges])
    assert(verdict(new RecordingSink().passed).isInstanceOf[ScenarioVerdict.Diverges])
    // an adapter that supports the capability is held to the violations, and another scenario is never relaxed
    assert(Conformance.expectationFor(overwrite, ReferenceAdapter.declared) == Right(Conformance.Expected.RejectExactly(types)))
    val unpartitioned = scenario("partitioned-output-written-unpartitioned")
    assert(Conformance.expectationFor(unpartitioned, silentPartial).exists(_.isInstanceOf[Conformance.Expected.RejectExactly]))
    // the catalogue forecasts the violations, the answer an adapter that can tell gives
    assert(ScenarioCatalogue.forecast(overwrite, silentPartial) == ScenarioCatalogue.Forecast.Blocks(types))
  }

  test("the relaxed scenario is judged on what remains: the location mismatch alone conforms, a pass does not") {
    // an adapter that publishes no events, so the verdict alone is judged
    val silent = declaring(
      Map(
        "check.inputExistence" -> (("partial", Some("which reads fed a write is not known"))),
        "reporting.notifications" -> (("unsupported", Some("publishes nothing")))
      )
    )
    val stray = scenario("an-undeclared-second-write-is-blocked")
    val expected = Conformance.expectationFor(stray, silent).fold(r => fail(r), identity)
    assert(Conformance.judge(expected, new RecordingSink().rejected(Set(ViolationType.OutputLocationMismatch)), silent, None, Analysis(), 2) == ScenarioVerdict.Conforms)
    assert(Conformance.judge(expected, new RecordingSink().rejected(stray.expect.asInstanceOf[Expectation.Reject].violationTypes), silent, None, Analysis(), 2).isInstanceOf[ScenarioVerdict.Diverges])
    assert(Conformance.judge(expected, new RecordingSink().passed, silent, None, Analysis(), 2).isInstanceOf[ScenarioVerdict.Diverges])
  }

  test("an adapter that honestly declares check.format unsupported must block a contract that declares a format, with UNSUPPORTED_CONTRACT_FEATURE") {
    val honest = new ReferenceAdapter(declaring(Map("check.format" -> (("unsupported", Some("this engine has no format concept"))))))
    val report = Conformance.evaluate(honest)
    assert(report.failures == Nil)
    // The two format scenarios now expect the loud rejection, not the structural verdict.
    val formatResults = report.results.filter(_.scenario.focus.contains(Capability.CheckFormat))
    assert(formatResults.size == 2 && formatResults.forall(_.verdict == ScenarioVerdict.Conforms))
  }

  test("declaring a capability unsupported does not excuse an adapter that quietly passes anyway") {
    val declared = declaring(Map("check.format" -> (("unsupported", Some("no formats")))))
    val permissive = new Tampered(new ReferenceAdapter(declared), outcomeOf = o => ScenarioOutcome.Passed(o.statuses))
    assert(failingIds(permissive).contains("output-format-mismatch"))
    assert(failingIds(permissive).contains("output-format-matches"))
  }

  test("a scenario that needs something the engine does not have is skipped with the adapter's own reason, not failed") {
    val noFilter = new ReferenceAdapter(declaring(Map("write.batch" -> (("not-applicable", Some("the engine only streams"))))))
    val report = Conformance.evaluate(noFilter)
    assert(report.failures == Nil)
    // the row-level DML scenarios need a different operation than a batch write, so they still run, and conform
    val needsBatchWrite = Scenarios.all.filter(_.operations.contains(Capability.WriteBatch))
    assert(report.skipped.map(_.scenario.id).toSet == needsBatchWrite.map(_.id).toSet)
    assert(report.conforming.map(_.scenario.id).toSet == Scenarios.all.filterNot(_.operations.contains(Capability.WriteBatch)).map(_.id).toSet)
    assert(report.conforming.nonEmpty)
    assert(report.skipped.forall(_.verdict.asInstanceOf[ScenarioVerdict.Skipped].reason.contains("the engine only streams")))
  }

  test("an unsupported capability that does not enforce a contract requirement skips the scenario rather than demanding a rejection") {
    val noRead = new ReferenceAdapter(declaring(Map("read.batch" -> (("unsupported", Some("sources are push-only"))))))
    val report = Conformance.evaluate(noRead)
    assert(report.failures == Nil)
    // every scenario that reads is skipped; those that need no batch read (fail-closed, row-level DML, streaming) still run, and conform
    assert(report.skipped.map(_.scenario.id).toSet == Scenarios.all.filter(_.operations.contains(Capability.ReadBatch)).map(_.id).toSet)
    assert(
      report.conforming.map(_.scenario.id).toSet ==
        Set(
          "untranslatable-write-fails-closed", "row-level-delete-checked-as-write", "row-level-delete-own-table-is-not-an-input",
          "unconditional-delete-forbidden", "always-true-delete-forbidden", "filtered-delete-allowed",
          "streaming-write-is-checked-like-a-batch-write", "streaming-write-to-the-wrong-location"
        )
    )
  }

  test("an adapter claiming a capability the kit has no scenario for has it listed as unverified") {
    val claims = declaring(Map("config.zeroCodeInstall" -> (("supported", None))))
    assert(Conformance.unverifiedClaims(claims) == List(Capability.ConfigZeroCodeInstall))
  }

  // --- the row-level DML and catalog scenarios must be able to fail too ------------------------

  test("an adapter that lets an unconditional DELETE through is caught on exactly the DELETE rule scenario") {
    val letsItThrough = new Tampered(
      reference,
      outcomeOf = {
        case r: ScenarioOutcome.Rejected if r.violationTypes == Set(ViolationType.RuleUnconditionalDelete) => ScenarioOutcome.Passed(r.statuses)
        case other => other
      }
    )
    assert(failingIds(letsItThrough) == Set("unconditional-delete-forbidden", "always-true-delete-forbidden"))
  }

  test("an adapter that wrongly rejects a filtered DELETE is caught on exactly that scenario") {
    val rejectsFilteredDelete = new ConformanceAdapter {
      override def capabilities: AdapterCapabilities = reference.capabilities
      override def run(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, o: com.invaract.verification.VerificationOptions): ScenarioOutcome =
        if (id == "filtered-delete-allowed") ScenarioOutcome.Rejected(Set(ViolationType.RuleUnconditionalDelete), List("FAILED"))
        else reference.run(id, c, j, o)
      override def translation(id: String, j: ScenarioJob): Option[com.invaract.ir.Plan] = reference.translation(id, j)
      override def attached(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, settings: Map[String, String]): Option[AttachedRun] =
        reference.attached(id, c, j, settings)
      override def bundlesRegistryClient: Boolean = reference.bundlesRegistryClient
    }
    assert(failingIds(rejectsFilteredDelete) == Set("filtered-delete-allowed"))
  }

  test("an adapter that never checks catalog registration is caught on exactly the scenario that requires it") {
    val liar = new Tampered(reference, contractOf = c => c.copy(outputs = c.outputs.map(_.copy(catalog = None))))
    assert(failingIds(liar) == Set("catalog-required-output-unregistered"))
  }

  test("an adapter that declares catalog registration unsupported conforms by failing closed on both catalog scenarios") {
    val caps = declaring(Map("check.catalogRegistration" -> (("unsupported", Some("no catalogs")))))
    val honest = Conformance.evaluate(new ReferenceAdapter(caps))
    assert(honest.failures == Nil)
    assert(Set("catalog-required-output-unregistered", "catalog-required-output-registered").subsetOf(honest.conforming.map(_.scenario.id).toSet))
    // ...and one that says so but lets the registered write through unchecked is caught on both.
    val lying = new Tampered(new ReferenceAdapter(caps), outcomeOf = o => ScenarioOutcome.Passed(o.statuses))
    assert(Set("catalog-required-output-unregistered", "catalog-required-output-registered").subsetOf(failingIds(lying)))
  }

  test("an adapter that declares an analysis unsupported conforms by failing closed, and is not held to the analysis result it said it cannot give") {
    val caps = declaring(
      Map(
        "analysis.staticDataQuality" -> (("unsupported", Some("functions are opaque"))),
        "analysis.roleConsistency" -> (("unsupported", Some("no column-level usage")))
      )
    )
    // an engine without the analysis reports no verdicts at all, where the scenarios expect them of an engine that has it
    val noVerdicts = new Tampered(new ReferenceAdapter(caps), outcomeOf = {
      case r: ScenarioOutcome.Rejected => r.copy(dataQuality = Set.empty, roles = Map.empty)
      case p: ScenarioOutcome.Passed   => p.copy(dataQuality = Set.empty, roles = Map.empty)
    })
    val report = Conformance.evaluate(noVerdicts)
    assert(report.failures == Nil)
    val refused = Set(
      "static-data-quality-proves-a-constant",
      "a-filter-that-rules-nulls-out-meets-a-required-column",
      "static-data-quality-cannot-prove-a-passthrough",
      "static-data-quality-violation-blocks",
      "role-source-contributing-conforms",
      "role-control-contributing-contradicts"
    )
    assert(refused.subsetOf(report.conforming.map(_.scenario.id).toSet))
    // ...while the same missing verdicts from an adapter that does claim the analyses are still caught
    val claiming = new Tampered(new ReferenceAdapter(), outcomeOf = {
      case r: ScenarioOutcome.Rejected => r.copy(dataQuality = Set.empty, roles = Map.empty)
      case p: ScenarioOutcome.Passed   => p.copy(dataQuality = Set.empty, roles = Map.empty)
    })
    assert(failingIds(claiming).contains("static-data-quality-proves-a-constant"))
  }

  // --- the reference adapter's own translation --------------------------------------------------

  private def scenario(id: String): Scenario = Scenarios.all.find(_.id == id).getOrElse(fail(s"no scenario '$id'"))

  test("a row-level change reads no declared input: the job's inputs are not offered as read, so rejectUndeclaredInputs does not trip") {
    val s = scenario("filtered-delete-allowed")
    val strict = com.invaract.verification.VerificationOptions(rejectUndeclaredInputs = true)
    assert(reference.run(s.id, s.contract, s.job, strict).isInstanceOf[ScenarioOutcome.Passed])
  }

  test("a transform job does offer its inputs' schemas: a declared input type that differs from the dataset's is blocked") {
    val s = scenario("conforming-write")
    val wrongInputType = s.contract.copy(inputs = s.contract.inputs.map(d =>
      d.copy(schema = d.schema.copy(fields = d.schema.fields.map(f => if (f.name == "id") f.copy(fieldType = "string") else f)))
    ))
    reference.run(s.id, wrongInputType, s.job, s.options) match {
      case r: ScenarioOutcome.Rejected => assert(r.violationTypes == Set(ViolationType.InputFieldTypeMismatch))
      case other                       => fail(s"expected a rejection, got $other")
    }
  }

  test("the reference adapter compares names case-insensitively, as Spark does by default") {
    val s = scenario("conforming-write")
    val upperCased = s.contract.copy(outputs = s.contract.outputs.map(d => d.copy(schema = d.schema.copy(fields = d.schema.fields.map(f => f.copy(name = f.name.toUpperCase))))))
    assert(reference.run(s.id, upperCased, s.job, s.options).isInstanceOf[ScenarioOutcome.Passed])
  }

  test("an adapter that declares a capability unsupported but blocks for some other reason is a divergence naming UNSUPPORTED_CONTRACT_FEATURE") {
    val caps = declaring(Map("check.nestedTypes" -> (("unsupported", Some("flat schemas only")))))
    val wrongReason = new Tampered(
      new ReferenceAdapter(caps),
      outcomeOf = o => ScenarioOutcome.Rejected(Set(ViolationType.OutputFieldTypeMismatch), o.statuses)
    )
    val nested = Conformance.evaluate(wrongReason).failures.filter(_.scenario.id.startsWith("nested-type"))
    assert(nested.nonEmpty)
    nested.foreach(r => assert(r.verdict.asInstanceOf[ScenarioVerdict.Diverges].reason.contains("UNSUPPORTED_CONTRACT_FEATURE"), r.scenario.id))
  }

  // --- a bounded run: a scenario that never finishes is a divergence naming it, not a hung build ---

  private val firstScenario = Scenarios.all.head

  /** An adapter whose `run` blocks until interrupted, recording that it was and on what kind of thread. */
  private class HungAdapter extends ConformanceAdapter {
    @volatile var interrupted = false
    @volatile var daemon: Option[Boolean] = None
    @volatile var threadName: Option[String] = None
    override def capabilities: AdapterCapabilities = reference.capabilities
    override def run(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, o: com.invaract.verification.VerificationOptions): ScenarioOutcome = {
      daemon = Some(Thread.currentThread.isDaemon)
      threadName = Some(Thread.currentThread.getName)
      try { Thread.sleep(60000); throw new IllegalStateException("should have been interrupted") }
      catch { case e: InterruptedException => interrupted = true; throw e }
    }
  }

  test("a scenario that outlasts its limit is a divergence naming the scenario and the limit, returned promptly, with the run interrupted") {
    import scala.concurrent.duration._
    val hung = new HungAdapter
    val started = System.nanoTime()
    val verdict = Conformance.evaluateWithin(hung, hung.capabilities, firstScenario, 300.millis)
    val tookMs = (System.nanoTime() - started) / 1000000
    val reason = verdict.asInstanceOf[ScenarioVerdict.Diverges].reason
    assert(reason.contains(s"'${firstScenario.id}'") && reason.contains("300 milliseconds") && reason.contains("scenarioTimeLimit"))
    assert(tookMs < 20000, s"returned after ${tookMs}ms")
    val deadline = System.nanoTime() + 5000L * 1000000L
    while (!hung.interrupted && System.nanoTime() < deadline) Thread.sleep(20)
    assert(hung.interrupted, "the hung run was interrupted")
    assert(hung.daemon.contains(true), "the run is on a daemon thread, so it cannot keep the JVM alive")
    assert(hung.threadName.exists(_.contains(firstScenario.id)), "and the thread is named for the scenario")
  }

  test("a scenario that finishes within its limit gives exactly the verdict evaluateOne does, on a thread other than the caller's") {
    import scala.concurrent.duration._
    val caller = Thread.currentThread
    @volatile var ranOn: Option[Thread] = None
    val watching = new Tampered(reference, outcomeOf = { case o => ranOn = Some(Thread.currentThread); o })
    Scenarios.all.take(3).foreach { scenario =>
      val bounded = Conformance.evaluateWithin(watching, watching.capabilities, scenario, 1.minute)
      val boundedRanOn = ranOn // the comparison below runs inline and overwrites it
      assert(boundedRanOn.exists(_ ne caller), scenario.id)
      assert(bounded == Conformance.evaluateOne(watching, watching.capabilities, scenario), scenario.id)
    }
  }

  test("an adapter that throws inside a bounded run is the same divergence as without a limit") {
    import scala.concurrent.duration._
    val crashing = new ConformanceAdapter {
      override def capabilities: AdapterCapabilities = reference.capabilities
      override def run(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, o: com.invaract.verification.VerificationOptions): ScenarioOutcome =
        throw new IllegalStateException("engine exploded")
    }
    val verdict = Conformance.evaluateWithin(crashing, crashing.capabilities, firstScenario, 1.minute)
    assert(verdict == Conformance.evaluateOne(crashing, crashing.capabilities, firstScenario))
    assert(verdict.asInstanceOf[ScenarioVerdict.Diverges].reason.contains("engine exploded"))
  }

  test("an Error out of the adapter (a failed assertion, say) still propagates from a bounded run rather than becoming a verdict") {
    import scala.concurrent.duration._
    val asserting = new ConformanceAdapter {
      override def capabilities: AdapterCapabilities = reference.capabilities
      override def run(id: String, c: com.invaract.contract.Contract, j: ScenarioJob, o: com.invaract.verification.VerificationOptions): ScenarioOutcome =
        throw new AssertionError("the adapter's own check failed")
    }
    val thrown = intercept[AssertionError](Conformance.evaluateWithin(asserting, asserting.capabilities, firstScenario, 1.minute))
    assert(thrown.getMessage.contains("the adapter's own check failed"))
  }

  test("a skipped scenario is skipped under a limit too, without running the adapter at all") {
    import scala.concurrent.duration._
    val caps = declaring(Map("failClosed.unverifiableWrites" -> (("unsupported", Some("not implemented")))))
    val untranslatable = Scenarios.all.find(_.id == "untranslatable-write-fails-closed").get
    val adapter = new ReferenceAdapter(caps)
    assert(Conformance.evaluateWithin(adapter, caps, untranslatable, 1.minute).isInstanceOf[ScenarioVerdict.Skipped])
  }
}

/** What a job of several writes must publish (`Conformance.judge` with `writes`). */
class JudgeStatusesSpec extends AnyFunSuite {
  import Conformance.Expected

  private val caps = ReferenceAdapter.declared
  private def passed(statuses: String*) = ScenarioOutcome.Passed(statuses.toList, Set.empty, Set.empty, Map.empty, Set.empty)
  private def rejected(types: Set[String], statuses: String*) = ScenarioOutcome.Rejected(types, statuses.toList, Set.empty, Set.empty, Map.empty, Set.empty)
  private def judge(expected: Expected, outcome: ScenarioOutcome, writes: Int) = Conformance.judge(expected, outcome, caps, None, Analysis(), writes)
  private def diverges(v: ScenarioVerdict, why: String) = v match {
    case ScenarioVerdict.Diverges(reason) => reason.contains(why)
    case _                                => false
  }

  test("a job that passes publishes one PASSED per write, no more and no fewer") {
    assert(judge(Expected.Pass, passed("PASSED", "PASSED"), 2) == ScenarioVerdict.Conforms)
    assert(diverges(judge(Expected.Pass, passed("PASSED"), 2), "must publish exactly [PASSED, PASSED] validation event(s); it published [PASSED]"))
    assert(diverges(judge(Expected.Pass, passed("PASSED", "PASSED"), 1), "exactly [PASSED]"))
  }

  test("a blocked job publishes one FAILED last, after a PASSED for each write allowed before it") {
    val location = Expected.RejectExactly(Set(ViolationType.OutputLocationMismatch))
    val types = Set(ViolationType.OutputLocationMismatch)
    assert(judge(location, rejected(types, "PASSED", "PASSED", "FAILED"), 3) == ScenarioVerdict.Conforms)
    assert(judge(location, rejected(types, "FAILED"), 3) == ScenarioVerdict.Conforms, "refused before anything ran")
    assert(diverges(judge(location, rejected(types, "FAILED", "FAILED"), 3), "one FAILED, after at most 2 PASSED"), "a FAILED is the last event")
    assert(diverges(judge(location, rejected(types, "FAILED", "PASSED"), 3), "it published [FAILED, PASSED]"))
    assert(diverges(judge(location, rejected(types, "PASSED", "FAILED"), 1), "one FAILED, after at most 0 PASSED"),
      "a single write that is blocked publishes FAILED in place of its PASSED")
    assert(diverges(judge(location, rejected(types), 1), "it published []"))
  }

  test("only an output never written may be reported after every write has passed") {
    val missing = Set(ViolationType.MissingOutput)
    val expected = Expected.RejectExactly(missing)
    assert(judge(expected, rejected(missing, "PASSED", "FAILED"), 1) == ScenarioVerdict.Conforms, "found when the job ends")
    assert(judge(expected, rejected(missing, "FAILED"), 1) == ScenarioVerdict.Conforms, "or before it runs")
    assert(diverges(judge(expected, rejected(missing, "PASSED", "PASSED", "FAILED"), 1), "one FAILED, after at most 1 PASSED"))
    val withMore = Set(ViolationType.MissingOutput, ViolationType.OutputLocationMismatch)
    assert(diverges(judge(Expected.RejectExactly(withMore), rejected(withMore, "PASSED", "FAILED"), 1), "after at most 0 PASSED"),
      "a rejection that is not only a missing output was found at a write")
  }

  test("the kit's registry client talks only to a registry on this machine, over http") {
    val client = new KitRegistryClient
    client.configure("http://127.0.0.1:8080/")
    client.configure("http://localhost:9090")
    intercept[IllegalArgumentException](client.configure("http://10.1.2.3:8080"))
    intercept[IllegalArgumentException](client.configure("https://127.0.0.1:8080"))
    intercept[IllegalArgumentException](client.configure("file:///tmp/registry"))
  }
}
