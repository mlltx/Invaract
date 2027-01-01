// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import org.scalatest.funsuite.AnyFunSuite

import com.invaract.contract.DataLocationPolicyRef
import com.invaract.verification.{Capability, CapabilityCategory, InvaractConf, Support}

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap
import scala.collection.JavaConverters._
import scala.concurrent.duration._

/** Mix this into an adapter's test to run every conformance scenario on it:
  *
  * {{{
  * class MyEngineConformanceSpec extends AdapterConformanceSpec {
  *   override protected def adapter: ConformanceAdapter = new MyEngineConformanceAdapter
  * }
  * }}}
  *
  * One test per scenario, so a failure names the scenario. A scenario the adapter's own declaration
  * says does not apply is *canceled* with that reason (visible in the report, not a silent pass).
  * `adapter` is read lazily, per test, so an adapter that starts an engine does so once it is needed.
  */
trait AdapterConformanceSpec extends AnyFunSuite {

  /** The adapter under test. Called repeatedly: return the same instance. */
  protected def adapter: ConformanceAdapter

  /** How long one scenario may take before it is reported as a divergence naming it, instead of holding the build
    * hostage. Generous by default (a scenario starts engine jobs); raise it for a slow engine. `None` runs a scenario
    * on the test's own thread with no limit, for an adapter that needs thread affinity (a thread-local engine session):
    * the scenario then runs exactly as `Conformance.evaluateOne` does, and a hang is the build's to time out.
    */
  protected def scenarioTimeLimit: Option[FiniteDuration] = Some(10.minutes)

  /** Whether a scenario the engine's environment could not run (`EnvironmentUnavailable`) fails instead of being
    * canceled. Off by default, so a developer without the engine's service still gets a run; set
    * `INVARACT_CONFORMANCE_STRICT=true` where the environment is supposed to be there (CI), so a build whose
    * environment silently went missing cannot pass by skipping everything.
    */
  protected def strictEnvironment: Boolean = sys.env.get("INVARACT_CONFORMANCE_STRICT").contains("true")

  /** Where this run's results are written as JSON (`<adapter>.json`), or `None` to write nothing. */
  protected def resultsDirectory: Option[File] = Some(new File("target/conformance"))

  Scenarios.all.foreach { scenario =>
    test(s"conformance: ${scenario.id} - ${scenario.description}") {
      val verdict = scenarioTimeLimit match {
        case Some(limit) => Conformance.evaluateWithin(adapter, adapter.capabilities, scenario, limit)
        case None        => Conformance.evaluateOne(adapter, adapter.capabilities, scenario)
      }
      VerdictLog.of(this).put(scenario.id, verdict)
      verdict match {
        case ScenarioVerdict.Conforms         => succeed
        case ScenarioVerdict.Skipped(reason)  => cancel(s"does not apply to this adapter: $reason")
        case ScenarioVerdict.Diverges(reason) => fail(reason)
        case ScenarioVerdict.Unavailable(reason) =>
          if (strictEnvironment) fail(s"the engine's environment is unavailable, and this run requires it: $reason")
          else cancel(s"the engine's environment is unavailable, so nothing was checked: $reason")
      }
    }
  }

  test("conformance: the adapter's claims the kit cannot yet verify are listed, not hidden") {
    val unverified = Conformance.unverifiedClaims(adapter.capabilities)
    info(
      if (unverified.isEmpty) "every capability this adapter claims is covered by a scenario"
      else "claimed but not covered by any scenario: " + unverified.map(_.id).mkString(", ")
    )
    // A claim on something the kit has no scenario for must at least be one the kit knows it lacks.
    assert(unverified.forall(Scenarios.notCovered.contains))
  }

  test("data location: an adapter that does not judge where a job runs refuses a contract that says where it may") {
    val support = adapter.capabilities.supportOf(Capability.PolicyDataLocation)
    if (support != Support.Unsupported)
      cancel(s"the adapter declares ${Capability.PolicyDataLocation.id} ${support.id}, which its own tests demonstrate (AttestedClaimsSpec)")
    // a job that conforms in every other way, so that nothing else can be what refuses it
    val conforming = Scenarios.all.find(_.id == "conforming-write").getOrElse(fail("the kit has no conforming-write scenario"))
    val restricted = conforming.copy(
      focus = Set(Capability.PolicyDataLocation),
      contract = conforming.contract.copy(dataLocationPolicy = Some(DataLocationPolicyRef("somewhere", 1)))
    )
    val verdict = scenarioTimeLimit match {
      case Some(limit) => Conformance.evaluateWithin(adapter, adapter.capabilities, restricted, limit)
      case None        => Conformance.evaluateOne(adapter, adapter.capabilities, restricted)
    }
    verdict match {
      case ScenarioVerdict.Conforms                                     => succeed
      case ScenarioVerdict.Unavailable(reason) if !strictEnvironment    => cancel(s"the engine's environment is unavailable, so nothing was checked: $reason")
      case other                                                        => fail(other.toString)
    }
  }

  test("settings: every engine-neutral setting set through the engine's own configuration reaches the adapter") {
    // an adapter that claims no way of being configured (a new one, its declaration all unsupported) has no configuration
    // for a setting to reach
    val configuration = Capability.all.filter(_.category == CapabilityCategory.Attachment)
    if (configuration.forall(c => Set[Support](Support.Unsupported, Support.NotApplicable).contains(adapter.capabilities.supportOf(c))))
      cancel(s"the adapter claims none of ${configuration.map(_.id).mkString(", ")}, so it takes no configuration")
    // a setting the engine has no use for is not set at all: an engine may have no way to spell it
    val values = Settings.distinct -- adapter.inapplicableSettings.keySet
    val configured =
      try adapter.configSource(values)
      catch {
        case e: EnvironmentUnavailable =>
          if (strictEnvironment) fail(s"the engine's environment is unavailable, and this run requires it: ${e.reason}")
          else cancel(s"the engine's environment is unavailable, so nothing was checked: ${e.reason}")
      }
    configured match {
      case None =>
        fail("the adapter does not say how its engine's configuration reaches the neutral settings: implement ConformanceAdapter.configSource")
      case Some(config) =>
        val unknown = adapter.inapplicableSettings.keySet -- InvaractConf.All
        assert(unknown.isEmpty, s"inapplicableSettings names settings that do not exist: ${unknown.toList.sorted.mkString(", ")}")
        assert(adapter.inapplicableSettings.values.forall(_.trim.nonEmpty), "each inapplicable setting says why it does not apply")
        val unreachable = Settings.unreachable(config, values, adapter.inapplicableSettings.keySet)
        assert(
          unreachable.isEmpty,
          "set through the engine's own configuration, these settings never reach the adapter (a platform could not attach them): " +
            unreachable.map(n => s"$n (${config.describe(n)})").mkString(", ")
        )
    }
  }

  test("baseline: every scenario on the checked-in baseline still conforms, and every one that conforms is on it") {
    val recorded = VerdictLog.of(this).asScala.toMap
    if (recorded.size < Scenarios.all.size) cancel(s"only ${recorded.size} of ${Scenarios.all.size} scenarios ran, so the run is not compared with the baseline")
    val name = adapter.capabilities.adapter
    resultsDirectory.foreach { dir =>
      Files.createDirectories(dir.toPath)
      Files.write(new File(dir, s"$name.json").toPath, ConformanceBaseline.resultsJson(name, recorded).getBytes(StandardCharsets.UTF_8))
    }
    ConformanceBaseline.load(name, getClass.getClassLoader) match {
      case Left(why) =>
        fail(s"$why Create it with:\n${ConformanceBaseline.body(name, recorded)}")
      case Right(baseline) =>
        val problems = ConformanceBaseline.problems(baseline, recorded)
        assert(problems.isEmpty, problems.mkString("\n") + s"\nThe baseline for this run would be:\n${ConformanceBaseline.body(name, recorded)}")
    }
  }
}

/** The verdicts a spec instance has recorded, kept here rather than in a field of the trait: a `val` in a Scala 2.12
  * trait becomes an abstract member of its interface, which would break every adapter spec compiled against an earlier
  * kit. Weakly keyed, so a finished spec's verdicts are collected with it.
  */
private object VerdictLog {
  private val logs = java.util.Collections.synchronizedMap(new java.util.WeakHashMap[AdapterConformanceSpec, ConcurrentHashMap[String, ScenarioVerdict]]())

  def of(spec: AdapterConformanceSpec): ConcurrentHashMap[String, ScenarioVerdict] =
    logs.synchronized {
      Option(logs.get(spec)).getOrElse {
        val fresh = new ConcurrentHashMap[String, ScenarioVerdict]()
        logs.put(spec, fresh)
        fresh
      }
    }
}
