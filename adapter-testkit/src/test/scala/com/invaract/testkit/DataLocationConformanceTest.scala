// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import com.invaract.contract.Contract
import com.invaract.verification.{AdapterCapabilities, Capability, CapabilityEntry, Support, VerificationOptions}

import org.scalatest.{Args, DoNotDiscover}
import org.scalatest.events.{Event, TestCanceled, TestFailed, TestSucceeded}
import org.scalatest.funsuite.AnyFunSuite

/** The conformance suite for whichever adapter it is given. */
@DoNotDiscover
class SuiteOf(given: ConformanceAdapter) extends AdapterConformanceSpec {
  override protected def adapter: ConformanceAdapter = given
  override protected def resultsDirectory: Option[java.io.File] = None
}

class DataLocationConformanceTest extends AnyFunSuite with QuickLineageRetries {
  import scala.concurrent.duration._

  private val reference = new ReferenceAdapter
  private val caps = reference.capabilities

  private def declaring(entries: (Capability, Support)*): AdapterCapabilities =
    caps.copy(entries = caps.entries ++ entries.map { case (c, s) => c -> CapabilityEntry(s, Some("a test fixture")) })

  /** As `dev/new-adapter` generates one: it claims nothing at all. */
  private def claimingNothing: ConformanceAdapter = new ReferenceAdapter(declaring(Capability.all.map(_ -> (Support.Unsupported: Support)): _*))

  /** Runs the job as if its contract said nothing about where it may run. */
  private class Ignoring extends ConformanceAdapter {
    @volatile var ranOn: Option[Thread] = None
    override def capabilities: AdapterCapabilities = caps
    override def run(id: String, c: Contract, j: ScenarioJob, o: VerificationOptions): ScenarioOutcome = {
      ranOn = Some(Thread.currentThread)
      reference.run(id, c.copy(dataLocationPolicy = None), j, o)
    }
  }

  private def resultOf(adapter: ConformanceAdapter, test: String): Event = {
    val seen = scala.collection.mutable.ListBuffer.empty[Event]
    val suite = new SuiteOf(adapter)
    val name = suite.testNames.find(_.startsWith(test)).getOrElse(fail(s"no test '$test'"))
    suite.run(Some(name), Args(reporter = (e: Event) => seen.synchronized { seen += e }))
    seen.toList.collectFirst { case e @ (_: TestSucceeded | _: TestFailed | _: TestCanceled) => e }.getOrElse(fail(s"'$name' reported nothing"))
  }

  test("the contract it uses asks for nothing the kit's conforming job lacks, except where the job may run") {
    val conforming = Scenarios.all.find(_.id == "conforming-write").get
    val restricted = DataLocationConformance.restricted
    assert(restricted.contract.dataLocationPolicy.nonEmpty)
    assert(restricted.contract.copy(dataLocationPolicy = None) == conforming.contract)
    assert(restricted.job == conforming.job)
  }

  test("an adapter that refuses the contract conforms, with a time limit and without one") {
    assert(DataLocationConformance.verdict(reference, Some(1.minute)) == ScenarioVerdict.Conforms)
    assert(DataLocationConformance.verdict(reference, None) == ScenarioVerdict.Conforms)
  }

  test("an adapter that runs the job anyway diverges, and without a limit it runs on the caller's thread") {
    val bounded = new Ignoring
    val verdict = DataLocationConformance.verdict(bounded, Some(1.minute))
    assert(verdict.asInstanceOf[ScenarioVerdict.Diverges].reason.contains("must fail closed"))
    assert(bounded.ranOn.exists(_ ne Thread.currentThread))

    val unbounded = new Ignoring
    assert(DataLocationConformance.verdict(unbounded, None) == verdict)
    assert(unbounded.ranOn.exists(_ eq Thread.currentThread))
  }

  test("an adapter that judges where a job runs is left to its own tests, without running the job") {
    List(Support.Supported, Support.Partial).foreach { support =>
      val adapter = new Ignoring { override def capabilities: AdapterCapabilities = declaring(Capability.PolicyDataLocation -> support) }
      val skipped = DataLocationConformance.verdict(adapter, None).asInstanceOf[ScenarioVerdict.Skipped]
      assert(skipped.reason.contains(s"policy.dataLocation ${support.id}"))
      assert(adapter.ranOn.isEmpty)
    }
  }

  test("a new adapter, which cannot run the job at all yet, is skipped rather than failed") {
    assert(DataLocationConformance.verdict(claimingNothing, None).isInstanceOf[ScenarioVerdict.Skipped])
  }

  test("in an adapter's suite: refusing passes, ignoring the policy fails, and a new adapter's check is canceled") {
    assert(resultOf(reference, "data location:").isInstanceOf[TestSucceeded])
    assert(resultOf(new Ignoring, "data location:").isInstanceOf[TestFailed])
    resultOf(claimingNothing, "data location:") match {
      case c: TestCanceled => assert(c.message.contains("does not apply to this adapter"))
      case other           => fail(other.toString)
    }
  }

  test("in an adapter's suite: settings are checked for an adapter that claims any way of being configured, and only then") {
    assert(resultOf(reference, "settings:").isInstanceOf[TestSucceeded])
    resultOf(claimingNothing, "settings:") match {
      case c: TestCanceled => assert(c.message.contains("takes no configuration"))
      case other           => fail(other.toString)
    }
  }
}
