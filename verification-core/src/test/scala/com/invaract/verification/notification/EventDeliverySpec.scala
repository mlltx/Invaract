// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import com.invaract.verification.openlineage.OpenLineageSink
import org.scalatest.funsuite.AnyFunSuite

/** `NotificationSink.deliver` through every built-in sink and wrapper: what `requireEventDelivery` relies on. */
class EventDeliverySpec extends AnyFunSuite {
  import EventDeliverySpec._

  private val passed = ContractValidationEvent("c@1.0.0", "PASSED", Nil, 0L, Map.empty)
  private val failed = passed.copy(status = "FAILED")
  private val write = WriteEvent(Some("c@1.0.0"), "file:/tmp/out", None, None, Nil, 0L, Map.empty)

  test("by default deliver is publish: what publish throws, deliver throws") {
    var published: List[NotificationEvent] = Nil
    val sink = new NotificationSink { def publish(event: NotificationEvent): Unit = published :+= event }
    sink.deliver(passed)
    assert(published == List(passed))
    val down = new NotificationSink { def publish(event: NotificationEvent): Unit = throw new IllegalStateException("down") }
    assert(intercept[IllegalStateException](down.deliver(passed)).getMessage == "down")
  }

  test("SafeNotificationSink swallows what publish throws, but not what deliver throws, and passes deliver on as deliver") {
    val probe = new Probe
    new SafeNotificationSink(probe).deliver(passed)
    assert(probe.delivered == List(passed) && probe.published.isEmpty)
    val safe = new SafeNotificationSink(new Probe(failing = true))
    safe.publish(passed)
    assert(intercept[IllegalStateException](safe.deliver(passed)).getMessage == "probe down")
  }

  test("SummarizingNotificationSink counts a check once delivered, not one that could not be, and passes deliver on as deliver") {
    val probe = new Probe
    val sink = new SummarizingNotificationSink(probe)
    sink.deliver(passed)
    sink.publish(failed)
    assert(probe.delivered == List(passed) && probe.published == List(failed))
    var summaries: List[JobSummaryEvent] = Nil
    val down = new SummarizingNotificationSink(new NotificationSink {
      def publish(event: NotificationEvent): Unit = event match { case s: JobSummaryEvent => summaries :+= s; case _ => () }
      override def deliver(event: NotificationEvent): Unit = throw new IllegalStateException("down")
    })
    assertThrows[IllegalStateException](down.deliver(passed))
    down.publishSummary()
    assert(summaries.map(s => (s.checksPassed, s.checksFailed)) == List((0L, 0L)), "an undelivered check is not counted")
    sink.publishSummary()
    val summary = probe.published.collect { case s: JobSummaryEvent => s }.head
    assert(summary.checksPassed == 1L && summary.checksFailed == 1L)
  }

  test("FailureOnlyNotificationSink delivers only what it would forward: a PASSED check is not for it") {
    val probe = new Probe(failing = true)
    val sink = new FailureOnlyNotificationSink(probe)
    sink.deliver(passed) // not forwarded, so nothing to fail
    sink.deliver(write)
    assert(probe.delivered.isEmpty)
    assert(intercept[IllegalStateException](sink.deliver(failed)).getMessage == "probe down")
    val ok = new Probe
    new FailureOnlyNotificationSink(ok).deliver(failed)
    assert(ok.delivered == List(failed) && ok.published.isEmpty)
  }

  test("RetryingNotificationSink delivers through the delegate's deliver, retrying; exhausted, it dead-letters and throws") {
    val flaky = new Probe(failuresBeforeSuccess = 1)
    val dead = new Probe
    val sink = new RetryingNotificationSink(flaky, dead, maxAttempts = 2, initialBackoffMs = 1L)
    sink.deliver(passed)
    assert(flaky.delivered == List(passed) && flaky.published.isEmpty && dead.published.isEmpty)

    val down = new Probe(failing = true)
    val exhausted = new RetryingNotificationSink(down, dead, maxAttempts = 2, initialBackoffMs = 1L)
    val thrown = intercept[IllegalStateException](exhausted.deliver(passed))
    assert(thrown.getMessage == "RetryingNotificationSink could not deliver a CONTRACT_VALIDATION event in 2 attempt(s)")
    assert(thrown.getCause.getMessage == "probe down")
    assert(down.attempts == 2 && dead.published == List(passed))
    exhausted.publish(passed) // publish dead-letters too, but does not throw
    assert(dead.published == List(passed, passed))
  }

  test("FanOutNotificationSink delivers to every target that takes the event; one that cannot is the failure, the rest still get it") {
    val sink = new FanOutNotificationSink
    sink.configure(Map(
      "sinks" -> "down,up,failuresOnly",
      "down.class" -> classOf[FanOutBrokenTarget].getName,
      "up.class" -> classOf[FanOutRecordingTarget].getName,
      "up.property.name" -> "delivery-up",
      "failuresOnly.class" -> classOf[FanOutBrokenTarget].getName,
      "failuresOnly.statuses" -> "FAILED"
    ))
    val thrown = intercept[IllegalStateException](sink.deliver(passed))
    assert(thrown.getMessage == "FanOutNotificationSink target 'down' could not deliver it: java.lang.IllegalStateException: down")
    assert(FanOutRecordingTarget.byName("delivery-up").events.toList == List(passed))

    val healthy = new FanOutNotificationSink
    healthy.configure(Map(
      "sinks" -> "up,failuresOnly",
      "up.class" -> classOf[FanOutRecordingTarget].getName,
      "up.property.name" -> "delivery-healthy",
      "failuresOnly.class" -> classOf[FanOutBrokenTarget].getName,
      "failuresOnly.statuses" -> "FAILED"
    ))
    healthy.deliver(passed) // the broken target does not take a PASSED check
    assert(FanOutRecordingTarget.byName("delivery-healthy").events.toList == List(passed))
  }

  test("TeeNotificationSink delivers through its first sink and publishes to the rest, as publish would") {
    val first = new Probe
    val second = new Probe(failing = true)
    new TeeNotificationSink(List(first, second)).deliver(passed)
    assert(first.delivered == List(passed) && first.published.isEmpty)
    assert(second.attempts == 1 && second.delivered.isEmpty, "the second is published to, its failure isolated")

    val failingFirst = new Probe(failing = true)
    val after = new Probe
    assertThrows[IllegalStateException](new TeeNotificationSink(List(failingFirst, after)).deliver(passed))
    assert(after.published.isEmpty, "nothing more is published once the first cannot deliver it")
    new TeeNotificationSink(Nil).deliver(passed) // no members: nothing to deliver through
  }

  test("OpenLineageSink cannot confirm delivery before the write, so deliver throws") {
    val thrown = intercept[IllegalStateException](new OpenLineageSink().deliver(passed))
    assert(thrown.getMessage.contains("OpenLineage cannot confirm delivery"))
  }
}

object EventDeliverySpec {

  /** Records which of publish and deliver reached it; `failing` throws from both, `failuresBeforeSuccess` from the first n. */
  class Probe(failing: Boolean = false, failuresBeforeSuccess: Int = 0) extends NotificationSink {
    var published: List[NotificationEvent] = Nil
    var delivered: List[NotificationEvent] = Nil
    var attempts = 0
    private def attempt(): Unit = {
      attempts += 1
      if (failing || attempts <= failuresBeforeSuccess) throw new IllegalStateException("probe down")
    }
    override def publish(event: NotificationEvent): Unit = { attempt(); published :+= event }
    override def deliver(event: NotificationEvent): Unit = { attempt(); delivered :+= event }
  }
}
