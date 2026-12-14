// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.pythonioadapter

import com.invaract.verification.notification.{ContractValidationEvent, JobInfo, NotificationEvent, NotificationSink}
import org.scalatest.funsuite.AnyFunSuite

/** The run's sink counts what reached its destination: a check `requireEventDelivery` could not deliver is not one. */
class RunTallySpec extends AnyFunSuite {
  private val passed = ContractValidationEvent("c@1.0.0", "PASSED", Nil, 0L, Map.empty)

  test("a delivered check is counted and passed on as deliver; one the sink cannot deliver is not counted") {
    var delivered: List[NotificationEvent] = Nil
    val tally = new RunTally(new NotificationSink {
      def publish(event: NotificationEvent): Unit = fail("deliver must not fall back to publish")
      override def deliver(event: NotificationEvent): Unit = delivered :+= event
    })
    tally.deliver(passed)
    assert(delivered == List(passed))
    assert(tally.summary(JobInfo(), Map.empty).checksPassed == 1L)

    val down = new RunTally(new NotificationSink {
      def publish(event: NotificationEvent): Unit = ()
      override def deliver(event: NotificationEvent): Unit = throw new IllegalStateException("down")
    })
    assertThrows[IllegalStateException](down.deliver(passed))
    assert(down.summary(JobInfo(), Map.empty).checksPassed == 0L)
  }
}
