// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import org.scalatest.funsuite.AnyFunSuite

/** What `DeepPlans` does with work that needs more stack than its thread has. spark-adapter's `DeepPlansSpec` and beam-adapter's
  * `LargePipelineSpec` show it with real plans. */
class DeepPlansSpec extends AnyFunSuite {

  private def depth(n: Int): Int = if (n == 0) 0 else 1 + depth(n - 1)

  test("attempt: Right for work that fits on the stack, Left for work that does not; other errors are thrown") {
    assert(DeepPlans.attempt(depth(200)) == Right(200))
    assert(DeepPlans.attempt(depth(Int.MaxValue)).isLeft)
    intercept[IllegalStateException](DeepPlans.attempt[Int](throw new IllegalStateException("not a stack overflow")))
  }

  test("onLargeStack: work too deep for this thread fits; work with no end still overflows") {
    assert(DeepPlans.attempt(depth(1000000)).isLeft, "a million frames do not fit the test thread's stack")
    assert(DeepPlans.onLargeStack(depth(1000000)) == Right(1000000))
    // On a 16 MB stack, not the real 512 MB one: to unwind a full stack the JVM records every frame outside the heap,
    // 3 GB or more for 512 MB of these frames (the more of the recursion the JIT had inlined, the more), which `-Xmx` does
    // not bound and which ran mutation-testing runners out of memory.
    assert(DeepPlans.onLargeStack(depth(Int.MaxValue), 16L * 1024 * 1024).isLeft)
  }

  test("onLargeStack: an exception arrives on the calling thread as itself") {
    val e = intercept[IllegalStateException](DeepPlans.onLargeStack[Unit](throw new IllegalStateException("as itself")))
    assert(e.getMessage == "as itself")
  }
}
