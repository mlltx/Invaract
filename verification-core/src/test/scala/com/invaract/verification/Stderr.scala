// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

/** What a test writes to standard error, where the tests' slf4j-simple logs. One at a time: suites run side by side in one process. */
private[verification] object Stderr {
  def of(body: => Unit): String = synchronized {
    val captured = new java.io.ByteArrayOutputStream()
    val original = System.err
    System.setErr(new java.io.PrintStream(captured, true, "UTF-8"))
    try body
    finally System.setErr(original)
    captured.toString("UTF-8")
  }
}
