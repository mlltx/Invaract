// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

/** Text on its way into a log line. */
private[invaract] object LogText {

  /** `text` with its line breaks written out (`\n`, `\r`), so that one log call writes one line. A contract's id, an
    * exception's message or a step's name can come from outside the job (a registry, a service's reply), and a line break
    * in one would otherwise start a line that reads as one Invaract, or the job, logged itself.
    *
    * Not for what is meant to take several lines: an inferred contract, or a report of violations.
    */
  def oneLine(text: String): String = text.replace("\r", "\\r").replace("\n", "\\n")
}
