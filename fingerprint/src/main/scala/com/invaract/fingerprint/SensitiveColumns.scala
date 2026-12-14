// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir.ColumnRef

/** The columns that hold data a contract classifies (a field with `sensitivityTags`: `pii`, `financial`, `restricted`,
  * ...), for the manifest (docs/FINGERPRINT_CHANGE_REPORTS.md, "Literals and data classification"). Every literal in an
  * expression that reads one - directly, or through a column computed from one - is hidden, whatever its type and the
  * literal policy: `dob = DATE '1980-02-14'` and `account_id = 40021877` read as `<date>` and `<long>`. A literal hidden
  * anywhere in a manifest is hidden everywhere in it. The fingerprint's hashes are the same either way: only what the
  * manifest shows changes.
  *
  * @param column whether a column reference, as the plan has it (its name and the qualifier its read gave it), reads a
  *   classified field of an input
  * @param outputs the output columns the contract classifies, by name (compared without regard to case)
  */
final class SensitiveColumns(val column: ColumnRef => Boolean, val outputs: Set[String]) {
  private[fingerprint] val lowercaseOutputs: Set[String] = outputs.map(_.toLowerCase(java.util.Locale.ROOT))

  /** Whether `name` is an output column the contract classifies, without regard to case. */
  def classifiedOutput(name: String): Boolean = lowercaseOutputs(name.toLowerCase(java.util.Locale.ROOT))

  override def toString: String = s"SensitiveColumns(outputs = ${outputs.toList.sorted.mkString(", ")})"
}

object SensitiveColumns {

  /** No column is classified: literals are shown as the literal policy says. */
  val None: SensitiveColumns = new SensitiveColumns(_ => false, Set.empty)
}
