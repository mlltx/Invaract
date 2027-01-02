// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import java.util.Locale

/** Where a job governed by a contract may run: one named, versioned entry of an organizational policy's
  * `dataLocationPolicies` (docs/DATA_LOCATION_POLICY_PLAN.md). A contract asks for one by reference
  * (`dataLocationPolicy: uk-cloud-restricted@1`, `DataLocationPolicyRef`); what it permits is the organization's to say.
  *
  * Each list holds the values permitted for one attribute of the environment the job runs in, and the environment must be
  * permitted by all three. Values are compared trimmed and ignoring case, and otherwise exactly: no wildcard, and no notion
  * that one region or jurisdiction contains another.
  */
case class DataLocationPolicy(
  id: String,
  version: Int,
  hostingEnvironments: List[String],
  jurisdictions: List[String],
  processingRegions: List[String],
  description: Option[String] = None
) {
  def ref: DataLocationPolicyRef = DataLocationPolicyRef(id, version)
}

object DataLocationPolicy {

  /** The hosting environments there are, so that a misspelt one is refused where it is written. Jurisdictions and regions are
    * the organization's own names and have no such list. */
  val HostingEnvironments: List[String] = List("CLOUD", "ON_PREMISES")

  /** `value` as it is compared. */
  def normalize(value: String): String = value.trim.toUpperCase(Locale.ROOT)

  def permits(permitted: List[String], actual: String): Boolean = permitted.exists(normalize(_) == normalize(actual))
}

/** A contract's reference to the `DataLocationPolicy` it must be run under. Always an exact version: there is no `latest`,
  * so what a contract permits changes only when the contract does. */
case class DataLocationPolicyRef(id: String, version: Int) {
  override def toString: String = s"$id@$version"
}

object DataLocationPolicyRef {
  private val IdPattern = "[A-Za-z0-9][A-Za-z0-9._-]*"
  private val VersionPattern = "[1-9][0-9]{0,8}"
  private val Ref = s"($IdPattern)@($VersionPattern)".r

  /** `<id>@<version>`, or `None`. */
  def parse(raw: String): Option[DataLocationPolicyRef] = raw.trim match {
    case Ref(id, version) => Some(DataLocationPolicyRef(id, version.toInt))
    case _                => None
  }

  private[contract] def isId(raw: String): Boolean = raw.matches(IdPattern)

  private[contract] def version(raw: String): Option[Int] = if (raw.matches(VersionPattern)) Some(raw.toInt) else None
}
