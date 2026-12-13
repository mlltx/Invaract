// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import scala.util.Try

/** The releases of an engine or library Invaract's CI verified an adapter on, against the release a job runs: each adapter
  * lists them in a `.properties` resource and detects the release its own way, and an unverified one is warned about, or
  * refused under `requireVerifiedVersions` (`AttachSetup.requireVerifiedVersions`), described the same way on every engine.
  */
object VerifiedReleases {

  /** The comma-separated releases `key` lists in the `.properties` resource `resource` on `owner`'s classpath: none when the
    * resource or the key cannot be read, so that a missing list never makes every release unverified. */
  def listed(owner: Class[_], resource: String, key: String): Set[String] =
    Try {
      val in = owner.getResourceAsStream(resource)
      require(in != null, s"$resource not found on the classpath")
      try {
        val properties = new java.util.Properties()
        properties.load(in)
        VerificationSetup.splitCommaSeparated(properties.getProperty(key, "")).toSet
      } finally in.close()
    }.getOrElse(Set.empty)

  /** `component` at `detected`, when it is not one of the `verified` releases; nothing when it is, or when no release is
    * listed. */
  def unverified(component: String, detected: String, verified: Set[String]): Option[UnverifiedRelease] =
    if (verified.nonEmpty && !verified.contains(detected)) Some(UnverifiedRelease(component, detected, verified)) else None
}

/** A release of `component` (Spark, Delta Lake, Iceberg, Beam) at `detected` that is not one of the `verified` ones. */
final case class UnverifiedRelease(component: String, detected: String, verified: Set[String]) {

  /** The verified releases, in order, comma-separated. */
  def verifiedList: String = verified.toList.sorted.mkString(", ")

  /** `Spark 3.5.1 (verified: 3.5.6, 3.5.9)`: how a warning and a refusal name it. */
  def describe: String = s"$component $detected (verified: $verifiedList)"
}
