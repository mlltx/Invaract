// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import scala.util.Try

/** The Beam releases Invaract's CI verified Java pipelines on (`beam.verified` in `supported-beam-versions.properties`, the
  * list CI's version matrix runs), against the release a pipeline is built with. An unverified release gets a warning, and
  * is refused under `requireVerifiedVersions` (`AttachSetup.requireVerifiedVersions`).
  */
private[beamadapter] object BeamVersions {

  /** The verified releases: none when the list cannot be read, so that a missing file never makes every release unverified. */
  lazy val verified: Set[String] =
    Try {
      val in = getClass.getResourceAsStream("/supported-beam-versions.properties")
      try {
        val properties = new java.util.Properties()
        properties.load(in)
        properties.getProperty("beam.verified", "").split(',').map(_.trim).filter(_.nonEmpty).toSet
      } finally in.close()
    }.getOrElse(Set.empty)

  /** `sdk`, described with the verified releases, when it is not one of them; nothing when it is, when it is unknown, or
    * when no release is listed. */
  def unverified(sdk: Option[String], verified: Set[String]): List[String] =
    sdk.filter(v => verified.nonEmpty && !verified.contains(v)).map(v => s"Beam $v (verified: ${verified.toList.sorted.mkString(", ")})").toList

  /** The release of the Beam SDK this JVM runs, if it is unverified. */
  def ofThisSdk: List[String] = unverified(Try(org.apache.beam.sdk.util.ReleaseInfo.getReleaseInfo.getSdkVersion).toOption, verified)
}
