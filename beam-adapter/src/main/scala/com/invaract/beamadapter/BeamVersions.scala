// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import com.invaract.verification.{UnverifiedRelease, VerifiedReleases}

import scala.util.Try

/** The Beam releases Invaract's CI verified Java pipelines on (`beam.verified` in `supported-beam-versions.properties`, the
  * list CI's version matrix runs), against the release a pipeline is built with (`VerifiedReleases`).
  */
private[beamadapter] object BeamVersions {

  lazy val verified: Set[String] = VerifiedReleases.listed(getClass, "/supported-beam-versions.properties", "beam.verified")

  /** The release of the Beam SDK this JVM runs, if it is unverified. */
  def ofThisSdk: List[UnverifiedRelease] =
    Try(org.apache.beam.sdk.util.ReleaseInfo.getReleaseInfo.getSdkVersion).toOption.flatMap(VerifiedReleases.unverified("Beam", _, verified)).toList
}
