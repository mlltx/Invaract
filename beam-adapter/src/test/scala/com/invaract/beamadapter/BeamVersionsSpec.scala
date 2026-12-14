// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.beamadapter

import com.invaract.verification.{ConfigSource, InvaractConf, UnverifiedRelease}
import org.scalatest.funsuite.AnyFunSuite

/** The Beam release a Java pipeline is built with, against the releases Invaract's CI verified, and what
  * `requireVerifiedVersions` makes of it on each front end. */
class BeamVersionsSpec extends AnyFunSuite {

  private val strict = ConfigSource.fromMap(Map(InvaractConf.RequireVerifiedVersions -> "true"))

  test("the verified releases are read from supported-beam-versions.properties, and this build's own release is one of them") {
    assert(BeamVersions.verified.contains("2.77.0") && BeamVersions.verified.size > 1, BeamVersions.verified)
    assert(BeamVersions.ofThisSdk == Nil)
  }

  test("a Java pipeline on an unverified release is warned about, and refused under requireVerifiedVersions") {
    val unverified = Some(List(UnverifiedRelease("Beam", "2.10.0", Set("2.77.0"))))
    assert(
      BeamFrontEnd.releaseWarnings(ConfigSource.empty, unverified) ==
        List("Invaract: this pipeline is built with Beam 2.10.0 (verified: 2.77.0), a Beam release Invaract's CI has not verified.")
    )
    val e = intercept[IllegalStateException](BeamFrontEnd.releaseWarnings(strict, unverified))
    assert(e.getMessage.contains("Beam 2.10.0 (verified: 2.77.0)"), e.getMessage)
    assert(BeamFrontEnd.releaseWarnings(strict, Some(Nil)) == Nil, "a verified release under requireVerifiedVersions")
  }

  test("a Python pipeline's release is not known: requireVerifiedVersions does nothing there, and a warning says so") {
    assert(
      BeamFrontEnd.releaseWarnings(strict, None) ==
        List("Invaract: requireVerifiedVersions has no effect on a Python pipeline: the checker is not told the release of the Beam SDK it was built with.")
    )
    assert(BeamFrontEnd.releaseWarnings(ConfigSource.empty, None) == Nil)
  }

  test("the Java front end knows its release, and it is verified; the Python front end does not know its release") {
    assert(BeamFrontEnd.Java.unverifiedReleases().contains(Nil))
    assert(BeamFrontEnd.Python.unverifiedReleases().isEmpty)
  }

  test("--invaractRequireVerifiedVersions reaches the check, and on this build's own release enforcement starts") {
    val options = org.apache.beam.sdk.options.PipelineOptionsFactory.fromArgs("--invaractRequireVerifiedVersions=true").as(classOf[InvaractBeamOptions])
    val config = new BeamConfigSource(options)
    assert(config.get(InvaractConf.RequireVerifiedVersions).contains("true"))
    InvaractBeam.enforce(ExampleJob.contract(), config = config) // must not throw
  }
}
