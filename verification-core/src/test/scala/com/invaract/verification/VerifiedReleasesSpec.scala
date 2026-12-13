// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import org.scalatest.funsuite.AnyFunSuite

/** `VerifiedReleases`: the releases an adapter's CI verified, read from its `.properties` resource, against the one a job runs. */
class VerifiedReleasesSpec extends AnyFunSuite {

  test("listed: the comma-separated releases a key holds, trimmed; none for a missing key, resource or blank list") {
    val owner = getClass
    assert(VerifiedReleases.listed(owner, "/verified-releases-test.properties", "beam.verified") == Set("2.60.0", "2.77.0"))
    assert(VerifiedReleases.listed(owner, "/verified-releases-test.properties", "empty") == Set.empty)
    assert(VerifiedReleases.listed(owner, "/verified-releases-test.properties", "absent") == Set.empty)
    assert(VerifiedReleases.listed(owner, "/no-such.properties", "beam.verified") == Set.empty)
  }

  test("unverified: a release not in the list, described with the list in order; nothing for a listed one or an empty list") {
    val found = VerifiedReleases.unverified("Spark", "3.5.1", Set("3.5.9", "3.5.6"))
    assert(found.contains(UnverifiedRelease("Spark", "3.5.1", Set("3.5.9", "3.5.6"))))
    assert(found.map(_.describe).contains("Spark 3.5.1 (verified: 3.5.6, 3.5.9)"))
    assert(found.map(_.verifiedList).contains("3.5.6, 3.5.9"))
    assert(VerifiedReleases.unverified("Spark", "3.5.9", Set("3.5.9")).isEmpty)
    assert(VerifiedReleases.unverified("Spark", "3.5.1", Set.empty).isEmpty, "a list that could not be read never makes a release unverified")
  }
}
