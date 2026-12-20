// SBOM generation needs no Central publishing/signing setup to be
// meaningful (unlike sonatype.sbt/pgp.sbt/mima.sbt, deliberately not yet
// added here - see build.sbt's own FOLLOW-UP comment) - it's a pure
// dependency-transparency report, so this module gets it now, matching
// contract/ir/spark-adapter's own sbom.sbt.
addSbtPlugin("com.github.sbt" %% "sbt-sbom" % "0.4.0")

// sbt-sbom 0.4.0 brings cyclonedx-core-java 10.1.0 (an XXE in BOM validation, fixed in 11.0.1), Jackson 2.18.2 and
// commons-lang3 3.17.0, all with advisories; the newer sbt-sbom releases that move past them need sbt 1.10 or later
// (above). The plugin build takes fixed releases instead (docs/CVE_REMEDIATION.md, section 7ah); `makeBom` writes the
// same SBOM with them. Drop each once sbt-sbom's own dependency reaches it.
dependencyOverrides ++= Seq(
  "org.cyclonedx" % "cyclonedx-core-java" % "11.0.1",
  "com.fasterxml.jackson.core" % "jackson-core" % "2.18.12",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.12",
  "com.fasterxml.jackson.core" % "jackson-annotations" % "2.18.12",
  "com.fasterxml.jackson.dataformat" % "jackson-dataformat-xml" % "2.18.12",
  "com.fasterxml.jackson.dataformat" % "jackson-dataformat-yaml" % "2.18.12",
  "org.apache.commons" % "commons-lang3" % "3.22.0",
  // sbt-sbom's circe brings jawn-parser 1.6.0 (unbounded nesting depth, quadratic AsyncParser; both fixed in 1.7.0)
  "org.typelevel" % "jawn-parser_2.12" % "1.7.0"
)
