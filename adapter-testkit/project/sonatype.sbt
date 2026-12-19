// Publishes to Sonatype's Central Portal (central.sonatype.com) - the
// OSSRH/Nexus staging host this plugin originally targeted was retired,
// and Central Portal is the only route onto Maven Central now. See
// docs/RELEASING.md for the full release process and required settings.
addSbtPlugin("org.xerial.sbt" % "sbt-sonatype" % "3.12.2")

// sbt-sonatype 3.12.2, the newest, brings libraries with advisories: Guava 16.0.1 and httpclient 4.3.5 (through
// spice-zapper, which serves only the retired OSSRH upload, not sonatypeCentralRelease), msgpack-core 0.9.8 and
// logback-core 1.5.8 (through airframe). The plugin build takes fixed releases instead (docs/CVE_REMEDIATION.md,
// section 7ah). Drop each once sbt-sonatype's own dependency reaches it.
dependencyOverrides ++= Seq(
  "com.google.guava" % "guava" % "33.8.0-jre",
  "org.apache.httpcomponents" % "httpclient" % "4.5.14",
  "org.apache.httpcomponents" % "httpcore" % "4.4.16",
  "org.msgpack" % "msgpack-core" % "0.9.12",
  "ch.qos.logback" % "logback-core" % "1.5.38"
)
