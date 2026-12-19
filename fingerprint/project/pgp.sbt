// PGP signing, required by Maven Central for every published artifact
// (jar, sources jar, javadoc jar, pom) - see docs/RELEASING.md.
addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.3.2")

// sbt-pgp 2.3.2 (and 2.4.0, the newest) depends on Bouncy Castle 1.78.1: five advisories against bcprov, two of them
// critical, and one against bcpg (docs/CVE_REMEDIATION.md, section 7ag). The plugin build takes 1.87 instead, all three
// Bouncy Castle jars on the same release, as they must be. Signing itself runs gpg; the release dry run
// (release-dry-run.yml) signs every module with this in place. Drop it once sbt-pgp depends on a fixed release.
dependencyOverrides ++= Seq(
  "org.bouncycastle" % "bcprov-jdk18on" % "1.87",
  "org.bouncycastle" % "bcpg-jdk18on" % "1.87",
  "org.bouncycastle" % "bcutil-jdk18on" % "1.87"
)
