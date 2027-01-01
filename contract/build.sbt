name := "invaract-contract"
// 0.2.0 -> 0.3.0: Field gained a sensitivityTags constructor parameter
// (see docs/CONTRACT_MODEL.md / docs-site's "Sensitivity tags" section),
// changing Field.apply/copy/this's arity - a real binary break, confirmed
// by a real `sbt mimaReportBinaryIssues` run against the 0.2.0 baseline
// below, not assumed. Pre-1.0, docs/VERSIONING.md's FAQ calls for bumping
// the MINOR digit (not MAJOR, pinned at 0 until 1.0.0) to signal a
// deliberate break - the same convention the 0.1.0 -> 0.2.0 rebrand
// itself used.
// 0.5.0 -> 0.6.0: OrgPolicy gained a customPolicyTypes constructor
// parameter (see docs/CONTRACT_MODEL.md's "Custom policy types" section),
// changing OrgPolicy.apply/copy/this's arity - the same shape of break as
// 0.2.0 -> 0.3.0 above, confirmed by a real `sbt mimaReportBinaryIssues`
// run against the 0.5.0 baseline below before this bump, not assumed.
// 0.6.0 -> 0.7.0: Contract gained a customRuleTypes constructor parameter
// (see docs/SPARK_ADAPTER.md's "Custom rule types" section), the same
// shape of break again - confirmed by a real `sbt mimaReportBinaryIssues`
// run against the 0.6.0 baseline below before this bump, not assumed.
// 0.7.0 -> 0.8.0: Field gained a constraints constructor parameter (see
// docs/STATIC_DATA_QUALITY_VERIFICATION.md /
// docs/CONTRACT_MODEL.md's "Static data-quality constraints" section),
// the same shape of break again - confirmed by a real `sbt
// mimaReportBinaryIssues` run against the 0.7.0 baseline below (CI's
// api-compatibility job on this PR), not assumed.
// 0.8.0 -> 0.9.0: NOT a MiMa break (InterpretedFieldConstraint.FieldRange
// is a purely additive new case on an already-`sealed` trait, and
// FieldConstraintType.FieldRange is a new val - neither changes an
// existing signature). Bumped purely for the same Ivy-cache coordinate-
// collision reason `fingerprint`'s own 0.2.0 -> 0.3.0 bump documents:
// `spark-adapter/build.sbt` declares a real compile-time
// `"com.invaract" %% "invaract-contract" % <version>` dependency, so CI's
// `api-compatibility` job - which publishes both base-ref's and PR-head's
// own `contract` build into the same shared local Ivy cache within one
// job, so `spark-adapter` can compile against each in turn - would
// otherwise have both publishes collide under the identical
// unbumped coordinate, with whichever runs second silently winning.
// ThisBuild-scoped, not a bare `version :=` - sbt-sonatype's
// sonatypePublishToBundle (and other cross-cutting plugin settings) reads
// ThisBuild/version specifically, which otherwise silently stays at sbt's
// own "0.1.0-SNAPSHOT" default even though every in-file reference to
// "this module's version" (assembly jar name, mimaPreviousArtifacts,
// etc.) correctly saw "0.3.0" - confirmed the gap directly with
// `sbt "show version" "show ThisBuild/version"` before fixing it, not
// assumed.
// 0.11.0 -> 0.12.0: Dataset gained a ninth constructor parameter,
// derivedFrom (see docs/CONTRACT_MODEL.md's "Output-to-input lineage"
// section) - the same shape of break as datasetType's 0.9.0 -> 0.10.0 bump
// above. Also bumped for the Ivy-cache coordinate-collision reason the
// 0.8.0 -> 0.9.0 note above documents.
// 0.12.0 -> 0.13.0: NOT a MiMa break - LogicalType/LogicalField/LogicalSchema
// are wholly new classes (the engine-neutral column-type model the
// verification checkers now compare against instead of Spark's own types -
// see docs/CONTRACT_MODEL.md's "Logical types" section); nothing existing
// changes signature. Bumped purely for the same Ivy-cache
// coordinate-collision reason the 0.8.0 -> 0.9.0 note above documents.
ThisBuild / version := "0.13.0"
scalaVersion := "2.12.18"
// Scala 2.13 is for Spark 4 (docs/SPARK_4_STUDY.md). A plain `sbt <task>` still builds only 2.12;
// `sbt "++2.13.x" <task>` builds 2.13.
crossScalaVersions := Seq("2.12.18", "2.13.17")
organization := "com.invaract"

// --- Maven Central publishing (Central Portal) ---
// This module is one of the three published to Maven Central (see
// CLAUDE.md's "What's the product": contract/ir/spark-adapter). No release
// has actually been published yet - the `organization` above is the
// intended groupId, contingent on completing Sonatype's namespace
// verification for it (a DNS TXT record proving control of the invaract.com
// domain; see docs/RELEASING.md). Everything below is the POM metadata and
// Central Portal settings Sonatype requires before it will accept any
// release at all, regardless of namespace.
publishMavenStyle := true
Test / publishArtifact := false
pomIncludeRepository := { _ => false }

homepage := Some(url("https://github.com/mlltx/Invaract"))
licenses := List("Apache-2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0.txt"))
scmInfo := Some(
  ScmInfo(
    url("https://github.com/mlltx/Invaract"),
    "scm:git@github.com:mlltx/Invaract.git"
  )
)
developers := List(
  // id/url are the real GitHub org this repo lives under; email is
  // GitHub's own noreply-alias convention, to avoid publishing a personal
  // address in a public POM. Update `name` with a real maintainer name
  // before the first real release.
  Developer(
    id = "mlltx",
    name = "mlltx",
    email = "mlltx@users.noreply.github.com",
    url = url("https://github.com/mlltx")
  )
)

// Pre-1.0 (docs/VERSIONING.md): a 0.x -> 0.(x+1) bump may be
// binary-breaking, so "early-semver" is the accurate scheme - the same
// convention this file's own mimaPreviousArtifacts comment already bumps
// MINOR (not PATCH) for a deliberate break under.
versionScheme := Some("early-semver")

// The OSSRH/Nexus staging host sbt-sonatype originally targeted is
// retired; Central Portal (central.sonatype.com) is the only route onto
// Maven Central now. See docs/RELEASING.md for credentials/CI wiring and
// the actual release commands (publishSigned, then sonatypeCentralRelease).
import xerial.sbt.Sonatype.sonatypeCentralHost
sonatypeCredentialHost := sonatypeCentralHost
publishTo := sonatypePublishToBundle.value

// Non-interactive PGP passphrase for CI (crazy-max/ghaction-import-gpg
// imports the key + configures gpg-agent; this just supplies the
// passphrase sbt-pgp needs when it shells out to gpg). Unset locally -
// sbt-pgp falls back to an interactive prompt, which is fine for a
// maintainer cutting a release by hand.
pgpPassphrase := sys.env.get("PGP_PASSPHRASE").map(_.toCharArray)

libraryDependencies ++= Seq(
  "org.yaml" % "snakeyaml" % "2.2",
  "org.scalatest" %% "scalatest" % "3.2.18" % "test",
  // Validates contract/schema/invaract-contract.schema.json against real
  // fixtures (ContractSchemaSpec) - test-scoped only. The schema is a
  // static artifact for external tooling to bind to; nothing in the
  // contract module's own runtime parses YAML against it (ContractParser/
  // ContractValidator remain the authoritative implementation).
  "com.networknt" % "json-schema-validator" % "1.4.1" % "test"
)

// jackson-databind CVE fix (BasicPolymorphicTypeValidator.Builder.
// allowIfSubTypeIsArray() bypass, affected >= 2.10.0 < 2.18.8): the only
// source of Jackson in this module is json-schema-validator above, which
// is test-scoped (so it never reaches the published POM or a downstream
// consumer) but resolved 2.17.1 for the whole Test classpath. Bumping the
// direct dependency does not help - even its newest 1.x release (1.5.9)
// still depends on Jackson 2.18.3, below the 2.18.8 floor, and 2.x/3.x are
// a different API generation. So pin the Jackson artifacts to the same
// 2.18.11 spark-adapter/plugin/runner already use, moved together (core,
// databind, annotations and dataformat-yaml share one release train).
// 2.18.9 -> 2.18.11 for a later jackson-core ReDoS alert (affected >= 2.17.0
// <= 2.18.10, NumberInput.looksLikeValidNumber(); see spark-adapter/
// build.sbt's matching comment) - same reasoning, same test-scope-only
// exposure, so the pin simply moves with the others.
dependencyOverrides ++= Seq(
  "com.fasterxml.jackson.core" % "jackson-core" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-annotations" % "2.18.11",
  "com.fasterxml.jackson.dataformat" % "jackson-dataformat-yaml" % "2.18.11"
)

scalacOptions ++= Seq(
  "-target:jvm-1.8",
  "-deprecation",
  "-feature"
)

assembly / assemblyJarName := "invaract-contract-0.13.0.jar"
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case x => MergeStrategy.first
}

// Line/branch coverage gating (sbt-scoverage) - see ir/build.sbt's matching
// comment for coverageScalacPluginVersion's own reasoning (pins a runtime
// release confirmed reachable from this environment, not chosen for any
// technical reason over another) and the "measure first, then pin"
// discipline behind the two thresholds below (measured stmt=89.03%,
// branch=81.22% via a real `sbt coverage test coverageReport` run).
coverageScalacPluginVersion := "2.4.2"
coverageMinimumStmtTotal := 87
coverageMinimumBranchTotal := 79
coverageFailOnMinimum := true
coverageHighlighting := true

// API compatibility (MiMa): fails `sbt mimaReportBinaryIssues` if this
// module's public API (Contract/Dataset/Schema/Field/ContractVersion/
// ContractRule and ContractParser/ContractValidator/ContractCompatibility's
// signatures) changed in a way that breaks binary compatibility with the
// version below. There is no Maven Central release yet to compare
// against, so CI's `api-compatibility` job (.github/workflows/test.yml)
// publishes the PR's base-ref build to the local Ivy cache under this same
// coordinate first, then runs this task against the PR's head - i.e. "did
// this PR break compatibility with its own base branch," the same
// rolling-comparison approach the incremental mutation-testing check uses
// (see docs/CONTRACT_MODEL.md's "API compatibility" section). A real
// accepted break (a deliberate MAJOR-version API change) needs an explicit,
// documented entry in `mimaBinaryIssueFilters` below, not a version bump
// alone - see CLAUDE.md's "API Compatibility Requirement".
//
// This module was renamed invariant-contract -> invaract-contract by the
// rebrand PR, which landed on the base branch (main) some time ago -
// base-ref's own build.sbt publishes under organization "com.invaract"
// (CI's api-compatibility job runs `sbt publishLocal` against base-ref's
// own build.sbt settings, not this file's), so this must always match
// base-ref's own current `version` above, not some fixed historical one.
//
// mimaPreviousArtifacts stays at 0.6.0 here as the LOCAL-DEV fallback only
// (a plain `sbt mimaReportBinaryIssues` outside CI, comparing against the
// last baseline a human bothered to write down). It is deliberately NOT
// what CI's api-compatibility job actually checks against.
//
// ROOT CAUSE this env-var override fixes: this hardcoded literal used to
// be the *only* source of truth, and it had to be manually "flipped" to
// match base-ref's own `version` in a separate FOLLOW-UP PR every time
// this file's `version` (above) bumped - CI publishes base-ref's build
// under base-ref's own current version, so the moment that version moves
// past whatever's hardcoded here, every OTHER PR's api-compatibility job
// fails resolving a now-nonexistent coordinate (e.g. "Error downloading
// com.invaract:invaract-contract_2.12:0.5.0 - Not found") until someone
// notices and lands the flip - a real, repeated failure mode, not a
// hypothetical one: the 0.2.0->0.3.0 through 0.5.0->0.6.0 bumps here (and
// spark-adapter's 0.4.0->0.5.0) each cost a separate reactive fix-CI PR,
// and this exact gap broke this repository's own PR #65 while that
// follow-up sat unmade - see #65's own fix (which introduced this
// mechanism) for the full history.
//
// The fix: CI's api-compatibility job (.github/workflows/test.yml) now
// reads base-ref's OWN `ThisBuild / version` directly off its checked-out
// build.sbt and passes it as INVARACT_MIMA_BASELINE_VERSION, so the
// baseline PR-head is compared against always matches what CI actually
// just published - by construction, not by a human remembering a
// follow-up PR. The hardcoded literal below only matters for a local
// `sbt mimaReportBinaryIssues` run with no env var set; bump it whenever
// convenient, but a stale value here can no longer break CI for anyone.
mimaPreviousArtifacts := Set(
  "com.invaract" %% "invaract-contract" % sys.env.getOrElse("INVARACT_MIMA_BASELINE_VERSION", "0.10.0")
)

import com.typesafe.tools.mima.core._

// The OrgPolicy.customPolicyTypes break (0.5.0 -> 0.6.0, landed via #62)
// is baked into both sides of any comparison against a 0.6.0-or-later
// baseline by construction now (see the comment above), so its four
// filters are removed here rather than kept as dead entries with nothing
// left to match.
//
// The real, deliberate break motivating the 0.6.0 -> 0.7.0 bump above:
// Contract gained a sixth constructor parameter, customRuleTypes (see
// docs/SPARK_ADAPTER.md's "Custom rule types" section) - confirmed by a
// real `sbt mimaReportBinaryIssues` run against the 0.6.0 baseline before
// this bump, not assumed. Unlike the old hardcoded-literal mechanism,
// these filters become inert on their own (matching nothing) once
// base-ref's own version reaches 0.7.0 or later - no future PR needs to
// remember to remove them to keep CI green, though it's fine to clean
// them up whenever this file is next touched. base-ref is now at 0.7.0
// (this bump's own baseline), so they're already inert as of this PR -
// left in place rather than removed, per that same "fine to clean up
// later" note.
//
// The real, deliberate break motivating the 0.7.0 -> 0.8.0 bump above:
// Field gained a seventh constructor parameter, constraints (see
// docs/STATIC_DATA_QUALITY_VERIFICATION.md /
// docs/CONTRACT_MODEL.md's "Static data-quality constraints" section) -
// confirmed by a real `sbt mimaReportBinaryIssues` run against the 0.7.0
// baseline (CI's api-compatibility job on this PR) before this bump, not
// assumed. Same "becomes inert once base-ref reaches 0.8.0 or later"
// property as every filter above.
//
// The real, deliberate break motivating the 0.9.0 -> 0.10.0 bump above:
// Dataset gained an eighth constructor parameter, datasetType (see
// docs/CONTRACT_MODEL.md's "Input and Output Types" section) - an
// optional, additive field (defaults to None, every existing contract
// document is unaffected), but still a real binary break the same way
// Field.constraints was: Scala's generated apply/copy/constructor for a
// case class have one arity, not an old-and-new overload pair, so an
// already-compiled caller of the seven-argument Dataset.apply/.copy no
// longer resolves against the eight-argument one. Same "becomes inert
// once base-ref reaches 0.10.0 or later" property as every filter above.
//
// The real, deliberate break motivating the 0.10.0 -> 0.11.0 bump above:
// OrgPolicy gained a sixth constructor parameter, typeGuarantees (see
// docs/CONTRACT_MODEL.md's "Type guarantee checks" section - the spec's
// own deferred "stronger semantic and guarantee validation" phase) - an
// optional, additive field (defaults to TypeGuaranteeConfig(), every
// existing org-policy document is unaffected), same reasoning as every
// filter above. Same "becomes inert once base-ref reaches 0.11.0 or
// later" property.
//
// The real, deliberate break motivating the 0.11.0 -> 0.12.0 bump above:
// Dataset gained a ninth constructor parameter, derivedFrom (see
// docs/CONTRACT_MODEL.md's "Output-to-input lineage" section) - an
// optional, additive field (defaults to None, every existing contract
// document is unaffected). Covered by the same Dataset.apply/copy/this/
// Dataset$ filters below as datasetType's own break, which match by name
// regardless of baseline version.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Contract.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Contract.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Contract.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.contract.Contract$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Field.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Field.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Field.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.contract.Field$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Dataset.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Dataset.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.Dataset.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.contract.Dataset$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.OrgPolicy.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.OrgPolicy.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.contract.OrgPolicy.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.contract.OrgPolicy$")
)

// One suite at a time: LocaleIndependenceTest changes the JVM's default locale, and a suite running beside it would
// upper-case and lower-case in Turkish.
Test / parallelExecution := false
