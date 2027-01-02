name := "invaract-verification-core"

// The engine-neutral verification core: everything an engine adapter reuses
// instead of re-implementing - the structural checkers (schema, input,
// output, catalog), rule/data-quality/role verifiers, the result model
// (Violation, VerificationResult), notification sinks and events, location
// resolution - plus the pieces an adapter customises (lineage-boundary
// types, `MutationKind`, `InferredWrite`). Extracted from `spark-adapter`
// (docs/MULTI_ENGINE_ADAPTERS.md, Stage 2): no Spark dependency, so a
// second engine's adapter depends on this, not on `spark-adapter`.
//
// Packages are `com.invaract.verification` (with `.notification` and
// `.location`) - neutral, not Spark's. Deployed configurations name built-in
// sinks and custom plug-ins by fully-qualified class name
// (`sink.class=com.invaract.verification.notification.FileNotificationSink`,
// `customRuleTypes`, ...); the rename from `com.invaract.sparkadapter` was made
// before any release, so there is no forwarding layer (docs/MULTI_ENGINE_ADAPTERS.md,
// Stage 2c).
//
// Wired up for Maven Central publishing below (sonatype.sbt/pgp.sbt, mirroring ir's own) and
// published by release.yml: `spark-adapter`'s published POM depends on it.
// 0.2.0 (main): Stage 2c moved every class to `com.invaract.verification`. The version
// has to change with the package: CI's api-compatibility job publishes the
// base ref's modules to the local Ivy cache by coordinate, and the base
// ref's spark-adapter (still importing `com.invaract.sparkadapter.*` from
// the core) must resolve the OLD core, not this one, under that coordinate.
// 0.3.0: Stages 4-5 (the adapter-testkit's SPI additions and the function
// catalog's capability) change this module again, so main's 0.2.0 stays the
// base ref's coordinate and this build is a new one.
// 0.4.0: the notification events went engine-neutral (`applicationId` -> `runId`, `JobInfo`
// reshaped) and HadoopFsNotificationSink moved to spark-adapter - source- and binary-breaking
// for the base ref's spark-adapter, hence a new coordinate again.
ThisBuild / version := "0.4.0"
scalaVersion := "2.12.18"
// Scala 2.13 is for Spark 4 (docs/SPARK_4_STUDY.md). A plain `sbt <task>` still builds only 2.12;
// `sbt "++2.13.x" <task>` builds 2.13.
crossScalaVersions := Seq("2.12.18", "2.13.17")
organization := "com.invaract"

// --- Maven Central publishing (Central Portal) ---
// Published with contract/ir/spark-adapter: spark-adapter's POM depends on this module, so a release
// that left it out would be unresolvable (docs/RELEASING.md). Everything below is the POM metadata and
// Central Portal settings Sonatype requires, copied from ir/build.sbt so the modules cannot drift.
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

// New module: no previous artifact exists to compare against, so MiMa has
// nothing to check on this PR (CI's api-compatibility job skips a module
// that does not exist at the base commit). Once a version is released, point
// this at it the way fingerprint/build.sbt does.
mimaPreviousArtifacts := Set(
  "com.invaract" %% "invaract-verification-core" % sys.env.getOrElse("INVARACT_MIMA_BASELINE_VERSION", "0.3.0")
)

import com.typesafe.tools.mima.core._

// Deliberate break (docs/MULTI_ENGINE_ADAPTERS.md, Stage 2c): this module's packages moved from
// `com.invaract.sparkadapter` to `com.invaract.verification` before anything was released - there
// are no consumers, so no forwarding classes. Against a baseline built at the old package names
// every class is reported missing; excluding the whole old package is the one honest way to say
// "all of it moved". Inert once the base branch carries the rename.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[Problem]("com.invaract.sparkadapter.*"),
  // Deliberate break, why a data-quality verdict holds and which rules nobody declared (docs/STATIC_DATA_QUALITY_VERIFICATION.md,
  // "What holds today"): DataQualityCheckResult gained trailing `reason`, `guaranteedBy` and `inputs`, and VerificationResult a
  // trailing `undeclaredRules`, each with a default, so code compiled from source is unaffected. The lines are MiMa's own.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.DataQualityCheckResult.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.DataQualityCheckResult.tupled"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.DataQualityCheckResult.curried"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.DataQualityCheckResult.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.DataQualityCheckResult.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.DataQualityCheckResult$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationResult.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationResult.of"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationResult.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationResult.this"),
  // No break: types and a method that are `private` in the source, and public only in the bytecode, changed shape.
  ProblemFilters.exclude[Problem]("com.invaract.verification.StaticDataQualityVerifier#Judged*"),
  ProblemFilters.exclude[Problem]("com.invaract.verification.StaticDataQualityVerifier#Others*"),
  ProblemFilters.exclude[Problem]("com.invaract.verification.StaticDataQualityVerifier#Trusted*"),
  ProblemFilters.exclude[Problem]("com.invaract.verification.StaticDataQualityVerifier$Trusted$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.DataCheck.bounds"),
  // Deliberate break, per-column indirect lineage for consumers that read only each column's (DataHub): OpenLineageSettings
  // gained a trailing `columnLineageDatasetLineage` (`columnLineage.datasetLineageEnabled`, docs/OPENLINEAGE.md section 3).
  // A new case class field changes `apply`/`copy`/the constructor; an overload of `copy` would stop Scala generating the
  // case class's own. Nothing has been released and no consumers exist outside this repository; these are the lines
  // MiMa's output gives.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.openlineage.OpenLineageSettings.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.openlineage.OpenLineageSettings.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.openlineage.OpenLineageSettings.this"),
  // Deliberate break, review pass 1 (docs/MULTI_ENGINE_ADAPTERS.md, "Conventions every adapter follows"):
  // the notification events went engine-neutral. `applicationId` is `runId` on every event, and
  // `JobInfo` lost its Spark fields (`appName`, `sparkVersion`, `master`, `deployMode`) for
  // `name`, `engine`, `engineVersion` and `engineDetails`. HadoopFsNotificationSink moved to
  // spark-adapter so this module carries no Hadoop dependency. No consumers exist; these are the
  // exact lines MiMa's own output suggests.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.ContractValidationEvent.applicationId"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobInfo.appName"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobInfo.applicationId"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobInfo.deployMode"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobInfo.master"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobInfo.sparkVersion"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobSummaryEvent.applicationId"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.WriteEvent.applicationId"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.verification.notification.JobInfo.apply"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.verification.notification.JobInfo.copy"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.verification.notification.JobInfo.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.notification.JobInfo.<init>$default$6"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.notification.JobInfo.apply$default$6"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.notification.JobInfo.copy$default$6"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.verification.notification.HadoopFsNotificationSink"),
  // Deliberate break, review pass 4: an in-place row change (DELETE / UPDATE / MERGE) reads the table it changes,
  // and `rejectUndeclaredInputs` reported that read as an undeclared input. InputChecker.check takes the in-place
  // target to leave out of the undeclared check (StructuralVerifier.verify keeps its old signature as an overload).
  // InputChecker is private[invaract]: nothing outside this repository calls it.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.InputChecker.check"),
  // CapabilityMatrix.main wrote a page without the conformance suite's coverage, which the drift test rejects; the
  // generator is adapter-testkit's CapabilityMatrixPage (./dev/capabilities). Nothing outside this repository runs it.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.CapabilityMatrix.main"),
  // Deliberate break, adapter-supplied wording for unverifiable writes: rejectUnverifiableWrite takes an
  // UnverifiableOperation (the operation's name, why it cannot be checked, and the remediation, in the adapter's own
  // terms) instead of the operation's name alone, so the core no longer supplies a remediation that names Spark to a
  // Beam user (docs/MULTI_ENGINE_ADAPTERS.md). No consumers exist outside this repository; this is the exact line MiMa's
  // own output suggests.
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.verification.VerificationPipeline.rejectUnverifiableWrite"),
  // Deliberate break, engine identity on the events: ContractValidationEvent, WriteEvent and JobSummaryEvent gained
  // `job: Option[JobInfo]` (the dry-run events always had one), so a consumer receiving events from more than one
  // engine can tell them apart (docs/MULTI_ENGINE_ADAPTERS.md, "Every event names its engine and job"). A new case
  // class field changes `apply`/`copy`/the constructor. VerificationPipeline's three entry points and
  // VerificationSetup.enforceOrgPolicy gained a trailing `job` parameter so an adapter can pass it. No consumers exist
  // outside this repository; these are the exact lines MiMa's own output suggests. The ContractValidationEvent lines
  // also cover its later trailing `lineage: Option[WriteLineage]` (what an OpenLineage sink publishes about the write,
  // docs/OPENLINEAGE.md): the same kind of change, to the same three methods.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationPipeline.rejectUnverifiableWrite"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationPipeline.verifyStateChange"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationPipeline.verifyWrite"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationSetup.enforceOrgPolicy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.ContractValidationEvent.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.ContractValidationEvent.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.ContractValidationEvent.this"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobSummaryEvent.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobSummaryEvent.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.JobSummaryEvent.this"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.WriteEvent.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.WriteEvent.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.WriteEvent.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.notification.ContractValidationEvent$"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.notification.JobSummaryEvent$"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.notification.WriteEvent$"),
  // Deliberate break, dry-run lineage: ContractInferenceEvent gained a trailing `lineage: Option[WriteLineage]` (what a
  // dry run's write read and wrote, so an OpenLineage sink publishes for a dry run the lineage enforcement would,
  // docs/OPENLINEAGE.md section 2.1) - the same change ContractValidationEvent's `lineage` made, to the same methods.
  // Nothing has been released and no consumers exist outside this repository.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.ContractInferenceEvent.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.ContractInferenceEvent.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.ContractInferenceEvent.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.notification.ContractInferenceEvent.unapply"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.notification.ContractInferenceEvent$"),
  // Deliberate break, what a dry run's merged contract leaves out and how its drafts fared: DryRunSummaryEvent gained trailing
  // `mergeNotes` and `selfCheckCounts`, each with a default, so code compiled from source is unaffected. Nothing has been released and
  // no consumers exist outside this repository.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.DryRunSummaryEvent.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.DryRunSummaryEvent.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.DryRunSummaryEvent.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.notification.DryRunSummaryEvent.unapply"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.notification.DryRunSummaryEvent$"),
  // Deliberate, additive: ConfigSource gained `environment(name)` (default: the process environment), so an engine can
  // answer an environment variable its own way - Spark answers OPENLINEAGE_PARENT_ID from the spark.openlineage.parent*
  // settings an orchestrator injects. A concrete default method on a trait; MiMa reports any new trait method, since a
  // class compiled against the old trait without Scala's mixin forwarders would lack it. Every ConfigSource is in this
  // repository and recompiled with it.
  ProblemFilters.exclude[ReversedMissingMethodProblem]("com.invaract.verification.ConfigSource.environment"),
  // Deliberate break, runtime data quality (capability check.runtimeDataQuality): VerificationOptions gained a trailing
  // `runtimeDataQuality` flag and CheckedWrite a trailing `dataChecks` (what the adapter found in the written data). A new
  // case class field changes `apply`/`copy`/the constructor and `unapply`'s tuple. Nothing has been released and no
  // consumers exist outside this repository; these are the lines MiMa's output suggests for such a change. The same
  // lines cover VerificationOptions' later trailing `fingerprintManifest` (docs/FINGERPRINT_CHANGE_REPORTS.md) and
  // `fingerprintKey` (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 20).
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationOptions.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationOptions.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.VerificationOptions.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.VerificationOptions.unapply"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.VerificationOptions$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.CheckedWrite.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.CheckedWrite.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.CheckedWrite.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.CheckedWrite.unapply"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.CheckedWrite$"),
  // Deliberate break, `fingerprint-diff --literals`: FingerprintDiffCommand.Arguments, the command line parsed, gained a
  // trailing `literals`. It is the command's own input, built by `parse`, not something a caller constructs; nothing has
  // been released. The lines MiMa's output suggests for a new case class field.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Arguments.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Arguments.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Arguments.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.FingerprintDiffCommand#Arguments.unapply"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.FingerprintDiffCommand$Arguments$"),
  // The same for `--verify`, and FingerprintDiffCommand.Run, one run as a file gives it, now holding the event it was read
  // from in place of its contract and timestamp, which it reads from the event (a signature covers the event:
  // docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 20).
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Run.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Run.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Run.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.FingerprintDiffCommand#Run.unapply"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.FingerprintDiffCommand$Run$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Run.copy$default$3"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Run.<init>$default$3"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.FingerprintDiffCommand#Run.apply$default$3"),
  // Deliberate break, MERGE lineage: CheckedWrite also gained a trailing `lineagePlan` (the plan column lineage is
  // traced through when it is not the checked one: a MERGE's clauses, docs/OPENLINEAGE.md section 11), covered by the
  // same filters above.
  // Deliberate break, the configuration fingerprint (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 17): CheckedWrite
  // gained a trailing `configuration` (the settings the adapter reports the plan's results depend on), covered by the
  // same filters above.
  // Deliberate break, partitioned outputs (capability check.partitioning): CheckedWrite gained a trailing `partitioning`
  // (covered by its filters above) and ContractInference's InferredWrite one too, so a dry run's draft records the keys.
  // InferredWrite is private[invaract]; nothing outside this repository builds one.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.InferredWrite.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.InferredWrite.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.InferredWrite.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.InferredWrite.unapply"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.InferredWrite$"),
  // Not an API change: StaticDataQualityVerifier's Judged and Others are `private` to it (Scala's `private` compiles to public
  // bytecode, so MiMa sees them).
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.StaticDataQualityVerifier#Judged.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.StaticDataQualityVerifier#Judged.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.StaticDataQualityVerifier#Judged.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.verification.StaticDataQualityVerifier$Judged$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.StaticDataQualityVerifier#Others.this"),
  // Deliberate break: what an OpenLineage run holds for its end keeps one facet of a name, so its `endFacets` is a map. The
  // mapper and its run state are private[openlineage]: nothing outside that package can name them.
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.verification.openlineage.OpenLineageMapper#RunState.endFacets"),
  // Deliberate break: CatalogInfo gained `warehouse`, carried from ir.CatalogIdentity's new field, the last parameter,
  // defaulted; the generated apply/copy/constructor take one more argument. OpenLineage names a catalog table by its
  // catalog's warehouse, as openlineage-spark does, and the catalog facet's warehouseUri is now the warehouse.
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.CatalogInfo.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.CatalogInfo.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.verification.notification.CatalogInfo.this")
)

libraryDependencies ++= Seq(
  "com.invaract" %% "invaract-contract" % "0.13.0",
  "com.invaract" %% "invaract-ir" % "0.6.0",
  "com.invaract" %% "invaract-fingerprint" % "0.4.0",
  // Logging is supplied by whatever engine hosts this module (Spark ships
  // slf4j), never bundled: `provided`. Deliberately no Hadoop here - the one
  // sink that needed it (HadoopFsNotificationSink) lives in spark-adapter, so
  // a non-Hadoop engine's classpath is never in question.
  "org.slf4j" % "slf4j-api" % "2.0.17" % "provided",
  "org.scalatest" %% "scalatest" % "3.2.18" % "test",
  "org.scalatestplus" %% "scalacheck-1-17" % "3.2.18.0" % "test",
  "org.slf4j" % "slf4j-simple" % "2.0.7" % "test",
  // EventSchema (test helper validating published events against the JSON
  // Schema) reads/walks JSON.
  // Same version spark-adapter pins (its CVE-driven override block).
  "com.fasterxml.jackson.core" % "jackson-core" % "2.18.11" % "test",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.11" % "test",
  "com.fasterxml.jackson.core" % "jackson-annotations" % "2.18.11" % "test"
)

// A snappy-java dependencyOverrides entry (CVE-2023-43642, GHSA-55g7-9cwv-5qfv)
// lived here briefly, pinning the org.xerial.snappy:snappy-java:1.1.8.2 that
// org.apache.hadoop:hadoop-client-api/hadoop-client-runtime transitively
// resolved. That Hadoop dependency - and the snappy-java exposure that came
// with it - left this module in the same review pass that moved
// HadoopFsNotificationSink to spark-adapter (see this file's own
// "Deliberately no Hadoop here" comment above): with no Hadoop dependency,
// there is nothing left for that override to pin. spark-adapter, which now
// hosts HadoopFsNotificationSink, already carries its own snappy-java
// override at the same 1.1.10.4 (see its build.sbt).
assembly / assemblyJarName := "invaract-verification-core-0.4.0.jar"

scalacOptions ++= Seq(
  "-target:jvm-1.8",
  "-deprecation",
  "-feature"
)

Test / fork := true

// Tests write their temporary files under target/test-tmp, not the machine's temp directory, and it is emptied before
// and after each test run: a test that leaves files behind cannot fill the disk (a mutation run reruns the suite once
// per mutant), and whatever a run killed midway left is under target, where `sbt clean` removes it. TMPDIR reaches what
// the tests start (Python, the Beam runner). The directory is made when the build loads, so a test JVM started without
// these hooks (Stryker4s's test runners) finds it too. Held by .github/scripts/check_modules.py for every forked module.
val testTmpDir = settingKey[File]("Where the forked test JVM writes its temporary files")
testTmpDir := { val dir = target.value / "test-tmp"; IO.createDirectory(dir); dir }
Test / javaOptions += s"-Djava.io.tmpdir=${testTmpDir.value.getAbsolutePath}"
Test / envVars += "TMPDIR" -> testTmpDir.value.getAbsolutePath
Test / testOptions ++= {
  val dir = testTmpDir.value
  def empty(): Unit = { IO.delete(dir); IO.createDirectory(dir) }
  Seq(Tests.Setup(() => empty()), Tests.Cleanup(() => empty()))
}
Test / javaOptions ++= Seq(
  "-Xmx512m",
  "-XX:+UseSerialGC",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
)

// Mutation testing (Stryker4s), same convention as ir/spark-adapter/
// fingerprint (see CLAUDE.md's "Mutation Testing Requirement"). The code
// here moved from spark-adapter, where it scored well partly on the strength
// of spark-adapter's Spark-backed suites; the thresholds below are the same
// as spark-adapter's, checked against a real whole-module run on this module's
// own (Spark-free) tests: 87.89% of total / 91.16% of covered code (950 mutants, Stage 2b),
// and 100% on the Stage 2b SPI files (VerificationPipeline, VerificationSetup, ConfigSource).
// `StringLiteral` is excluded for the same documented reason as in
// spark-adapter (violation/remediation wording is human-readable text).
strykerMutate := Seq("src/main/scala/**/*.scala")
strykerExcludedMutations := Seq("StringLiteral")
// OpenLineagePerformanceSpec asserts wall-clock budgets on the job's thread (what publishing costs a check, that a full
// queue never waits). Under Stryker the code is instrumented for coverage - JsonText, which builds and writes every
// OpenLineage event, at every expression of its per-character loop - and the whole suite shares one runner JVM, so those
// budgets are blown intermittently and Stryker's initial test run fails whenever JsonText is among the files mutated
// (reproduced locally: about two runs in three; none in four with the spec left out). Wall-clock time under
// instrumentation measures the instrumentation, so the spec is left out of mutation runs only: it runs, and gates, in
// every `sbt test`.
strykerTestFilter := Seq("!com.invaract.verification.openlineage.OpenLineagePerformanceSpec", "!com.invaract.verification.StaticDataQualityPerformanceSpec")
strykerThresholdsHigh := 90
strykerThresholdsLow := 80
strykerThresholdsBreak := 70

// Line/branch coverage gating (sbt-scoverage) - see ir/build.sbt's matching
// comment for coverageScalacPluginVersion's own reasoning and the "measure
// first, then pin" discipline: measured stmt=95.39%, branch=92.75% via a real
// `sbt coverage test coverageReport` run on this module's own (Spark-free)
// suite (after the Stage 2b SPI and its tests landed; 91.54% / 89.88% before),
// pinned a few points below.
coverageScalacPluginVersion := "2.4.2"
coverageMinimumStmtTotal := 92
coverageMinimumBranchTotal := 89
coverageFailOnMinimum := true
coverageHighlighting := true
