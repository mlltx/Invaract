name := "invaract-spark-adapter"
// 0.2.0 -> 0.3.0: docs/SEMANTIC_LINEAGE_FINGERPRINTING.md's §14 wiring
// added `computeFingerprint` to `VerificationOptions` and `fingerprints`
// to `VerificationResult`/`notification.ContractValidationEvent` - a real
// binary break against the 0.2.0 baseline (confirmed by a real `sbt
// mimaReportBinaryIssues` run, not assumed: appending a field to a case
// class still changes its generated `apply`/`copy`/constructor
// signatures, even with a default value - Scala doesn't generate a
// second, old-arity overload the way a hand-written method could). Same
// MINOR-not-MAJOR (pre-1.0, docs/VERSIONING.md) convention contract/ir's
// own 0.2.0 -> 0.3.0 bumps already used for their deliberate breaks - see
// this file's own `mimaBinaryIssueFilters` below for the filters this
// bump requires.
// 0.4.0 -> 0.5.0: notification.WriteEvent gained a trailing
// `partitionColumns: List[String]` constructor parameter (a write's
// published message now reports which column(s)/transform(s) its target
// is partitioned by, when knowable - see WriteCommandInfo.partitionColumns'
// own doc in WriteCommandSupport.scala) - the same "case class gained a
// field" break as every prior bump in this file's history, taking the
// same MINOR-not-MAJOR treatment.
// 0.5.0 -> 0.6.0: VerificationOptions gained a trailing `staticDataQuality:
// Boolean` constructor parameter and VerificationResult gained a trailing
// `dataQuality: List[DataQualityCheckResult]` one (see
// docs/STATIC_DATA_QUALITY_VERIFICATION.md / docs/SPARK_ADAPTER.md's
// "Static data-quality verification" section) - the same shape of break
// again, confirmed by a real `sbt mimaReportBinaryIssues` run against the
// 0.5.0 baseline (CI's api-compatibility job on this PR) before this bump,
// not assumed.
// 0.6.0 -> 0.7.0: notification.ContractValidationEvent gained a trailing
// `dataQuality: List[DataQualityCheckResult]` constructor parameter too -
// the PASS-path counterpart to VerificationResult.dataQuality above:
// ContractEnforcementRule.verifyOrThrow never returns a VerificationResult
// to its caller on a passing check (only a FAILED one, carried by
// ContractViolationException), so this event is the only channel a
// subscriber has for a passing check's dataQuality entries at all. Same
// shape of break again, confirmed by a real `sbt mimaReportBinaryIssues`
// run against the 0.6.0 baseline before this bump, not assumed.
// 0.8.0 -> 0.9.0: notification.WriteEvent gained a trailing
// `datasetType: Option[DatasetType]` constructor parameter (a completed
// write's own event now carries the contract's declared type for whichever
// output its location matches - see WriteEvent.datasetType's own doc) -
// the same "case class gained a field" break as every prior bump above.
// SparkAdapterListener (a plain class, not a case class - only its own
// generated constructor is affected, no apply/copy/companion) also gained
// a trailing `contractOutputs: List[Dataset]` constructor parameter, the
// data datasetType's lookup is resolved from; same MINOR-not-MAJOR
// treatment.
// The real, deliberate break motivating the 0.9.0 -> 0.10.0 bump: both
// VerificationResult and notification.ContractValidationEvent gained a
// trailing constructor parameter (unverifiableInputs: List[UnverifiableInput])
// - see StructuralVerifier's "Inputs hidden behind a lineage boundary"
// section and docs/SPARK_ADAPTER.md's matching section for what this fixes
// (a false-positive MISSING_INPUT for a declared input read through a real
// .checkpoint() boundary). The same "case class gained a field" break as
// every prior bump above - no new mimaBinaryIssueFilters entries needed,
// since the existing VerificationResult/ContractValidationEvent filter
// blocks below already exclude apply/copy/this/the companion object for
// both classes by method name, not by a specific arity/signature (see the
// 0.7.0 -> 0.8.0 bump's own comment for this same reasoning) - confirmed
// with a real `sbt mimaReportBinaryIssues` run against a locally-published
// 0.9.0 baseline, not assumed.
// ThisBuild-scoped, not a bare `version :=` - see contract/build.sbt's
// matching comment for why (sonatypePublishToBundle reads ThisBuild/version
// specifically; confirmed the gap directly with
// `sbt "show version" "show ThisBuild/version"` before fixing it there).
// 0.10.0 -> 0.11.0: the engine-neutral verification code (structural
// checkers, rule/data-quality/role verifiers, the result model, notification
// sinks/events, location resolution) moved out of this module into the new
// `invaract-verification-core` module (docs/MULTI_ENGINE_ADAPTERS.md, Stage 2).
// Package names are unchanged, so nothing a user of this jar writes or
// configures changes - this jar bundles the core's classes (sbt-assembly), at
// the same fully-qualified names - but MiMa compares this artifact's own
// classes, so every moved class is a deliberate MissingClassProblem (see
// `mimaBinaryIssueFilters` below). Bumped for that, and for the Ivy-cache
// coordinate-collision reason contract/build.sbt documents.
// 0.11.0 -> 0.12.0: the first versioned release of this jar (the `spark-v0.12.0` GitHub release). Enforcement became
// strict by default (unproven value constraints, undeclared reads and written columns), the jar no longer bundles
// Scala's library, and its SnakeYAML is renamed, so jobs and classpaths that worked with 0.11.0 may not. What changed
// is in docs/releases/spark-0.12.0.md; the release job takes its notes from there and fails without them.
// 0.12.0 -> 0.12.1: fixes only (docs/releases/spark-0.12.1.md); no public API changed.
// 0.12.1 -> 0.13.0 (0.12.2 was never released): a jar for Spark 4.1 (beta), a job with the jar for another Spark stops, dry run
// checks the organizational policy, WHERE 1 = 1 counts as no predicate (docs/releases/spark-0.13.0.md); no public API removed.
// 0.13.0 -> 0.14.0: a data-quality verdict says why and whose guarantee it is, `guaranteedRules`, and a filter meets `nullable: false`
// (docs/releases/spark-0.14.0.md).
// 0.14.0 -> 0.15.0: rules on patterns, dates, forbidden values and keys, and many more queries proven (docs/releases/spark-0.15.0.md).
ThisBuild / version := "0.15.0"
scalaVersion := "2.12.18"
// Scala 2.13 is for Spark 4 (docs/SPARK_4_STUDY.md). A plain `sbt <task>` still builds only 2.12;
// `sbt "++2.13.x" <task>` builds 2.13, on the same Spark 3.5.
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

// Single source of truth for the verified/primary Spark, Delta, and Iceberg
// versions - see src/main/resources/supported-versions.properties for the
// data and the rationale for why it exists (avoids the version claim being
// hand-copied - and drifting - across build.sbt, the runtime compatibility
// guard, CI's matrix jobs, and the generated docs tables).
val supportedVersionsProps: java.util.Properties = {
  val props = new java.util.Properties()
  val in = new java.io.FileInputStream(
    new java.io.File("src/main/resources/supported-versions.properties")
  )
  try props.load(in)
  finally in.close()
  props
}
def primaryVersion(key: String): String = {
  val value = supportedVersionsProps.getProperty(key)
  require(value != null, s"supported-versions.properties is missing required key '$key'")
  value
}

// 3.5.1 -> 3.5.7: CVE-2025-54920 (GHSA-jwp6-cvj8-fw65, Spark History
// Server Code Execution) - the Spark History Web UI's overly permissive
// Jackson polymorphic deserialization of event-log data lets an attacker
// with access to the event-log directory inject a malicious JSON payload
// that instantiates arbitrary classes, fixed in 3.5.7/4.0.1. A Direct
// (not transitive) dependency, unlike every other CVE fix in this file -
// there's no dependencyOverrides workaround for a bug in Spark's own
// code, so this is a real version bump, held back from every prior
// batch (see docs/CVE_REMEDIATION.md's worked examples) specifically
// because a Spark bump can shift many other pinned transitive versions
// at once. Checked before touching it, not assumed: fetched
// spark-core_2.12:3.5.7's own published POM and confirmed it still
// declares fasterxml.jackson.version=2.15.2 and
// jackson-module-scala_2.12:2.15.2, identical to 3.5.1 - the
// dependencyOverrides below win regardless of what any POM in the tree
// declares, so this doesn't reopen the Netty->Arrow->Jackson class of
// conflict. Delta/Iceberg/ClickHouse connector versions below are pinned
// independently of sparkVersion and stay as they were; only spark-core/
// spark-sql/spark-hive/spark-avro (Spark's own per-release artifacts)
// move with this bump.
//
// 3.5.7 -> 3.5.9: CVE-2026-32773 (GHSA-9437-39hj-3c93, Spark History
// Server stored XSS via unescaped application names, reported by Google,
// CWE-80) - a malicious Spark job can submit an application name carrying
// script content that the History Server's web UI renders unescaped,
// running in the browser of whoever later opens that application's
// history page (fixed by SPARK-53337). Patched in 3.5.8; this bumps to
// 3.5.9 rather than the bare-minimum 3.5.8 because 3.5.9 is already this
// module's newest `spark.verified` entry in supported-versions.properties
// with its own real, passing spark-version-matrix CI run against this
// exact codebase (Delta/Iceberg/HadoopFsNotificationSink included) - a
// zero-new-risk promotion of an already-proven version, rather than
// introducing an untested patch release. Same direct-dependency reasoning
// as the 3.5.7 bump above applies: no dependencyOverrides workaround
// exists for a bug in Spark's own code.
//
// Overridable via INVARACT_TEST_SPARK_VERSION for the spark-version-matrix
// CI job (.github/workflows/test.yml), which runs this module's full suite
// against every Spark 3.5.x patch this repo claims to support (currently
// 3.5.6/3.5.7/3.5.9/3.5.10 - see docs/SPARK_ADAPTER.md's "Spark version
// compatibility" section), without editing this file per matrix leg. A
// plain local `sbt test` is unaffected - the env var is unset, so this
// still resolves to 3.5.9, today's real pin (read from
// supported-versions.properties' spark.primary, not hardcoded here). Only
// the Spark-version-owned artifacts below (spark-core/spark-sql/
// spark-hive/spark-avro) move with this override; Delta/Iceberg/
// ClickHouse stay pinned independently since they're not part of what the
// matrix is proving (Catalyst plan-shape stability across Spark 3.5.x
// patches), and their own artifacts are already confirmed compatible
// across this same 3.5.x line.
val sparkVersion = sys.env.getOrElse("INVARACT_TEST_SPARK_VERSION", primaryVersion("spark.primary"))

// Spark 4 (docs/SPARK_4_STUDY.md) has a jar of its own: INVARACT_TEST_SPARK_VERSION=4.1.4 builds this module for it. The Spark version
// chooses everything else here, the Scala version included, so that no build mixes two. What it builds goes in a directory of
// its own under target.
val sparkLine = sparkVersion.split('.').take(2).mkString(".")
val sparkMajor = sparkVersion.takeWhile(_ != '.')
val onSpark4 = sparkMajor == "4"
val versionKeys = if (onSpark4) "spark4." else ""
crossScalaVersions := (if (onSpark4) crossScalaVersions.value.takeRight(1) else crossScalaVersions.value)
scalaVersion := (if (onSpark4) crossScalaVersions.value.last else scalaVersion.value)
// As Delta's and Iceberg's artifacts from Spark 4 on: invaract-spark-adapter-4.1_2.13
moduleName := (if (onSpark4) s"invaract-spark-adapter-$sparkLine" else moduleName.value)
target := (if (onSpark4) target.value / s"spark-$sparkLine" else target.value)
Compile / unmanagedSourceDirectories += (Compile / sourceDirectory).value / s"scala-spark-$sparkMajor"
Test / unmanagedSourceDirectories += (Test / sourceDirectory).value / s"scala-spark-$sparkMajor"
// What this jar is for, which SparkRelease compares with what it runs on
Compile / sourceGenerators += Def.task {
  val file = (Compile / sourceManaged).value / "com" / "invaract" / "sparkadapter" / "BuiltFor.java"
  IO.write(file,
    s"""package com.invaract.sparkadapter;
       |
       |/** Written by build.sbt: the start of this jar's keys in supported-versions.properties, and the Spark and Scala versions it is for. */
       |final class BuiltFor {
       |  static final String KEYS = "$versionKeys";
       |  static final String SPARK = "${primaryVersion(versionKeys + "spark.primary")}";
       |  static final String SCALA = "${scalaBinaryVersion.value}";
       |
       |  private BuiltFor() {}
       |}
       |""".stripMargin)
  Seq(file)
}.taskValue

// Test-scope only, not provided: empirical investigation (see
// docs/SPARK_ADAPTER.md's "Delta Lake support" section) found that Delta
// writes go through Spark's own generic SaveIntoDataSourceCommand +
// DataSourceRegister - both plain, public spark-sql classes already on
// the `provided` Spark dependency above. Translating them needs no
// Delta-specific type at all, so delta-spark is only needed here to spin
// up a real Delta-enabled session to test against (the same role
// com.h2database plays for the JDBC precedent below), never to compile
// or run the main translation code.
// 3.2.0 -> 3.3.3, moved together with the Spark 3.5.1 -> 3.5.7 bump above:
// staying on 3.2.0 while Spark moved to 3.5.7 broke this module's own
// ContractEnforcementRuleSpec (a genuine regression, confirmed by
// isolating the spec and by diffing Spark's DataFrameWriter/
// TableCapabilityCheck bytecode between 3.5.1 and 3.5.7 - the check logic
// itself is byte-identical, so the break is Delta 3.2.0 not having been
// built/tested against anything past Spark 3.5.0's DSv2 write path).
// `.format("delta").saveAsTable()` on a brand-new table started failing
// analysis with "Table ... does not support truncate in batch mode.",
// because Spark's ReplaceTableAsSelect(orCreate = true) gets rewritten to
// an OverwriteByExpression against a placeholder v2 relation whose
// capability set no longer includes TRUNCATE/OVERWRITE_BY_FILTER under
// 3.5.7 for a delta-spark 3.2.0-vintage DeltaCatalog. delta-io/delta's
// own release metadata (LATEST_RELEASED_SPARK_VERSION in build.sbt at
// each tag) shows 3.2.0 was built against Spark 3.5.0 and 3.3.3 against
// 3.5.6 - the closest published delta-spark release to our new Spark
// 3.5.7, and current enough that it no longer hits the previous pin's
// reason (delta-io/delta#3737, a NoSuchMethodError isolated to exactly
// Scala 2.12 + Spark 3.5.1 + Delta 3.2.1, whose own thread names
// upgrading past Spark 3.5.3 as a workaround - moot now at Spark 3.5.7).
// Confirmed by re-running ContractEnforcementRuleSpec (and the rest of
// this module's suite) against 3.3.3 before settling on it - see
// docs/SPARK_ADAPTER.md's Delta section / docs/connectors/delta.md for
// the full citation trail.
//
// The "3.5.6+" floor above isn't just delta-io's own metadata - the
// spark-version-matrix CI job (.github/workflows/test.yml) proved it
// directly: an initial attempt at a 3.5.1 floor failed with
// ClassNotFoundException on
// org.apache.spark.sql.catalyst.plans.logical.SupportsNonDeterministicExpression
// inside DeltaSparkSessionExtension, aborting every spec that builds a
// Delta-extended session. See docs/SPARK_ADAPTER.md's "Spark version
// compatibility" section.
//
// Overridable via INVARACT_TEST_DELTA_VERSION for the delta-version-matrix
// CI job (.github/workflows/test.yml), which runs this module's
// Delta-touching specs (ContractEnforcementRuleSpec, SparkAdapterListenerSpec,
// SparkPlanAdapterSpec - the only ones that build a Delta-extended session,
// per docs/connectors/delta.md) against every delta-spark release this repo
// claims to support - currently just 3.3.3 itself, not a floor+current
// pair: a real CI run tried 3.3.0 as a floor candidate and it hit the
// identical "does not support truncate in batch mode" TableCapabilityCheck
// failure that excluded 3.2.x. Checked delta-io/delta's own
// LATEST_RELEASED_SPARK_VERSION constant at each 3.3.x tag directly, not
// assumed: 3.3.0/3.3.1/3.3.2 all target Spark 3.5.3, only 3.3.3 moved to
// 3.5.6 - so 3.3.3 is currently the only delta-spark release compatible
// with this repo's Spark floor at all, confirmed via delta-spark_2.12's
// own maven-metadata.xml to also be the latest published release. See
// docs/connectors/delta.md's "Version compatibility" section for the full
// citation trail. A plain local `sbt test` is unaffected - the env var is
// unset, so this still resolves to 3.3.3.
val deltaVersion = sys.env.getOrElse("INVARACT_TEST_DELTA_VERSION", primaryVersion(s"${versionKeys}delta.primary"))

// Same test-scope-only reasoning as Delta above - the shaded "runtime" jar
// for exactly this Spark/Scala combination (3.5_2.12), needed only to spin
// up a real Iceberg-enabled session to test against. Checked the
// connector's own issue tracker before pinning, per Phase 0's "any known
// compatibility issues" step: 1.10.0 had a confirmed real bug on this exact
// combination (Avro 1.12 API used against Spark 3.5's bundled Avro 1.11,
// NoSuchMethodError on org.apache.avro.LogicalTypes.timestampNanos -
// apache/iceberg#14232), fixed via #14292 and folded into the Avro-1.12.1
// upgrade that landed before this version - see docs/SPARK_ADAPTER.md's
// Iceberg section for the citation.
//
// Overridable via INVARACT_TEST_ICEBERG_VERSION for the
// iceberg-version-matrix CI job (.github/workflows/test.yml), which runs
// this module's Iceberg-touching specs (IcebergConnectorSpec,
// SparkAdapterListenerIcebergSpec, MultiCatalogQualifierSpec - the only
// three, per this file's own JDK17+ exclusion-filter comment below, plus
// FailClosedCommands.scala which references Iceberg only via string
// literals) against every
// iceberg-spark-runtime release this repo claims to support (currently
// 1.10.2/1.11.0/1.12.0 - see docs/connectors/iceberg.md's "Version compatibility"
// section: confirmed via this artifact's own maven-metadata.xml that
// 1.12.0 is the latest published release, and the default since its runtime
// jar bundles fewer vulnerable copies, docs/CVE_REMEDIATION.md section 7ai;
// 1.10.0 is deliberately excluded - its real Avro-API bug is
// exactly what this matrix would otherwise want as a regression-proof
// leg, but the extra CI complexity of an expected-failure leg was traded
// away for a simpler job). A plain local `sbt test` is unaffected - the
// env var is unset, so this still resolves to iceberg.primary (1.12.0).
val icebergVersion = sys.env.getOrElse("INVARACT_TEST_ICEBERG_VERSION", primaryVersion(s"${versionKeys}iceberg.primary"))

// Hive support, unlike Delta/Iceberg above, is not an external connector
// library - it's Spark's own first-party integration module, split out of
// spark-sql into a separate artifact (`spark-hive`) precisely so a job
// that never touches Hive doesn't need Hive's metastore-client dependency
// footprint on its classpath. Same test-scope-only reasoning applies for
// the same reason: `enableHiveSupport()` needs this to spin up a real
// Hive-enabled session (an embedded Derby metastore, no external Hive
// install needed for local/test use - the same "no external service
// needed" property Iceberg's Hadoop-catalog test setup has), but the
// actual write-command classes this module recognizes
// (`InsertIntoHiveTable`/`CreateHiveTableAsSelectCommand`, both in
// `org.apache.spark.sql.hive.execution`) are matched by reflection/class-
// name string, the same convention `WriteCommandSupport.deltaRowLevelDml`
// uses for Delta's internal command classes - so no compile-time or
// runtime dependency on spark-hive is needed for a job that never enables
// Hive support. Pinned to the exact same sparkVersion as spark-core/
// spark-sql above (not a separately-versioned artifact) - Spark ships
// spark-hive per-Spark-release, not on its own version line the way
// Delta/Iceberg are.
val sparkHiveVersion = sparkVersion

// Avro support, unlike Parquet/CSV (Spark's own bundled FileFormat
// implementations), is a separate first-party artifact Spark splits out
// of spark-sql - a job that never touches Avro doesn't need Avro's own
// (org.apache.avro) dependency footprint on its classpath. Same
// test-scope-only reasoning as spark-hive above: needed only to spin up
// a real Avro-enabled read/write session to test against; the actual
// write-command shape it produces is the exact same generic
// InsertIntoHadoopFsRelationCommand/CreateDataSourceTableAsSelectCommand/
// WriteToStream family already recognized for Parquet/CSV, requiring no
// Avro-specific type in WriteCommandSupport.scala at all. Pinned to the
// exact same sparkVersion as spark-core/spark-sql/spark-hive above -
// spark-avro ships per-Spark-release, not on its own version line the
// way Delta/Iceberg are.
val sparkAvroVersion = sparkVersion

// ClickHouse support, unlike every prior connector, needs a real ClickHouse
// *server* to test against - not just a session extension/embedded
// metastore. Test-scope-only for the same reason as Delta/Iceberg above:
// spinning up a real clickhouse-spark-runtime-backed catalog session to
// test against, never compiled or run by the main translation code.
// Pinned to 0.10.0 at onboarding - confirmed the latest release on Maven Central for
// exactly this Spark/Scala combination (clickhouse-spark-runtime-3.5_2.12)
// at the time, per Phase 0's "any known compatibility issues" step
// (no blocking issue found against this exact combination). 0.11.0 since: its
// runtime jar bundles fixed Guava and HttpClient 5 copies where 0.10.0's bundled
// vulnerable ones (docs/CVE_REMEDIATION.md, section 7ai); still Java 8 class files. The real
// ClickHouse *server* itself (not this library) is provisioned by
// `ClickHouseTestServer` (test sources) as a standalone binary subprocess,
// not Docker/testcontainers - see that file's own doc comment for why.
val clickhouseVersion = "0.11.0"

// Spark's Kafka connector is released with Spark, but not every patch release reached Maven Central: 3.5.9's is not
// there (measured: a 404 for spark-sql-kafka-0-10_2.12-3.5.9.pom, where 3.5.8's resolves). A connector of the same
// minor release runs on any of its patch releases, so a Spark version without one uses 3.5.8's.
val sparkKafkaVersion = if (sparkVersion == "3.5.9") "3.5.8" else sparkVersion

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  // Delta names the Spark release in its artifact from Spark 4 on
  "io.delta" %% (if (onSpark4) s"delta-spark_$sparkLine" else "delta-spark") % deltaVersion % "test",
  "org.apache.spark" %% "spark-hive" % sparkHiveVersion % "test",
  "org.apache.spark" %% "spark-avro" % sparkAvroVersion % "test",
  "org.scalatest" %% "scalatest" % "3.2.18" % "test",
  // The adapter conformance kit (docs/MULTI_ENGINE_ADAPTERS.md, Stage 4): the engine-neutral
  // scenarios SparkConformanceSpec runs through the real enforcement rule. Test scope only.
  "com.invaract" %% "invaract-adapter-testkit" % "0.4.0" % "test",
  "org.scalatestplus" %% "scalacheck-1-17" % "3.2.18.0" % "test",
  "org.apache.spark" %% "spark-core" % sparkVersion % "test" classifier "tests",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "test" classifier "tests",
  "com.h2database" % "h2" % "2.2.224" % "test",
  // Spark's own Kafka connector, and a Kafka broker in the test JVM (`KafkaTestBroker`, in this module's test sources,
  // on the Kafka server below): Kafka reads and writes are located per topic (docs/LINEAGE_PRODUCTION_PLAN.md, item 1),
  // tested against a real broker without Docker, so on every OS the test matrix covers. Test scope only: spark-adapter
  // reads a Kafka relation's options by reflection and has no compile-time dependency on the connector.
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkKafkaVersion % "test",
  // 3.4.1 -> 3.9.2, the last release for Scala 2.12 (Kafka 4 drops both 2.12 and the ZooKeeper mode KafkaTestBroker
  // runs in). Fixes the kafka_2.12 advisories (fixed 3.9.1) and, since it wins eviction over spark-sql-kafka's 3.4.1,
  // kafka-clients' too (CVE-2026-33558, fixed 3.9.2: the version beam-adapter already uses).
  // The connector's own test broker (KafkaTestUtils, its "tests" jar) cannot run on 3.9 - it calls `new SystemTime()`,
  // package-private since Kafka 3.9 - so KafkaTestBroker replaces it and that jar is no longer a dependency
  // (docs/CVE_REMEDIATION.md 7ae).
  "org.apache.kafka" %% "kafka" % "3.9.2" % "test",
  // JDBC drivers for JdbcDatabasesSpec, which reads and writes a real PostgreSQL, MySQL, SQL Server and Oracle when
  // CI's jdbc-databases job starts them (INVARACT_TEST_POSTGRES_URL, _MYSQL_URL, _SQLSERVER_URL, _ORACLE_URL) and
  // cancels itself otherwise. Test scope only; none of them has a dependency of its own that is not optional.
  // 42.7.3 -> 42.7.15, the newest release (an advisory affects >= 42.2.0, < 42.7.11; docs/CVE_REMEDIATION.md 7af)
  "org.postgresql" % "postgresql" % "42.7.15" % "test",
  // protobuf-java is only for MySQL X DevAPI, which no test uses: left out rather than add a second protobuf.
  "com.mysql" % "mysql-connector-j" % "8.4.0" % "test" exclude ("com.google.protobuf", "protobuf-java"),
  // 12.8.1 -> 13.6.3, the newest non-preview release (an advisory affects >= 12.8.0, < 12.8.2), in its Java 11 build:
  // CI runs this module on Java 11 too. JdbcDatabasesSpec holds it to a real SQL Server in CI's jdbc-databases job.
  "com.microsoft.sqlserver" % "mssql-jdbc" % "13.6.3.jre11" % "test",
  "com.oracle.database.jdbc" % "ojdbc11" % "23.5.0.24.07" % "test",
  // org.lz4:lz4-java is unmaintained (the upstream project archived) and
  // vulnerable to CVE-2025-12183 (GHSA-vqf4-7m7x-wgfc, out-of-bounds
  // memory read via untrusted compressed input) and CVE-2025-66566
  // (GHSA-cmp6-m4wj-q63q, information leak via an insufficiently-cleared
  // output buffer). No fix was ever published under org.lz4 - confirmed
  // directly against Maven Central's own relocation POM for
  // org.lz4:lz4-java:1.8.1 (`<relocation><groupId>at.yawk.lz4</groupId>
  // </relocation>`), which points at the community fork that continues
  // receiving fixes; the org.lz4 coordinate is excluded below. Same
  // `net.jpountz.lz4` Java package namespace as the original (confirmed a
  // drop-in replacement, not a rewrite), so Spark's own shuffle-compression
  // code - a real, exercised code path even under local[*] for any shuffle
  // stage, unlike some of the other overrides in this file - needs no
  // changes to keep working.
  //
  // 1.11.1 -> 1.11.4: the fork has since published four more advisories
  // against the versions in between. The one that prompted this bump is
  // GHSA-4v53-57pg-c464 (<= 1.11.1, fixed 1.11.2): `LZ4BlockInputStream`
  // grows its compressed-input buffer to the attacker-controlled
  // `compressedLen` value from the legacy LZ4Block stream header before
  // reading any payload bytes, so a header-only input can trigger a
  // near-2 GiB allocation and exhaust the heap. Rather than stopping at
  // 1.11.2 (the bare minimum), bumped to 1.11.4, which also carries three
  // more fixes against the same jar: GHSA-gm45-99xc-r7wv (LZ4FrameInputStream
  // reallocating up to 8 MiB of buffers per frame on a minimal empty-frame
  // input - CPU/GC amplification), GHSA-343h-94h5-c4wr (LZ4BlockInputStream
  // with stopOnEmptyBlock=false recursing once per empty block ->
  // StackOverflowError) and GHSA-mcr4-qmvw-px4g (native-library extraction
  // to a shared temp dir racing another local user). 1.12.0 exists and
  // carries the same four fixes, but its own release notes disclose
  // "additional tightening of input validation" beyond the security fixes,
  // which the maintainer themselves flag as something that "could in theory
  // break some users," recommending 1.11.4 as the safe fallback - taken
  // here deliberately instead of 1.12.0's unexamined latest. Checked for a
  // repackaging break before trusting it, not assumed: both jars' `unzip -l`
  // output lists the identical 110 `net/jpountz/**` classes, and
  // `LZ4BlockInputStream.class`'s bytecode major version (51, Java 7) is
  // unchanged between 1.11.1 and 1.11.4.
  "at.yawk.lz4" % "lz4-java" % "1.11.4" % "test"
)

// Not a plain unconditional entry, unlike every other test dependency
// above - see the "iceberg-spark-runtime-3.5_2.12:1.11.0's own classes"
// comment further down for why. Adding these to libraryDependencies at
// all is enough to break JDK 11: Spark's DataSource lookup uses
// ServiceLoader to scan *every* registered DataSourceRegister provider
// on the classpath (to find whichever one matches the requested format),
// which means simply having iceberg-spark-runtime resolvable is enough
// to make *any* .load()/.csv()/format-based read in *any* test suite -
// not just Iceberg-specific ones - try to load org.apache.iceberg.spark.
// IcebergSource and blow up on JDK 11, confirmed via a real CI failure
// (SparkPlanAdapterSpec's plain CSV-fixture read aborted this way).
// Excluding the dependency itself, not just IcebergConnectorSpec's own
// test run, is what actually fixes that - a per-test-class skip alone
// doesn't remove the jar from the classpath the ServiceLoader scans.
libraryDependencies ++= {
  if (scala.util.Properties.isJavaAtLeast("17"))
    Seq(
      "org.apache.iceberg" %% s"iceberg-spark-runtime-$sparkLine" % icebergVersion % "test",
      // Confirmed empirically, not assumed: iceberg-spark-runtime-3.5_2.12's
      // SQL extensions parser (IcebergSparkSqlExtensionsParser.isIcebergProcedure,
      // exercised specifically by `CALL <catalog>.system.<proc>(...)` syntax -
      // Iceberg's maintenance-operation mechanism, e.g. rewrite_data_files/
      // expire_snapshots/rollback_to_snapshot) references scala.jdk.CollectionConverters,
      // a class the runtime jar needs but its own published POM doesn't declare
      // as a dependency - a real gap in Iceberg's own artifact for this
      // Spark/Scala combination, not a bug in this module. Needed here only so
      // this module's own test suite can exercise CALL-based Iceberg
      // maintenance ops against a real session; a real Invaract user running
      // Iceberg CALL procedures in their own job would need this on their
      // runtime classpath too, independent of anything spark-adapter does.
      "org.scala-lang.modules" %% "scala-collection-compat" % "2.13.0" % "test"
    )
  else Seq.empty
}

// Same "exclude the dependency itself, not just the test class" reasoning
// as Iceberg's block above, for a different underlying constraint: this
// module's own ClickHouseTestServer provisions a real ClickHouse *server*
// binary with no supported native Windows build (see that file's doc
// comment), not a JDK-version issue. Excluding clickhouse-spark-runtime
// itself on Windows, not just ClickHouseConnectorSpec.scala's own run,
// avoids the same Iceberg-taught risk: Spark's ServiceLoader-based
// DataSourceRegister lookup scans every provider resolvable on the
// classpath for *any* format-based read, so simply having this jar
// resolvable could affect unrelated tests if it behaves at all
// differently on Windows - not observed, but not worth risking given the
// precedent.
libraryDependencies ++= {
  if (scala.util.Properties.isWin) Seq.empty
  else Seq("com.clickhouse.spark" %% s"clickhouse-spark-runtime-$sparkLine" % clickhouseVersion % "test")
}

// The ClickHouse connector's .writeTo(...) path serializes batches via
// Arrow (its own bulk-load mechanism, not a generic Spark one - Delta/
// Iceberg's own .writeTo() tests never hit this). Spark 3.5.1 bundles
// arrow-vector/arrow-memory-* 12.0.1 (confirmed via the resolved test
// classpath), which predates a real, external JDK 21 incompatibility:
// JDK 21 changed DirectByteBuffer's private constructor signature from
// (long, int) to (long, long), and Arrow's MemoryUtil.directBuffer()
// reflectively depends on the old one - confirmed via a real
// UnsupportedOperationException on this exact combination, not assumed
// (apache/arrow#35053, fixed in Arrow 13.0.0). Not fixable via
// --add-opens (both java.base/java.nio and jdk.unsupported/sun.misc are
// already open below; the failure is a missing constructor overload, not
// a reflective-access denial).
//
// Bumped again, from the 14.0.1 this override originally landed at, to
// 17.0.0 - not for the JDK 21 fix (already covered by anything >= 13.0.0)
// but because 14.0.1's `arrow-memory-netty` reflectively reaches into
// Netty-internal `PoolArena` fields in a way that broke against *every*
// Netty version this module tried pinning for the CVE-2025-24970/
// CVE-2026-33871 fixes below (4.1.105.Final and then 4.1.132.Final both
// produced the identical `NoSuchFieldError: Class io.netty.buffer.PoolArena
// does not have member field 'int chunkSize'` on every ClickHouse write
// test). Root-caused, not just retried: Netty's own PR #13613 restructured
// `PoolArena` to hold `SizeClasses` as a field instead of extending it,
// landing somewhere around Netty 4.1.7x - meaning arrow-memory-netty
// 14.0.1 was never going to work with *any* Netty version modern enough to
// carry the CVE fixes, independent of which one was tried. Arrow's own
// issue tracker (apache/arrow#36713, apache/arrow#39265) confirms this is
// a known arrow-memory-netty/Netty compatibility break, resolved from
// Arrow's side in 17.0.0 - re-verified against this module's own full
// suite before relying on the issue tracker alone (see
// docs/CVE_REMEDIATION.md's worked examples for the run this landed on).
// Overridden for the *test* classpath only, same as before: Arrow itself
// is never a compile/runtime dependency of this module, only pulled in
// transitively by Spark's `provided`/test dependencies, so this does not
// affect the shipped spark-adapter jar's runtime behavior for real users.
dependencyOverrides ++= Seq(
  "org.apache.arrow" % "arrow-vector" % "17.0.0",
  "org.apache.arrow" % "arrow-memory-core" % "17.0.0",
  "org.apache.arrow" % "arrow-memory-netty" % "17.0.0",
  // Confirmed via a real test failure, not assumed: Arrow 17.0.0's own
  // dependency management pulls jackson-core/jackson-databind/
  // jackson-annotations 2.17.1, which wins eviction over Spark 3.5.1's
  // own 2.15.2 - and Spark's `jackson-module-scala_2.12` enforces a
  // strict version check on init: `JsonMappingException: Scala module
  // 2.15.2 requires Jackson Databind version >= 2.15.0 and < 2.16.0 -
  // Found jackson-databind version 2.17.1`. Since that check runs in a
  // static initializer Spark's own error-formatting machinery depends on
  // (org.apache.spark.ErrorClassesJsonReader), a mismatch here breaks
  // nearly every suite in the module, not just Arrow-adjacent ones - so
  // whatever these four are pinned to, they move together, never
  // partially, the same discipline as the Netty family above.
  //
  // 2.15.2 -> 2.18.8: two jackson-databind CVEs found in a later alert
  // batch - CVE-2026-54512 (PolymorphicTypeValidator bypass via generic
  // type parameters - a type ID like "java.util.ArrayList<com.evil.Gadget>"
  // only validates the raw container class, not the nested type argument)
  // and CVE-2026-54513 (a parallel bypass via allowIfSubTypeIsArray -
  // an array's component type isn't validated, only that the value is
  // *an* array) - plus one jackson-core CVE (GHSA-r7wm-3cxj-wff9, an
  // incomplete-fix follow-up to GHSA-72hv-8253-57qq: the async parser's
  // maxNumberLength limit isn't enforced when a number's digits arrive
  // split across chunks and the buffer is still mid-accumulation).
  // 2.18.8 is the complete fix for all three (the jackson-core CVE's
  // first advisory was only partially fixed at 2.18.6). Bumped
  // jackson-module-scala to the matching 2.18.8 alongside the other
  // three, rather than just raising the pin on the first three again -
  // that's what actually resolves the strict-version-check conflict from
  // the paragraph above, this time in the other direction (Jackson
  // ahead of what jackson-module-scala's own pin expects, instead of
  // behind it).
  //
  // 2.18.8 -> 2.18.9 (all four, same "move together" discipline): two
  // more jackson-databind CVEs found in a later alert batch.
  // CVE-2026-59889 (GHSA - @JsonView bypass for a property carrying both
  // @JsonView and @JsonUnwrapped: UnwrappedPropertyHandler.processUnwrapped
  // replays the buffered JSON via deserializeAndSet() without ever calling
  // prop.visibleInView(activeView), so a less-privileged view can still
  // write the property) and CVE-2026-54515 (case-insensitive
  // deserialization, via @JsonFormat(ACCEPT_CASE_INSENSITIVE_PROPERTIES),
  // rebuilds its property map from the deserializer's original
  // this._beanProperties instead of the already-@JsonIgnoreProperties-
  // filtered contextual._beanProperties, silently restoring properties a
  // per-property @JsonIgnoreProperties had just excluded). Both fixed in
  // 2.18.9 (confirmed on Maven Central for all four coordinates before
  // touching this). A third jackson-databind CVE from the same batch, a
  // @JsonView bypass for creator properties combined with
  // @JsonTypeInfo(include=As.EXTERNAL_PROPERTY) (GHSA-mhm7-754m-9p8w), is
  // NOT fixed here - checked, not assumed: the advisory itself states the
  // fix landed only on the Jackson 3.x line (a different groupId,
  // tools.jackson.core, and a wholesale migration out of scope for a
  // transitive-CVE override) and was never backported to the 2.18/2.21
  // lines this module and Spark 3.5.7 both depend on. Accepted risk (see
  // docs/CVE_REMEDIATION.md section 3's "no available patched version"
  // case) - re-evaluate if FasterXML ever backports it to 2.x.
  //
  // 2.18.9 -> 2.18.11 (all four again, same "move together" discipline): a
  // jackson-core ReDoS (affected >= 2.17.0 <= 2.18.10, fixed 2.18.11):
  // NumberInput.looksLikeValidNumber() runs two backtracking regexes over a
  // non-matching string, quadratic in its length (measured by the reporter:
  // 74 s for one 160,000-char string), and the length gate on that path is
  // maxStringLength (default 20,000,000), not maxNumberLength (default
  // 1,000). Confirmed on Maven Central that all five coordinates
  // (jackson-core/databind/annotations/module-scala_2.12/dataformat-yaml)
  // have a 2.18.11 release before touching this.
  "com.fasterxml.jackson.core" % "jackson-core" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-annotations" % "2.18.11",
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.18.11",
  // CVE remediation (see docs/CVE_REMEDIATION.md) for transitive jars
  // pulled in by Spark/Delta/Hive's own dependency trees - same
  // dependencyOverrides pattern as Arrow above, not a change to what this
  // module compiles or ships (all four coordinates below arrive via
  // `provided`/`test`-scope Spark deps, confirmed via
  // `sbt Test/dependencyTree`), just what version lands on the classpath
  // this module's tests actually run against.
  //
  // 1.11.2 -> 1.11.4: CVE-2024-47561 (GHSA-r7pg-v2c8-mfg3, CVSS 9.3,
  // arbitrary code execution when parsing an untrusted Avro schema),
  // fixed in 1.11.4/1.12.0. 1.11.4 chosen over 1.12.0 to stay in the same
  // minor line Spark 3.5.1 already resolves (org.apache.avro:avro:1.11.2,
  // confirmed via dependencyTree), minimizing behavioral drift for a
  // security-only patch release.
  "org.apache.avro" % "avro" % "1.11.4",
  // 3.6.3 -> 3.9.2: CVE-2023-44981 (authorization bypass when SASL Quorum
  // Peer authentication is enabled - an attacker omits the instance part
  // of the SASL auth ID to bypass the server-list check). 3.9.2 is one of
  // the advisory's own named fixed releases (3.7.2/3.8.3/3.9.1+, with
  // 3.9.2/3.8.4 called out as the recommended patch). This module only
  // ever uses ZooKeeper as a transitive client library pulled in by
  // Spark/Hive - nothing here runs a quorum or configures SASL peer auth -
  // but the classpath should carry the fixed version regardless.
  //
  // 3.9.2 -> 3.9.5: two more CVEs found in a later alert batch, both
  // fixed within the 3.9.x line this module is already on. CVE-2026-24308
  // (ZKConfig logs configuration values, including potential credentials/
  // connection strings, at INFO level - fixed 3.9.5) and CVE-2024-51504
  // (Admin Server's IPAuthenticationProvider trusts a spoofable
  // X-Forwarded-For header for IP-based auth - fixed 3.9.3, so 3.9.5
  // covers it too). Same "transitive, unexercised client library" caveat
  // as above - this module runs no ZooKeeper Admin Server and does no
  // config-value logging of its own - but the classpath should still
  // carry the fixed version.
  // 3.9.5 -> 3.9.7, the newest 3.9.x. Not 3.10.0, the newest overall: its class files are Java 17's
  // (major version 61), and CI's test matrix runs this module on Java 11 too.
  "org.apache.zookeeper" % "zookeeper" % "3.9.7",
  // Netty pinned to a single consistent version across every io.netty
  // artifact this tree resolves (confirmed the full set via
  // `sbt Test/dependencyTree` - `netty-tcnative-*` excluded, since those
  // use OpenSSL's own version line, not Netty's 4.1.x one, and no CVE was
  // flagged against them). Two real reasons to pin explicitly rather than
  // let Ivy pick a winner, both learned the hard way in this module:
  //
  //  1. **Consistency, not just currency**: the ZooKeeper 3.9.2 override
  //     above, on its own, pulled Netty 4.1.105.Final for 9 of these
  //     artifacts while everything else stayed on 4.1.96.Final - Ivy
  //     doesn't evict cleanly across a tree this deep, so both jars ended
  //     up on the classpath simultaneously. Arrow's `arrow-memory-netty`
  //     (pinned above for the JDK 21 fix) reflectively reaches into
  //     Netty-internal `PoolArena` fields in a way that only works
  //     against the exact version it was validated against:
  //     `NoSuchFieldError: Class io.netty.buffer.PoolArena does not have
  //     member field 'int chunkSize'` on every ClickHouse write test the
  //     first time this happened. Every `io.netty` artifact in the tree
  //     must move together, never partially.
  //  2. **CVE remediation** (see docs/CVE_REMEDIATION.md): 4.1.96.Final
  //     itself was vulnerable to CVE-2025-24970 (SslHandler packet
  //     validation, fixed 4.1.118.Final) and CVE-2026-33871 (HTTP/2
  //     CONTINUATION-frame flood DoS, fixed 4.1.132.Final) - the first
  //     bump this override made. A later alert batch found four more,
  //     all fixed at or below 4.1.136.Final: CVE-2025-55163 (MadeYouReset
  //     HTTP/2 DDoS - malformed control frames bypass the max-concurrent-
  //     streams limit, fixed 4.1.124.Final), CVE-2026-44249 (IPv6 subnet
  //     filter bypass via incorrect comparator masking in
  //     IpSubnetFilterRule, fixed 4.1.135.Final), and two ByteBuf-leak/
  //     infinite-loop DoS bugs in SpdyHttpDecoder and Bzip2Decoder (both
  //     fixed 4.1.136.Final) - the second bump. A third alert batch found
  //     a seventh: CVE-2026-59903 (netty-codec-http's CorsHandler
  //     unconditionally overwrites any existing response `Vary` header
  //     with `Vary: Origin`, silently discarding `Vary: Authorization`/
  //     `Vary: Cookie` an application had set - a caching proxy or CDN
  //     that only sees `Vary: Origin` can then serve one user's
  //     authenticated response to another), fixed 4.1.137.Final. That's
  //     now the highest of all seven fix floors, so it covers every one
  //     of them.
  //
  // 4.1.132.Final (this override's first CVE-motivated target) was tried
  // against arrow-memory-netty 14.0.1 and failed with the identical
  // PoolArena error from lesson 1 - see the Arrow override's own comment
  // above for the root cause and the fix, which was bumping Arrow to
  // 17.0.0, not backing off Netty. Each later bump (4.1.132.Final ->
  // 4.1.136.Final -> 4.1.137.Final, patch-level deltas, not 36-version
  // jumps like 96->132) still gets the same full-suite check before
  // merging, per docs/CVE_REMEDIATION.md section 5 - never assumed safe
  // just because a bigger jump already cleared.
  "io.netty" % "netty-all" % "4.1.137.Final",
  "io.netty" % "netty-buffer" % "4.1.137.Final",
  "io.netty" % "netty-codec" % "4.1.137.Final",
  "io.netty" % "netty-codec-http" % "4.1.137.Final",
  "io.netty" % "netty-codec-http2" % "4.1.137.Final",
  "io.netty" % "netty-codec-socks" % "4.1.137.Final",
  "io.netty" % "netty-common" % "4.1.137.Final",
  "io.netty" % "netty-handler" % "4.1.137.Final",
  "io.netty" % "netty-handler-proxy" % "4.1.137.Final",
  "io.netty" % "netty-resolver" % "4.1.137.Final",
  "io.netty" % "netty-transport" % "4.1.137.Final",
  "io.netty" % "netty-transport-classes-epoll" % "4.1.137.Final",
  "io.netty" % "netty-transport-classes-kqueue" % "4.1.137.Final",
  "io.netty" % "netty-transport-native-epoll" % "4.1.137.Final",
  "io.netty" % "netty-transport-native-kqueue" % "4.1.137.Final",
  "io.netty" % "netty-transport-native-unix-common" % "4.1.137.Final",
  // CVE-2022-46751 (GHSA-hedq-r4mx-jhh8, XXE - Ivy's XML parsing of its
  // own config/Ivy files/Maven POMs allowed external DTD expansion),
  // fixed in 2.5.2. Confirmed via `sbt Test/dependencyTree` that 2.5.1 is
  // this module's actual resolved winner (2.4.0 already evicted by it).
  // 2.6.0: GHSA-j482-hm6j-v5jj, a path traversal in Ivy's PackagerResolver, which nothing here uses.
  "org.apache.ivy" % "ivy" % "2.6.0",
  // libthrift 0.13.0 -> 0.24.0. Pulled in transitively by spark-hive's Hive
  // 2.3.9 dependency tree (the only module libthrift appears in, test scope;
  // confirmed via each module's Test/fullClasspath). 0.24.0 is the first
  // release past every libthrift advisory raised against this module:
  // CVE-2019-0205 (infinite loop, fixed 0.13.0), CVE-2020-13949 (a short
  // malicious RPC message triggers a large allocation, fixed 0.14.0),
  // CVE-2026-43869 (TLS hostname-verification bypass in TSSLTransportFactory,
  // fixed 0.23.0) and a later "loop with unreachable exit condition" advisory
  // affecting everything before 0.24.0. This used to be held at 0.13.0 as an
  // accepted risk because "0.14.0+ breaks Hive 2.3.9"; that was true but far
  // coarser than the real problem, and went unchecked for years. Checked
  // against the jars (docs/CVE_REMEDIATION.md 7m), the real picture is:
  //
  //  1. The packaging break is narrow. A scan of all 232 jars on the Test
  //     classpath finds 104 distinct Thrift classes referenced outside
  //     libthrift; only two are missing from 0.14.0 onward:
  //     org/apache/thrift/transport/TFramedTransport and its nested Factory
  //     (moved to transport/layered/, same public API, different parent
  //     class). Both are referenced only by hive-metastore - HiveMetaStore
  //     (server: `new TFramedTransport.Factory()`) and HiveMetaStoreClient
  //     (client: `new TFramedTransport(TTransport)`) - real-network code the
  //     embedded test metastore never executes, but which the JVM must still
  //     be able to link: without a class at the old name HiveConnectorSpec
  //     aborts with `NoClassDefFoundError: org/apache/thrift/transport/
  //     TFramedTransport` (confirmed by removing the shim below). So
  //     src/test/scala/org/apache/thrift/transport/TFramedTransport.scala
  //     re-exposes the two old names as thin subclasses of the relocated
  //     ones; it inherits the real implementation and adds no behavior, and
  //     lives in test sources only, so it is never in a published jar.
  //  2. 0.24.0's own new runtime dependencies evict Spark's: they pull
  //     jakarta.servlet-api 4.0.3 -> 5.0.0 and jakarta.annotation-api 1.3.5
  //     -> 2.1.1 (the jakarta.* package namespace), after which Spark 3.5
  //     fails at SparkSession startup with `NoClassDefFoundError: javax/
  //     servlet/Servlet`. The two entries after libthrift pin Spark's own
  //     versions back; httpclient5/httpcore5 (libthrift's HTTP transport
  //     only, used by nothing else on the classpath) are excluded below.
  //  3. 0.24.0's class files are Java 8 (checked), so unlike Derby there is
  //     no JDK-floor problem for CI's JDK 11 leg.
  //
  // Reachability, unchanged by any of this: test scope; HiveConnectorSpec's
  // `enableHiveSupport()` session sets no `hive.metastore.uris`, so it runs
  // Hive's embedded metastore (in-process calls) and never opens a Thrift
  // socket - every advisory above concerns a real Thrift RPC or TLS path.
  "org.apache.thrift" % "libthrift" % "0.24.0",
  // Spark 3.5's own versions (javax.* namespace) - see item 2 above.
  "jakarta.servlet" % "jakarta.servlet-api" % "4.0.3",
  "jakarta.annotation" % "jakarta.annotation-api" % "1.3.5",
  // 0.25 -> 2.0.3 (via 0.27). CVE-2024-36114 (GHSA-973x-65j7-xcf4) - every
  // Aircompressor decompressor (LZ4/LZO/Snappy/Zstandard) used
  // sun.misc.Unsafe for unchecked out-of-bounds memory access, malformed
  // input turning into a JVM crash or a leak of adjacent process memory;
  // 0.26 alone wasn't sufficient (the advisory names 0.27 as the real
  // fix), and 0.27 is the same version Spark's own upstream moved to for
  // the 3.5.x line (SPARK-48494, backported to branch-3.5). A later
  // alert batch found a second, more specific issue still present at
  // 0.27: CVE-2025-67721 (GHSA-vx9q-rhv9-3jvg) - a crafted zero-offset
  // input makes the Snappy/LZ4 decompressors copy from not-yet-written
  // positions in a *reused* output buffer, leaking prior buffer contents
  // - fixed in 2.0.3 (the project renumbered from the 0.x line directly
  // to 2.0.x; nothing published in between). Checked the jump for a
  // Derby/Thrift-style repackaging break before trusting it, not
  // assumed: `unzip -l` on both jars shows an identical class list,
  // including the io.airlift.compress.hadoop adapter package Spark's own
  // codec integration actually touches - same classes, same names, in
  // both versions.
  "io.airlift" % "aircompressor" % "2.0.3",
  // 3.14.0 -> 3.18.0: CVE-2025-48924 (GHSA-j288-q9x7-2f5v) -
  // ClassUtils.getClass(...) recurses without a depth limit and can
  // StackOverflowError on a sufficiently long class-name input.
  "org.apache.commons" % "commons-lang3" % "3.18.0",
  // 1.1.10.3 -> 1.1.10.4: CVE-2023-43642 (GHSA-55g7-9cwv-5qfv) -
  // SnappyInputStream has no upper-bound check on the declared chunk
  // length, so a crafted input can force an inappropriately large heap
  // allocation (OutOfMemoryError DoS).
  //
  // 1.1.10.4 -> 1.1.10.9: this release's own notes name
  // CVE-2026-90559 "and others" as its security content - confirmed via
  // the project's GitHub security advisories rather than taken on faith:
  // GHSA-q233-g92q-qxp6 (unbounded allocation - `Snappy.uncompress`/
  // `uncompressString`/the typed `uncompress*Array` methods/
  // `SnappyInputStream`/`SnappyFramedInputStream` all size an output
  // buffer from the attacker-declared uncompressed length before
  // validating it, so a few crafted bytes can force up to a 2 GB
  // allocation) and CVE-2026-93451 (a distinct heap-corruption bug in
  // the same typed `uncompress*Array` family: `uncompressCharArray`/
  // `uncompressShortArray`/`uncompressIntArray`/`uncompressLongArray`/
  // `uncompressFloatArray`/`uncompressDoubleArray` size the *Java* result
  // array by dividing the declared byte length by the element size, but
  // the native decompressor still writes the full, undivided byte
  // length - up to 7 bytes past the end of the array, corrupting the
  // heap, whenever the declared length isn't a multiple of the element
  // size).
  //
  // 1.1.10.9 -> 1.1.10.12: not another CVE - 1.1.10.9's own artifact hit
  // a persistent 429 from Maven Central's CDN on this environment, the
  // same specific-path quirk CLAUDE.md's "Coverage Gating Requirement"
  // section documents for `scalac-scoverage-plugin` (a real,
  // otherwise-published artifact, confirmed independently resolvable by
  // a direct, repeated HTTP check, still refused by Coursier's own
  // resolution). Rather than retry indefinitely against one path, moved
  // to .12 (the newest published at the time of this change, confirmed
  // resolvable the same way), per that same guidance's own precedent:
  // "pick another version genuinely published... rather than assuming
  // the pinned one is special." Examined before trusting, not just
  // newest-for-its-own-
  // sake: `.10`/`.11`/`.12`'s own GitHub release notes list only Hadoop
  // ByteBuffer-compression/block-header-size *compatibility* fixes, no
  // CVEs - a strict superset of `.9`'s security content, not the kind of
  // undisclosed-tightening risk the lz4-java 1.12.0 comment above
  // flagged (that case had an explicit maintainer caveat; this one has
  // none, and Hadoop-compatibility fixes are net-positive for a module
  // that pulls Hadoop transitively, not a reason for caution).
  "org.xerial.snappy" % "snappy-java" % "1.1.10.12",
  // 16.0.1 -> 33.4.8-jre. Three Guava CVEs, all on the same jar, all fixed
  // by this one bump: CVE-2018-10237 (GHSA-w787-jrh4-2xh8, unbounded
  // memory allocation when deserializing AtomicDoubleArray/CompoundOrdering,
  // fixed 24.1.1), CVE-2020-8908 (GHSA-c2vm-c9v4-fj6q,
  // Files.createTempDir() makes world-readable temp dirs, fixed 30.0) and
  // CVE-2023-2976 (GHSA-7g45-4rm6-3mm3, same API, fixed 32.0.0). Previously
  // an accepted risk (docs/CVE_REMEDIATION.md 7b) on the theory that a
  // passing suite couldn't prove a bump safe, because the only source is
  // org.apache.curator:curator-client:2.13.0 (Spark's ZooKeeper
  // standalone-recovery mode, never loaded under local[*]). That premise
  // was checked rather than trusted (see 7h): curator-client-2.13.0.jar
  // bundles its OWN relocated Guava (org/apache/curator/shaded/com/google/
  // common, 1690 classes) and Curator's code calls that copy, so the
  // unshaded com.google.guava:guava:16.0.1 edge in its POM is not what
  // Curator executes; a javap sweep of all three Curator jars found every
  // remaining unshaded com/google/common reference resolves in 33.4.8-jre.
  // HiveConnectorSpec (the one place Hive 2.3.9, which also uses Guava, is
  // run for real) passes unchanged. Guava 33 adds failureaccess and
  // listenablefuture as transitive deps; nothing else in the tree moves.
  //
  // 33.4.8-jre -> 33.7.2: CVE-2026-102554 (GHSA-xxph-c9ww-hj94) -
  // `MapMaker`/`CompactHashMap`/`CompactHashSet` deserialization eagerly
  // allocates as much memory as a serialized payload's own declared size
  // claims, before validating it, the same "trust the attacker-declared
  // size" shape as the snappy-java allocation CVE just above. Per the
  // release's own changelog, 33.7.2 carries only this one fix over
  // 33.7.1 (which itself only removed a stray `Multi-Release` manifest
  // entry) - a narrow, examined bump, not a jump to an unexamined latest.
  "com.google.guava" % "guava" % "33.7.2-jre",
  // 3.19.6 -> 3.25.5: CVE-2024-7254 (GHSA-735f-pc8j-v9w8, CVSS 8.7) -
  // protobuf-java's parser has no recursion limit when skipping nested
  // unknown fields/groups (and in Any/MessageSet handling), so a crafted
  // message causes a StackOverflowError (DoS). Fixed in 3.25.5 (also 4.27.5
  // / 4.28.2). 3.19.6 is only the fix for the older CVE-2022-3509/3510 and
  // is NOT past this fix floor. Resolved version is whatever wins eviction
  // over the tink (Spark) / hive-metastore (2.5.0, already evicted) edges,
  // confirmed via `sbt Test/dependencyTree`. Stays on the 3.x line, so no
  // package/groupId change like Hive 4.x's or Jackson 3.x's.
  "com.google.protobuf" % "protobuf-java" % "3.25.5",
  // log4j-core/log4j-api/log4j-1.2-api/log4j-slf4j2-impl pinned to a
  // single consistent version, 2.20.0 -> 2.25.5 - the same "move
  // together" discipline as Netty/Jackson above, since these four ship
  // as one release train (confirmed identical version lines published
  // for all four on Maven Central at every point checked) and Spark's
  // own logging bridge (log4j-slf4j2-impl backing SLF4J) sits on top of
  // whatever log4j-core/log4j-api provide. Four CVEs found across two
  // alert batches, none reachable through this module's own
  // `local[*]`-only tests (none of them configure a Socket/SMTP/Syslog
  // appender or log a MapMessage) but fixed anyway since a real fix
  // exists and moves cleanly within the 2.25.x line - no packaging
  // break like Derby/Thrift's, confirmed via a real full-suite run
  // before relying on that:
  //  - CVE-2025-68161 (Socket Appender's TLS connection never verified
  //    the peer certificate's hostname, even with verifyHostName/
  //    log4j2.sslVerifyHostName set - a MITM could present any
  //    CA-trusted certificate), fixed 2.25.3.
  //  - CVE-2026-34477 (the above fix was incomplete: it covered the
  //    system-property route but not the `verifyHostName` XML attribute
  //    on the `<Ssl>` element, so hostname verification was still
  //    silently skipped when configured that way), fixed 2.25.4.
  //  - CVE-2026-34480 (log4j-core's XmlLayout doesn't sanitize
  //    characters XML 1.0 forbids before writing them, producing
  //    malformed XML a conforming parser must reject - silently
  //    dropping the log event from whatever's consuming the XML output)
  //    and CVE-2026-34479 (the same bug in log4j-1.2-api's
  //    Log4j1XmlLayout, the Log4j-1-to-2 bridge's own equivalent),
  //    both fixed 2.25.4.
  //  - CVE-2026-49844 (a follow-up to CVE-2026-34480/34479 that missed
  //    a code path: log4j-api's MapMessage.asJson() emits bare
  //    NaN/Infinity/-Infinity tokens for non-finite floating-point
  //    values, which RFC 8259 forbids, so JsonTemplateLayout's
  //    MapMessage-resolver output isn't valid JSON either), fixed
  //    2.25.5 (2.26.1 also fixes it, on the newer minor line).
  "org.apache.logging.log4j" % "log4j-core" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-api" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-1.2-api" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-slf4j2-impl" % "2.25.5",
  // Not a CVE: kafka-clients 3.9.2 (the Kafka test broker's, above) asks for zstd-jni 1.5.6-4, which Maven Central's
  // CDN refuses to serve; 1.5.6-5 is the same zstd release in the next build of its JNI binding (the same pin, and
  // reason, as notification-kafka/build.sbt). It replaces Spark's own 1.5.5-4 here, so Spark's zstd codec runs on it.
  "com.github.luben" % "zstd-jni" % "1.5.6-5"
)

// NOT overridden, unlike everything above - commons-lang:commons-lang
// (the pre-package-rename 2.x line, distinct from org.apache.commons:
// commons-lang3 above - they coexist on the classpath and are not
// interchangeable) has CVE-2025-48924 too (same ClassUtils.getClass(...)
// recursion bug, in the 2.x codebase this was forked from) with no
// available fix: the CVE's affected range is 2.0-2.6, this module
// resolves the actual last-ever 2.x release (2.6, confirmed via
// `sbt Test/dependencyTree`), and the fix landed only in commons-lang3
// 3.18.0 above - there is no 2.7 and never will be, the 2.x line is EOL
// (confirmed: multiple downstream trackers list "no fix planned" for the
// legacy 2.x branch). Excluding it outright, the way jackson-mapper-asl
// was excluded above, was tried and fails: commons-lang 2.x's
// org.apache.commons.lang package (pre-rename) is a real, separate
// namespace from commons-lang3's org.apache.commons.lang3, and Hive 2.3.9
// (via spark-hive; the declared parent of the jar in `Test/dependencyTree`
// is hive-metastore/hive-serde/hive-shims-*) calls it directly - a scan of
// all 230 jars on this module's Test classpath finds 110 classes in 10 jars
// (hive-common/-exec/-metastore/-serde/-shims-*/-llap-common/-storage-api,
// plus iceberg's shaded copy of one) referencing org/apache/commons/lang/.
// Run with the jar excluded, HiveConnectorSpec aborts at startup with
// `NoClassDefFoundError: org/apache/commons/lang/StringUtils`.
// Reachability of the actual CVE: only 2 classes on the whole classpath
// reference ClassUtils at all (hive-metastore's RawStoreProxy ->
// getAllInterfaces(Class), hive-serde's AvroLazyObjectInspector ->
// wrapperToPrimitive(Class)); neither calls the vulnerable
// ClassUtils.getClass(String) with a string, so no attacker-controlled
// long class name reaches the recursion. Test scope only (never in the
// published POM). Accepted risk (see docs/CVE_REMEDIATION.md sections 3
// and 7j).

// CVE-2022-46337 (GHSA-rcjc-c4pj-xxrp, LDAP injection in Derby's
// LDAPAuthenticationSchemeImpl). Derby 10.14.2.0 arrives test-scope via
// spark-hive's embedded Hive metastore. Investigated, not assumed:
//
//  - Confirmed against Maven Central's own version listing that
//    10.17.1.0 is the *only* published fixed coordinate at all - the
//    advisory (and Dependabot) name 10.14.2.1/10.14.3/10.15.2.1/10.16.1.2
//    as lower-JDK backports, but none of those were ever actually
//    published (all 404 on Central; see DERBY-7178, "Wrong 10.14 backport
//    patch version"); only 10.14.1.0/10.14.2.0 (both still vulnerable),
//    10.15.1.3, 10.15.2.0, 10.16.1.1 (also vulnerable per the advisory's
//    own ranges), and 10.17.1.0 exist.
//  - 10.17.1.0 needs Java 21+ (Derby's own release notes state 21; every
//    class in derby/derbytools/derbyshared is class-file major version 63,
//    i.e. Java 19+, so JDK 11 and 17 cannot load it either way). It has two packaging differences from 10.14.x: it
//    splits out `derbyshared` (arrives transitively from derby's own POM)
//    and it moved `org/apache/derby/jdbc/EmbeddedDriver.class` out of
//    derby.jar into the companion `derbytools` jar. An earlier attempt at
//    this override swapped only the `derby` artifact, saw EmbeddedDriver
//    "missing", and concluded 10.17 was incompatible with Hive 2.3.9's
//    metastore (which hardcodes that class name as its default
//    `javax.jdo.option.ConnectionDriverName`) - that conclusion was wrong:
//    with `derbytools` 10.17.1.0 added alongside it, HiveConnectorSpec
//    passes 53/53 (see docs/CVE_REMEDIATION.md 7k).
//  - The hard constraint is the JDK, not the packaging: CI's main `test`
//    job builds with `./dev/build` (which runs this module's full
//    `sbt test`, HiveConnectorSpec included) on a JDK 11/17/21 matrix, and
//    Derby 10.17 cannot load below Java 21. So the override is applied
//    only when the build itself runs on JDK 21+; every other spark-adapter
//    CI job (mutation, coverage, version matrices, docker) already runs on
//    21, as does the Dependabot dependency-graph submission, so the
//    alert's own view of this module sees the fixed version.
//
// On JDK 11/17 the module still resolves Derby 10.14.2.0 and so still
// carries this CVE in its *test* classpath only (test scope is not
// inherited by a consumer of the published artifact). Accepted risk there (see docs/CVE_REMEDIATION.md section 3): this
// module's own test setup never configures LDAP authentication at all -
// HiveConnectorSpec's embedded metastore JDBC URL
// (`jdbc:derby:;databaseName=...;create=true`) sets no
// `derby.authentication.provider`, so the specific vulnerable code path
// (LDAPAuthenticationSchemeImpl) is never reachable through this module's
// tests regardless of version. Drop the condition once the CI matrix's
// minimum JDK reaches 21.
val runningOnJdk21Plus: Boolean =
  scala.util.Try(sys.props("java.specification.version").split('.').head.toInt >= 21).getOrElse(false)

libraryDependencies ++= (
  if (runningOnJdk21Plus) Seq("org.apache.derby" % "derbytools" % "10.17.1.0" % "test")
  else Seq.empty
)
dependencyOverrides ++= (
  if (runningOnJdk21Plus) Seq("org.apache.derby" % "derby" % "10.17.1.0")
  else Seq.empty
)

// NOT overridden, unlike Avro/ZooKeeper/Netty/Jackson/log4j above -
// two Apache Hive CVEs found in a later alert batch, both requiring a
// major-version Hive bump this module's own Spark 3.5.7/spark-hive
// dependency can't absorb:
//
//  - CVE-2024-23953 (GHSA-p953-3j66-hg45, in hive-llap-common:
//    LlapSignerImpl uses Arrays.equals() - not a constant-time
//    comparison - to verify a signed LLAP work-fragment, so a timing
//    side-channel lets an already-authorized LLAP client forge a valid
//    signature byte by byte), fixed 4.0.0.
//  - CVE-2024-29869 (GHSA-c476-j253-5rgq, in hive-exec: a credentials
//    file Hive writes to a temp directory is created with mode 644 by
//    default, readable by any other local user with access to that
//    directory), fixed 4.0.1.
//
// Tried the override anyway rather than assuming it's infeasible from
// the version gap alone - `org.apache.hive % hive-exec/hive-llap-common/
// hive-llap-client % 4.0.1` alongside Spark 3.5.7's own spark-hive
// (built against Hive 2.3.9). `Test/compile` succeeded (this module
// never imports Hive classes directly, only via reflection/class-name
// matching per WriteCommandSupport's own convention, so a compile pass
// here proves nothing about runtime compatibility), but a real
// HiveConnectorSpec run failed all 14 tests, 1 suite aborted:
// `ClassNotFoundException: org.apache.hadoop.hive.ql.metadata.
// HiveException` while Spark's own `HiveExternalCatalog` reflectively
// constructs itself. Root cause: overriding only three of the many
// `org.apache.hive` artifacts leaves the rest (hive-common,
// hive-metastore, etc., all pulled in at 2.3.9 by spark-hive itself, not
// this override) on the old version - a split Hive 2.3.9/4.0.1
// classpath, and `HiveException` isn't where the 4.0.1 jars put it (or
// isn't visible from) whatever 2.3.9-era class expects it. Overriding
// every `org.apache.hive` artifact to 4.0.1 to fix the split would mean
// replacing spark-hive's entire bundled Hive client wholesale - not a
// transitive-CVE override at that point, but reimplementing Spark's own
// Hive integration against a metastore-client generation it was never
// built for (Hive 4.0's metastore/HiveConf changes are extensive, not
// just a version bump - matching how Derby's and libthrift's own
// packaging changes above already broke this exact test suite at far
// smaller version deltas). Accepted risk (see docs/CVE_REMEDIATION.md
// section 3): re-evaluate only alongside a Spark version that itself
// bundles a newer Hive client (Spark's own `spark-hive` artifact, not
// something this module can override independently of Spark's release).
//
// org.codehaus.jackson:jackson-mapper-asl:1.9.13, pulled in transitively
// by spark-hive's own Hive 2.3.9 dependency tree (hive-common/hive-exec/
// hive-metastore - confirmed the single occurrence via
// `sbt Test/dependencyTree`), has CVE-2019-10202 (GHSA-c27h-mcmw-48hv,
// CVSS 9.8, unsafe polymorphic deserialization) with no available fix:
// this is old Jackson 1.x (Codehaus, not FasterXML), abandoned since
// 2013 - 1.9.13 is the artifact's last-ever release, so there is no
// version to override to (see docs/CVE_REMEDIATION.md section 3's
// "no available patched version" case). Excluded outright rather than
// accepted: no source file in this module imports
// org.codehaus.jackson.* directly (confirmed via grep), so it's dead
// weight pulled in for Hive-internal JSON serde this module's own tests
// never exercise, not something removing it can plausibly break.
excludeDependencies ++= Seq(
  ExclusionRule("org.codehaus.jackson", "jackson-mapper-asl"),
  // See the at.yawk.lz4 addition in libraryDependencies above for the
  // full CVE detail and why the fork exists - this is the other half of
  // that fix, removing the unmaintained org.lz4 coordinate so only the
  // fork's classes are on the classpath.
  ExclusionRule("org.lz4", "lz4-java"),
  // libthrift 0.24.0's own new runtime deps (HTTP transport only - nothing on
  // this classpath uses them; see the libthrift comment in
  // dependencyOverrides above, item 2).
  ExclusionRule("org.apache.httpcomponents.client5", "httpclient5"),
  ExclusionRule("org.apache.httpcomponents.core5", "httpcore5")
)

// Real Maven-resolvable dependencies, not unmanagedJars pointing at a
// sibling module's assembled jar (the pattern runner/plugin still use for
// harness-only jars) - this module is one of the three published to Maven
// Central (see CLAUDE.md's "What's the product"), so its own published POM
// must actually declare these two dependencies for a real downstream
// consumer to resolve them transitively. unmanagedJars never appears in a
// module's POM at all, so the previous version of this file would have
// published a spark-adapter jar whose POM listed zero dependency on
// invaract-contract/invaract-ir - a real ClassNotFoundException for anyone
// pulling it from Central, not just a local-build inconvenience. Resolved
// the same way any other sbt cross-module dependency is: via each
// project's own published coordinate, found either in the local Ivy cache
// (dev/build's `publishLocal` step, or a contributor's own manual
// `sbt publishLocal` in contract/ir) or, once a real release exists, on
// Maven Central itself - no root aggregating build.sbt needed either way,
// keeping ARCHITECTURE.md's "five independent sbt projects" property
// intact. Versions must match contract/ir's own current `version :=`
// exactly, the same invariant this module's mimaPreviousArtifacts
// comments already track for the base-branch coordinate.
libraryDependencies ++= Seq(
  "com.invaract" %% "invaract-ir" % "0.6.0",
  "com.invaract" %% "invaract-contract" % "0.13.0",
  // Semantic lineage fingerprinting (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md)
  // - surfaced through ContractEnforcementRule/ContractValidationEvent per
  // that document's §14. Same real Maven-resolvable-dependency reasoning
  // as invaract-ir/invaract-contract above - not unmanagedJars - even
  // though, unlike those two, this module isn't (yet) one of the three
  // published to Maven Central; keeping the dependency shape uniform now
  // avoids a churn-y switch later once it is.
  "com.invaract" %% "invaract-fingerprint" % "0.4.0",
  // The engine-neutral verification core (this module's own former
  // checkers/result model/notification/location code) - same real,
  // Maven-resolvable-dependency reasoning as the three above.
  "com.invaract" %% "invaract-verification-core" % "0.4.0"
)

assembly / assemblyJarName := {
  if (onSpark4) s"${moduleName.value}_${scalaBinaryVersion.value}-${version.value}.jar"
  else "invaract-spark-adapter-0.15.0.jar"
}
// On Spark 4 that is also the name sbt's `package` gives the library jar, without what it is built from: a directory of its own,
// so that neither replaces the other.
assembly / assemblyOutputPath := {
  if (onSpark4) target.value / "assembly" / (assembly / assemblyJarName).value else (assembly / assemblyOutputPath).value
}

// The jar is put beside Spark's own classes (`--jars`), so it must not carry a second copy of what Spark already has.
// Scala's library comes with every Spark distribution (a managed platform's may be patched), and Spark ships its own,
// older SnakeYAML: ours is renamed, so Invaract always runs the version it was built and tested with, whatever the
// cluster puts first (`spark.driver.userClassPathFirst` included). `.github/scripts/check_spark_jar.py` holds the
// built jar to this.
assembly / assemblyOption ~= { _.withIncludeScala(false) }
assembly / assemblyShadeRules := Seq(
  ShadeRule.rename("org.yaml.snakeyaml.**" -> "com.invaract.shaded.snakeyaml.@1").inAll
)
// Same fix as runner/build.sbt's assembly merge strategy, and for the
// identical reason: a blanket META-INF discard drops log4j-core's own
// META-INF/services/org.apache.logging.log4j.spi.Provider registration,
// silently leaving log4j-api's built-in SimpleLoggerContextFactory as the
// only discoverable provider - a real, reproducible ClassCastException
// (SimpleLoggerContext cast to log4j-core's own LoggerContext) for anyone
// who takes this module's own assembled jar (the "Use Prebuilt Jars
// Without sbt" docs-site guide's exact use case) and runs it via plain
// `java`/a non-spark-submit launcher, where none of Spark's own unbundled
// log4j jars are on the classpath to mask the gap.
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", xs @ _*) => MergeStrategy.filterDistinctLines
  case PathList("META-INF", "org", "apache", "logging", "log4j", "core", "config", "plugins", "Log4j2Plugins.dat") =>
    MergeStrategy.first
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case x => MergeStrategy.first
}

// iceberg-spark-runtime-3.5_2.12:1.11.0's own classes are compiled to
// class file version 61 (Java 17) - confirmed via CI, not assumed:
// UnsupportedClassVersionError on org.apache.iceberg.spark.SparkCatalog/
// IcebergSource under this repo's JDK-11 test matrix leg
// (.github/workflows/test.yml). A genuine, external constraint of the
// library itself, not something fixable here - unlike Delta 3.2.0 above,
// which loads fine under JDK 11. The dependency itself is excluded under
// JDK <17 above (see that comment for why a per-test-class skip alone
// isn't enough - Spark's ServiceLoader-based DataSourceRegister lookup
// touches every provider on the classpath for *any* format-based read).
// With the dependency gone, IcebergConnectorSpec.scala's own
// org.apache.iceberg/org.apache.spark.sql.connector.iceberg imports
// would fail to *compile* under JDK <17 - so its source file is excluded
// from that build too. SparkAdapterListenerIcebergSpec.scala and
// MultiCatalogQualifierSpec.scala are excluded for a related but distinct
// reason: neither has a direct Iceberg import (so both compile fine under
// JDK <17) but each configures spark.sql.catalog.* =
// "org.apache.iceberg.spark.SparkCatalog" as a plain string, which
// Spark's catalog-plugin lookup tries to Class.forName at *runtime* - a
// real, confirmed CI failure (ClassNotFoundException/"Cannot find catalog
// plugin class") once the dependency is gone, not a compile-time one.
// Every other spark-adapter source file is dependency-free of Iceberg
// (confirmed by grepping src/ - only these three files and
// FailClosedCommands.scala reference it at all, and that one only via
// string literals, never a real import or a catalog-plugin config - see
// its own header comment), so nothing else needs excluding. The module's
// own compiled bytecode target (-target:jvm-1.8 below) is unaffected;
// this is purely a test-only dependency's own runtime floor, not a
// product compatibility change.
Test / unmanagedSources / excludeFilter := {
  val icebergExcluded =
    if (scala.util.Properties.isJavaAtLeast("17")) (Test / unmanagedSources / excludeFilter).value
    else
      (Test / unmanagedSources / excludeFilter).value || "IcebergConnectorSpec.scala" || "SparkAdapterListenerIcebergSpec.scala" || "MultiCatalogQualifierSpec.scala"
  // ClickHouse has no supported native Windows server build (a hard
  // platform constraint, unlike Iceberg's JDK-version one above) -
  // ClickHouseTestServer, its spec and ClickHouseConnectorSpec.scala are excluded on
  // Windows only. Every other test file is dependency-free of ClickHouse
  // (only these reference it), so nothing else needs excluding.
  if (scala.util.Properties.isWin)
    icebergExcluded || "ClickHouseTestServer.scala" || "ClickHouseTestServerSpec.scala" || "ClickHouseConnectorSpec.scala" || "ClickHouseConnectorProbeSpec.scala"
  else icebergExcluded
}

// Spark reflectively accesses JDK-internal classes (e.g.
// sun.nio.ch.DirectBuffer in org.apache.spark.storage.StorageUtils) that
// JDK 17+'s module system closes off by default. spark-submit's own launch
// scripts inject the necessary --add-opens flags automatically for JDK 17+,
// which is why `./dev/test`'s real spark-submit run needs no changes here;
// a plain `sbt test` JVM gets none of that, so it's reproduced explicitly
// for the forked test JVM below. This is Spark's own documented flag set
// for JDK 17+ compatibility (see spark-defaults.conf.template).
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

// The suites run in several JVMs at once, one per core and at most four; docs/SPARK_ADAPTER.md, "Mutation testing", has the
// measurements. The suites of one JVM share its one SparkContext, so inside a JVM they run one at a time.
val cores = java.lang.Runtime.getRuntime.availableProcessors()
val testJvms = math.min(4, cores)
Test / parallelExecution := true // the JVMs: `false` runs them one after another too
Test / testForkedParallel := false // the suites inside one
Global / concurrentRestrictions := Seq(
  Tags.limitAll(cores),
  Tags.limit(Tags.ForkedTestGroup, testJvms), // sbt's default is 1
  Tags.exclusiveGroup(Tags.Clean)
)

// Seconds of the slowest suites, measured in one JVM; any other counts as 3. Only to share the suites out evenly: a wrong or
// missing figure makes the run a little longer, nothing else.
val slowSuites = Map(
  "ContractEnforcementRuleSpec" -> 120, "HiveConnectorSpec" -> 51, "SparkOpenLineageSpec" -> 44, "DeclaredOutputsSpec" -> 37,
  "SparkConformanceSpec" -> 28, "InvaractSparkPluginJobSpec" -> 26, "CheckpointVerificationAuditSpec" -> 22,
  "IcebergConnectorSpec" -> 21, "ContractEnforcementRuleCustomRuleTypesSpec" -> 15, "KafkaConnectorSpec" -> 14,
  "CheckpointRegistrySpec" -> 13, "StreamingProgressReporterSpec" -> 13, "SparkPartitioningSpec" -> 13,
  "SparkAdapterListenerIcebergSpec" -> 12, "EquivalentFingerprintSparkSpec" -> 11
)

// sbt runs these before and after each JVM: the first to start and the last to end empty the directory for all of them
val testJvmsRunning = new java.util.concurrent.atomic.AtomicInteger(0)
Test / testOptions ++= {
  val dir = testTmpDir.value
  def empty(): Unit = { IO.delete(dir); (0 until testJvms).foreach(i => IO.createDirectory(dir / s"jvm-$i")) }
  def emptyIfFirst(): Unit = testJvmsRunning.synchronized { if (testJvmsRunning.getAndIncrement() == 0) empty() }
  def emptyIfLast(): Unit = testJvmsRunning.synchronized { if (testJvmsRunning.decrementAndGet() == 0) empty() }
  Seq(Tests.Setup(() => emptyIfFirst()), Tests.Cleanup(() => emptyIfLast()))
}

// The command that mutates, if this is one: mutation testing sets the order of the suites (see `OrderedSuites`)
val strykerCommand = Def.task(state.value.currentCommand.map(_.commandLine.trim).filter(_.startsWith("stryker")))

Test / testGrouping := {
  testJvmsRunning.set(0) // a run interrupted in an sbt shell never counted its JVMs down
  val suites = (Test / definedTests).value
  val options = (Test / forkOptions).value
  val dir = testTmpDir.value
  def seconds(suite: TestDefinition) = slowSuites.getOrElse(suite.name.split('.').last, 3)
  // Stryker4s starts test JVMs of its own, runs every group in each, and is done with a mutant at the first suite that
  // fails. It keeps no order of ours (it puts the suites in a hash set): `OrderedSuites` gives it one
  val mutating = strykerCommand.value.isDefined
  val shares: Seq[Seq[TestDefinition]] =
    if (mutating) Seq(suites)
    // the slowest suite first, each to the JVM with the least to do
    else suites.sortBy(s => (-seconds(s), s.name)).foldLeft(Vector.fill(testJvms)(Vector.empty[TestDefinition])) { (jvms, suite) =>
      val least = jvms.indices.minBy(i => jvms(i).map(seconds).sum)
      jvms.updated(least, jvms(least) :+ suite)
    }
  shares.zipWithIndex.map { case (tests, i) =>
    val own = (dir / s"jvm-$i").getAbsolutePath
    // after `Test / javaOptions`, so this java.io.tmpdir is the one that counts
    val forked = options
      .withRunJVMOptions(options.runJVMOptions :+ s"-Djava.io.tmpdir=$own")
      .withEnvVars(options.envVars + ("TMPDIR" -> own))
    Tests.Group(s"jvm-$i", tests, Tests.SubProcess(forked))
  }
}
Test / loadedTestFrameworks := {
  val asUsual = (Test / loadedTestFrameworks).value
  val loader = (Test / testLoader).value
  val log = streams.value.log
  strykerCommand.value.fold(asUsual) { _ =>
    val framework = new TestFramework("com.invaract.sparkadapter.OrderedSuites")
    framework.create(loader, log).map(framework -> _).toMap
  }
}
Test / javaOptions ++= strykerCommand.value.toSeq.flatMap { command =>
  Seq(
    "-Dinvaract.mutatedFiles=" + """(\w+)\.scala""".r.findAllMatchIn(command).map(_.group(1)).mkString(","),
    "-Dinvaract.slowSuites=" + slowSuites.map { case (suite, seconds) => s"$suite=$seconds" }.mkString(",")
  )
}

Test / javaOptions ++= Seq(
  // Bound the test JVM's memory (see the comment above `Test / javaOptions`'s add-opens
  // list for the unrelated flags below). Unbounded, a JVM on a 16 GB machine defaults to a
  // ~4 GB heap and G1's many GC threads, and a Spark `local[*]` session fills it: measured
  // per suite, with each suite run alone, the biggest (HiveConnectorSpec, IcebergConnectorSpec,
  // ContractEnforcementRuleSpec, SparkAdapterListenerSpec, SparkPlanAdapterSpec) sat at
  // 3.4-5.6 GB resident and 330-600 threads each. Stryker4s runs --concurrency of these in
  // parallel on one runner, and four of them used up the whole 16 GB runner and got it killed
  // ("The runner has received a shutdown signal"). With the two flags below the same suites
  // measured 0.35-1.3 GB and ~290 threads, still passing, and slightly faster, and the whole
  // 986-test suite passes in one JVM under the same cap. SerialGC drops the parallel GC
  // worker threads a single small test JVM has no use for.
  "-Xmx1g",
  "-XX:+UseSerialGC",
  // Delta keeps the log of every table it has opened for an hour after its last use, up to 10,000 of them, in a cache as
  // old as the JVM: after one pass of this suite, 164 logs and the finished sessions they belong to, a quarter of the heap
  // above. The mutation tool runs the suite many times in one JVM, and its second pass then spent most of its time in
  // garbage collection. No test needs more than a few tables open at once.
  "-Dspark.databricks.delta.delta.log.cacheSize=10",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  // ClickHouse's Spark connector serializes writes via Apache Arrow
  // (ClickHouseArrowStreamWriter), whose MemoryUtil needs reflective
  // access to sun.misc.Unsafe/DirectByteBuffer's package-private
  // constructor - confirmed empirically (a real
  // UnsupportedOperationException on this forked JDK 21 test JVM, not
  // assumed): sun.misc.Unsafe lives in the jdk.unsupported module, which
  // none of the java.base opens above reach.
  "--add-opens=jdk.unsupported/sun.misc=ALL-UNNAMED"
)

// SparkRelease and the generated BuiltFor, the only Java here: for the same Java 8 as the Scala below
javacOptions ++= Seq("--release", "8", "-Xlint:-options")
scalacOptions ++= Seq(
  "-target:jvm-1.8",
  "-deprecation",
  "-feature"
)

// Mutation testing (Stryker4s) config: see stryker4s.conf for reporters.
// `mutate`/`thresholds` are set here rather than in stryker4s.conf, whose
// equivalent keys were observed not to take effect via the config file in
// this sbt/plugin version combination - these sbt settings do work.
// Whole-module scope (widened from just StructuralVerifier.scala once the
// initial narrow pass's score was reviewed). `break` is what makes CI's
// mutation-testing job fail when the score regresses below it.
strykerMutate := Seq("src/main/scala/**/*.scala")

// After genuine test uplift closed every real (non-StringLiteral) gap
// this module's coverage tooling can reach, the only mutants still
// surviving are ~80 StringLiteral mutants on human-readable
// message/remediation/type-name text (see docs/SPARK_ADAPTER.md's
// "Mutation testing" section) - the category CLAUDE.md's "Mutation
// Testing Requirement" already names as a documented, acceptable
// exclusion, since a test asserting an exact error-message string is
// brittle and doesn't verify behavior. Excluding it here makes that
// exclusion explicit and repo-wide instead of an ad hoc per-PR judgment
// call, and lets the break threshold reflect the module's real behavioral
// mutation coverage rather than being capped by unrelated prose.
strykerExcludedMutations := Seq("StringLiteral")

// Real measured score after the exclusion above is 91.53% (of total) /
// 93.1% (of covered code) - 54/59 mutants killed, the same 5 documented,
// left-on-purpose survivors as before (JDBCRelation near-equivalence,
// unwrapWriteWrapper's Spark-3.5.1-unreachable branch, and the
// Hive-relation fallback with no metastore available to exercise it
// here). Thresholds below match the incremental PR check's values
// (.github/workflows/test.yml) rather than hugging 91.53% exactly, so a
// small, explainable regression doesn't fail CI outright.
strykerThresholdsHigh := 90
strykerThresholdsLow := 80
strykerThresholdsBreak := 70

// Line/branch coverage gating (sbt-scoverage) - see ir/build.sbt's matching
// comment for coverageScalacPluginVersion's own reasoning and the "measure
// first, then pin" discipline behind the two thresholds below (measured
// stmt=94.58%, branch=90.88% via a real `sbt coverage test coverageReport`
// run against the full 681-test real-Spark suite).
coverageScalacPluginVersion := "2.4.2"
coverageMinimumStmtTotal := 92
coverageMinimumBranchTotal := 88
coverageFailOnMinimum := true
coverageHighlighting := true

// API compatibility (MiMa) - see contract/build.sbt's comment for the full
// rationale (no Maven Central release yet, so CI's `api-compatibility` job
// compares against the PR's own base branch instead) and
// docs/SPARK_ADAPTER.md's "API compatibility" section.
//
// The 0.3.0 -> 0.4.0 bump landed on the base branch in its own PR, which
// left this pointing at the now-superseded 0.3.0 baseline with a
// "FOLLOW-UP: flip this once that PR lands" comment - the same pattern
// contract/ir's own 0.2.0 -> 0.3.0 bumps already went through (see
// ir/build.sbt's matching comment). That PR has now landed (base-ref
// itself publishes 0.4.0, not 0.3.0, confirmed the hard way: CI's
// api-compatibility job failed with a real "Not found" resolving 0.3.0),
// so this file's mimaPreviousArtifacts was flipped to 0.4.0 - the follow-up
// flip for that bump, done in a separate PR, per this section's own
// standing convention (never flip in the same PR as the bump - base-ref
// won't have it yet).
//
// The 0.4.0 -> 0.5.0 bump (this file's version above) was this module's own
// deliberate break: notification.WriteEvent gained a trailing
// `partitionColumns: List[String]` constructor parameter (see
// contract/build.sbt's and ir/build.sbt's matching comments for the
// identical reasoning - source-compatible, not binary-compatible, since
// Scala's case-class codegen has exactly one apply/copy/constructor per
// class).
//
// mimaPreviousArtifacts below is that bump's own follow-up flip: the PR
// that landed the 0.4.0 -> 0.5.0 bump (WriteEvent.partitionColumns) left
// this pointing at the now-superseded 0.4.0 baseline with a "FOLLOW-UP:
// flip this once that PR lands" comment - the identical pattern this
// section's own history already shows for 0.3.0 -> 0.4.0 - but that
// follow-up flip was never made in a subsequent PR, silently breaking
// api-compatibility on every PR against main since (confirmed the hard
// way: a real CI run's api-compatibility job failed with "Error
// downloading com.invaract:invaract-spark-adapter_2.12:0.4.0 ... not
// found" resolving 0.4.0, since base-ref never publishes that coordinate
// once its own `version` moved past it - the identical failure mode
// contract/build.sbt's own matching comment documents for the same bug
// in that module). This is that overdue flip: mimaPreviousArtifacts now
// equals this module's own current version, so the WriteEvent break is
// baked into both sides of the comparison and its four filters (which
// documented it against the old 0.4.0 baseline) are removed rather than
// left as dead entries with nothing left to match.
//
// ROOT-CAUSE FIX: the whole "flip this once that PR lands" dance narrated
// above is no longer load-bearing for CI. It happened at least three times
// in this section's own history (twice here, once more in contract's) and
// each time it was skipped or delayed, it silently broke every unrelated
// PR opened against main until someone noticed - because CI publishes
// base-ref's build under base-ref's OWN actual version, while this literal
// only updated when a human remembered to open a follow-up PR. CI's
// api-compatibility job (.github/workflows/test.yml) now reads base-ref's
// own `ThisBuild / version` directly and passes it via
// INVARACT_MIMA_BASELINE_VERSION, so the two can no longer drift apart.
// The hardcoded fallback below is now only a local-dev convenience -
// update it whenever convenient, but a stale value here can't break CI
// for anyone.
mimaPreviousArtifacts := Set(
  "com.invaract" %% "invaract-spark-adapter" % sys.env.getOrElse("INVARACT_MIMA_BASELINE_VERSION", "0.7.0")
)

import com.typesafe.tools.mima.core._

// The real, deliberate break motivating the 0.5.0 -> 0.6.0 bump above:
// VerificationOptions gained a fourth constructor parameter
// (staticDataQuality) and VerificationResult gained a fifth (dataQuality) -
// see docs/STATIC_DATA_QUALITY_VERIFICATION.md /
// docs/SPARK_ADAPTER.md's "Static data-quality verification" section.
// Unlike this module's prior breaks, base-ref doesn't carry this one yet
// (this is the PR introducing it), so these filters are load-bearing for
// this PR's own api-compatibility check - they become inert on their own
// (matching nothing) once base-ref's own version reaches 0.6.0 or later,
// the same "safe to leave, no future PR needs to remove them" property
// contract/build.sbt's own filters document.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.VerificationOptions.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.VerificationOptions.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.VerificationOptions.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.sparkadapter.VerificationOptions$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.VerificationResult.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.VerificationResult.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.VerificationResult.this"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.VerificationResult.of"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.sparkadapter.VerificationResult$")
)

// The real, deliberate break motivating the 0.6.0 -> 0.7.0 bump above:
// notification.ContractValidationEvent gained an eighth constructor
// parameter (dataQuality) - same reasoning as the block above, this
// time against the 0.6.0 baseline (CI's api-compatibility job on this
// PR), not assumed.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.notification.ContractValidationEvent.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.notification.ContractValidationEvent.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.notification.ContractValidationEvent.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.sparkadapter.notification.ContractValidationEvent$")
)

// The real, deliberate break motivating the 0.7.0 -> 0.8.0 bump above:
// VerificationOptions gained a fifth constructor parameter
// (roleConsistency), VerificationResult gained a sixth (roleConformance),
// and notification.ContractValidationEvent gained a ninth (roleConformance)
// - see docs/CONTRACT_MODEL.md's "Input and Output Types" section
// (role-consistency checking). The three filter blocks above already
// exclude apply/copy/this/the companion object for all three classes by
// method name, not by a specific arity/signature, so they cover this
// additional parameter too without needing new entries - left as-is
// (matching MiMa's own by-name filtering, confirmed against this file's
// own established pattern) rather than duplicated.

// The real, deliberate break motivating the 0.8.0 -> 0.9.0 bump above:
// notification.WriteEvent gained an eighteenth constructor parameter
// (datasetType), and SparkAdapterListener - a plain class, so only its own
// constructor is affected, no apply/copy/companion object the way a case
// class would have - gained a fourth constructor parameter
// (contractOutputs). Neither class has an existing filter block above
// (WriteEvent's own prior break, from the 0.4.0 -> 0.5.0 bump, had its
// filters removed once that break landed on the base branch - see
// mimaPreviousArtifacts' own comment above for why that removal was safe;
// SparkAdapterListener has never had a binary-breaking change before this
// one), so both need a first filter block here, load-bearing for this PR's
// own api-compatibility check until base-ref's own version reaches 0.9.0
// or later - the same "becomes inert on its own, safe to leave" property
// every filter block in this section already has.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.notification.WriteEvent.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.notification.WriteEvent.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.notification.WriteEvent.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.sparkadapter.notification.WriteEvent$"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.SparkAdapterListener.this")
)

// Deliberate break: Violation gained a trailing `rule: Option[String]` constructor parameter
// (the contract rule type or org policy id that raised a finding - see Violations.scala's own
// doc table). Same "case class gained a field" shape as every filter block above: apply/copy/
// constructor change signature even with a default, and the companion loses its Function-N
// parent. Load-bearing for this PR's own api-compatibility check; inert once base-ref carries it.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.Violation.apply"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.Violation.copy"),
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.Violation.this"),
  ProblemFilters.exclude[MissingTypesProblem]("com.invaract.sparkadapter.Violation$")
)

// Deliberate break (docs/MULTI_ENGINE_ADAPTERS.md, Stage 2a): the engine-neutral
// verification code - structural checkers, rule/data-quality/role verifiers, the
// result model, notification sinks and events, location resolution - moved out of
// this module into the new `invaract-verification-core` module, under the SAME
// package names (deployed configs name sinks and plug-ins by fully-qualified class
// name, so a rename would silently break them). MiMa compares this artifact's own
// classes, so each moved class is reported missing here even though nothing changes
// for a user of the assembled jar, which bundles `verification-core`'s classes at
// the same names. RowMutationSupport.Kind became an alias of the neutral
// `MutationKind` (verification-core), which changes the erased type of the members
// that mention it. Every line below is MiMa's own suggested filter for this change
// (`sbt mimaReportBinaryIssues` against 0.10.0), pasted verbatim - not hand-picked.
// Inert once base-ref carries this move.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Extracted.apply"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Extracted.copy"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Extracted.this"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Unverifiable.apply"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Unverifiable.copy"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Unverifiable.this"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Extracted.copy$default$1"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Extracted.kind"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Unverifiable.copy$default$1"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification#Unverifiable.kind"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification.kind"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.CatalogChecker"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.CatalogChecker$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.ContractInference"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.ContractInference$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.ContractViolationException"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.CustomRuleVerifier"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.CustomRuleVerifierFactory"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.CustomRuleVerifierFactory$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityCheckResult"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityCheckResult$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityVerdict"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityVerdict$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityVerdict$Guaranteed$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityVerdict$NotGuaranteed$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityVerdict$NotStaticallyVerifiable$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DataQualityVerdict$Violated$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.EqualityConditions"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.EqualityConditions$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.InputChecker"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.InputChecker$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.InputChecker$Declared"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.InputChecker$Declared$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.InputChecker$Findings"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.InputChecker$Findings$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.LocationIndex"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.LocationIndex$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.LocationMatching"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.LocationMatching$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.MutationKind"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.MutationKind$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.MutationKind$Delete$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.MutationKind$Merge$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.MutationKind$Update$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.OutputChecker"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.OutputChecker$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.PlanFacts"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.PlanFacts$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.PlanRuleVerifier"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.PlanRuleVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConformanceCheckResult"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConformanceCheckResult$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConformanceVerdict"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConformanceVerdict$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConformanceVerdict$CannotDetermine$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConformanceVerdict$Conforms$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConformanceVerdict$Contradicts$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConsistencyVerifier"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RoleConsistencyVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Kind"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Kind$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Kind$Delete$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Kind$Merge$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Kind$Update$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RuleVerifier"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RuleVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RuleVerifier$AllowedUpdateColumnsVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RuleVerifier$ForbidUnconditionalDeleteVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RuleVerifier$MergeConditionVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SchemaChecker"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SchemaChecker$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SchemaChecker$Side"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SchemaChecker$Side$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SchemaChecker$Side$Input$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SchemaChecker$Side$Output$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SensitiveColumnLineage"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SensitiveColumnLineage$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SensitivityLineage"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.SensitivityLineage$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StaticDataQualityVerifier"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StaticDataQualityVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StaticDataQualityVerifier$FieldRangeClause"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StaticDataQualityVerifier$FieldRangeClause$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StaticDataQualityVerifier$FieldRangeClause$Holds$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StaticDataQualityVerifier$FieldRangeClause$Unknown$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StaticDataQualityVerifier$FieldRangeClause$Violated$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StructuralVerifier"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.StructuralVerifier$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.UnverifiableInput"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.UnverifiableInput$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.VerificationOptions"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.VerificationOptions$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.VerificationResult"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.VerificationResult$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.Violation"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.Violation$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.ViolationType"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.ViolationType$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.Violations"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.Violations$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.ContractLocationResolution"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.ContractLocationResolution$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.LocationRef"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.LocationRef$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.LocationResolutionException"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.LocationResolutionException$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.LocationResolver"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.NoOpLocationResolver"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.NoOpLocationResolver$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.StaticMapLocationResolver"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.location.StaticMapLocationResolver$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.CatalogInfo"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.CatalogInfo$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.ContractInferenceEvent"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.ContractInferenceEvent$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.ContractValidationEvent"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.ContractValidationEvent$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.DryRunSummaryEvent"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.DryRunSummaryEvent$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.FailureOnlyNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.FanOutNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.FanOutNotificationSink$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.FanOutNotificationSink$Target"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.FanOutNotificationSink$Target$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.FileNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HadoopFsNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HttpNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HttpNotificationSink$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HttpNotificationSink$Failure"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HttpNotificationSink$Failure$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HttpNotificationSink$PendingDelivery"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HttpNotificationSink$RetryPolicy"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.HttpNotificationSink$RetryPolicy$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.InferenceStatus"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.InferenceStatus$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.JobInfo"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.JobInfo$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.JobSummaryEvent"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.JobSummaryEvent$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.LoggingNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationConfig"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationConfig$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationEvent"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationJson"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationJson$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationSinkFactory"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.NotificationSinkFactory$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.RetryingNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.RetryingNotificationSink$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.SafeNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.SummarizingNotificationSink"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.WriteEvent"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.WriteEvent$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.WriteFieldInfo"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.notification.WriteFieldInfo$"),
  ProblemFilters.exclude[ReversedMissingMethodProblem]("com.invaract.sparkadapter.RowMutationSupport#Classification.kind")
)

// Deliberate break (docs/MULTI_ENGINE_ADAPTERS.md, Stage 2b): `RowMutationSupport.Classification`
// (`private[sparkadapter]`, though MiMa still sees it) became an alias of the engine-neutral
// `MutationClassification` that now lives in `verification-core` and is what
// `VerificationPipeline` consumes - the same move `RowMutationSupport.Kind` made to
// `MutationKind` in Stage 2a. Every line is MiMa's own suggested filter for this change
// (`sbt mimaReportBinaryIssues` against 0.11.0), pasted verbatim.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Classification"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Classification$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Classification$Extracted"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Classification$Extracted$"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Classification$Unverifiable"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.RowMutationSupport$Classification$Unverifiable$")
)

// Deliberate break (docs/MULTI_ENGINE_ADAPTERS.md, Stage 2c): the engine-neutral
// classes `verification-core` holds moved from `com.invaract.sparkadapter` to
// `com.invaract.verification` (no consumers existed, so no forwarding classes).
// The Stage 2a/2b filters above still name the old package because that is where
// the classes were in the baseline; the only member of this module's own surface
// whose signature changes is `ContractEnforcementRule.forContract`, which takes
// `VerificationOptions` and `NotificationSink`. Every line is MiMa's own
// suggested filter for this change, pasted verbatim.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.ContractEnforcementRule.forContract"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.sparkadapter.ContractEnforcementRule.forContract$default$2")
)

// Deliberate break: `CheckpointRegistry`'s `Entry` (a `private` case class of a
// `private[sparkadapter]` class, so no caller outside this module can reach it, though
// MiMa still sees it) keeps a hash of a plan's translation instead of the translation
// itself (`translation: Int`, not `translated: ir.Plan`): holding every analyzed plan's
// translation grew driver memory with the square of a step-by-step job's steps
// (docs/SPARK_ADAPTER.md, "`CheckpointRegistry`"). Every line is MiMa's own suggested
// filter for this change (`sbt mimaReportBinaryIssues` against 0.11.0), pasted verbatim.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[DirectMissingMethodProblem]("com.invaract.sparkadapter.CheckpointRegistry#Entry.translated"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.CheckpointRegistry#Entry.copy"),
  ProblemFilters.exclude[IncompatibleResultTypeProblem]("com.invaract.sparkadapter.CheckpointRegistry#Entry.copy$default$2"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.CheckpointRegistry#Entry.this"),
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.CheckpointRegistry#Entry.apply")
)

// `DeepPlans` moved to verification-core, where beam-adapter uses it too. It was `private[sparkadapter]`, so no caller outside
// this module could reach it, though MiMa still sees it.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DeepPlans"),
  ProblemFilters.exclude[MissingClassProblem]("com.invaract.sparkadapter.DeepPlans$")
)

// Hadoop's unshaded client in place of the shaded ones Spark 3.5 brings (hadoop-client-api/-runtime 3.3.4), for this module's own
// compile and test classpath only. The shaded jars carry private copies of some twenty libraries that no version override reaches,
// and they were most of what dev/foss-scan reported here; with the unshaded client each library is an ordinary dependency, pinned
// below. 3.4.3 is the newest Hadoop with Java 8 class files (3.5.0's API jar needs Java 17, and CI tests Java 11), and
// beam-adapter runs on the same set (docs/CVE_REMEDIATION.md, sections 7af and 7ak). `provided`, like Spark: it is not in the
// shipped jar, and a user's own Spark still brings its own Hadoop. The cost is that these tests run on Hadoop jars that Spark
// itself does not ship.
libraryDependencies += "org.apache.hadoop" % "hadoop-client" % "3.4.3" % "provided"
excludeDependencies ++= Seq(
  ExclusionRule("org.apache.hadoop", "hadoop-client-api"),
  ExclusionRule("org.apache.hadoop", "hadoop-client-runtime"),
  // Only Hadoop's own web UIs (Jetty) and YARN's interactive command line (jline) use these, and nothing here runs either.
  // Spark's web UI has its own shaded Jetty, and Spark's shell uses a different jline (jline:jline), so neither is affected.
  ExclusionRule("org.eclipse.jetty"),
  ExclusionRule("org.eclipse.jetty.websocket"),
  ExclusionRule("org.jline", "jline")
)
// What the unshaded client brings below a fixed version. Kerby is one family and has to move together.
dependencyOverrides ++= Seq(
  "org.apache.hadoop.thirdparty" % "hadoop-shaded-guava" % "1.6.0",
  "commons-beanutils" % "commons-beanutils" % "1.11.0",
  "org.apache.commons" % "commons-configuration2" % "2.15.1",
  "com.nimbusds" % "nimbus-jose-jwt" % "10.11",
  "org.bouncycastle" % "bcprov-jdk18on" % "1.85.2"
)
dependencyOverrides ++= Seq("kerb-core", "kerb-crypto", "kerb-util", "kerby-asn1", "kerby-config", "kerby-pkix", "kerby-util")
  .map("org.apache.kerby" % _ % "2.1.2")

// parquet-jackson: Spark 3.5's 1.13.1 shades Jackson 2.13.4.2, and 1.18.2 (Java 8 class files, the same
// `shaded.parquet.com.fasterxml.jackson` package) shades 2.22.4. Parquet uses it only to read and write its own metadata as JSON.
dependencyOverrides += "org.apache.parquet" % "parquet-jackson" % "1.18.2"

// StreamingProgressReporter's bookkeeping for one query, a private class inside a private[sparkadapter] one: its constructor
// takes the query instead of where the query writes. Nothing outside the reporter can name it; MiMa sees its bytecode.
mimaBinaryIssueFilters ++= Seq(
  ProblemFilters.exclude[IncompatibleMethTypeProblem]("com.invaract.sparkadapter.StreamingProgressReporter#Progress.this")
)

// The pins on Spark 4 (docs/CVE_REMEDIATION.md, section 7ao). Last in this file, so that it covers every pin above.
// A pin above that raises what Spark 4.1 brings applies there too. These would lower it (Spark 4.1 brings Netty 4.2, Jackson 2.21,
// Arrow 18, Avro 1.12, ...), so they are for Spark 3.5 only:
val spark35PinsByGroup = Set("com.fasterxml.jackson.core", "com.fasterxml.jackson.module", "io.netty", "org.apache.arrow")
val spark35Pins = Set("avro", "commons-lang3", "jakarta.annotation-api", "jakarta.servlet-api", "protobuf-java", "zstd-jni")
// Netty and Jackson are each one family and have to move together: every Netty module that spark-core 4.1's netty-all brings, and
// the Jackson modules at Spark's own version (jackson-annotations has no patch releases since 2.20).
val spark4Pins = Seq(
  "all", "buffer", "codec", "codec-base", "codec-classes-quic", "codec-compression", "codec-dns", "codec-haproxy", "codec-http",
  "codec-http2", "codec-http3", "codec-marshalling", "codec-memcache", "codec-mqtt", "codec-native-quic", "codec-protobuf",
  "codec-redis", "codec-smtp", "codec-socks", "codec-stomp", "codec-xml", "common", "handler", "handler-proxy", "handler-ssl-ocsp",
  "resolver", "resolver-dns", "resolver-dns-classes-macos", "resolver-dns-native-macos", "transport", "transport-classes-epoll",
  "transport-classes-io_uring", "transport-classes-kqueue", "transport-native-epoll", "transport-native-io_uring",
  "transport-native-kqueue", "transport-native-unix-common", "transport-rxtx", "transport-sctp", "transport-udt"
).map(module => "io.netty" % s"netty-$module" % "4.2.22.Final") ++ Seq(
  "com.fasterxml.jackson.core" % "jackson-core" % "2.21.10",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.21.10",
  "com.fasterxml.jackson.datatype" % "jackson-datatype-jsr310" % "2.21.10",
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.21.10",
  "org.apache.logging.log4j" % "log4j-layout-template-json" % "2.25.5" // with the other Log4j modules, pinned above
)
dependencyOverrides := (
  if (onSpark4) dependencyOverrides.value.filterNot(m => spark35PinsByGroup(m.organization) || spark35Pins(m.name)) ++ spark4Pins
  else dependencyOverrides.value
)
