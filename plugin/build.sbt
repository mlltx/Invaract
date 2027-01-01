name := "invaract-spark-plugin"
version := "0.2.0"
scalaVersion := "2.12.18"
organization := "com.invaract"

// 3.5.1 -> 3.5.7: CVE-2025-54920 (Spark History Server Code Execution,
// a Direct dependency, not transitive - no dependencyOverrides
// workaround for a bug in Spark's own code) - see spark-adapter/build.sbt's
// comment for the full detail, including confirming Spark 3.5.7's own
// POM still declares the same jackson-module-scala:2.15.2 as 3.5.1 does,
// so this doesn't reopen that module's Netty->Arrow->Jackson conflict
// class.
//
// 3.5.7 -> 3.5.9: CVE-2026-32773 / GHSA-9437-39hj-3c93 (Spark History
// Server stored XSS via unescaped application names, fixed in 3.5.8;
// 3.5.7 was still affected) - see spark-adapter/build.sbt's comment for
// the full detail, including why 3.5.9 rather than the bare-minimum
// 3.5.8.
val spark35 = "3.5.9"

// INVARACT_TEST_SPARK_VERSION=4.1.4 builds this module for Spark 4, as it does spark-adapter, for `dev/regression` there
// (docs/SPARK_4_STUDY.md). What it builds goes in a directory of its own under target. Another Spark 3.5 changes nothing here.
val spark4 = sys.env.get("INVARACT_TEST_SPARK_VERSION").filter(_.startsWith("4."))
val sparkVersion = spark4.getOrElse(spark35)
val sparkLine = sparkVersion.split('.').take(2).mkString(".")
scalaVersion := (if (spark4.isDefined) "2.13.17" else scalaVersion.value)
target := (if (spark4.isDefined) target.value / s"spark-$sparkLine" else target.value)

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "org.scalatest" %% "scalatest" % "3.2.18" % "test",
  "org.apache.spark" %% "spark-core" % sparkVersion % "test" classifier "tests",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "test" classifier "tests",
  // org.lz4:lz4-java is unmaintained (upstream archived) and vulnerable
  // to CVE-2025-12183 and CVE-2025-66566 - see spark-adapter/build.sbt's
  // comment for the full detail (Maven Central's own relocation POM for
  // org.lz4:lz4-java:1.8.1 points at this fork). Same net.jpountz.lz4
  // package namespace, so Spark's shuffle-compression code needs no
  // changes; org.lz4 excluded below.
  //
  // 1.11.1 -> 1.11.4: four more advisories against this same jar since -
  // see spark-adapter/build.sbt's comment for the full detail, including
  // why 1.11.4 (every fix, verified drop-in) rather than 1.12.0 (the
  // maintainer's own notes flag extra validation tightening that "could
  // in theory break some users").
  "at.yawk.lz4" % "lz4-java" % "1.11.4" % "test"
)
excludeDependencies += ExclusionRule("org.lz4", "lz4-java")

// CVE remediation (see docs/CVE_REMEDIATION.md) for two transitive jars
// Spark 3.5.1's own dependency tree resolves (org.apache.avro:avro:1.11.2,
// org.apache.zookeeper:zookeeper:3.6.3 - confirmed via
// `sbt Test/dependencyTree`, since spark-core/spark-sql are `provided`
// here and don't show under Compile/dependencyTree). This module never
// itself calls Avro or ZooKeeper - both come along for the ride as part
// of Spark's own dependency footprint - so this changes only what version
// lands on the test classpath, not this module's own compiled code.
//
// avro 1.11.2 -> 1.11.4: CVE-2024-47561 (GHSA-r7pg-v2c8-mfg3, CVSS 9.3,
// arbitrary code execution when parsing an untrusted Avro schema), fixed
// in 1.11.4/1.12.0; 1.11.4 chosen to stay in Spark 3.5.1's own resolved
// minor line.
// zookeeper 3.6.3 -> 3.9.2: CVE-2023-44981 (authorization bypass when
// SASL Quorum Peer auth is enabled), fixed in 3.7.2/3.8.3/3.9.1+, with
// 3.9.2 one of the advisory's own named recommended patches.
dependencyOverrides ++= Seq(
  "org.apache.avro" % "avro" % "1.11.4",
  // 3.6.3 -> 3.9.5 (not just 3.9.2): CVE-2023-44981 (SASL Quorum Peer auth
  // bypass, fixed 3.9.1+) plus two more found in a later alert batch,
  // CVE-2026-24308 (ZKConfig logs configuration values including
  // potential credentials at INFO level, fixed 3.9.5) and CVE-2024-51504
  // (Admin Server's IPAuthenticationProvider trusts a spoofable
  // X-Forwarded-For header, fixed 3.9.3). 3.9.5 covers all three.
  // 3.9.5 -> 3.9.7, the newest 3.9.x. Not 3.10.0, the newest overall: its class files are Java 17's
  // (major version 61), and CI's test matrix runs this module on Java 11 too.
  "org.apache.zookeeper" % "zookeeper" % "3.9.7",
  // Netty pinned to a single consistent version across every io.netty
  // artifact Spark's own tree resolves here (confirmed via
  // `sbt Test/dependencyTree`) - same coordinate set and reasoning as
  // spark-adapter/build.sbt's override (see its comment for the full
  // detail, including two later alert batches that found five more
  // CVEs fixed at or below 4.1.137.Final): 4.1.96.Final was vulnerable
  // to CVE-2025-24970, CVE-2026-33871, CVE-2025-55163, CVE-2026-44249,
  // two ByteBuf-leak/infinite-loop bugs in SpdyHttpDecoder/Bzip2Decoder,
  // and CVE-2026-59903 (netty-codec-http's CorsHandler silently
  // overwrites an application's own Vary header with Vary: Origin,
  // enabling cache poisoning/cross-user response disclosure); 4.1.137.Final
  // is the highest of all seven fix floors. This module has no Arrow
  // dependency, so none of spark-adapter's PoolArena fragility applies -
  // still pinned as one consistent set rather than per-artifact, to
  // avoid a split-version classpath on principle.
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
  // CVE-2022-46751 (GHSA-hedq-r4mx-jhh8, XXE in Ivy's XML parsing), fixed
  // in 2.5.2. Confirmed via `sbt Test/dependencyTree` that 2.5.1 is this
  // module's actual resolved winner.
  // 2.6.0: GHSA-j482-hm6j-v5jj, a path traversal in Ivy's PackagerResolver, which nothing here uses.
  "org.apache.ivy" % "ivy" % "2.6.0",
  // 0.25 -> 2.0.3: CVE-2024-36114 (Unsafe-based OOB access) plus
  // CVE-2025-67721 (reused-output-buffer leak in Snappy/LZ4, still
  // present at 0.27) - see spark-adapter/build.sbt's comment for the
  // full detail, including the jar-level check that ruled out a
  // Derby/Thrift-style repackaging break across this version jump.
  "io.airlift" % "aircompressor" % "2.0.3",
  // 3.12.0 -> 3.18.0: CVE-2025-48924 (GHSA-j288-q9x7-2f5v) -
  // ClassUtils.getClass(...) recurses without a depth limit, StackOverflowError
  // on a long enough class-name input.
  "org.apache.commons" % "commons-lang3" % "3.18.0",
  // 1.1.10.3 -> 1.1.10.4: CVE-2023-43642 (GHSA-55g7-9cwv-5qfv) -
  // SnappyInputStream has no upper bound on the declared chunk length,
  // so a crafted input can force an oversized heap allocation.
  //
  // 1.1.10.4 -> 1.1.10.12: see spark-adapter/build.sbt's identical
  // comment for the full detail (CVE-2026-90559 and CVE-2026-93451, both
  // named in 1.1.10.9's own notes; promoted to .12, a pure
  // Hadoop-compatibility superset, after .9's own artifact hit a
  // persistent Maven Central CDN 429 on this environment).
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
  // 33.4.8-jre -> 33.7.2: see spark-adapter/build.sbt's identical
  // comment (CVE-2026-102554, GHSA-xxph-c9ww-hj94).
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
  // 2.15.2 -> 2.18.8 (jackson-core/databind/annotations and
  // jackson-module-scala, moved together - see spark-adapter/build.sbt's
  // comment for the full detail, including why these four have to move
  // as one unit): CVE-2026-54512 and CVE-2026-54513 (two
  // PolymorphicTypeValidator bypasses in jackson-databind) plus
  // GHSA-r7wm-3cxj-wff9 (an incomplete-fix follow-up in jackson-core's
  // async parser). This module has no Arrow dependency and never hit
  // spark-adapter's Netty->Arrow->Jackson regression chain, so there was
  // no pre-existing override here to update - this adds one directly at
  // the fixed version. Confirmed via dependencyTree that this module
  // resolves the same vulnerable jackson-databind:2.15.2 spark-adapter
  // did before its own fix, even though this specific alert batch only
  // named spark-adapter/build.sbt.
  "com.fasterxml.jackson.core" % "jackson-core" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-annotations" % "2.18.11",
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.18.11",
  // log4j-core/log4j-api/log4j-1.2-api/log4j-slf4j2-impl, 2.20.0 -> 2.25.5
  // - see spark-adapter/build.sbt's comment for the full detail on all
  // four CVEs fixed (CVE-2025-68161, CVE-2026-34477, CVE-2026-34480/
  // 34479, CVE-2026-49844) and why all four artifacts move together.
  // Confirmed via dependencyTree that this module resolves the same
  // vulnerable 2.20.0 spark-adapter did, even though this alert batch
  // only named spark-adapter/build.sbt.
  "org.apache.logging.log4j" % "log4j-core" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-api" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-1.2-api" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-slf4j2-impl" % "2.25.5"
)

assembly / assemblyJarName := "invaract-spark-plugin-0.2.0.jar"
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case x => MergeStrategy.first
}

Test / parallelExecution := false

// Spark reflectively accesses JDK-internal classes (e.g.
// sun.nio.ch.DirectBuffer in org.apache.spark.storage.StorageUtils) that
// JDK 17+'s module system closes off by default. spark-submit's own launch
// scripts inject the necessary --add-opens flags automatically for JDK 17+,
// which is why `./dev/test`'s spark-submit-based run needs no changes; a
// plain `sbt test` JVM gets none of that, so it's reproduced explicitly for
// the forked test JVM below. This is Spark's own documented flag set for
// JDK 17+ compatibility (see spark-defaults.conf.template).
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
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

scalacOptions ++= Seq(
  "-target:jvm-1.8",
  "-deprecation",
  "-feature"
)

// The same as spark-adapter/build.sbt, which says why these versions and what it costs.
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

// The pins above are for what Spark 3.5 brings, and would lower much of what Spark 4 does. Its build of this module, a test harness that
// is never published, runs on whatever the Spark install has. Last in this file, so that it covers every pin.
dependencyOverrides := (if (spark4.isDefined) Seq.empty else dependencyOverrides.value)
