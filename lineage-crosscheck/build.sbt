// lineage-crosscheck: holds Invaract's Spark lineage up against three independent tools, on real Spark jobs.
//
// Each job in the corpus (src/test/scala/.../Corpus.scala) runs once, in a fresh SparkSession that has all four
// capturing lineage at the same time:
//   - Invaract (spark-adapter, attached by configuration, publishing OpenLineage to a file);
//   - openlineage-spark, OpenLineage's own Spark integration (the reference for dataset naming and for the
//     transformation types of the OpenLineage column lineage facet);
//   - Spline's Spark agent (an independent model of the analyzed plan: every written attribute traced back to the
//     attributes of the reads it comes from);
//   - DataHub's Spark agent (acryl-spark-lineage: openlineage-spark's events in DataHub's model, compared with Invaract's
//     own events put through DataHub's converter; DataHub.scala).
// Their output is reduced to one edge model and compared; a difference is either fixed in Invaract or recorded,
// with its reason, in crosscheck-baseline.txt. docs-site's "Spark Column Lineage Coverage" page is generated from
// the result. See docs/OPENLINEAGE.md, "Cross-checking Spark lineage".
//
// Not published, not part of any runtime jar: the other agents are test dependencies of this module only, so
// they never reach spark-adapter's classpath (or its mutation runs). Built by its own CI job, against the engine
// modules published locally (like adapter-testkit's dependents).
name := "invaract-lineage-crosscheck"
version := "0.1.0"
scalaVersion := "2.12.18"
organization := "com.invaract"

resolvers += Resolver.mavenLocal

// The versions spark-adapter is built and tested against, from the one file that names them.
def supported(key: String): String = {
  val props = new java.util.Properties()
  val in = new java.io.FileInputStream(file("../spark-adapter/src/main/resources/supported-versions.properties"))
  try props.load(in) finally in.close()
  props.getProperty(key)
}
// INVARACT_TEST_SPARK_VERSION runs the corpus on another Spark spark-adapter is tested against (as spark-adapter's own
// build takes it): CI's fingerprint-spark-matrix holds the fingerprints to their baseline on each.
val sparkVersion = sys.env.getOrElse("INVARACT_TEST_SPARK_VERSION", supported("spark.primary"))
// On Spark 4 (docs/SPARK_4_STUDY.md) with the jar for it, on Scala 2.13, in a directory of its own under target, and without Spline,
// whose agent has no release for either.
val onSpark4 = sparkVersion.startsWith("4.")
val sparkLine = sparkVersion.split('.').take(2).mkString(".")
val versionKeys = if (onSpark4) "spark4." else ""
scalaVersion := (if (onSpark4) "2.13.17" else scalaVersion.value)
target := (if (onSpark4) target.value / s"spark-$sparkLine" else target.value)
Test / unmanagedSourceDirectories ++= (if (onSpark4) Nil else Seq((Test / sourceDirectory).value / "scala-spark-3"))
val deltaVersion = supported(versionKeys + "delta.primary")
val sparkKafkaVersion = if (sparkVersion == "3.5.9") "3.5.8" else sparkVersion
val icebergVersion = supported(versionKeys + "iceberg.primary")

// openlineage-spark 1.55.0 is the release whose spec (2-0-2) verification-core's schema tests vendor; Spline's
// agent bundle 2.4.0 is the newest release for Spark 3.5. DataHub's agent 1.9.0 is the newest release, and the one built
// on that same openlineage-spark 1.55.0 (shaded inside it, beside every other dependency it has, so it adds nothing to
// this classpath but its own jar).
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % sparkVersion % "test",
  "org.apache.spark" %% "spark-hive" % sparkVersion % "test",
  "io.delta" %% (if (onSpark4) s"delta-spark_$sparkLine" else "delta-spark") % deltaVersion % "test",
  "org.apache.iceberg" % (if (onSpark4) s"iceberg-spark-runtime-${sparkLine}_2.13" else "iceberg-spark-runtime-3.5_2.12") % icebergVersion % "test",
  "com.h2database" % "h2" % "2.2.224" % "test",
  // Kafka jobs: Spark's connector and a broker in the test JVM (KafkaTestBroker, in this module's test sources, on the
  // Kafka server below), so a Kafka job runs on any machine without Docker. 3.5.9's connector is not on Maven Central:
  // 3.5.8's runs on it.
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkKafkaVersion % "test",
  // 3.4.1 -> 3.9.2, the last release for Scala 2.12 (Kafka 4 drops both 2.12 and the ZooKeeper mode KafkaTestBroker
  // runs in). Fixes the kafka_2.12 advisories (fixed 3.9.1) and, since it wins eviction over spark-sql-kafka's 3.4.1,
  // kafka-clients' too (CVE-2026-33558, fixed 3.9.2: the version beam-adapter already uses). The
  // connector's own test broker (KafkaTestUtils, its "tests" jar) cannot run on 3.9, so KafkaTestBroker replaces it, as
  // in spark-adapter. The corpus's four Kafka jobs run against this broker and client.
  "org.apache.kafka" %% "kafka" % "3.9.2" % "test",
  "com.invaract" %% (if (onSpark4) s"invaract-spark-adapter-$sparkLine" else "invaract-spark-adapter") % "0.14.0" % "test",
  "io.openlineage" %% "openlineage-spark" % "1.55.0" % "test",
  "io.acryl" %% "acryl-spark-lineage" % "1.9.0" % "test",
  "org.scalatest" %% "scalatest" % "3.2.18" % "test",
  // The TPC-DS and TPC-H queries (BenchmarkQueries), which Spark keeps in its tests, and the data for them. Trino's generators
  // want only Guava, which is here (the rest of what they ask for is their command line's); these are their last releases for Java 8.
  ("org.apache.spark" %% "spark-sql" % sparkVersion % "test" classifier "tests").intransitive(),
  ("org.apache.spark" %% "spark-catalyst" % sparkVersion % "test" classifier "tests").intransitive(),
  ("io.trino.tpcds" % "tpcds" % "1.4" % "test").intransitive(),
  ("io.trino.tpch" % "tpch" % "1.1" % "test").intransitive(),
  // The maintained fork of the archived org.lz4:lz4-java (excluded below), as spark-adapter, notification-kafka and
  // beam-adapter pin it: same net.jpountz classes, which Spark's shuffle compression and Kafka's LZ4 codec use.
  "at.yawk.lz4" % "lz4-java" % "1.11.4" % "test"
)

// Dependency CVE fixes (docs/CVE_REMEDIATION.md 7ae). This module's test classpath is spark-adapter's (Spark, Hive,
// Delta, Iceberg, Kafka) plus the other agents, so it takes the versions spark-adapter/build.sbt already pins and
// verifies, where each CVE, and why its version is the one chosen, is written down; keep the two in step. Test scope
// only: nothing here is published. Leaves out spark-adapter's avro and ivy pins: this classpath already resolves
// newer, fixed releases of both (avro 1.11.5, ivy 2.5.3).
dependencyOverrides ++= Seq(
  // Arrow moves with Netty: arrow-memory-netty 12.0.1 cannot run on Netty 4.1.137
  "org.apache.arrow" % "arrow-vector" % "17.0.0",
  "org.apache.arrow" % "arrow-memory-core" % "17.0.0",
  "org.apache.arrow" % "arrow-memory-netty" % "17.0.0",
  // jackson-core ReDoS and the jackson-databind advisories; jackson-module-scala must match databind's minor version
  "com.fasterxml.jackson.core" % "jackson-core" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.18.11",
  "com.fasterxml.jackson.core" % "jackson-annotations" % "2.18.11",
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.18.11",
  // GHSA-j482-hm6j-v5jj, a path traversal in Ivy's PackagerResolver
  "org.apache.ivy" % "ivy" % "2.6.0",
  // Spark/Hive (curator) and Kafka's broker: 3.6.4 and 3.8.4 -> 3.9.7, the newest 3.9.x (not 3.10.0: Java 17 only)
  "org.apache.zookeeper" % "zookeeper" % "3.9.7",
  // Every io.netty artifact moves together, never partially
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
  // Hive 2.3.9's libthrift 0.12.0 -> 0.24.0. Needs the TFramedTransport shim in this module's test sources
  // (src/test/scala/org/apache/thrift/transport/), and Spark's own javax-namespace servlet/annotation APIs pinned back
  "org.apache.thrift" % "libthrift" % "0.24.0",
  "jakarta.servlet" % "jakarta.servlet-api" % "4.0.3",
  "jakarta.annotation" % "jakarta.annotation-api" % "1.3.5",
  "io.airlift" % "aircompressor" % "2.0.3",
  "org.apache.commons" % "commons-lang3" % "3.18.0",
  "org.xerial.snappy" % "snappy-java" % "1.1.10.12",
  "com.google.guava" % "guava" % "33.7.2-jre",
  // Spark's (and Spline's bundle's) 3.19.6 -> 3.25.5, CVE-2024-7254
  "com.google.protobuf" % "protobuf-java" % "3.25.5",
  "org.apache.logging.log4j" % "log4j-core" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-api" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-1.2-api" % "2.25.5",
  "org.apache.logging.log4j" % "log4j-slf4j2-impl" % "2.25.5",
  // Not a CVE: kafka-clients 3.9.2 asks for zstd-jni 1.5.6-4, which Maven Central's CDN refuses to serve (the same pin,
  // and reason, as notification-kafka/build.sbt)
  "com.github.luben" % "zstd-jni" % "1.5.6-5"
)

// Derby 10.14.2.0 -> 10.17.1.0 for the Hive jobs' metastore, as spark-adapter does: 10.17 needs Java 21 (CI runs this
// module on 21; an older JDK keeps 10.14) and moved EmbeddedDriver into derbytools.
val runningOnJdk21Plus: Boolean =
  scala.util.Try(sys.props("java.specification.version").split('.').head.toInt >= 21).getOrElse(false)
libraryDependencies ++= (if (runningOnJdk21Plus) Seq("org.apache.derby" % "derbytools" % "10.17.1.0" % "test") else Seq.empty)
dependencyOverrides ++= (if (runningOnJdk21Plus) Seq("org.apache.derby" % "derby" % "10.17.1.0") else Seq.empty)

excludeDependencies ++= Seq(
  // Jackson 1.x, abandoned with an unfixed CVE, used by nothing that runs here (as in spark-adapter)
  ExclusionRule("org.codehaus.jackson", "jackson-mapper-asl"),
  // the archived lz4 coordinate, replaced by at.yawk.lz4 above
  ExclusionRule("org.lz4", "lz4-java"),
  // libthrift 0.24.0's HTTP transport only
  ExclusionRule("org.apache.httpcomponents.client5", "httpclient5"),
  ExclusionRule("org.apache.httpcomponents.core5", "httpcore5")
)

// One JVM per run, the corpus in order: each job builds and stops its own SparkSession.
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
Test / parallelExecution := false
Test / javaOptions ++= Seq(
  "-Xmx2g",
  "-XX:+UseSerialGC",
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
  // Spline's agent closes the jar it reads its defaults from through this package
  "--add-opens=java.base/sun.net.www.protocol.jar=ALL-UNNAMED"
)
// NamingParitySpec holds Glue Data Catalog symlinks to openlineage-spark's, which reads the region from here
Test / envVars += "AWS_DEFAULT_REGION" -> "eu-west-1"
Test / envVars ++= sys.env.get("CROSSCHECK_UPDATE").map(v => Map("CROSSCHECK_UPDATE" -> v)).getOrElse(Map.empty)

scalacOptions ++= Seq("-deprecation", "-feature")

// The same as spark-adapter/build.sbt, which says why these versions and what it costs.
// Hadoop's unshaded client in place of the shaded ones Spark 3.5 brings (hadoop-client-api/-runtime 3.3.4), for this module's
// test classpath only. The shaded jars carry private copies of some twenty libraries that no version override reaches,
// and they were most of what dev/foss-scan reported here; with the unshaded client each library is an ordinary dependency, pinned
// below. 3.4.3 is the newest Hadoop with Java 8 class files (3.5.0's API jar needs Java 17, and CI tests Java 11), and
// beam-adapter runs on the same set (docs/CVE_REMEDIATION.md, sections 7af and 7ak). `test`, like everything here: this module is
// never published. The cost is that the four tools run on Hadoop jars that Spark itself does not ship.
libraryDependencies += "org.apache.hadoop" % "hadoop-client" % "3.4.3" % "test"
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

libraryDependencies ++= (if (onSpark4) Seq.empty else Seq("za.co.absa.spline.agent.spark" %% "spark-3.5-spline-agent-bundle" % "2.4.0" % "test"))

// The pins above are for what Spark 3.5 brings, and would lower much of what Spark 4 does (spark-adapter's build.sbt has the ones for it).
// Last in this file, so that it covers every pin.
dependencyOverrides := (if (onSpark4) Seq.empty else dependencyOverrides.value)
