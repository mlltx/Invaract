name := "invaract-notification-kafka"
version := "0.2.0"
scalaVersion := "2.12.18"
organization := "com.invaract"

// A real, unscoped dependency of this module only - unlike Delta/Iceberg/
// Hive/Avro/ClickHouse in spark-adapter (all test-scope only, matched by
// reflection at runtime), kafka-clients' producer API is broad enough that
// reflecting the whole thing would be unidiomatic, so this sink is
// compiled directly against it. This is exactly why it lives in its own
// module rather than inside spark-adapter itself: a user who never
// configures a Kafka sink never resolves kafka-clients at all, since
// spark-adapter's own build.sbt declares no dependency on it whatsoever -
// a stronger guarantee than even the test-scoped connector dependencies
// get (those still get resolved to build/test spark-adapter itself).
// 3.9.2 -> 4.2.2: GHSA-7xcv-9qfj-9q57 (CVE-2026-111115) and GHSA-ppj6-m59w-vr92 (CVE-2026-111108), oversized
// allocations in Kafka's protocol readers, fixed only from 4.2.2. This jar is shipped to users, so upgraded rather than
// accepted. kafka-clients 4.x needs Java 11 or newer at runtime (the sink's users do; this module's own classes still
// target 1.8) and brokers 2.1 or newer (docs/CVE_REMEDIATION.md, section 7an).
libraryDependencies ++= Seq(
  "org.apache.kafka" % "kafka-clients" % "4.2.2",
  "org.scalatest" %% "scalatest" % "3.2.18" % "test"
)

// at.yawk.lz4:lz4-java: kafka-clients declares it as a runtime-scope dependency (4.2.2 -> 1.11.2), and advisories
// affect releases before 1.11.4 (see spark-adapter/build.sbt's comment for the detail, including why 1.11.4 and not
// 1.12.0). Removing it is not possible: the sink passes producer properties straight through, so a user who sets
// compression.type=lz4 needs it at runtime. A dependencyOverrides entry rather than a direct dependency, so lz4-java
// stays a runtime-only transitive.
dependencyOverrides += "at.yawk.lz4" % "lz4-java" % "1.11.4"

// org.xerial.snappy:snappy-java: kafka-clients 4.2.2 declares 1.1.10.7 at runtime scope, for compression.type=snappy,
// which a user of the sink can set, so this one is real at runtime. CVE-2026-90559/CVE-2026-93451 affect <= 1.1.10.8,
// fixed 1.1.10.9 (see spark-adapter/build.sbt's comment). Pinned to 1.1.10.12, the version every other module in this
// repo carries for the same pair.
dependencyOverrides += "org.xerial.snappy" % "snappy-java" % "1.1.10.12"

scalacOptions ++= Seq(
  "-target:jvm-1.8",
  "-deprecation",
  "-feature"
)

// spark-adapter's own assembly jar already bundles ir/contract's compiled
// classes (see runner/build.sbt's identical pattern for the precedent) -
// NotificationSink/NotificationEvent/Violation are reachable through it
// with no separate ir/contract jar needed here, and critically, no Spark
// dependency at all: spark-core/spark-sql are `provided` scope in
// spark-adapter's own build.sbt, so they're excluded from its assembly
// jar - this module needs no Spark on its classpath either, at compile or
// runtime.
//
// This filename must track spark-adapter/build.sbt's own current
// `assembly / assemblyJarName` exactly, the same "versions must track the
// producing module's own version :=" invariant runner/build.sbt's matching
// libraryDependencies comment already states for its own real Maven
// coordinate - confirmed the hard way: a spark-adapter version bump
// (0.8.0 -> 0.9.0, WriteEvent.datasetType) that updated assemblyJarName
// but not this literal path broke this module's own compile with "object
// NotificationEvent is not a member of package
// com.invaract.verification.notification" (the jar unmanagedJars pointed
// at simply didn't exist on disk under the old name), caught by this
// module's own CI job, not assumed fixed.
unmanagedJars in Compile += file("../spark-adapter/target/scala-2.12/invaract-spark-adapter-0.12.2.jar")

assembly / assemblyJarName := "invaract-notification-kafka-0.2.0.jar"
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case x => MergeStrategy.first
}

// Not part of the verification engine itself (contract/ir/spark-adapter) -
// an optional extension a real user opts into by adding this module's
// assembled jar to their classpath, the same relationship plugin/runner
// have to the engine. Mutation testing/MiMa (CLAUDE.md's guardrails,
// scoped explicitly to contract/ir/spark-adapter) are not required here
// for the same reason they aren't for plugin/runner - real example-based
// tests against Kafka's own MockProducer are the bar instead (see
// KafkaNotificationSinkSpec).
