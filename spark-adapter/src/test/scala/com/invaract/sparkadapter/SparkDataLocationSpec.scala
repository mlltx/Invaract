// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.verification.{ContractViolationException, VerificationOptions}
import com.invaract.verification.notification.{ContractValidationEvent, TestNotificationSink}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}

/** Where a job may run, on real Spark applications (`SparkDataLocation`): refused as the driver starts when attached by
  * `InvaractSparkPlugin`, and as enforcement is installed on a session however it is attached. What the policy decides is
  * `DataLocationCheckSpec`'s; here it is what Spark gives it to decide on, and what a refusal leaves undone. */
class SparkDataLocationSpec extends AnyFunSuite {

  private val dir: Path = Files.createTempDirectory("invaract-spark-data-location")

  private def file(name: String, text: String): String = {
    val path = dir.resolve(name)
    Files.write(path, text.getBytes("UTF-8"))
    path.toString
  }

  private val out = dir.resolve("report")
  private def contractText(policy: Option[String]) =
    s"""id: orders
       |version: "1.0.0"
       |${policy.fold("")(p => s"dataLocationPolicy: $p")}
       |outputs: [ { name: report, location: "${out.toString.replace('\\', '/')}", schema: { fields: [ { name: id, type: long } ] } } ]
       |""".stripMargin

  private val restricted = file("contract.yaml", contractText(Some("uk-cloud@1")))
  private val open = file("open.yaml", contractText(None))
  private val policy = file(
    "org.yaml",
    """version: "1.0"
      |dataLocationPolicies:
      |  - { id: uk-cloud, version: 1, hostingEnvironments: [CLOUD], jurisdictions: [UK], processingRegions: [europe-west2] }
      |""".stripMargin
  )
  private val london = file("london.properties", "hostingEnvironment=CLOUD\njurisdiction=UK\nprocessingRegion=europe-west2\n")
  private val virginia = file("virginia.properties", "hostingEnvironment=CLOUD\njurisdiction=US\nprocessingRegion=us-east1\n")

  private def pins(contract: String, environment: Option[String], more: (String, String)*): Map[String, String] =
    Map("spark.invaract.contract" -> contract, "spark.invaract.orgPolicy" -> policy) ++
      environment.map("spark.invaract.executionEnvironment" -> _) ++ more

  /** An application attached by the plugin, as its own code starts it: `body` runs only if it starts. */
  private def application[T](settings: (String, String)*)(body: SparkSession => T): T = {
    forgetSessions() // another suite's stopped session would be taken for this application's
    val builder = SparkSession.builder().master("local[1]").appName("data-location").config("spark.ui.enabled", "false")
      .config("spark.plugins", classOf[InvaractSparkPlugin].getName)
    settings.foreach { case (k, v) => builder.config(k, v) }
    val spark = builder.getOrCreate()
    try body(spark)
    finally {
      spark.stop()
      forgetSessions()
    }
  }

  private def forgetSessions(): Unit = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
  }

  private def write(spark: SparkSession): Unit = spark.range(3).write.mode("overwrite").parquet(out.toString)

  private def refused(body: => Any): ContractViolationException = intercept[ContractViolationException](body)
  private def types(e: ContractViolationException): List[String] = e.result.violations.map(_.violationType)

  test("a job runs where its policy permits, and is refused elsewhere and where nobody has said where it runs") {
    PinnedSettings.withPinsForTest(pins(restricted, Some(london)))(application()(write))
    assert(Files.exists(out), "permitted: the job ran, and wrote")

    val elsewhere = PinnedSettings.withPinsForTest(pins(restricted, Some(virginia))) {
      refused(application()(_ => fail("the application started")))
    }
    assert(types(elsewhere) == List("DATA_LOCATION_MISMATCH", "DATA_LOCATION_MISMATCH"))
    assert(elsewhere.result.violations.flatMap(_.actual) == List("US", "us-east1"))

    val unsaid = PinnedSettings.withPinsForTest(pins(restricted, None))(application()(spark => refused(write(spark))))
    assert(types(unsaid) == List("DATA_LOCATION_UNVERIFIABLE"))
    assert(unsaid.getMessage.contains("the settings file INVARACT_PINNED_CONF names does not set 'spark.invaract.executionEnvironment'"))
  }

  test("refused as the driver starts: no application is left behind, and its sink got the refusal") {
    val events = dir.resolve("events.jsonl")
    val properties = new java.util.Properties()
    properties.setProperty("sink.enabled", "true")
    properties.setProperty("sink.class", "com.invaract.verification.notification.FileNotificationSink")
    properties.setProperty("sink.property.path", events.toString)
    val notify = dir.resolve("notify.properties")
    val stream = Files.newOutputStream(notify)
    try properties.store(stream, null)
    finally stream.close()

    def start(environment: String): Unit =
      PinnedSettings.withPinsForTest(pins(restricted, Some(environment), "spark.invaract.notifyConfig" -> notify.toString)) {
        application("spark.invaract.job.metadata.team" -> "orders")(_ => ())
      }
    start(london)
    assert(!Files.exists(events), "a permitted start publishes nothing")
    refused(start(virginia))
    val published = new String(Files.readAllBytes(events), "UTF-8")
    List("CONTRACT_VALIDATION", "FAILED", "DATA_LOCATION_MISMATCH", "\"data-location\"", "\"orders\"").foreach(t => assert(published.contains(t), t))
    start(london) // the refused application is gone: another starts
  }

  test("the job's own settings say nothing of where it runs, with a pin file or without") {
    val own = List(
      "spark.invaract.contract" -> restricted, "spark.invaract.orgPolicy" -> policy, "spark.invaract.executionEnvironment" -> london
    )
    PinnedSettings.withPinsForTest(pins(restricted, Some(virginia)))(refused(application(own: _*)(_ => fail("the application started"))))
    val unpinned = application(own: _*)(spark => refused(write(spark)))
    assert(types(unpinned) == List("DATA_LOCATION_UNVERIFIABLE"))
    assert(unpinned.getMessage.contains("believed only from the settings file the driver's INVARACT_PINNED_CONF environment variable names"))
  }

  test("at the start: nothing is judged for a contract that names no policy, for a dry run, or with no contract") {
    PinnedSettings.withPinsForTest(pins(open, Some(virginia)))(application()(write))
    PinnedSettings.withPinsForTest(pins(restricted, Some(virginia), "spark.invaract.dryRun" -> "true"))(application()(write))
    PinnedSettings.withPinsForTest(pins(restricted, Some(virginia)) - "spark.invaract.contract")(application()(_ => ()))
  }

  test("at the start: a contract that cannot be read stops an application with an environment to judge by, and no other") {
    val absent = dir.resolve("absent.yaml").toString
    PinnedSettings.withPinsForTest(pins(absent, Some(london))) {
      assert(intercept[Exception](application()(_ => fail("the application started"))).getMessage.contains("absent.yaml"))
    }
    PinnedSettings.withPinsForTest(pins(absent, None))(application()(_ => ()))
    // pinned, but naming no file: refused at the start as well
    val blank = PinnedSettings.withPinsForTest(pins(restricted, Some(" ")))(refused(application()(_ => fail("the application started"))))
    assert(types(blank) == List("DATA_LOCATION_UNVERIFIABLE"))
  }

  test("installed in code, with a sink or without, the session's check refuses the job before it has a plan") {
    val contract = ContractParser.parseFile(restricted)
    val spark = SparkSession.builder().master("local[1]").appName("data-location").config("spark.ui.enabled", "false").getOrCreate()
    try {
      val sink = new TestNotificationSink
      PinnedSettings.withPinsForTest(pins(restricted, Some(virginia))) {
        refused(ContractEnforcementRule.forContract(contract)(spark))
        refused(ContractEnforcementRule.forContract(contract, VerificationOptions(), sink)(spark))
      }
      sink.events.toList match {
        case List(v: ContractValidationEvent) =>
          assert(v.status == "FAILED" && v.runId.contains(spark.sparkContext.applicationId) && v.job.flatMap(_.name).contains("data-location"))
        case other => fail(s"expected one validation event: $other")
      }
      PinnedSettings.withPinsForTest(pins(restricted, Some(london)))(ContractEnforcementRule.forContract(contract)(spark))
    } finally {
      spark.stop()
      forgetSessions()
    }
  }
}
