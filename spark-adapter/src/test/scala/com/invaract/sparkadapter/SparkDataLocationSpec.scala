// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.verification.{ContractViolationException, VerificationOptions}
import com.invaract.verification.notification.{ContractValidationEvent, NotificationEvent, NotificationSink, TestNotificationSink}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit
import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer
import scala.io.Source

/** Where a job may run, on real Spark applications (`SparkDataLocation`): refused as the driver starts when attached by
  * `InvaractSparkPlugin`, and as enforcement is installed on a session however it is attached. What the policy decides is
  * `DataLocationCheckSpec`'s; here it is what Spark gives it to decide on, and what a refusal leaves undone. */
class SparkDataLocationSpec extends AnyFunSuite with BeforeAndAfterEach {

  // a refusal makes this JVM exit with status 1: the tests' own must not
  override protected def afterEach(): Unit = SparkDataLocation.forgetRefusal()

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

  test("an ordinary session refused with no pin file fails its driver, and the log says a job may run only where it may") {
    val spark = SparkSession.builder().master("local[1]").appName("data-location").config("spark.ui.enabled", "false").getOrCreate()
    try {
      def allowed(contract: String, settings: Option[Map[String, String]]): List[String] = {
        def install(): Any = scala.util.Try(ContractEnforcementRule.forContract(ContractParser.parseFile(contract))(spark))
        LogCapture.messages(SparkDataLocation.getClass.getName, org.apache.logging.log4j.Level.INFO) {
          settings.fold(install())(PinnedSettings.withPinsForTest(_)(install()))
        }._2.filter(_.contains("may run here"))
      }
      assert(!SparkDataLocation.forgetRefusal())
      assert(allowed(restricted, None).isEmpty)
      assert(SparkDataLocation.forgetRefusal(), "refused: nobody has said where it runs")
      assert(allowed(restricted, Some(pins(restricted, Some(virginia)))).isEmpty)
      assert(SparkDataLocation.forgetRefusal())
      assert(allowed(restricted, Some(pins(restricted, Some(london)))) ==
        List("Invaract: contract 'orders@1.0.0' may run here, under data location policy 'uk-cloud@1'."))
      assert(allowed(open, Some(pins(open, Some(london)))).isEmpty, "it names no policy to run under")
      assert(!SparkDataLocation.forgetRefusal())
    } finally {
      spark.stop()
      forgetSessions()
    }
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
    assert(SparkDataLocation.forgetRefusal(), "and the driver fails, whatever its code does")
    PinnedSettings.withPinsForTest(pins(absent, None))(application()(_ => ()))
    assert(!SparkDataLocation.forgetRefusal())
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

  private val requiring = file("requiring.yaml", "version: \"1.0\"\npolicies: [ { id: say-where, type: require_data_location_policy } ]\n")
  private val warning = file("warning.yaml", "version: \"1.0\"\npolicies: [ { id: say-where, type: require_data_location_policy, mode: warn } ]\n")

  test("an organization that requires a policy refuses a contract naming none: as the driver starts, or at the session") {
    def job(contract: String, environment: Option[String], overlay: String)(body: SparkSession => Unit): Unit =
      PinnedSettings.withPinsForTest(pins(contract, environment, "spark.invaract.orgPolicyOverlays" -> overlay))(application()(body))

    val atStart = refused(job(open, Some(london), requiring)(_ => fail("the application started")))
    assert(types(atStart) == List("ORG_POLICY_VIOLATION") && atStart.getMessage.contains("to name a data location policy"))
    assert(SparkDataLocation.forgetRefusal())

    job(open, None, requiring)(spark => assert(types(refused(write(spark))) == List("ORG_POLICY_VIOLATION")))
    assert(SparkDataLocation.forgetRefusal())

    job(open, Some(london), warning)(write)
    job(restricted, Some(london), requiring)(write)
    assert(!SparkDataLocation.forgetRefusal(), "permitted, so the driver's exit status is its own")
  }

  test("at the session: a policy document that cannot be read fails the driver of a job that names a policy, and another refusal does not") {
    val spark = SparkSession.builder().master("local[1]").appName("data-location").config("spark.ui.enabled", "false").getOrCreate()
    try {
      val unreadable = Map("spark.invaract.orgPolicy" -> dir.resolve("absent-policy.yaml").toString)
      def install(contract: String, settings: Map[String, String]) =
        PinnedSettings.withPinsForTest(settings)(intercept[Exception](ContractEnforcementRule.forContract(ContractParser.parseFile(contract))(spark)))
      assert(install(restricted, unreadable).getMessage.contains("absent-policy.yaml"))
      assert(SparkDataLocation.forgetRefusal())
      install(open, unreadable)
      assert(!SparkDataLocation.forgetRefusal())
      val owner = file("owner.yaml", "version: \"1.0\"\npolicies: [ { id: owner, type: require_extension, key: owner } ]\n")
      install(open, Map("spark.invaract.orgPolicy" -> owner))
      assert(!SparkDataLocation.forgetRefusal(), "refused, but not for where it may run")
    } finally {
      spark.stop()
      forgetSessions()
    }
  }

  test("the exit: what the sink still holds is sent, then the driver ends with status 1, even if the sink fails") {
    val order = ListBuffer.empty[String]
    def sink(fails: Boolean) = new NotificationSink {
      override def publish(event: NotificationEvent): Unit = ()
      override def flush(timeoutMs: Long): Unit = {
        order += "flush"
        if (fails) throw new IllegalStateException("unreachable")
      }
    }
    SparkDataLocation.exitingHook(Some(sink(fails = false)), status => order += s"exit $status").run()
    intercept[IllegalStateException](SparkDataLocation.exitingHook(Some(sink(fails = true)), status => order += s"exit $status").run())
    SparkDataLocation.exitingHook(None, status => order += s"exit $status").run()
    assert(order.toList == List("flush", "exit 1", "flush", "exit 1", "exit 1"))
  }

  // --- the exit status of a real job that catches the refusal, in a JVM of its own ---

  private def runJob(attached: String, settings: Map[String, String]): (Int, String, Boolean) = {
    val at = Files.createTempDirectory(dir, "job")
    val lines = settings.map { case (k, v) => s"$k=${v.replace('\\', '/')}" }
    val pinned = Files.write(at.resolve("pins.properties"), lines.mkString("\n").getBytes("UTF-8"))
    val flags = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.filterNot(_.startsWith("-agent")).toList
    val args = flags ++ List("-cp", System.getProperty("java.class.path"), RefusedJob.getClass.getName.stripSuffix("$"), attached, out.toString)
    // in an argument file: the class path is longer than a Windows command line may be
    val argFile = at.resolve("job.args")
    Files.write(argFile, args.map(a => "\"" + a.replace("\\", "\\\\").replace("\"", "\\\"") + "\"").mkString("\n").getBytes("UTF-8"))
    val log = at.resolve("job.log").toFile
    val builder = new ProcessBuilder(s"${System.getProperty("java.home")}/bin/java", s"@$argFile").redirectErrorStream(true).redirectOutput(log)
    builder.environment().put(PinnedSettings.EnvVar, pinned.toString)
    deleteOutput()
    val process = builder.start()
    assert(process.waitFor(5, TimeUnit.MINUTES), "the job did not end")
    val source = Source.fromFile(log)
    try ((process.exitValue(), source.mkString, Files.exists(out)))
    finally source.close()
  }

  private def deleteOutput(): Unit = org.apache.commons.io.FileUtils.deleteQuietly(out.toFile)

  test("a real job that catches the refusal and ends normally still exits with status 1, having written nothing") {
    List("plugin" -> pins(restricted, Some(virginia)), "extension" -> pins(restricted, Some(virginia))).foreach { case (attached, settings) =>
      val (status, log, wrote) = runJob(attached, settings)
      assert(log.contains("THE JOB CAUGHT ContractViolationException"), log)
      assert(status == SparkDataLocation.ExitStatus && SparkDataLocation.ExitStatus == 1 && !wrote, log)
      assert(log.contains("exiting with status 1 because this job was refused for where it may run"), log)
    }
  }

  test("a real job that may run where it runs exits with its own status") {
    val (status, log, wrote) = runJob("plugin", pins(restricted, Some(london)))
    assert(status == 0 && wrote && log.contains("THE JOB WROTE"), log)
  }
}
