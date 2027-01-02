package com.invaract.sparkadapter

import com.invaract.contract.{ContractParser, DataLocationPolicyRef}
import com.invaract.verification.ContractViolationException
import com.invaract.verification.notification.{ContractValidationEvent, DryRunSummaryEvent, JobInfo, TestNotificationSink}
import org.apache.spark.TestListenerBus
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connect.service.{SessionHolderInfo, SparkConnectService, SparkListenerConnectSessionClosed}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.CopyOnWriteArrayList
import scala.jdk.CollectionConverters._

/** Each client of a Spark Connect server is a job of its own, over when its session closes. */
class ConnectClientsSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[1]").appName("the server").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }
  override def afterAll(): Unit = { SparkConnectService.sessions = Nil; spark.stop() }

  private class Recorder extends TestNotificationSink {
    val ended = new CopyOnWriteArrayList[Option[JobInfo]]()
    override def endRun(job: Option[JobInfo]): Unit = ended.add(job)
  }

  /** A session the server holds for a client. */
  private def connect(user: String, id: String, appName: String): SparkSession = {
    val session = spark.newSession()
    session.conf.set("spark.app.name", appName)
    val uuid = session.getClass.getMethod("sessionUUID").invoke(session).asInstanceOf[String]
    SparkConnectService.sessions :+= SessionHolderInfo(user, id, uuid, 123L)
    session
  }

  private def disconnect(user: String, id: String): Unit = {
    SparkConnectService.sessions = SparkConnectService.sessions.filterNot(s => s.userId == user && s.sessionId == id)
    TestListenerBus.post(spark.sparkContext, SparkListenerConnectSessionClosed(id, user))
    TestListenerBus.drain(spark.sparkContext)
  }

  private def contract(id: String) = ContractParser.parse(
    s"""id: $id
       |version: "1.0.0"
       |outputs:
       |  - {name: out, location: /never/written}
       |""".stripMargin)

  test("a client's job has the client's user, name, start and a run of its own; the server's own session has the application's") {
    val job = DryRunReporter.jobInfoOf(connect("ana", "s-1", "orders_daily"))
    val application = spark.sparkContext.applicationId
    assert(job.user.contains("ana") && job.name.contains("orders_daily") && job.startTimeMs.contains(123L))
    assert(job.runId.contains(s"$application/s-1"))
    assert(job.engineDetails.get("connectServer").contains("the server"))
    val server = DryRunReporter.jobInfoOf(spark)
    assert(server.runId.contains(application) && server.name.contains("the server") && server.user.contains(spark.sparkContext.sparkUser))
    assert(!server.engineDetails.contains("connectServer"))
    assert(DryRunReporter.jobInfoOf(connect("", "s-2", "x")).user.contains(spark.sparkContext.sparkUser), "a client that names no user")
  }

  test("a client refused for where it may run does not decide how the server exits; the server's own session does") {
    val restricted = contract("restricted").copy(dataLocationPolicy = Some(DataLocationPolicyRef("uk-cloud", 1)))
    def refused(session: SparkSession): Boolean = {
      intercept[ContractViolationException](SparkDataLocation.atSessionStart(session, restricted, None, None, None)(()))
      SparkDataLocation.forgetRefusal()
    }
    assert(!refused(connect("ana", "s-9", "x")), "one client, with a contract of its own")
    assert(refused(spark))
  }

  test("a client is still known once the server has forgotten its session: its last events come after that") {
    val session = connect("ana", "s-3", "x")
    assert(SparkJobs.clientOf(session).map(_.session).contains("s-3"))
    disconnect("ana", "s-3")
    assert(SparkJobs.clientOf(session).map(_.session).contains("s-3"))
  }

  test("a dry run's summary is published when its own client disconnects, once, and nothing of it stays attached") {
    val sink = new Recorder
    DryRunReporter.installFor(connect("ana", "s-4", "x"), sink)
    def summaries = sink.events.collect { case s: DryRunSummaryEvent => s }.size
    disconnect("ana", "s-other")
    disconnect("bo", "s-4")
    assert(summaries == 0, "another client's session, or another user's of the same id")
    disconnect("ana", "s-4")
    assert(summaries == 1)
    disconnect("ana", "s-4")
    assert(summaries == 1)
  }

  test("a client enforcing its own contract is judged on it when it disconnects, and its run ends") {
    val sink = new Recorder
    val session = connect("ana", "s-5", "x")
    ContractEnforcementRule.forContract(contract("own"), ContractEnforcementRule.DefaultOptions, sink)(session)
    ContractEnforcementRule.forContract(contract("own"), ContractEnforcementRule.DefaultOptions, new Recorder)(connect("bo", "s-6", "y"))
    assert(sink.events.isEmpty)
    disconnect("bo", "s-6")
    assert(sink.events.isEmpty && sink.ended.isEmpty, "bo's end is not ana's")
    disconnect("ana", "s-5")
    val missing = sink.events.collect { case v: ContractValidationEvent => v }
    assert(missing.map(_.job.flatMap(_.user)) == Seq(Some("ana")))
    assert(missing.head.violations.map(_.violationType) == List("MISSING_OUTPUT"))
    assert(sink.ended.asScala.map(_.flatMap(_.user)) == Seq(Some("ana")))
  }

  test("failOnMissingOutput does not decide a server's exit status by one client's outputs") {
    val session = connect("ana", "s-7", "x")
    session.conf.set("spark.invaract.failOnMissingOutput", "true")
    ContractEnforcementRule.forContract(contract("own-7"), ContractEnforcementRule.DefaultOptions, new Recorder)(session)
    assert(!DeclaredOutputs.exitHookAttached(spark.sparkContext))
    disconnect("ana", "s-7")
  }
}
