// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.{Contract, ContractParser}
import com.invaract.verification.{VerificationOptions, ViolationType}
import com.invaract.verification.notification.{ContractValidationEvent, JobInfo, NotificationEvent, NotificationSink}
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.scalatest.funsuite.AnyFunSuite

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit
import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer
import scala.io.Source

/** A declared output a Spark job never writes (`DeclaredOutputs`): reported when the application ends, and with
  * `spark.invaract.failOnMissingOutput=true` the driver's exit status. */
class DeclaredOutputsSpec extends AnyFunSuite {

  private final class Capture extends NotificationSink {
    val events = ListBuffer.empty[NotificationEvent]
    val ended = ListBuffer.empty[Option[JobInfo]]
    override def publish(event: NotificationEvent): Unit = synchronized(events += event)
    override def endRun(job: Option[JobInfo]): Unit = synchronized(ended += job)
    def validations: List[ContractValidationEvent] = synchronized(events.toList.collect { case v: ContractValidationEvent => v })
  }

  private def contractYaml(out: String): String =
    s"""id: two_outputs
       |version: "1.0.0"
       |outputs:
       |  - { name: report, location: $out/report, schema: { fields: [ { name: id, type: long } ] } }
       |  - { name: audit, location: $out/audit, schema: { fields: [ { name: id, type: long } ] } }
       |""".stripMargin

  private def contract(out: Path): Contract = ContractParser.parse(contractYaml(out.toString))

  /** A session of its own (each test stops it, which is what ends the application), enforcing `c` with `sink`. */
  private def session(c: Contract, sink: Capture): SparkSession = {
    val s = SparkSession
      .builder()
      .master("local[1]")
      .appName("DeclaredOutputsSpec")
      .config("spark.ui.enabled", "false")
      .withExtensions(_.injectCheckRule(s => ContractEnforcementRule.forContract(c, VerificationOptions(), sink)(s)))
      .getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    s
  }

  test("a job that writes every declared output reports nothing more when it ends") {
    val out = Files.createTempDirectory("declared-outputs-all")
    val sink = new Capture
    val spark = session(contract(out), sink)
    spark.range(3).write.parquet(s"$out/report")
    spark.range(3).write.parquet(s"$out/audit")
    spark.stop()
    assert(sink.validations.map(_.status) == List("PASSED", "PASSED"))
  }

  test("a declared output the job never writes is reported once, as MISSING_OUTPUT, when the application ends") {
    val out = Files.createTempDirectory("declared-outputs-missing")
    val sink = new Capture
    val spark = session(contract(out), sink)
    spark.range(3).write.parquet(s"$out/report")
    assert(sink.validations.map(_.status) == List("PASSED"), "nothing is known to be missing while the job runs")
    spark.stop()
    val Seq(passed, failed) = sink.validations
    assert(passed.status == "PASSED" && failed.status == "FAILED")
    assert(failed.violations.map(v => (v.violationType, v.location)) == List((ViolationType.MissingOutput, Some(s"$out/audit"))))
  }

  test("a write the check blocked does not count as the output having been written") {
    val out = Files.createTempDirectory("declared-outputs-blocked")
    val sink = new Capture
    val spark = session(contract(out), sink)
    spark.range(3).write.parquet(s"$out/report")
    // `audit` declares id as long; an int column is refused, and the job carries on, as a job catching the error would.
    intercept[com.invaract.verification.ContractViolationException](spark.range(3).selectExpr("cast(id as int) as id").write.parquet(s"$out/audit"))
    assert(!Files.exists(out.resolve("audit")), "the blocked write never landed")
    spark.stop()
    val last = sink.validations.last
    assert(last.violations.map(v => (v.violationType, v.location)) == List((ViolationType.MissingOutput, Some(s"$out/audit"))))
  }

  test("a blocked write followed by one of the same output that passes: the output was written") {
    val out = Files.createTempDirectory("declared-outputs-blocked-then-written")
    val sink = new Capture
    val spark = session(contract(out), sink)
    spark.range(3).write.parquet(s"$out/report")
    intercept[com.invaract.verification.ContractViolationException](spark.range(3).selectExpr("cast(id as int) as id").write.parquet(s"$out/audit"))
    spark.range(3).write.parquet(s"$out/audit")
    spark.stop()
    assert(sink.validations.map(_.status) == List("PASSED", "FAILED", "PASSED"), "no MISSING_OUTPUT at the end")
  }

  test("dropping a declared output is allowed, but is not writing it: a job that never rebuilds it ends with MISSING_OUTPUT") {
    val out = Files.createTempDirectory("declared-outputs-dropped")
    val sink = new Capture
    val spark = session(contract(out), sink)
    // stopped whatever happens: a session left running keeps its contract installed for the next test
    try {
      spark.sql(s"CREATE TABLE dropped_report (id BIGINT) USING parquet LOCATION '${out.toString.replace('\\', '/')}/report'")
      spark.sql("DROP TABLE dropped_report")
      spark.range(3).write.parquet(s"$out/audit")
    } finally spark.stop()
    assert(sink.validations.map(_.status) == List("PASSED", "PASSED", "FAILED"), "the drop, the audit write, then the job's end")
    assert(sink.validations.last.violations.map(v => (v.violationType, v.location)) == List((ViolationType.MissingOutput, Some(s"$out/report"))))
  }

  test("a job that drops a declared output and then rebuilds it ends clean") {
    val out = Files.createTempDirectory("declared-outputs-dropped-rebuilt")
    val sink = new Capture
    val spark = session(contract(out), sink)
    try {
      spark.sql(s"CREATE TABLE rebuilt_report (id BIGINT) USING parquet LOCATION '${out.toString.replace('\\', '/')}/report'")
      spark.sql("DROP TABLE rebuilt_report")
      spark.range(3).write.mode("overwrite").parquet(s"$out/report")
      spark.range(3).write.parquet(s"$out/audit")
    } finally spark.stop()
    assert(sink.validations.map(_.status) == List("PASSED", "PASSED", "PASSED"), "no MISSING_OUTPUT at the end")
  }

  test("a job's record is decided once: a second ending publishes nothing more and gives the same answer") {
    val out = Files.createTempDirectory("declared-outputs-once")
    val sink = new Capture
    val outputs = new DeclaredOutputs(contract(out), Some(sink), None, None)
    outputs.record(s"file:$out/report")
    outputs.record(s"file:$out/report")
    assert(outputs.locations == List(s"file:$out/report"), "each location once")
    val first = outputs.finish()
    assert(first.exists(_.result.violations.map(_.location) == List(Some(s"$out/audit"))))
    assert(outputs.finish() eq first)
    assert(sink.validations.map(_.status) == List("FAILED"))
    assert(first.get.getMessage.contains(s"the job's writes: file:$out/report)"), "the plan names the writes")
    val none = new DeclaredOutputs(contract(out), None, None, None).finish()
    assert(none.get.getMessage.contains("the job's writes: none)"), "and says so when there were none")
  }

  test("a job that writes to very many places keeps a few of them for the message, and still knows which outputs it wrote") {
    val out = Files.createTempDirectory("declared-outputs-many")
    def ended(last: String*) = {
      val outputs = new DeclaredOutputs(contract(out), None, None, None)
      (1 to DeclaredOutputs.MaxShown).foreach(i => outputs.record(s"$out/elsewhere/$i"))
      assert(outputs.locations.size == DeclaredOutputs.MaxShown)
      last.foreach(l => outputs.record(s"$out/$l"))
      assert(outputs.locations.size == DeclaredOutputs.MaxShown)
      outputs.finish()
    }
    assert(ended("report", "audit").isEmpty)
    val missing = ended("audit", "audit").get
    assert(missing.result.violations.map(_.location) == List(Some(s"$out/report")))
    assert(missing.getMessage.contains(s"$out/elsewhere/${DeclaredOutputs.MaxShown}, ...)"), "and says there were more")
    assert(!ended("elsewhere/1").get.getMessage.contains("..."), "one it already shows is no more")
  }

  test("a write recorded with its table counts for an output that names the table; the plan still shows where it landed") {
    val c = ContractParser.parse(
      """id: t
        |version: "1.0.0"
        |outputs:
        |  - { name: report, location: gold/report, schema: { fields: [ { name: id, type: long } ] } }
        |  - { name: audit, location: gold/audit, schema: { fields: [ { name: id, type: long } ] } }
        |""".stripMargin
    )
    def write(table: String, catalog: Boolean) = com.invaract.ir.Write(
      com.invaract.ir.DatasetRef(s"file:/warehouse/gold.db/$table"),
      com.invaract.ir.UnknownPlan("query"),
      catalog = if (catalog) Some(com.invaract.ir.CatalogIdentity(catalogName = Some("spark_catalog"), namespace = List("gold"), table = Some(table))) else None
    )
    val outputs = new DeclaredOutputs(c, None, None, None)
    outputs.record(write("report", catalog = true))
    outputs.record(write("audit", catalog = false))
    assert(outputs.locations == List("file:/warehouse/gold.db/report", "file:/warehouse/gold.db/audit"), "where each write landed, not its table name")
    val missing = outputs.finish()
    assert(missing.exists(_.result.violations.map(_.location) == List(Some("gold/audit"))), "only the write without its table cannot match a table name")
    assert(missing.get.getMessage.contains("the job's writes: file:/warehouse/gold.db/report, file:/warehouse/gold.db/audit)"))
  }

  test("the job's end tells the sink its run is over, once, after a MISSING_OUTPUT it reports; a discarded job's too") {
    val out = Files.createTempDirectory("declared-outputs-end")
    val sink = new Capture
    val job = Some(JobInfo(runId = Some("app-end"), engine = Some("spark")))
    val outputs = new DeclaredOutputs(contract(out), Some(sink), Some("app-end"), job)
    outputs.record(s"$out/report")
    assert(sink.ended.isEmpty, "not before the job ends")
    outputs.finish()
    outputs.finish()
    DeclaredOutputs.report(outputs)
    assert(sink.ended.toList == List(job), "once")
    assert(sink.events.last.isInstanceOf[ContractValidationEvent], "the MISSING_OUTPUT is published before the end")
    val discarded = new Capture
    val spark = session(contract(out), discarded)
    try {
      spark.range(1).write.parquet(s"$out/report")
      DeclaredOutputs.discardAll(spark.sparkContext)
      assert(discarded.ended.size == 1 && discarded.ended.head.flatMap(_.engine).contains("spark"))
      assert(discarded.validations.forall(_.status == "PASSED"), "discarded unjudged")
    } finally spark.stop()
    assert(discarded.ended.size == 1, "the application's own end does not end it again: it was forgotten")
    new DeclaredOutputs(contract(out), None, None, None).finish() // no sink: nothing to tell
  }

  test("an exit hook waits on the job only under failOnMissingOutput=true") {
    def attached(setting: Option[String]): Boolean = {
      val out = Files.createTempDirectory("declared-outputs-conf")
      val c = contract(out)
      val builder = SparkSession.builder().master("local[1]").appName("DeclaredOutputsSpec").config("spark.ui.enabled", "false")
      setting.foreach(v => builder.config("spark.invaract.failOnMissingOutput", v))
      val spark = builder.withExtensions(_.injectCheckRule(s => ContractEnforcementRule.forContract(c, VerificationOptions())(s))).getOrCreate()
      try {
        spark.range(1).write.parquet(s"$out/report")
        DeclaredOutputs.exitHookAttached(spark.sparkContext)
      } finally {
        DeclaredOutputs.discardAll(spark.sparkContext)
        spark.stop()
      }
    }
    assert(attached(Some("true")))
    assert(attached(Some(" TRUE ")))
    assert(!attached(Some("false")))
    assert(!attached(None))
  }

  test("the shutdown hook exits with status 1 only when a declared output was never written") {
    val out = Files.createTempDirectory("declared-outputs-hook")
    val halted = ListBuffer.empty[Int]
    val missing = new DeclaredOutputs(contract(out), None, None, None)
    missing.record(s"$out/report")
    DeclaredOutputs.exitHook(missing, halted += _).run()
    assert(halted.toList == List(DeclaredOutputs.ExitStatus) && DeclaredOutputs.ExitStatus == 1)

    halted.clear()
    val complete = new DeclaredOutputs(contract(out), None, None, None)
    complete.record(s"$out/report")
    complete.record(s"$out/audit")
    DeclaredOutputs.exitHook(complete, halted += _).run()
    assert(halted.isEmpty)
  }

  test("inside YARN's application master the exit hook ends the application, tells YARN why it failed, and leaves a failing job alone") {
    val out = Files.createTempDirectory("declared-outputs-yarn")
    /** What YARN was told and the driver halted with, and whether the application was ended. */
    def run(master: Option[YarnSaysMaster], written: String*): (List[(String, String)], List[Int], Boolean) = {
      val spark = SparkSession.builder().master("local[1]").appName("DeclaredOutputsSpec").config("spark.ui.enabled", "false").getOrCreate()
      try {
        val outputs = new DeclaredOutputs(contract(out), None, None, None)
        written.foreach(w => outputs.record(s"$out/$w"))
        val halted = ListBuffer.empty[Int]
        DeclaredOutputs.yarnExitHook(spark.sparkContext, outputs, master.map(new YarnMaster(_)), halted += _).run()
        (master.toList.flatMap(_.told), halted.toList, spark.sparkContext.isStopped)
      } finally spark.stop()
    }
    val (told, halted, ended) = run(Some(new YarnSaysMaster(0)), "report")
    assert(told.map(_._1) == List("FAILED") && told.head._2.contains("MISSING_OUTPUT") && told.head._2.contains("audit"))
    assert(halted.isEmpty && ended)
    assert(run(Some(new YarnSaysMaster(0)), "report", "audit") == ((Nil, Nil, true)))
    assert(run(Some(new YarnSaysMaster(15)), "report") == ((Nil, Nil, false)), "Spark reports the job's own failure")
    assert(run(None, "report") == ((Nil, List(DeclaredOutputs.ExitStatus), true)), "no master to tell: YARN sees the driver die")
    assert(run(None, "report", "audit") == ((Nil, Nil, true)))
    assert(!new YarnMaster("not a master").fail("x") && !new YarnMaster("not a master").failing)
    assert(YarnMaster.running.isEmpty, "this test runs in none")

    /** When the hook runs, for an application that says it runs so. */
    def priority(settings: (String, String)*): Int = {
      val spark = SparkSession.builder().master("local[1]").appName("DeclaredOutputsSpec").config("spark.ui.enabled", "false").getOrCreate()
      try {
        settings.foreach { case (k, v) => org.apache.spark.TestSparkConf.set(spark.sparkContext, k, v) }
        DeclaredOutputs.exitHookFor(spark.sparkContext, new DeclaredOutputs(contract(out), None, None, None), _ => ())._2
      } finally spark.stop()
    }
    val sparks = 40 // where Spark registers its own shutdown with Hadoop's: ShutdownHookManager.install
    assert(priority("spark.master" -> "yarn", "spark.submit.deployMode" -> "cluster") > sparks)
    for (other <- List(Nil, List("spark.master" -> "yarn"), List("spark.submit.deployMode" -> "cluster"))) assert(priority(other: _*) < sparks, other)
  }

  test("finishAll ends and forgets every contract an application enforces; discardAll forgets them unjudged") {
    val out = Files.createTempDirectory("declared-outputs-finish")
    val sink = new Capture
    val spark = session(contract(out), sink)
    try {
      spark.range(3).write.parquet(s"$out/report")
      val Seq(missing) = DeclaredOutputs.finishAll(spark.sparkContext)
      assert(missing.result.violations.map(_.violationType) == List(ViolationType.MissingOutput))
      assert(DeclaredOutputs.finishAll(spark.sparkContext).isEmpty, "forgotten once finished")
      spark.range(3).write.parquet(s"$out/audit")
      DeclaredOutputs.discardAll(spark.sparkContext)
      assert(DeclaredOutputs.finishAll(spark.sparkContext).isEmpty)
    } finally spark.stop()
    assert(sink.validations.map(_.status).count(_ == "FAILED") == 1, "nothing is reported for the forgotten records at the end")
  }

  test("an application that has ended is forgotten, reported once: nothing keeps its stopped context in memory") {
    val out = Files.createTempDirectory("declared-outputs-forgotten")
    val sink = new Capture
    val c = contract(out)
    // the application runs in a method of its own, so no local of this test holds it afterwards
    def ended(): java.lang.ref.WeakReference[SparkContext] = {
      val spark = session(c, sink)
      val sc = spark.sparkContext
      spark.range(3).write.parquet(s"$out/report")
      spark.stop()
      assert(sink.validations.count(_.status == "FAILED") == 1, "the output never written is reported at the end")
      assert(DeclaredOutputs.trackedApplications.forall(_ ne sc), "forgotten when it ends")
      // a session first used after its application stopped still builds its check rule: that must not bring the record back
      ContractEnforcementRule.forContract(c, VerificationOptions(), sink)(spark)
      assert(DeclaredOutputs.trackedApplications.forall(_ ne sc), "not tracked again once it has stopped")
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      new java.lang.ref.WeakReference(sc)
    }
    val ref = ended()
    def released(context: java.lang.ref.WeakReference[SparkContext]): Boolean = {
      (1 to 20).takeWhile(_ => context.get != null).foreach { _ => System.gc(); Thread.sleep(100) }
      context.get == null
    }
    val released1 = released(ref)
    assert(sink.validations.count(_.status == "FAILED") == 1, "reported once")
    // the same application without Invaract: where Spark itself holds on to it, this cannot tell whether Invaract does
    def endedWithoutInvaract(): java.lang.ref.WeakReference[SparkContext] = {
      val spark = SparkSession.builder().master("local[1]").appName("DeclaredOutputsSpec").config("spark.ui.enabled", "false").getOrCreate()
      val sc = spark.sparkContext
      spark.range(3).write.parquet(s"$out/without")
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      new java.lang.ref.WeakReference(sc)
    }
    if (!released1) assume(released(endedWithoutInvaract()), "this Spark keeps a stopped application's context in memory without Invaract too")
    assert(released1, "the stopped application's context is still held")
  }

  test("an application enforcing two contracts is judged on both when it ends, and both are forgotten") {
    val out = Files.createTempDirectory("declared-outputs-two-contracts")
    val (first, second) = (new Capture, new Capture)
    val c = contract(out)
    val spark = SparkSession.builder().master("local[1]").appName("DeclaredOutputsSpec").config("spark.ui.enabled", "false")
      .withExtensions { e =>
        e.injectCheckRule(s => ContractEnforcementRule.forContract(c, VerificationOptions(), first)(s))
        e.injectCheckRule(s => ContractEnforcementRule.forContract(c.copy(id = "another"), VerificationOptions(), second)(s))
      }.getOrCreate()
    val sc = spark.sparkContext
    try {
      spark.range(3).write.parquet(s"$out/report")
      assert(DeclaredOutputs.trackedApplications.count(_ eq sc) == 2, "one record per contract while it runs")
    } finally spark.stop()
    assert(first.validations.count(_.status == "FAILED") == 1 && second.validations.count(_.status == "FAILED") == 1)
    assert(DeclaredOutputs.trackedApplications.forall(_ ne sc))
  }

  // --- the exit status of a real job, in a JVM of its own ---

  private def runJob(failOnMissing: Boolean, writeAudit: Boolean): (Int, String) = {
    val out = Files.createTempDirectory("declared-outputs-job")
    val contractFile = out.resolve("contract.yaml")
    Files.write(contractFile, contractYaml(out.toString).getBytes("UTF-8"))
    val java = s"${System.getProperty("java.home")}/bin/java"
    // the same JVM flags this test JVM has (Spark needs its --add-opens), minus any agent
    val flags = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.filterNot(_.startsWith("-agent")).toList
    val args = flags ++ List("-cp", System.getProperty("java.class.path"), MissingOutputJob.getClass.getName.stripSuffix("$"),
      contractFile.toString, out.toString, failOnMissing.toString, writeAudit.toString)
    // in an argument file: the class path is longer than a Windows command line may be
    val argFile = out.resolve("job.args")
    Files.write(argFile, args.map(a => "\"" + a.replace("\\", "\\\\").replace("\"", "\\\"") + "\"").mkString("\n").getBytes("UTF-8"))
    val command = List(java, s"@$argFile")
    val log = out.resolve("job.log").toFile
    val process = new ProcessBuilder(command.asJava).redirectErrorStream(true).redirectOutput(log).start()
    assert(process.waitFor(5, TimeUnit.MINUTES), "the job did not end")
    (process.exitValue(), Source.fromFile(log).mkString)
  }

  test("a real job that never writes a declared output exits with status 1 under failOnMissingOutput") {
    val (status, log) = runJob(failOnMissing = true, writeAudit = false)
    assert(status == 1, log)
    assert(log.contains("MISSING_OUTPUT") && log.contains("failOnMissingOutput"), log)
  }

  test("without failOnMissingOutput the same job only reports it, and exits as it would have") {
    val (status, log) = runJob(failOnMissing = false, writeAudit = false)
    assert(status == 0, log)
    assert(log.contains("MISSING_OUTPUT"), log)
  }

  test("a real job that writes every declared output exits normally under failOnMissingOutput") {
    val (status, log) = runJob(failOnMissing = true, writeAudit = true)
    assert(status == 0, log)
    assert(!log.contains("MISSING_OUTPUT"), log)
  }
}

/** Stands in for Spark's `ApplicationMaster`, with what `YarnMaster` uses of it: a test cannot run in one. */
class YarnSaysMaster(status: Int) {
  private var exitCode: Int = status
  var told: List[(String, String)] = Nil
  def unregister(status: org.apache.hadoop.yarn.api.records.FinalApplicationStatus, diagnostics: String): Unit = told :+= (status.name -> diagnostics)
}
