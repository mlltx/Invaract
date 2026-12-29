// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.verification.{ContractViolationException, VerificationOptions, ViolationType}
import com.invaract.verification.notification.{ContractValidationEvent, TestNotificationSink}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.{AnalysisException, DataFrame, DataFrameWriter, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}

/** What is left of a table when a write that was to replace its contents is refused: the table, as it was. Spark 3 drops it before
  * it plans the write `saveAsTable` makes, so there the write is checked first (`TableReplacements`). */
class RefusedOverwriteSpec extends AnyFunSuite with BeforeAndAfterAll {
  private val tables = List("managed", "external", "counted", "hive", "moved", "permitted", "created", "quiet", "read", "unplanned", "failing",
    "unreachable", "inserted", "overwritten")
  private val contract = ContractParser.parse(
    "id: replacing\nversion: \"1.0.0\"\noutputs:\n" +
      tables.map(t => s"  - { name: $t, location: default/$t, schema: { fields: [ { name: id, type: long } ] } }\n").mkString)
  private val options = VerificationOptions(rejectUndeclaredInputs = false, rejectUndeclaredFields = true)
  private val sink = new TestNotificationSink
  private var dir: Path = _
  private var spark: SparkSession = _

  /** Checks the plans of a test in place of the rule that publishes to `sink`. */
  @volatile private var instead: Option[LogicalPlan => Unit] = None

  override def beforeAll(): Unit = {
    dir = Files.createTempDirectory("invaract-refused-overwrite")
    System.setProperty("derby.stream.error.file", dir.resolve("derby.log").toString)
    spark = SparkSession.builder().master("local[2]").appName("RefusedOverwriteSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", dir.resolve("warehouse").toString)
      .config("javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=${dir.resolve("metastore_db")};create=true").enableHiveSupport()
      .withExtensions(ContractEnforcementRule.install(_, session => {
        val publishing = ContractEnforcementRule.forContract(contract, options, sink)(session)
        plan => instead.getOrElse(publishing)(plan)
      })).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }
  override def afterAll(): Unit = spark.stop()

  private def files(name: String) = dir.resolve(name).toString.replace('\\', '/')
  private def permitted: DataFrame = spark.range(3).toDF
  private def undeclaredField: DataFrame = spark.range(3).selectExpr("id", "id AS amount")
  private def overwrite(rows: DataFrame): DataFrameWriter[Row] = rows.write.mode("overwrite")
  private def rows(name: String): Long = spark.table(name).count()

  /** Makes a table of five rows. */
  private def create(name: String, how: String = "USING parquet"): Unit = {
    spark.sql(s"CREATE TABLE $name (id BIGINT) $how")
    spark.sql(s"INSERT INTO $name SELECT id FROM range(5)")
  }
  private def checkedBy[T](check: LogicalPlan => Unit)(body: => T): T = {
    instead = Some(check)
    try body
    finally instead = None
  }
  private def published[T](body: => T): List[ContractValidationEvent] = {
    sink.clear()
    body
    sink.events.collect { case e: ContractValidationEvent => e }
  }

  test("saveAsTable over a table: refused, the table is as it was, and the refusal is told once") {
    create("managed")
    create("external", s"USING parquet LOCATION '${files("external")}'")
    create("hive", "STORED AS PARQUET")
    val refusedWrites = List[(String, DataFrameWriter[Row] => DataFrameWriter[Row])](
      ("managed", identity), ("external", identity), ("external", _.option("path", files("elsewhere"))), ("managed", _.partitionBy("id")),
      ("managed", _.bucketBy(2, "id").sortBy("id")), ("hive", _.format("hive")), ("managed", _.format("orc")))
    refusedWrites.foreach { case (name, how) =>
      val events = published {
        val e = intercept[ContractViolationException](how(overwrite(undeclaredField)).saveAsTable(name))
        assert(e.result.violations.map(_.violationType) == List(ViolationType.UndeclaredOutputColumn))
      }
      assert(rows(name) == 5, name)
      assert(events.map(_.status) == List("FAILED"), name)
    }
    assert(!Files.exists(dir.resolve("elsewhere")))
  }

  test("saveAsTable over a table: permitted, it is replaced, and told as the creation of a table is") {
    create("permitted")
    val replaced = published(overwrite(permitted).saveAsTable("permitted"))
    assert(rows("permitted") == 3)
    val created = published(permitted.write.saveAsTable("created"))
    assert(replaced.map(_.status) == created.map(_.status) && replaced.nonEmpty)
    assert(replaced.flatMap(_.writeKey).distinct.size == 1)
  }

  test("an external table is replaced by one in the warehouse, though the old one's files are elsewhere") {
    create("moved", s"USING parquet LOCATION '${files("moved")}'")
    overwrite(permitted).saveAsTable("moved")
    assert(rows("moved") == 3)
    assert(spark.read.parquet(files("moved")).count() == 5, "an external table's files are not the table's to delete")
  }

  test("a rule with no sink checks the replacement first too") {
    create("quiet")
    checkedBy(ContractEnforcementRule.forContract(contract, options)(spark))(intercept[ContractViolationException](overwrite(undeclaredField).saveAsTable("quiet")))
    assert(rows("quiet") == 5)
  }

  test("what Spark itself refuses, Spark still says, and the next replacement is still checked first") {
    create("read")
    TableCreations.clear()
    val own = intercept[AnalysisException](overwrite(spark.table("read")).saveAsTable("read"))
    assert(own.getMessage.toLowerCase.contains("overwrite"), own.getMessage)
    assert(TableCreations.waiting == 0, "a write that was only rehearsed creates no table")
    assert(rows("read") == 5)
    create("unplanned")
    intercept[AnalysisException](overwrite(permitted).partitionBy("missing").saveAsTable("unplanned"))
    intercept[ContractViolationException](overwrite(undeclaredField).saveAsTable("read"))
    assert(rows("read") == 5)
  }

  test("the ways to replace what is in a table that Spark checks first leave it as it was") {
    create("inserted")
    create("overwritten")
    undeclaredField.createOrReplaceTempView("rows")
    // an insert goes by the table's columns, so what is refused is the table
    val elsewhere = ContractEnforcementRule.forContract(contract.copy(outputs = contract.outputs.take(1)), options)(spark)
    checkedBy(elsewhere) {
      intercept[ContractViolationException](overwrite(permitted).insertInto("inserted"))
      intercept[ContractViolationException](spark.sql("INSERT OVERWRITE TABLE overwritten SELECT id FROM rows"))
    }
    assert(rows("inserted") == 5 && rows("overwritten") == 5)
  }

  // What Spark 4 does needs no rehearsal: it replaces the table within the write.
  if (!SparkTestClasses.onSpark4) {
    /** A rule whose rehearsals and checks are counted, `rehearse` being run in each rehearsal. */
    final class Counted(rehearse: () => Unit = () => (), write: () => Option[TableIdentifier => Unit] = () => TableReplacements.writeOnStack) extends (LogicalPlan => Unit) {
      var rehearsals, checks, writersSought = 0
      private val rule = TableReplacements.checkedBeforeDrop(_ => { rehearsals += 1; rehearse() }, _ => checks += 1, () => { writersSought += 1; write() })
      override def apply(plan: LogicalPlan): Unit = rule(plan)
    }

    test("only a table saveAsTable is about to replace is rehearsed, once") {
      val counted = new Counted
      checkedBy(counted) {
        create("counted")
        rows("counted")
        permitted.write.mode("append").saveAsTable("counted")
        overwrite(permitted).insertInto("counted")
        assert(counted.rehearsals == 0 && counted.writersSought == 0 && counted.checks > 0)
        overwrite(permitted).saveAsTable("counted")
        assert(counted.rehearsals == 1 && counted.writersSought == 1)
      }
      assert(rows("counted") == 3)
    }

    test("a check that fails in the rehearsal stops the write before the table is dropped") {
      create("failing")
      val e = intercept[IllegalStateException](checkedBy(new Counted(() => throw new IllegalStateException("cannot check")))(overwrite(permitted).saveAsTable("failing")))
      assert(e.getMessage == "cannot check")
      assert(rows("failing") == 5)
    }

    test("where the writer cannot be got at, the job is warned of what a refusal would cost, and goes on") {
      create("unreachable")
      val counted = new Counted(write = () => None)
      val (_, warned) = LogCapture.messages(TableReplacements.getClass.getName, Level.WARN)(checkedBy(counted)(overwrite(permitted).saveAsTable("unreachable")))
      assert(warned.size == 1 && warned.head.contains("unreachable") && warned.head.contains("insertInto"), warned)
      assert(counted.rehearsals == 0 && rows("unreachable") == 3)
    }
  }
}
