package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.verification.{ContractViolationException, ViolationType}
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.{Identifier, ProcedureCatalog}
import org.apache.spark.sql.connector.catalog.procedures.{BoundProcedure, ProcedureParameter, UnboundProcedure}
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

/** Spark 4 runs a `CALL` while it analyses it, before a check rule sees it. Checked here with a procedure Invaract knows nothing
  * about, which counts its runs; Iceberg's own are in `IcebergConnectorSpec`. */
class EagerStatementsSpec extends AnyFunSuite {
  import EagerStatementsSpec._

  private val contract = ContractParser.parse(
    """id: eager
      |version: "1.0.0"
      |outputs:
      |  - {name: out, location: /nowhere, schema: {fields: [{name: id, type: long, required: true}]}}
      |""".stripMargin)

  /** Runs `body` in a session of its own, with `extend` applied, and gives how often the procedure ran in it. */
  private def runsIn(extend: SparkSessionExtensions => Unit, settings: (String, String)*)(body: SparkSession => Unit): Int = {
    val builder = SparkSession.builder().master("local[1]").appName("EagerStatementsSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.catalog.procs", classOf[CountingCatalog].getName).withExtensions(extend)
    val spark = settings.foldLeft(builder) { case (b, (k, v)) => b.config(k, v) }.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    runs.set(0)
    try { body(spark); runs.get } finally spark.stop()
  }

  private def refused(statement: => Any): Unit =
    assert(intercept[ContractViolationException](statement).result.violations.map(_.violationType) == List(ViolationType.UnverifiableWrite))

  private val enforcing: SparkSessionExtensions => Unit = ContractEnforcementRule.install(_, ContractEnforcementRule.forContract(contract))

  test("an unknown procedure is refused under a contract, and has not run") {
    assert(runsIn(enforcing)(spark => refused(spark.sql("CALL procs.ns.count(1)"))) == 0)
  }

  test("so is one given its arguments as parameters, by position or by name") {
    assert(runsIn(enforcing) { spark =>
      refused(spark.sql("CALL procs.ns.count(?)", Array(1)))
      refused(spark.sql("CALL procs.ns.count(:n)", Map("n" -> 1)))
    } == 0)
  }

  test("so is one run by EXECUTE IMMEDIATE, and one in a SQL script") {
    assert(runsIn(enforcing) { spark =>
      refused(spark.sql("EXECUTE IMMEDIATE 'CALL procs.ns.count(1)'"))
      refused(spark.sql("BEGIN CALL procs.ns.count(1); END").collect())
    } == 0)
  }

  test("a procedure nothing objects to runs once, and EXPLAIN does not run it") {
    assert(runsIn(ContractEnforcementRule.install(_, _ => _ => ()))(_.sql("CALL procs.ns.count(1)").collect()) == 1)
    assert(runsIn(ContractEnforcementRule.install(_, _ => _ => ()))(_.sql("EXPLAIN CALL procs.ns.count(1)").collect()) == 0)
  }

  test("installed through configuration alone, it is refused before it runs too") {
    val file = Files.createTempFile("eager", ".yaml")
    Files.write(file, com.invaract.contract.ContractParser.write(contract).getBytes("UTF-8"))
    assert(runsIn(_ => (), "spark.sql.extensions" -> classOf[InvaractSparkSessionExtension].getName, "spark.invaract.contract" -> file.toString)(
      spark => refused(spark.sql("CALL procs.ns.count(1)"))) == 0)
  }

  test("a rule injected as a plain check rule is known not to see a CALL in time; an installed one is") {
    runsIn(_.injectCheckRule(_ => _ => ()))(spark => assert(!EagerStatements.checkedFirst(spark)))
    runsIn(enforcing)(spark => assert(EagerStatements.checkedFirst(spark)))
  }
}

object EagerStatementsSpec {
  private val runs = new AtomicInteger

  /** A catalog with one procedure, `count(n)`. */
  class CountingCatalog extends ProcedureCatalog {
    override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = ()
    override def name(): String = "procs"
    override def listProcedures(namespace: Array[String]): Array[Identifier] = Array.empty
    override def loadProcedure(ident: Identifier): UnboundProcedure = Counting
  }

  private object Counting extends UnboundProcedure with BoundProcedure {
    override def name(): String = "count"
    override def description(): String = "counts its runs"
    override def bind(inputType: StructType): BoundProcedure = this
    override def isDeterministic: Boolean = false
    override def parameters(): Array[ProcedureParameter] = Array(ProcedureParameter.in("n", IntegerType).build())
    override def call(input: InternalRow): java.util.Iterator[Scan] = { runs.incrementAndGet(); java.util.Collections.emptyIterator[Scan]() }
  }
}
