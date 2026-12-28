package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.verification.{ContractViolationException, StructuralVerifier, VerificationOptions, ViolationType}
import com.invaract.verification.notification.{ContractInferenceEvent, ContractValidationEvent, JobInfo, TestNotificationSink}
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.analysis.{FakeSystemCatalog, ResolvedIdentifier}
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Attribute, Expression, Literal, VariableReference}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.logical.{CreateVariable, DefaultValueExpression, LeafNode, LogicalPlan, OneRowRelation, Project, SetVariable}
import org.apache.spark.sql.connector.catalog.Identifier
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}
import scala.util.Try

/** A SQL variable's value followed to where it came from: a write that uses one is checked, and its lineage told, as if it held the
  * query the variable was set from. */
class SqlVariableSourcesSpec extends AnyFunSuite with BeforeAndAfterAll {
  private val dir: Path = Files.createTempDirectory("sql-variables")
  private val root = dir.toString.replace('\\', '/') // a backslash escapes in SQL
  private var spark: SparkSession = _
  // only for the test that needs it: with its parser, Spark 4.1 finds no value for a parameter of EXECUTE IMMEDIATE
  private val Delta = "io.delta.sql.DeltaSparkSessionExtension"

  private def contract(inputs: String) = ContractParser.parse(
    s"""id: variables
       |version: "1.0.0"
       |$inputs
       |outputs:
       |  - {name: out, location: $root/out, saveMode: append, schema: {fields: [{name: v, type: long, nullable: true}]}}
       |  - {name: delta_t, location: $root/delta_t, schema: {fields: [{name: v, type: long, nullable: true}]}}
       |  - {name: ice_t, location: ice.db.t, schema: {fields: [{name: v, type: long, nullable: true}]}}
       |  - {name: made, location: $root/made, schema: {fields: [{name: v, type: long, nullable: true}]}}
       |""".stripMargin)
  private val sink = new TestNotificationSink

  /** Any table may be read, and the tests look at which the write says it read; or, while `strict`, only `src`. */
  private var strict = false
  private val rule: SparkSession => LogicalPlan => Unit = session => {
    val anyInput = ContractEnforcementRule.forContract(contract(""), VerificationOptions(), sink)(session)
    val onlySrc = ContractEnforcementRule.forContract(
      contract(s"inputs:\n  - {name: src, location: $root/src, schema: {fields: [{name: id, type: long}]}}"), VerificationOptions(rejectUndeclaredInputs = true), sink)(session)
    plan => if (strict) onlySrc(plan) else anyInput(plan)
  }

  private def session(extend: SparkSessionExtensions => Unit, extensions: String = ""): SparkSession = {
    val s = SparkSession.builder().master("local[1]").appName("SqlVariableSourcesSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", s"$root/warehouse").config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.extensions", extensions)
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.ice.type", "hadoop").config("spark.sql.catalog.ice.warehouse", s"$root/ice").withExtensions(extend).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    Seq("src" -> "id BIGINT, amount BIGINT", "more" -> "k BIGINT", "secret" -> "id BIGINT, s BIGINT", "out" -> "v BIGINT").foreach { case (t, columns) =>
      s.sql(s"CREATE TABLE IF NOT EXISTS $t ($columns) USING parquet LOCATION '$root/$t'")
    }
    if (extensions == Delta && Files.exists(dir.resolve("delta_t"))) s.sql(s"CREATE TABLE IF NOT EXISTS delta_t USING delta LOCATION '$root/delta_t'")
    s
  }

  override def beforeAll(): Unit = {
    val setup = session(_ => (), Delta)
    Seq("INSERT INTO src VALUES (1, 10), (2, 20)", "INSERT INTO more VALUES (2)", "INSERT INTO secret VALUES (99, 990)", "INSERT INTO out VALUES (0)",
      s"CREATE TABLE delta_t USING delta LOCATION '$root/delta_t' AS SELECT id AS v FROM src", "CREATE TABLE ice.db.t USING iceberg AS SELECT id AS v FROM src").foreach(setup.sql)
    setup.stop()
    spark = session(ContractEnforcementRule.install(_, rule))
  }
  override def afterAll(): Unit = Option(spark).foreach(_.stop())

  private def run(sql: String*): Unit = sql.foreach(spark.sql(_).collect())
  private def violations(sql: String): List[String] = {
    val before = written
    val found = intercept[ContractViolationException](run(sql)).result.violations.map(_.violationType).toList
    assert(written == before, s"$sql wrote something")
    found
  }
  private def refused(write: LogicalPlan): Boolean = SqlVariables.refusalOfWrite(write).isDefined
  private def readsSecret(sql: String): Unit = { run(sql); assert(lastLineage._1.contains("secret"), sql) }
  private def written: List[Long] = spark.read.parquet(s"$root/out").collect().map(_.getLong(0)).toList.sorted
  private def writes(sql: String): List[Long] = {
    val before = written
    run(sql)
    written.diff(before)
  }
  /** What the last checked write read, and which columns `v` came from. */
  private def lastLineage: (Set[String], Set[String]) = {
    val lineage = sink.events.collect { case e: ContractValidationEvent => e }.last.lineage.get
    def table(location: String) = location.split('/').last
    (lineage.inputs.map(i => table(i.location)).toSet,
      lineage.columnLineage.filter(_.field.contains("v")).map(e => s"${table(e.source.location)}.${e.source.field} ${e.transformation.subtype}").toSet)
  }

  test("a write that uses a variable set from a declared table is checked and traced as if it held that query") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM src)")
    assert(writes("INSERT INTO out SELECT x") == List(2L))
    assert(lastLineage._1 == Set("src"))
    assert(lastLineage._2 == Set("src.id AGGREGATION"))
    assert(writes("INSERT INTO out SELECT k * 100 + x FROM more WHERE k = x") == List(202L))
    assert(lastLineage._1 == Set("src", "more"))
  }

  test("however a write uses the variable, it reads what the variable came from; a write that does not, does not") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM secret)")
    Seq("INSERT INTO out SELECT x", "INSERT INTO out SELECT session.x + 1", "INSERT INTO out SELECT IDENTIFIER('x')",
      "INSERT INTO out SELECT id FROM src WHERE id < x", "INSERT INTO out SELECT (SELECT max(k) + x FROM more)").foreach(readsSecret)
    assert(writes("INSERT INTO out SELECT id FROM src WHERE id = 1") == List(1L))
    assert(lastLineage._1 == Set("src"))
  }

  test("under a contract, a variable set from a table it does not name is refused where it is written, not where it is set") {
    strict = true
    try {
      run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM src)")
      assert(writes("INSERT INTO out SELECT x") == List(2L))
      assert(violations("INSERT INTO out SELECT 5") == List(ViolationType.MissingInput))
      run("SET VAR x = (SELECT max(id) FROM secret)")
      assert(violations("INSERT INTO out SELECT x + id FROM src") == List(ViolationType.UndeclaredInput))
      assert(intercept[ContractViolationException](run("INSERT INTO out SELECT x")).getMessage.contains(s"$root/secret"))
      assert(violations("BEGIN FOR r AS SELECT id FROM secret DO INSERT INTO out SELECT r.id + (SELECT max(id) FROM src); END FOR; END") == List(ViolationType.UndeclaredInput))
      assert(writes("BEGIN FOR r AS SELECT id FROM src DO INSERT INTO out SELECT r.id; END FOR; END") == List(1L, 2L))
    } finally strict = false
  }

  test("set again, a variable has only its new value's source") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM secret)", "SET VAR x = 7")
    assert(writes("INSERT INTO out SELECT x") == List(7L))
    assert(lastLineage._1.isEmpty)
    run("SET VAR x = (SELECT max(id) FROM secret)", "DECLARE OR REPLACE VARIABLE x BIGINT DEFAULT 8")
    assert(writes("INSERT INTO out SELECT x") == List(8L))
  }

  test("a statement that did not set it changes nothing: one only explained, one that failed, a DECLARE of a name that is taken") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM secret)", "EXPLAIN SET VAR x = 1")
    readsSecret("INSERT INTO out SELECT x")
    assert(Try(run("SET VAR x = (SELECT id FROM src)")).isFailure, "two rows")
    readsSecret("INSERT INTO out SELECT x")
    assert(Try(run("DECLARE VARIABLE x BIGINT DEFAULT 1")).isFailure)
    readsSecret("INSERT INTO out SELECT x")
  }

  test("a value is followed from variable to variable, and each of several set at once to its own column") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "DECLARE OR REPLACE VARIABLE y BIGINT", "SET VAR x = (SELECT max(id) FROM secret)", "SET VAR y = x")
    readsSecret("INSERT INTO out SELECT y")
    run("SET VAR y = 1", "SET VAR y = y + x")
    readsSecret("INSERT INTO out SELECT y")
    run("DECLARE OR REPLACE VARIABLE z BIGINT DEFAULT x + 1")
    readsSecret("INSERT INTO out SELECT z")

    run("SET VAR (x, y) = (SELECT max(id), min(amount) FROM src)")
    assert(writes("INSERT INTO out SELECT y") == List(10L))
    assert(lastLineage._2 == Set("src.amount AGGREGATION"))
    run("SET VAR x = y")
    writes("INSERT INTO out SELECT x")
    assert(lastLineage._2 == Set("src.amount AGGREGATION"))
    run("SET VAR x = y + (SELECT max(k) FROM more)")
    assert(writes("INSERT INTO out SELECT x") == List(12L))
    assert(lastLineage._1 == Set("src", "more"))
    assert(lastLineage._2.map(_.takeWhile(_ != ' ')) == Set("src.amount", "more.k"))
  }

  test("a value computed from a variable is told from a copy of it") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "DECLARE OR REPLACE VARIABLE y BIGINT", "SET VAR x = (SELECT id FROM src WHERE id = 1)")
    def lineageOf(value: String) = { run(s"INSERT INTO out SELECT $value"); lastLineage._2 }
    assert(lineageOf("x") == Set("src.id IDENTITY"))
    run("SET VAR y = x")
    assert(lineageOf("y") == Set("src.id IDENTITY"))
    run("SET VAR y = x * 2")
    assert(lineageOf("y") == Set("src.id TRANSFORMATION"))
    run("SET VAR x = y")
    assert(lineageOf("x") == Set("src.id TRANSFORMATION"))
  }

  test("beside a variable with a table's value, one without is just its value") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "DECLARE OR REPLACE VARIABLE y BIGINT DEFAULT 3", "SET VAR x = (SELECT max(id) FROM src)")
    assert(writes("INSERT INTO out SELECT x + y") == List(5L))
    assert(lastLineage._1 == Set("src"))
  }

  test("a DataFrame keeps the value a variable had when it was made, and so where that came from") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM secret)")
    val made = spark.sql("SELECT x AS v")
    run("SET VAR x = 1")
    made.write.mode("append").insertInto("out")
    assert(lastLineage._1 == Set("secret"))
    assert(writes("INSERT INTO out SELECT x") == List(1L))
    run("SET VAR x = 2") // seen, and nothing has used what it set
    made.write.mode("append").insertInto("out")
    assert(lastLineage._1 == Set("secret"))
  }

  test("a value is followed through a temporary view, and a write whose command holds its query apart") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM secret)", "CREATE OR REPLACE TEMPORARY VIEW using_x AS SELECT x AS v",
      "DECLARE OR REPLACE VARIABLE y BIGINT DEFAULT 1")
    readsSecret("INSERT INTO out SELECT v FROM using_x")
    readsSecret(s"CREATE TABLE made USING parquet LOCATION '$root/made' AS SELECT x + y AS v")
  }

  test("a value SELECT ... INTO gives is followed") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "EXECUTE IMMEDIATE 'SELECT max(id) FROM src' INTO x")
    assert(writes("INSERT INTO out SELECT x") == List(2L))
    assert(lastLineage._1 == Set("src"))
    run("EXECUTE IMMEDIATE 'SELECT max(id) FROM secret' INTO x")
    readsSecret("INSERT INTO out SELECT x")
  }

  test("a statement Spark runs with values in place of its variables is refused when one came from a table, and only then") {
    val losing = Seq("INSERT INTO out VALUES (x)", "INSERT INTO out SELECT col1 FROM VALUES (1L), (x + 1)", "EXECUTE IMMEDIATE 'INSERT INTO out SELECT ?' USING x",
      "EXECUTE IMMEDIATE 'INSERT INTO out SELECT ' || x", "EXECUTE IMMEDIATE 'INSERT INTO out SELECT :p' USING x + 1 AS p", "INSERT INTO out VALUES (IDENTIFIER('x'))", "INSERT INTO out SELECT (SELECT max(col1) FROM VALUES (x))")
    run("DECLARE OR REPLACE VARIABLE x BIGINT DEFAULT 5")
    losing.foreach(sql => assert(writes(sql).nonEmpty, sql))
    run("SET VAR x = (SELECT max(id) FROM src)")
    losing.foreach(sql => assert(violations(sql) == List(ViolationType.UnverifiableWrite), sql))
    val message = intercept[ContractViolationException](run("INSERT INTO out VALUES (x)")).getMessage
    assert(message.contains("VALUES uses a variable whose value came from a table") && message.contains("INSERT INTO t SELECT x"), message)
    assert(intercept[ContractViolationException](run(losing(3))).getMessage.contains("Write the statement out in place of EXECUTE IMMEDIATE"))
    // no variable of theirs
    assert(writes("INSERT INTO out VALUES (3)") == List(3L))
    assert(writes("EXECUTE IMMEDIATE 'INSERT INTO out SELECT x'") == List(2L))
  }

  test("a script's own variables are followed, and are gone with it") {
    assert(writes("BEGIN DECLARE d BIGINT DEFAULT 5; SET d = d + (SELECT max(id) FROM src); INSERT INTO out SELECT d; END") == List(7L))
    assert(lastLineage._1 == Set("src"))
    readsSecret("BEGIN DECLARE d BIGINT; SET d = (SELECT max(id) FROM secret); INSERT INTO out SELECT d; END")
    assert(writes("BEGIN DECLARE d BIGINT DEFAULT 6; INSERT INTO out SELECT d; END") == List(6L))
    assert(lastLineage._1.isEmpty)
  }

  test("a loop's row is followed to the loop's query") {
    assert(writes("BEGIN FOR r AS SELECT id FROM src DO INSERT INTO out SELECT r.id; END FOR; END") == List(1L, 2L))
    assert(lastLineage == ((Set("src"), Set("src.id IDENTITY"))))
    assert(writes("BEGIN FOR SELECT amount AS a FROM src WHERE id = 1 DO INSERT INTO out SELECT a; END FOR; END") == List(10L))
    readsSecret("BEGIN FOR r AS SELECT id FROM secret DO INSERT INTO out SELECT r.id; END FOR; END")
    readsSecret("BEGIN FOR SELECT named_struct('a', id) AS st FROM secret DO INSERT INTO out SELECT st.a; END FOR; END")
    readsSecret("BEGIN DECLARE d BIGINT; FOR r AS SELECT id FROM secret DO SET d = r.id; END FOR; INSERT INTO out SELECT d; END")
    assert(violations("BEGIN FOR r AS SELECT id FROM secret DO INSERT INTO out VALUES (r.id); END FOR; END") == List(ViolationType.UnverifiableWrite))
    // the loop reads it, and what the loop writes did not come from it
    assert(writes("BEGIN FOR r AS SELECT s FROM secret DO INSERT INTO out SELECT max(id) FROM src; END FOR; END") == List(2L))
  }

  test("only what a loop could have set is taken for a loop's row") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM src)")
    // a session's variable is the same one in a script
    assert(writes("BEGIN INSERT INTO out SELECT x; END") == List(2L))
    assert(lastLineage._1 == Set("src"))
    assert(writes("BEGIN SELECT id AS x FROM secret; SET session.x = 5; INSERT INTO out SELECT session.x; END") == List(5L))
    assert(lastLineage._1.isEmpty)
    assert(writes("BEGIN DECLARE d BIGINT DEFAULT 1; SELECT id AS d FROM secret; SET d = d + 1; INSERT INTO out SELECT d; END") == List(2L))
    assert(lastLineage._1.isEmpty)
    // and a loop's query can have its value from a variable alone
    run("SET VAR x = (SELECT max(id) FROM secret)")
    readsSecret("BEGIN FOR r AS SELECT x AS c DO INSERT INTO out SELECT r.c; END FOR; END")
  }

  test("a loop in a loop: what is written came from both queries, one of which used the other's row") {
    val nested = (outer: String) =>
      s"BEGIN FOR r AS SELECT id FROM $outer DO FOR t AS SELECT amount FROM src WHERE id = r.id OR r.id > 2 DO INSERT INTO out SELECT t.amount; END FOR; END FOR; END"
    assert(writes(nested("src")) == List(10L, 20L))
    readsSecret(nested("secret"))
  }

  test("a loop that adds to a variable keeps one source for each query, however often it runs") {
    val sums = "BEGIN DECLARE i, total BIGINT DEFAULT 0; WHILE i < 20 DO SET i = i + 1; " +
      "SET total = total + (SELECT max(id) FROM src WHERE id <= i); END WHILE; INSERT INTO out SELECT total; END"
    assert(writes(sums) == List(39L))
    assert(lastLineage._1 == Set("src"))
    val plan = sink.events.collect { case e: ContractValidationEvent => e }.last.lineage.get.plan.get
    assert(StructuralVerifier.collectReads(plan).size == 1)
  }

  test("a variable whose setting was not seen has no known source, nor has one that takes its value from it, and a write that uses either is refused") {
    run("DECLARE OR REPLACE VARIABLE x BIGINT DEFAULT 1", "DECLARE OR REPLACE VARIABLE y BIGINT DEFAULT 1")
    val sources = new SqlVariableSources(seesEveryUse = true)
    val List(x, y) = List("x", "y").map(name => spark.sql(s"SELECT $name").queryExecution.analyzed.expressions.flatMap(_.collect { case v: VariableReference => v }).head)
    def select(e: Expression) = Project(Seq(Alias(e, "v")()), OneRowRelation())
    def unfollowed(v: VariableReference) = { val plan = select(v.copy()); sources.observe(plan); refused(plan) }
    // Spark gives a variable a new definition each time it is set
    def once(set: LogicalPlan)(then: VariableReference) = { sources.observe(set); assert(SqlVariableSources.isFollowed(set)); then.copy(varDef = then.varDef.copy()) }
    def declare(name: String, default: Expression) =
      CreateVariable(Seq(ResolvedIdentifier(FakeSystemCatalog, Identifier.of(Array("session"), name))), DefaultValueExpression(default, "..."), replace = true)

    assert(unfollowed(x))
    val known = once(declare("y", Literal(1L)))(y)
    assert(!unfollowed(known))
    val copied = once(SetVariable(Seq(known.copy()), select(x.copy())))(known)
    assert(unfollowed(copied))
    assert(!unfollowed(once(SetVariable(Seq(copied.copy()), select(Literal(2L))))(copied)))
    assert(unfollowed(once(declare("y", Add(x.copy(), Literal(1L))))(copied)))
    val asked = LostVariables("VALUES", Seq(x.copy()), "")
    sources.observe(asked)
    assert(SqlVariables.refusal(asked).isDefined && !FailClosedCommands.isKnownSafe(asked))
  }

  test("once following a statement has failed, no write that uses a variable passes") {
    val sources = new SqlVariableSources(seesEveryUse = true)
    run("DECLARE OR REPLACE VARIABLE x BIGINT DEFAULT 1")
    sources.observe(CreateVariable(Seq(ResolvedIdentifier(FakeSystemCatalog, Identifier.of(Array("session"), "x"))), DefaultValueExpression(Literal(1L), "1"), replace = true))
    val x = spark.sql("SELECT x").queryExecution.analyzed.expressions.flatMap(_.collect { case v: VariableReference => v }).head
    def observed = { val plan = Project(Seq(Alias(x.copy(), "x")()), OneRowRelation()); sources.observe(plan); plan }
    assert(!refused(observed))
    // a query cannot change a variable; a statement that sets one can
    assert(Try(sources.observe(SqlVariableSourcesSpec.Broken())).isFailure && !refused(observed))
    assert(intercept[IllegalStateException](sources.observe(SetVariable(Seq(x.copy()), SqlVariableSourcesSpec.Broken()))).getMessage == "broken")
    assert(refused(observed))
  }

  test("a query of another script is no source of a loop's row, even with a column of the same name") {
    run("BEGIN FOR r AS SELECT id FROM secret DO SELECT 1; END FOR; END")
    assert(writes("BEGIN FOR r AS SELECT id FROM src WHERE id = 1 DO INSERT INTO out SELECT r.id; END FOR; END") == List(1L))
  }

  test("a dry run does not call a write ready that enforcement refuses for where its variable came from") {
    spark.stop()
    spark = session(_ => ())
    run("DECLARE OR REPLACE VARIABLE x BIGINT DEFAULT 1")
    def selfCheck(sql: String): (Option[String], List[String]) = {
      val write = spark.sessionState.executePlan(spark.sessionState.sqlParser.parsePlan(sql)).analyzed
      val dryRun = new TestNotificationSink
      // has not seen x declared, so cannot tell where its value came from
      val registry = new CheckpointRegistry(variables = Some(new SqlVariableSources(seesEveryUse = true)))
      new DryRunReporter(dryRun, JobInfo(), VerificationOptions(), registry = registry).check(write)
      val event = dryRun.events.collect { case e: ContractInferenceEvent => e }.last
      (event.selfCheck, event.selfCheckViolations.map(_.violationType))
    }
    assert(selfCheck("INSERT INTO out SELECT 1L") == ((Some("PASSED"), Nil)))
    assert(selfCheck("INSERT INTO out SELECT x") == ((Some("FAILED"), List("UNVERIFIABLE_WRITE"))))
  }

  test("where a use can go unseen, because the rule was not installed with ContractEnforcementRule.install, a variable gets no table's value") {
    spark.stop()
    spark = session(_.injectCheckRule(rule))
    run("DECLARE OR REPLACE VARIABLE x BIGINT DEFAULT 4")
    Seq("SET VAR x = (SELECT max(id) FROM src)", "EXECUTE IMMEDIATE 'SELECT max(id) FROM src' INTO x", "BEGIN DECLARE d BIGINT DEFAULT 1; END")
      .foreach(sql => assert(violations(sql) == List(ViolationType.UnverifiableWrite), sql))
    assert(intercept[ContractViolationException](run("SET VAR x = (SELECT max(id) FROM src)")).getMessage.contains("ContractEnforcementRule.install"))
    assert(writes("INSERT INTO out SELECT x") == List(4L))
  }

  test("a value is followed into an UPDATE, a DELETE and a MERGE") {
    spark.stop()
    spark = session(ContractEnforcementRule.install(_, rule), Delta)
    run("DECLARE OR REPLACE VARIABLE x BIGINT", "SET VAR x = (SELECT max(id) FROM secret)")
    def outOf(statement: String): Set[String] = { sink.clear(); run(statement); lastLineage._1 }
    assert(outOf(s"UPDATE delta_t SET v = x WHERE v = 1")("secret")) // Spark 4.1 finds no variable in an UPDATE of an Iceberg table
    for (t <- Seq("delta_t", "ice.db.t")) {
      assert(outOf(s"MERGE INTO $t t USING (SELECT id, x AS new FROM src) s ON t.v = s.id WHEN MATCHED THEN UPDATE SET v = s.new")("secret"), t)
      assert(outOf(s"DELETE FROM $t WHERE v < x")("secret"), t)
    }
  }
}

object SqlVariableSourcesSpec {
  /** A plan that cannot be looked at. */
  case class Broken() extends LeafNode {
    override def output: Seq[Attribute] = Nil
    override def innerChildren: Seq[QueryPlan[_]] = throw new IllegalStateException("broken")
  }
}
