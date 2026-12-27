package com.invaract.sparkadapter

import com.invaract.ir
import com.invaract.verification.{ContractViolationException, ViolationType}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.Command

import java.io.File
import java.lang.reflect.Modifier
import java.nio.file.{Files, Path}
import java.util.jar.JarFile
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

/** The statements that are new in Spark 4, each run under a contract: those that change no data pass, those that could bring data to
  * an output unseen are refused, and a command nobody has judged fails the last test here.
  */
class Spark4StatementsSpec extends ConnectorSpecBase {
  private var dir: Path = _

  override def beforeAll(): Unit = {
    dir = Files.createTempDirectory("spark4-statements")
    spark = SparkSession.builder().master("local[1]").appName("Spark4StatementsSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", s"$dir/warehouse")
      // not Iceberg's SQL extension: its parser cannot create a SQL function that has a parameter
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.ice.type", "hadoop").config("spark.sql.catalog.ice.warehouse", s"$dir/ice")
      .withExtensions(injectContractCheck(_)).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    Seq(
      s"CREATE TABLE src (id BIGINT, name STRING) USING parquet LOCATION '$dir/src'",
      "INSERT INTO src VALUES (1, 'a'), (2, 'b')",
      s"CREATE TABLE secret (id BIGINT) USING parquet LOCATION '$dir/secret'",
      "INSERT INTO secret VALUES (9)",
      s"CREATE TABLE out (id BIGINT) USING parquet LOCATION '$dir/out'",
      "CREATE TABLE delta_t (id BIGINT, name STRING) USING delta",
      "CREATE TABLE ice.db.t (id BIGINT, name STRING) USING iceberg",
      "CREATE VIEW v AS SELECT * FROM src",
      "CREATE DATABASE other",
      "ALTER DATABASE other SET DBPROPERTIES ('a' = 'b')"
    ).foreach(spark.sql)
  }

  /** `src` may be read and `out` appended to; `secret` is not declared. */
  private def checked[T](body: => T): T =
    withContract(
      s"""id: spark4
         |version: "1.0.0"
         |inputs:
         |  - {name: src, location: $dir/src, schema: {fields: [{name: id, type: long}]}}
         |outputs:
         |  - {name: out, location: $dir/out, saveMode: append, schema: {fields: [{name: id, type: long}]}}
         |""".stripMargin,
      ContractEnforcementRule.DefaultOptions
    )(body)

  private def violations(statement: String): List[String] =
    intercept[ContractViolationException](checked(spark.sql(statement).collect())).result.violations.map(_.violationType).toList

  private def value(expression: String): Any = spark.sql(s"SELECT $expression").head().get(0)

  private def written: Set[Long] = spark.table("out").collect().map(_.getLong(0)).toSet

  test("statements that change no data pass") {
    checked {
      Seq(
        "ALTER TABLE delta_t ADD CONSTRAINT positive CHECK (id > 0)",
        "ALTER TABLE delta_t DROP CONSTRAINT positive",
        "ALTER TABLE delta_t CLUSTER BY (id)",
        "ALTER TABLE delta_t ALTER COLUMN name COMMENT 'a name'",
        "ALTER VIEW v WITH SCHEMA EVOLUTION",
        "ALTER DATABASE other UNSET DBPROPERTIES ('a')",
        "SHOW TABLE EXTENDED IN ice.db LIKE 't'",
        "SHOW PROCEDURES IN ice.system",
        "DESCRIBE PROCEDURE ice.system.rollback_to_snapshot",
        "DESCRIBE TABLE EXTENDED src AS JSON"
      ).foreach(spark.sql(_).collect())
    }
  }

  test("statements the table's own connector turns down are not refused by the contract first") {
    checked {
      Seq("ALTER TABLE ice.db.t ADD CONSTRAINT pk PRIMARY KEY (id)", "ALTER TABLE ice.db.t DEFAULT COLLATION UTF8_LCASE")
        .foreach(sql => assert(!Try(spark.sql(sql)).failed.toOption.exists(_.isInstanceOf[ContractViolationException]), sql))
    }
  }

  test("a table's default collation applies to columns added later: those it has are as they were") {
    val before = spark.table("src").schema
    checked(Try(spark.sql("ALTER TABLE src DEFAULT COLLATION UTF8_LCASE")))
    assert(spark.table("src").schema == before)
  }

  test("a session variable can be declared, set to a value that no table gave, used in a write, and dropped") {
    checked {
      spark.sql("DECLARE VARIABLE x BIGINT DEFAULT 1 + 2")
      spark.sql("SET VAR x = x + 10")
      spark.sql("SET VAR (x) = (SELECT n + x FROM VALUES (100L) AS t(n))")
      spark.sql("INSERT INTO out SELECT id + x FROM src")
      spark.sql("DROP TEMPORARY VARIABLE x")
    }
    assert(written == Set(114L, 115L))
  }

  test("a variable that would take its value from a table is refused, however it is set, and keeps the value it had") {
    spark.sql("DECLARE OR REPLACE VARIABLE x BIGINT DEFAULT 1")
    spark.sql("CREATE OR REPLACE TEMPORARY FUNCTION from_secret() RETURNS BIGINT RETURN (SELECT max(id) FROM secret)")
    Seq(
      "SET VAR x = (SELECT max(id) FROM secret)",
      "SET VAR (x) = (SELECT id FROM secret)",
      "SET VAR x = from_secret()",
      "SET VAR x = (SELECT max(id) FROM src)", // a declared input too: the write would not show what its column came from
      "EXECUTE IMMEDIATE 'SELECT max(id) FROM secret' INTO x"
    ).foreach { sql =>
      assert(violations(sql) == List(ViolationType.UnverifiableWrite), sql)
      assert(value("x") == 1L, sql)
    }
    val message = intercept[ContractViolationException](checked(spark.sql("SET VAR x = (SELECT max(id) FROM secret)"))).getMessage
    assert(message.contains("SET VARIABLE takes its value from a table"))
    assert(message.contains("Put the query in the write itself"))
  }

  test("Spark itself allows no query in a variable's default") {
    assert(Try(spark.sql("DECLARE VARIABLE y BIGINT DEFAULT (SELECT max(id) FROM secret)")).isFailure)
  }

  test("a script's FOR loop, which copies a table's rows into variables, is refused and writes nothing; so is a script's DECLARE") {
    val before = written
    Seq(
      "BEGIN FOR r AS SELECT id FROM secret DO INSERT INTO out VALUES (r.id); END FOR; END",
      "BEGIN DECLARE z BIGINT DEFAULT 7; INSERT INTO out SELECT id + z FROM src; END"
    ).foreach(sql => assert(violations(sql) == List(ViolationType.UnverifiableWrite), sql))
    assert(written == before)
    assert(intercept[ContractViolationException](checked(spark.sql("BEGIN DECLARE z INT; END").collect())).getMessage.contains("DECLARE VARIABLE outside a script is allowed"))
  }

  test("a script without variables is checked one statement at a time") {
    checked(spark.sql("BEGIN INSERT INTO out SELECT id FROM src; END").collect())
    assert(Set(1L, 2L).subsetOf(written))
    assert(violations("BEGIN INSERT INTO out SELECT s.id FROM src s JOIN secret t ON s.id < t.id; END") == List(ViolationType.UndeclaredInput))
  }

  test("a function written in SQL can be created, and a table it reads is an input of the write that calls it") {
    checked {
      spark.sql("CREATE FUNCTION plus_one(a BIGINT) RETURNS BIGINT RETURN a + 1")
      spark.sql("CREATE FUNCTION src_ids(a BIGINT) RETURNS TABLE(id BIGINT) RETURN SELECT id + a FROM src")
      spark.sql("CREATE FUNCTION secret_ids() RETURNS TABLE(id BIGINT) RETURN SELECT id FROM secret")
      spark.sql("CREATE FUNCTION secret_max() RETURNS BIGINT RETURN (SELECT max(id) FROM secret)")
      spark.sql("INSERT INTO out SELECT plus_one(id) + 500 FROM src")
      spark.sql("INSERT INTO out SELECT id FROM src_ids(700)")
    }
    assert(Set(502L, 503L, 701L, 702L).subsetOf(written))
    Seq(
      "INSERT INTO out SELECT secret_max() + id FROM src",
      "INSERT INTO out SELECT id FROM src WHERE id > secret_max()",
      "INSERT INTO out SELECT s.id FROM src s JOIN secret_ids() t ON s.id < t.id"
    ).foreach(sql => assert(violations(sql) == List(ViolationType.UndeclaredInput), sql))
  }

  test("a call of a function written in SQL is translated as what the function does") {
    def sources(query: String): (List[String], Set[String]) = {
      val translated = SparkPlanAdapter.translate(spark.sql(query).queryExecution.analyzed)
      (translated.diagnostics.map(_.nodeType).filterNot(_ == "SubqueryAlias").toList, ir.Lineage.trace(translated.plan).head.sources.map(_.toString))
    }
    spark.sql("CREATE OR REPLACE TEMPORARY FUNCTION plus_two(a BIGINT) RETURNS BIGINT RETURN a + 2")
    spark.sql("CREATE OR REPLACE TEMPORARY FUNCTION all_ids() RETURNS TABLE(n BIGINT) RETURN SELECT id FROM src")
    assert(sources("SELECT plus_two(id) AS n FROM src") == sources("SELECT id + 2 AS n FROM src"))
    assert(sources("SELECT n FROM all_ids()") == sources("SELECT id AS n FROM src"))
  }

  test("a declarative pipeline's statements, which produce tables, are refused") {
    Seq(
      "CREATE MATERIALIZED VIEW mv AS SELECT * FROM src",
      "CREATE STREAMING TABLE st",
      "CREATE STREAMING TABLE st AS SELECT * FROM STREAM src",
      "CREATE FLOW f AS INSERT INTO src BY NAME SELECT * FROM src"
    ).foreach(sql => assert(violations(sql) == List(ViolationType.UnverifiableWrite), sql))
  }

  /** Not on the safe list, each for a reason: it writes, replaces or deletes rows (most of these are translated or judged elsewhere,
    * and never reach the list), or its class alone does not say. New in Spark 4 among them: a declarative pipeline's `CREATE`
    * statements, and `CompoundBody`, a whole SQL script, whose statements are checked one at a time instead. A new Spark, Delta or Iceberg version's commands have to be put
    * here or on the list. */
  private val notKnownSafe: Set[String] = Map(
    "catalyst.plans.logical" -> List(
      "AlterColumnSyncIdentity", "AppendData", "CompoundBody", "CreateFlowCommand", "CreateMaterializedViewAsSelect",
      "CreateStreamingTable", "CreateStreamingTableAsSelect", "CreateTableAsSelect", "DeleteFromTable",
      "DeleteFromTableWithFilters", "DeltaMergeInto", "DropNamespace", "DropPartitions", "DropTable", "LoadData",
      "MergeIntoTable", "OverwriteByExpression", "OverwritePartitionsDynamic", "ReplaceData", "ReplaceTable",
      "ReplaceTableAsSelect", "TruncatePartition", "TruncateTable", "UpdateTable", "WriteDelta"
    ),
    "delta" -> List(
      "DeltaDynamicPartitionOverwriteCommand"
    ),
    "delta.commands" -> List(
      "CloneTableCommand", "ConvertToDeltaCommand", "CreateDeltaTableCommand", "DeleteCommand", "DeltaGenerateCommand",
      "DeltaInsertReplaceOnOrUsingCommand", "DeltaReorgTable", "DeltaReorgTableCommand", "MergeIntoCommand",
      "RestoreTableCommand", "TruncateDeltaTableCommand", "UpdateCommand", "WriteIntoDelta"
    ),
    "delta.commands.backfill" -> List(
      "RowTrackingBackfillCommand", "RowTrackingUnBackfillCommand"
    ),
    "execution.command" -> List(
      "AlterTableDropPartitionCommand", "CreateDataSourceTableAsSelectCommand", "DropDatabaseCommand", "DropTableCommand",
      "ExternalCommandExecutor", "InsertIntoDataSourceDirCommand", "LoadDataCommand", "TruncateTableCommand"
    ),
    "execution.datasources" -> List(
      "InsertIntoDataSourceCommand", "InsertIntoHadoopFsRelationCommand", "SaveIntoDataSourceCommand"
    ),
    "hive.execution" -> List(
      "CreateHiveTableAsSelectCommand", "InsertIntoHiveDirCommand", "InsertIntoHiveTable"
    )
  ).flatMap { case (in, commands) => commands.map(c => s"org.apache.spark.sql.$in.$c") }.toSet

  test("every command of this Spark, Delta and Iceberg is on the safe list, or here as one that is not") {
    val jars = System.getProperty("java.class.path").split(File.pathSeparator).map(new File(_))
      .filter(_.getName.matches("(spark-(catalyst|sql|hive|pipelines|avro)|delta-spark|iceberg-spark-runtime).*\\.jar") ).filterNot(_.getName.contains("tests"))
    assert(jars.length >= 4)
    val commands = jars.toSet.flatMap { jar: File =>
      Using.resource(new JarFile(jar))(_.entries.asScala.map(_.getName).filter(_.matches("(org/apache/spark/sql|io/delta)/.*\\.class")).toList)
    }.flatMap(name => Try(Class.forName(name.stripSuffix(".class").replace('/', '.'), false, getClass.getClassLoader)).toOption)
      .filter(c => classOf[Command].isAssignableFrom(c) && !Modifier.isAbstract(c.getModifiers)).map(_.getName)
    val unlisted = commands.filterNot(FailClosedCommands.isListed)
    assert((unlisted -- notKnownSafe).toList.sorted == Nil, "judge each: on FailClosedCommands' list, or in notKnownSafe here")
    assert((notKnownSafe -- unlisted).toList.sorted == Nil, "no longer there, or now on the list")
  }
}
