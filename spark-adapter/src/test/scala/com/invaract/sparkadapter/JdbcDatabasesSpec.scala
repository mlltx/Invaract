// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.verification.{ContractViolationException, VerificationOptions, ViolationType}
import com.invaract.verification.openlineage.{DatasetId, OpenLineageNaming}
import org.apache.spark.sql.SparkSession

import java.nio.file.Files
import java.util.Properties

/** JDBC reads and writes against real PostgreSQL and MySQL servers (docs/connectors/jdbc.md): a table read or written
  * by `dbtable`, by a `query`, or through a JDBC catalog is one location, `jdbc:<connection URL>/<table>`, with the URL's
  * credentials left out, and OpenLineage names it as openlineage-spark does.
  *
  * The servers are CI's `jdbc-databases` job's service containers: `INVARACT_TEST_POSTGRES_URL` and
  * `INVARACT_TEST_MYSQL_URL` (a database named `sales` on each), with `INVARACT_TEST_JDBC_USER` and
  * `INVARACT_TEST_JDBC_PASSWORD`. A database whose URL is not set has its tests canceled.
  */
class JdbcDatabasesSpec extends ConnectorSpecBase {

  private val user = sys.env.getOrElse("INVARACT_TEST_JDBC_USER", "invaract")
  private val password = sys.env.getOrElse("INVARACT_TEST_JDBC_PASSWORD", "")

  /** One database: its URL, its driver, how a table in it is named, and its OpenLineage namespace. */
  private final case class Database(name: String, url: Option[String], driver: String, table: String => String, scheme: String) {
    def props: Properties = {
      val p = new Properties()
      p.setProperty("user", user)
      p.setProperty("password", password)
      p.setProperty("driver", driver)
      p
    }
    def location(t: String): String = s"jdbc:${url.get}/${table(t)}"
  }

  private val postgres = Database("PostgreSQL", sys.env.get("INVARACT_TEST_POSTGRES_URL"), "org.postgresql.Driver", t => s"public.$t", "postgres")
  private val mysql = Database("MySQL", sys.env.get("INVARACT_TEST_MYSQL_URL"), "com.mysql.cj.jdbc.Driver", identity, "mysql")

  /** Whether `v` names `location`. */
  private def names(v: com.invaract.verification.Violation, location: String) =
    (v.location.toList ++ v.actual :+ v.message).exists(_.contains(location))

  override def beforeAll(): Unit = {
    val builder = SparkSession.builder().master("local[2]").appName("JdbcDatabasesSpec")
      .config("spark.sql.warehouse.dir", Files.createTempDirectory("invaract-jdbc-db").resolve("warehouse").toString)
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
    val withCatalog = postgres.url.fold(builder)(url => builder
      .config("spark.sql.catalog.pg", "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog")
      .config("spark.sql.catalog.pg.url", url).config("spark.sql.catalog.pg.user", user)
      .config("spark.sql.catalog.pg.password", password).config("spark.sql.catalog.pg.driver", postgres.driver))
    spark = withCatalog.withExtensions(injectContractCheck).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  private def contract(inputs: List[String], output: String, outputFormat: String = "jdbc"): String =
    s"""id: jdbc_databases
       |version: "1.0.0"
       |${if (inputs.isEmpty) "" else "inputs:\n" + inputs.zipWithIndex.map { case (l, i) => s"""  - name: in$i\n    location: "$l"\n    format: jdbc""" }.mkString("\n")}
       |outputs:
       |  - name: out
       |    location: "$output"
       |    format: $outputFormat
       |""".stripMargin

  private val strict = VerificationOptions(rejectUndeclaredInputs = true)

  /** The `orders` table, with two rows, before each test that reads it. */
  private def seed(db: Database): Unit = df().write.mode("overwrite").jdbc(db.url.get, db.table("orders"), db.props)

  private def forEach(name: String)(body: Database => Unit): Unit =
    Seq(postgres, mysql).foreach(db => test(s"${db.name}: $name") {
      assume(db.url.isDefined, s"no ${db.name} server: set INVARACT_TEST_${db.name.toUpperCase}_URL")
      body(db)
    })

  forEach("PASS and FAIL: a write by dbtable, overwrite and append, to the table the contract declares and to another") { db =>
    withContract(contract(Nil, db.location("orders_out")))(df().write.mode("overwrite").jdbc(db.url.get, db.table("orders_out"), db.props))
    withContract(contract(Nil, db.location("orders_out")))(df().write.mode("append").jdbc(db.url.get, db.table("orders_out"), db.props))
    assert(spark.read.jdbc(db.url.get, db.table("orders_out"), db.props).count() == 4)
    val e = intercept[ContractViolationException](
      withContract(contract(Nil, db.location("orders_out")))(df().write.mode("append").jdbc(db.url.get, db.table("elsewhere"), db.props)))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputLocationMismatch))
    assert(e.getMessage.contains(db.location("elsewhere")) && !e.getMessage.contains(password))
  }

  forEach("a read by dbtable is the table a contract declares; another table is an undeclared input") { db =>
    seed(db)
    val out = Files.createTempDirectory("jdbc-db-read").resolve("out").toString
    withContract(contract(List(db.location("orders")), out, "parquet"), strict)(
      spark.read.jdbc(db.url.get, db.table("orders"), db.props).write.mode("overwrite").parquet(out))
    val e = intercept[ContractViolationException](withContract(contract(List(db.location("other")), out, "parquet"), strict)(
      spark.read.jdbc(db.url.get, db.table("orders"), db.props).write.mode("overwrite").parquet(out)))
    assert(e.result.violations.exists(v => v.violationType == ViolationType.UndeclaredInput && names(v, db.location("orders"))), e.result.violations)
  }

  forEach("a read by query is a read of each table the query reads, a WITH clause's and a subquery's included") { db =>
    seed(db)
    df().write.mode("overwrite").jdbc(db.url.get, db.table("customers"), db.props)
    val out = Files.createTempDirectory("jdbc-db-query").resolve("out").toString
    val query = s"with big as (select id, value from ${db.table("orders")} where value > 10) " +
      s"select b.id, b.value from big b where b.id in (select id from ${db.table("customers")})"
    def read = spark.read.format("jdbc").option("url", db.url.get).option("query", query).option("user", user)
      .option("password", password).option("driver", db.driver).load()
    withContract(contract(List(db.location("orders"), db.location("customers")), out, "parquet"), strict)(read.write.mode("overwrite").parquet(out))
    assert(read.count() == 1)
    val e = intercept[ContractViolationException](withContract(contract(List(db.location("orders")), out, "parquet"), strict)(
      read.write.mode("overwrite").parquet(out)))
    assert(e.result.violations.exists(v => v.violationType == ViolationType.UndeclaredInput && names(v, db.location("customers"))), e.result.violations)
    // the query's columns are the database's to compute: no column of a table is named as their source
    val translated = SparkPlanAdapter.translate(read.queryExecution.analyzed)
    val lineage = com.invaract.ir.Lineage.trace(translated.plan)
    assert(lineage.map(_.output.name) == List("id", "value") && lineage.forall(_.sources.isEmpty), lineage)
  }

  forEach("credentials in the connection URL are never in a location or a refusal; a contract names the table without them") { db =>
    val withCredentials = s"${db.url.get}?user=$user&password=$password"
    withContract(contract(Nil, db.location("orders_cred")))(df().write.mode("overwrite").jdbc(withCredentials, db.table("orders_cred"), new Properties() { setProperty("driver", db.driver) }))
    val e = intercept[ContractViolationException](withContract(contract(Nil, db.location("orders_cred")))(
      df().write.mode("overwrite").jdbc(withCredentials, db.table("other_cred"), new Properties() { setProperty("driver", db.driver) })))
    assert(!e.getMessage.contains(s"password=$password") && e.getMessage.contains(db.location("other_cred")))
  }

  forEach("OpenLineage names a table as openlineage-spark does: the server, and the database and table") { db =>
    // the server as the URL names it (host and port), the database the URL names, and the table
    val server = db.url.get.substring(db.url.get.indexOf("//") + 2).takeWhile(_ != '/')
    assert(OpenLineageNaming.dataset(db.location("orders")) == DatasetId(s"${db.scheme}://$server", s"sales.${db.table("orders")}"))
  }

  test("PostgreSQL: a table of a JDBC catalog is the same location as the table read or written by dbtable") {
    assume(postgres.url.isDefined, "no PostgreSQL server: set INVARACT_TEST_POSTGRES_URL")
    seed(postgres)
    spark.sql("CREATE TABLE IF NOT EXISTS pg.public.orders_v2 (id BIGINT, value BIGINT)")
    withContract(contract(List(postgres.location("orders")), postgres.location("orders_v2")), strict)(
      spark.sql("INSERT INTO pg.public.orders_v2 SELECT id, value FROM pg.public.orders"))
    assert(spark.read.jdbc(postgres.url.get, "public.orders_v2", postgres.props).count() == 2)
    val e = intercept[ContractViolationException](withContract(contract(List(postgres.location("orders")), postgres.location("elsewhere")), strict)(
      spark.sql("INSERT INTO pg.public.orders_v2 SELECT id, value FROM pg.public.orders")))
    assert(e.result.violations.map(_.violationType) == List(ViolationType.OutputLocationMismatch))
  }
}
