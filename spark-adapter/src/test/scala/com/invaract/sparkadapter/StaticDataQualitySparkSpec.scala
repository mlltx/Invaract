// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.ir.{DatasetRef, Write}
import com.invaract.verification.StaticDataQualityVerifier
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** The verdict on one constraint for each kind of everyday query, planned by Spark itself: what a job is written with (`amount >= 0` on a
  * double column) is not what its plan holds (a comparison with a cast), and only the plan is checked.
  * `ValueClaimsSoundnessSpec` holds the analysis to the rows random queries give. */
class StaticDataQualitySparkSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val dir = Files.createTempDirectory("invaract-static-dq").toString.replace('\\', '/')
  private lazy val spark = SparkSession.builder().master("local[2]").appName("StaticDataQualitySparkSpec").config("spark.ui.enabled", "false")
    .config("spark.sql.ansi.enabled", "false").getOrCreate()

  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("ERROR")
    q("select 1L id, 5.0D amount, 'ACTIVE' status, 'ab' code, 3 qty, '7' txt, cast(1 as decimal(10,2)) price, date'2024-01-01' d1, date'2024-02-01' d2, 'x' Region")
      .write.parquet(s"$dir/a")
    q("select 1L id, 5.0D amount, 'ACTIVE' status, 'ab' code, 3 qty, 'z' txt").write.parquet(s"$dir/b")
    Seq("a", "b").foreach(t => read(t).createOrReplaceTempView(t))
    spark.udf.register("f", (x: Double) => x)
  }
  override def afterAll(): Unit = spark.stop()

  private def q(sql: String): DataFrame = spark.sql(sql)
  private def read(table: String): DataFrame = spark.read.parquet(s"$dir/$table")

  private val G = "Guaranteed"
  private val N = "NotGuaranteed"
  private val V = "Violated"
  private val U = "NotStaticallyVerifiable"
  private val (ge0, b100) = ("{ type: range, gte: 0 }", "{ type: range, gte: 0, lte: 100 }")
  private val (act, ai) = ("{ type: equals, value: ACTIVE }", "{ type: oneOf, values: [ACTIVE, INACTIVE] }")
  private val aAmt = "{ name: amount, type: double, constraints: [ { type: range, gte: 0 } ] }"
  private val aSt = "{ name: status, type: string, constraints: [ { type: oneOf, values: [ACTIVE, INACTIVE] } ] }"
  private val aId = "{ name: id, type: long, required: true }"
  private val aTxt = "{ name: txt, type: string, required: true }"

  /** A test that `df`'s column `field` gets the verdict `expected`: on `constraint`, or on `nullable: false` with none. `inA` and `inB` are
    * the fields the contract declares of the two inputs. */
  private def check(what: String, expected: String, df: => DataFrame, field: String, fieldType: String, constraint: String, inA: String = "", notNull: Boolean = false, inB: String = ""): Unit =
    test(s"$what: $expected") {
      val constraints = if (constraint.isEmpty) "" else s", constraints: [$constraint]"
      val contract = ContractParser.parse(
        s"""id: static_dq
           |version: "1.0.0"
           |inputs:
           |  - { name: a, location: $dir/a, schema: { fields: [ $inA ] } }
           |  - { name: b, location: $dir/b, schema: { fields: [ $inB ] } }
           |outputs:
           |  - { name: o, location: $dir/out, schema: { fields: [ { name: $field, type: "$fieldType", required: $notNull, nullable: ${!notNull}$constraints } ] } }
           |""".stripMargin)
      val plan = Write(DatasetRef(s"$dir/out"), SparkPlanAdapter.translate(df.queryExecution.analyzed).plan, Some("parquet"), None)
      assert(StaticDataQualityVerifier.verify(contract, plan).map(_.verdict.toString) == List(expected), plan)
    }

  check("cast(str as int) of a not-null string is NOT NULL", N, q("select cast(txt as int) x from a"), "x", "integer", "", aTxt, true)
  check("try_cast NOT NULL", N, q("select try_cast(txt as int) x from a"), "x", "integer", "", aTxt, true)
  check("nullif(id, 1) NOT NULL", N, q("select nullif(id, 1L) x from a"), "x", "long", "", aId, true)
  check("id / 0 NOT NULL", N, q("select id / id x from a"), "x", "double", "", aId, true)
  check("id % id NOT NULL", N, q("select id % id x from a"), "x", "long", "", aId, true)
  check("to_date(txt) NOT NULL", N, q("select to_date(txt) x from a"), "x", "date", "", aTxt, true)
  check("get_json_object NOT NULL", N, q("select get_json_object(txt, '$.a') x from a"), "x", "string", "", aTxt, true)
  check("union, columns swapped, by name through a select", N, q("select x from (select amount x, qty y from a union all select qty, amount from b)"), "x", "double", ge0, aAmt)
  check("union, 2nd branch unconstrained, other name, outer select", N, q("select x from (select amount x from a union all select qty z from b)"), "x", "double", ge0, aAmt)
  check("same alias t over two inputs", N, q("select amount from (select t.amount from a t) union all select amount from (select t.amount from b t)"), "amount", "double", ge0, aAmt)
  check("same alias t, b first", N, q("select amount from (select t.amount from b t) union all select amount from (select t.amount from a t)"), "amount", "double", ge0, aAmt)
  check("upper case can lengthen a text", N, q("select upper(code) x from a"), "x", "string", "{ type: length, exact: 2 }", "{ name: code, type: string, constraints: [ { type: length, exact: 2 } ] }")
  check("oneOf axiom then = ACTIVE, required equals ACTIVE", G, q("select status from a where status = 'ACTIVE'"), "status", "string", act, aSt)
  check("filter >= 0 against 0..100 is unproven not broken", N, q("select amount from a where amount >= 0D"), "amount", "double", b100)
  check("filter IN with a NULL in the list", G, q("select status from a where status in ('ACTIVE', null)"), "status", "string", ai)
  check("filter status IN 3 values vs 2: unproven", N, q("select status from a where status in ('ACTIVE','INACTIVE','OLD')"), "status", "string", ai)
  check("oneOf axiom, filter <>, required equals", G, q("select status from a where status <> 'INACTIVE'"), "status", "string", act, aSt)
  check("decimal literal 5.00 equals 5", G, q("select cast(5 as decimal(10,2)) x from a"), "x", "decimal(10,2)", "{ type: equals, value: 5 }")
  check("decimal literal 5.00BD equals 5", G, q("select 5.00BD x from a"), "x", "decimal(3,2)", "{ type: equals, value: 5 }")
  check("bigint literal 5 equals 5", G, q("select 5L x from a"), "x", "long", "{ type: equals, value: 5 }")
  check("date literal equals", G, q("select date'2024-01-01' x from a"), "x", "date", "{ type: equals, value: '2024-01-01' }")
  check("a literal outside the set", V, q("select 'BAD' x from a"), "x", "string", ai)
  check("a CASE that writes a value outside", V, q("select case when id > 1 then 'ACTIVE' else 'UNKNOWN' end x from a"), "x", "string", ai)
  check("a CASE that writes a bad value, else column", V, q("select case when id > 1 then 'UNKNOWN' else status end x from a"), "x", "string", ai, aSt)
  check("coalesce(status,'UNKNOWN')", V, q("select coalesce(status, 'UNKNOWN') x from a"), "x", "string", ai, aSt)
  check("filter < 0 against >= 0", V, q("select amount from a where amount < 0D"), "amount", "double", ge0)
  check("negated axiom", V, q("select -amount amount from a"), "amount", "double", ge0, aAmt)
  check("copy of an input, no transformation", G, read("a"), "amount", "double", ge0, aAmt)
  check("DataFrame filter last, no axiom", G, read("a").filter("amount >= 0"), "amount", "double", ge0)
  check("DataFrame select then filter", G, read("a").select("id", "amount").filter("amount >= 0"), "amount", "double", ge0)
  check("SQL amount >= 0 on a double column", G, q("select amount from a where amount >= 0"), "amount", "double", ge0)
  check("price >= 0 on a decimal column", G, q("select price from a where price >= 0"), "price", "decimal(10,2)", ge0)
  check("qty between 1 and 5", G, q("select qty from a where qty between 1 and 5"), "qty", "integer", "{ type: range, gte: 1, lte: 5 }")
  check("qty in (1,2) as a range", G, q("select qty from a where qty in (1,2)"), "qty", "integer", "{ type: range, gte: 1, lte: 5 }")
  check("qty > 0 means >= 1", G, q("select qty from a where qty > 0"), "qty", "integer", "{ type: range, gte: 1 }")
  check("filter amount > 0 proves NOT NULL", G, q("select amount from a where amount > 0D"), "amount", "double", "", "", true)
  check("filter is not null", G, q("select id from a where id is not null"), "id", "long", "", "", true)
  check("inner join key NOT NULL", G, q("select a.id from a join b on a.id = b.id"), "id", "long", "", "", true)
  check("left join key right NOT NULL", N, q("select b.id from a left join b on a.id = b.id"), "id", "long", "", "", true, aId)
  check("left join keeps b.amount >= 0 (or null)", G, q("select b.amount from a left join b on a.id = b.id"), "amount", "double", ge0, "", false, aAmt)
  check("filter on a joined column", G, q("select a.amount from a join b on a.id = b.id where a.amount >= 0"), "amount", "double", ge0)
  check("count(*) NOT NULL", G, q("select status, count(*) n from a group by status"), "n", "long", "", "", true)
  check("count(*) >= 0", G, q("select status, count(*) n from a group by status"), "n", "long", ge0)
  check("sum(amount) >= 0", G, q("select status, sum(amount) n from a group by status"), "n", "double", ge0, aAmt)
  check("max(amount) 0..", G, q("select status, max(amount) n from a group by status"), "n", "double", ge0, aAmt)
  check("row_number >= 1", G, q("select row_number() over (partition by id order by qty) n from a"), "n", "integer", "{ type: range, gte: 1 }")
  check("greatest(amount, 0)", G, q("select greatest(amount, 0D) x from a"), "x", "double", ge0)
  check("least(greatest(amount,0),100)", G, q("select least(greatest(amount, 0D), 100D) x from a"), "x", "double", b100)
  check("coalesce(amount,0) keeps >= 0", G, q("select coalesce(amount, 0) x from a"), "x", "double", ge0, aAmt)
  check("nvl(amount,0) keeps >= 0", G, q("select nvl(amount, 0) x from a"), "x", "double", ge0, aAmt)
  check("nvl(id,0) NOT NULL", G, q("select nvl(id, 0L) x from a"), "x", "long", "", "", true)
  check("CASE without ELSE, both good", G, q("select case when id>1 then 'ACTIVE' when id<0 then 'INACTIVE' end x from a"), "x", "string", ai)
  check("CASE ELSE NULL", G, q("select case when id>1 then 'ACTIVE' else null end x from a"), "x", "string", ai)
  check("clamp, 0 literal on double", G, q("select case when amount < 0 then 0 else amount end x from a"), "x", "double", ge0)
  check("amount * 2", G, q("select amount * 2 x from a"), "x", "double", ge0, aAmt)
  check("amount * qty, both >= 0", G, q("select amount * qty x from a"), "x", "double", ge0, aAmt + ", { name: qty, type: integer, constraints: [ { type: range, gte: 0 } ] }")
  check("cast(amount as decimal(18,2)) >= 0", G, q("select cast(amount as decimal(18,2)) x from a"), "x", "decimal(18,2)", ge0, aAmt)
  check("explode keeps the other columns", G, q("select amount, e from a lateral view explode(array(1,2)) t as e"), "amount", "double", ge0, aAmt)
  check("distinct keeps", G, q("select distinct amount from a"), "amount", "double", ge0, aAmt)
  check("dropDuplicates keeps", G, spark.table("a").dropDuplicates("id"), "amount", "double", ge0, aAmt)
  check("field name case: region vs Region", G, q("select Region from a where Region = 'x'"), "region", "string", "{ type: equals, value: x }")
  check("substring(code,1,2) max 2", G, q("select substring(code,1,2) x from a"), "x", "string", "{ type: length, max: 2 }")
  check("d2 >= d1 by filter", G, q("select d1, d2 from a where d2 >= d1"), "d2", "date", "{ type: fieldRange, gte: d1 }")
  check("udf", U, q("select f(amount) x from a"), "x", "double", ge0, aAmt)
  check("a scalar subquery with no row is null", N, q("select (select id from b limit 1) x from a"), "x", "long", "", "", true, aId)
  check("a filter by another column, over a CASE that writes a value outside", N, q("select x from (select case when id > 1 then 'UNKNOWN' else status end x, qty from a) where qty > 0"), "x", "string", ai, aSt)
  check("a rollup's key is null in its subtotals", N, q("select id, count(*) from a group by rollup(id)"), "id", "long", "", aId, true)
  check("lpad to a fixed length", G, q("select lpad(cast(id as string), 10, '0') x from a"), "x", "string", "{ type: length, exact: 10 }")
  check("a hash of a fixed length", G, q("select sha2(txt, 256) x from a"), "x", "string", "{ type: length, exact: 64 }")
}
