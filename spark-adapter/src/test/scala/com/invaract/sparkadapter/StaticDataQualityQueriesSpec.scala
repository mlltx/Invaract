// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.contract.ContractParser
import com.invaract.ir.{DatasetRef, Write}
import com.invaract.verification.StaticDataQualityVerifier
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** One rule against one query, for the shapes a job's SQL takes: joins, subqueries, windows, dates, keys, and the many ways to write one condition.
  * `G`: the query guarantees the rule. `N`: it does not, and saying it did would be a false claim (or is a limit the user guide names). `V`: it
  * breaks it. The user guide's own examples are in `DataQualityExamplesPageSpec`. */
class StaticDataQualityQueriesSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val dir = Files.createTempDirectory("invaract-dq-queries").toString.replace('\\', '/')
  private lazy val spark = SparkSession.builder().master("local[2]").appName("StaticDataQualityQueriesSpec").config("spark.ui.enabled", "false")
    .config("spark.sql.ansi.enabled", "false").getOrCreate()

  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("""SELECT 1L order_id, 1L customer_id, 'OPEN' status, 'GBP' currency, 'GB' country, 'a@b.c' email, 'X1' coupon, '12' amount_text, 2 quantity,
      CAST(9.99 AS DECIMAL(10,2)) unit_price, 19.98D amount, 0.1D discount, DATE'2024-01-01' ordered_on, DATE'2024-01-03' shipped_on,
      TIMESTAMP'2024-01-01 10:00:00' created_at, named_struct('zip', '94107', 'city', 'SF') address, array('a', 'b') tags, true active""").write.parquet(s"$dir/orders")
    spark.sql("SELECT 1L customer_id, 'Ada' name, 'GB' country, 'GOLD' tier, 100.0D credit_limit").write.parquet(s"$dir/customers")
    spark.sql("SELECT 1L order_id, 3.0D amount, 'DONE' status").write.parquet(s"$dir/refunds")
    Seq("orders", "customers", "refunds").foreach(t => spark.read.parquet(s"$dir/$t").createOrReplaceTempView(t))
    spark.udf.register("f", (x: Double) => x)
    ()
  }
  override def afterAll(): Unit = spark.stop()

  private val (ge0, ge1, nn, un) = ("{ type: range, gte: 0 }", "{ type: range, gte: 1 }", "nullable: false", "{ type: unique }")
  private val (oc, no) = ("{ type: oneOf, values: [OPEN, CLOSED] }", "{ type: noneOf, values: [UNKNOWN, TEST] }")
  private val (cc, dd) = ("{ type: pattern, regex: '^[A-Z]{2}$' }", "{ type: range, gte: 2024-01-01 }")

  private val queries: List[(String, String, String, String)] = List(
    // subqueries, CTEs, set operations
    ("G", "amount", ge0, "WITH p AS (SELECT * FROM orders WHERE amount >= 0) SELECT amount FROM p"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= 0 INTERSECT SELECT amount FROM refunds"),
    ("G", "amount", ge0, "SELECT amount FROM orders INTERSECT SELECT amount FROM refunds WHERE amount >= 0"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= 0 EXCEPT SELECT amount FROM refunds"),
    ("N", "amount", ge0, "SELECT amount FROM orders EXCEPT SELECT amount FROM refunds WHERE amount >= 0"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= 0 UNION SELECT amount FROM refunds WHERE amount >= 0"),
    ("G", "amount", ge0, "SELECT amount FROM orders o WHERE amount >= 0 AND EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.order_id)"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= 0 AND order_id IN (SELECT order_id FROM refunds)"),
    ("G", "order_id", nn, "SELECT order_id FROM orders WHERE order_id IN (SELECT order_id FROM refunds)"),
    ("N", "order_id", nn, "SELECT order_id FROM orders WHERE order_id NOT IN (SELECT order_id FROM refunds)"),
    ("N", "x", nn, "SELECT (SELECT max(amount) FROM refunds r WHERE r.order_id = o.order_id) x FROM orders o"),
    ("G", "x", nn, "SELECT coalesce((SELECT max(amount) FROM refunds r WHERE r.order_id = o.order_id), 0) x FROM orders o"),
    // joins
    ("G", "customer_id", nn, "SELECT customer_id FROM orders JOIN customers USING (customer_id)"),
    ("G", "customer_id", nn, "SELECT customer_id FROM orders NATURAL JOIN customers"),
    ("N", "customer_id", nn, "SELECT customer_id FROM orders FULL OUTER JOIN customers USING (customer_id)"),
    ("G", "country", "{ type: equals, value: GB }", "SELECT o.country FROM orders o JOIN customers c ON o.country = c.country WHERE c.country = 'GB'"),
    ("G", "status", oc, "SELECT o.status FROM orders o JOIN (SELECT 'OPEN' s UNION ALL SELECT 'CLOSED') l ON o.status = l.s"),
    ("G", "amount", ge0, "SELECT o.amount FROM orders o LEFT SEMI JOIN customers c ON o.customer_id = c.customer_id AND o.amount >= 0"),
    ("N", "amount", ge0, "SELECT o.amount FROM orders o LEFT JOIN customers c ON o.customer_id = c.customer_id AND o.amount >= 0"),
    ("G", "amount", ge0, "SELECT o.amount FROM orders o CROSS JOIN customers c WHERE o.amount >= 0"),
    // one column bounded through another
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= discount AND discount >= 0"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount > discount AND discount BETWEEN 0 AND 1"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount = discount AND discount >= 0"),
    // the same expression filtered on and selected
    ("G", "status", oc, "SELECT upper(status) status FROM orders WHERE upper(status) IN ('OPEN', 'CLOSED')"),
    ("G", "country", "{ type: length, exact: 2 }", "SELECT trim(country) country FROM orders WHERE length(trim(country)) = 2"),
    ("G", "total", ge0, "SELECT quantity * unit_price total FROM orders WHERE quantity * unit_price >= 0"),
    ("G", "net", ge0, "SELECT amount - discount net FROM orders WHERE amount - discount >= 0"),
    ("G", "net", ge0, "SELECT amount - discount net FROM orders WHERE amount >= discount"),
    ("G", "amount", nn, "SELECT CAST(amount_text AS DOUBLE) amount FROM orders WHERE CAST(amount_text AS DOUBLE) IS NOT NULL"),
    // functions with a known range
    ("G", "x", "{ type: range, gte: 1, lte: 12 }", "SELECT month(ordered_on) x FROM orders"),
    ("G", "x", "{ type: range, gte: 1, lte: 31 }", "SELECT day(ordered_on) x FROM orders"),
    ("G", "x", "{ type: range, gte: 0, lte: 23 }", "SELECT hour(created_at) x FROM orders"),
    ("G", "x", "{ type: range, gte: 1, lte: 4 }", "SELECT quarter(ordered_on) x FROM orders"),
    ("G", "x", "{ type: range, gte: 1, lte: 7 }", "SELECT dayofweek(ordered_on) x FROM orders"),
    ("G", "x", ge0, "SELECT sqrt(abs(amount)) x FROM orders"),
    ("G", "x", ge0, "SELECT length(email) x FROM orders"),
    ("G", "x", "{ type: range, gte: -1, lte: 1 }", "SELECT sign(amount) x FROM orders"),
    ("G", "x", "{ type: range, gte: 0, lte: 1 }", "SELECT percent_rank() OVER (ORDER BY amount) x FROM orders"),
    ("G", "x", "{ type: range, gte: 1, lte: 4 }", "SELECT ntile(4) OVER (ORDER BY amount) x FROM orders"),
    ("G", "x", "{ type: range, gte: 0, lte: 9 }", "SELECT pmod(order_id, 10) x FROM orders"),
    ("G", "x", ge0, "SELECT stddev(amount) x FROM orders GROUP BY country"),
    ("G", "x", ge0, "SELECT count_if(amount > 0) x FROM orders GROUP BY country"),
    ("G", "x", ge0, "SELECT sum(CASE WHEN status = 'OPEN' THEN 1 ELSE 0 END) x FROM orders GROUP BY country"),
    ("G", "x", ge1, "SELECT sum(quantity) x FROM orders WHERE quantity >= 1 GROUP BY country"),
    ("G", "x", ge0, "SELECT percentile_approx(amount, 0.5) x FROM orders WHERE amount >= 0 GROUP BY country"),
    ("G", "x", ge0, "SELECT lag(amount) OVER (ORDER BY order_id) x FROM (SELECT * FROM orders WHERE amount >= 0)"),
    ("N", "x", nn, "SELECT lag(amount) OVER (ORDER BY order_id) x FROM (SELECT * FROM orders WHERE amount >= 0)"),
    ("G", "x", nn, "SELECT lag(amount, 1, 0D) OVER (ORDER BY order_id) x FROM (SELECT * FROM orders WHERE amount >= 0)"),
    ("G", "x", ge0, "SELECT amount / sum(amount) OVER (PARTITION BY country) x FROM orders WHERE amount >= 0"),
    ("N", "x", "{ type: length, exact: 10 }", "SELECT date_format(ordered_on, 'yyyy-MM-dd') x FROM orders"),
    ("G", "x", "{ type: length, max: 2 }", "SELECT left(country, 2) x FROM orders"),
    ("G", "x", "{ type: length, exact: 36 }", "SELECT uuid() x FROM orders"),
    ("G", "x", oc, "SELECT CASE status WHEN 'O' THEN 'OPEN' WHEN 'C' THEN 'CLOSED' ELSE 'OPEN' END x FROM orders"),
    ("G", "x", oc, "SELECT nvl2(shipped_on, 'CLOSED', 'OPEN') x FROM orders"),
    ("G", "x", oc, "SELECT decode(status, 'O', 'OPEN', 'C', 'CLOSED', 'OPEN') x FROM orders"),
    ("G", "x", oc, "SELECT if(shipped_on IS NULL, 'OPEN', 'CLOSED') x FROM orders"),
    ("G", "x", oc, "SELECT coalesce(CASE WHEN status IN ('OPEN','CLOSED') THEN status END, 'OPEN') x FROM orders"),
    ("G", "x", ge0, "SELECT amount * amount x FROM orders"),
    ("G", "x", ge0, "SELECT power(amount, 2) x FROM orders"),
    ("G", "x", ge0, "SELECT exp(amount) x FROM orders"),
    ("G", "x", ge0, "SELECT amount + 1 - 1 x FROM orders WHERE amount >= 0"),
    ("G", "x", ge0, "SELECT round(amount * 100) / 100 x FROM orders WHERE amount >= 0"),
    ("G", "x", ge0, "SELECT CAST(amount AS INT) x FROM orders WHERE amount >= 0 AND amount < 1000"),
    // conditions in other spellings
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= 0.0"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE 0 <= amount"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE abs(amount) = amount"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE coalesce(amount, -1) >= 0"),
    ("G", "amount", nn, "SELECT amount FROM orders WHERE coalesce(amount, -1) >= 0"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE if(amount >= 0, true, false)"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE CASE WHEN amount < 0 THEN false ELSE true END"),
    ("G", "status", oc, "SELECT status FROM orders WHERE status = 'OPEN' OR (status = 'CLOSED' AND amount > 0)"),
    ("G", "status", oc, "SELECT status FROM orders WHERE array_contains(array('OPEN', 'CLOSED'), status)"),
    ("G", "quantity", "{ type: range, gte: 1, lte: 5 }", "SELECT quantity FROM orders WHERE quantity IN (1, 3) OR quantity = 5"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= 0 AND (status = 'OPEN' OR country = 'GB')"),
    ("G", "email", nn, "SELECT email FROM orders WHERE email LIKE '%@%'"),
    ("G", "email", nn, "SELECT email FROM orders WHERE email <> ''"),
    ("G", "active", "{ type: equals, value: true }", "SELECT active FROM orders WHERE active"),
    ("G", "ordered_on", nn, "SELECT ordered_on FROM orders WHERE ordered_on >= '2024-01-01'"),
    ("N", "shipped_on", "{ type: fieldRange, gte: ordered_on }", "SELECT ordered_on, coalesce(shipped_on, ordered_on) shipped_on FROM orders WHERE shipped_on >= ordered_on OR shipped_on IS NULL"),
    ("G", "shipped_on", "{ type: fieldRange, gte: ordered_on }", "SELECT ordered_on, greatest(shipped_on, ordered_on) shipped_on FROM orders"),
    ("G", "last", "{ type: fieldRange, gte: first }", "SELECT min(ordered_on) first, max(ordered_on) last FROM orders GROUP BY country"),
    ("G", "last", "{ type: fieldRange, gte: first }", "SELECT min(amount) first, max(amount) last FROM orders GROUP BY country"),
    ("G", "due", "{ type: fieldRange, gt: ordered_on }", "SELECT ordered_on, date_add(ordered_on, 30) due FROM orders"),
    ("G", "gross", "{ type: fieldRange, gte: amount }", "SELECT amount, amount * 1.2D gross FROM orders WHERE amount >= 0"),
    ("G", "capped", "{ type: fieldRange, lte: amount }", "SELECT amount, least(amount, 100) capped FROM orders WHERE amount IS NOT NULL"),
    // unique
    ("G", "country", un, "SELECT country, count(*) n FROM orders GROUP BY country"),
    ("N", "n", un, "SELECT country, count(*) n FROM orders GROUP BY country"),
    ("G", "country", "{ type: unique, with: [status] }", "SELECT country, status, sum(amount) t FROM orders GROUP BY country, status"),
    ("N", "country", un, "SELECT country, status, sum(amount) t FROM orders GROUP BY country, status"),
    ("G", "order_id", un, "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY created_at DESC) rn FROM orders) WHERE rn = 1"),
    ("N", "order_id", un, "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY created_at DESC) rn FROM orders) WHERE rn <= 2"),
    ("N", "order_id", un, "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY order_id ORDER BY created_at DESC) rn FROM orders) WHERE rn = 1"),
    ("N", "order_id", un, "SELECT order_id FROM orders"),
    ("G", "order_id", un, "SELECT DISTINCT order_id FROM orders"),
    ("G", "customer_id", un, "SELECT o.customer_id, c.name FROM (SELECT DISTINCT customer_id FROM orders) o LEFT JOIN (SELECT customer_id, max(name) name FROM customers GROUP BY customer_id) c ON o.customer_id = c.customer_id"),
    ("N", "customer_id", un, "SELECT o.customer_id, c.name FROM (SELECT DISTINCT customer_id FROM orders) o LEFT JOIN customers c ON o.customer_id = c.customer_id"),
    ("N", "order_id", un, "SELECT o.order_id FROM (SELECT DISTINCT order_id FROM orders) o JOIN (SELECT DISTINCT customer_id FROM customers) c ON c.customer_id = o.order_id + CASE WHEN c.customer_id > 5 THEN 1 ELSE 0 END"),
    ("G", "order_id", un, "SELECT o.order_id FROM (SELECT DISTINCT order_id FROM orders) o JOIN (SELECT DISTINCT customer_id FROM customers) c ON c.customer_id = o.order_id + CASE WHEN o.order_id > 5 THEN 1 ELSE 0 END"),
    ("N", "country", un, "SELECT country FROM (SELECT DISTINCT country FROM orders) LATERAL VIEW explode(array(1,2)) t AS z"),
    ("N", "country", un, "SELECT DISTINCT country FROM orders UNION ALL SELECT DISTINCT country FROM customers"),
    ("G", "country", un, "SELECT country FROM orders UNION SELECT country FROM customers"),
    ("N", "country", un, "SELECT upper(country) country FROM orders GROUP BY country"),
    ("N", "country", un, "SELECT country, count(*) n FROM orders GROUP BY country WITH ROLLUP"),
    // pattern, noneOf, dates
    ("G", "country", cc, "SELECT country FROM orders WHERE country RLIKE '^[A-Z]{2}$'"),
    ("G", "country", cc, "SELECT CASE WHEN country = 'GB' THEN 'GB' ELSE 'US' END country FROM orders"),
    ("N", "country", cc, "SELECT country FROM orders"),
    ("V", "country", cc, "SELECT CASE WHEN country = 'GB' THEN 'GB' ELSE 'other' END country FROM orders"),
    ("G", "status", no, "SELECT status FROM orders WHERE status NOT IN ('UNKNOWN', 'TEST')"),
    ("G", "status", no, "SELECT status FROM orders WHERE status <> 'UNKNOWN' AND status <> 'TEST'"),
    ("N", "status", no, "SELECT status FROM orders WHERE status <> 'UNKNOWN'"),
    ("V", "status", no, "SELECT coalesce(status, 'UNKNOWN') status FROM orders"),
    ("G", "status", no, "SELECT nullif(nullif(status, 'UNKNOWN'), 'TEST') status FROM orders"),
    ("G", "ordered_on", dd, "SELECT ordered_on FROM orders WHERE ordered_on >= '2024-01-01'"),
    ("G", "ordered_on", dd, "SELECT ordered_on FROM orders WHERE ordered_on >= DATE'2024-06-01' AND ordered_on < DATE'2025-01-01'"),
    ("G", "ordered_on", dd, "SELECT ordered_on FROM orders WHERE year(ordered_on) >= 2024"),
    ("N", "ordered_on", dd, "SELECT ordered_on FROM orders WHERE ordered_on >= '2023-12-31'"),
    ("G", "ordered_on", dd, "SELECT greatest(ordered_on, DATE'2024-01-01') ordered_on FROM orders"),
    ("V", "ordered_on", dd, "SELECT coalesce(ordered_on, DATE'1900-01-01') ordered_on FROM orders"),
    ("G", "due", dd, "SELECT date_add(ordered_on, 30) due FROM orders WHERE ordered_on >= '2023-12-31'"),
    // rows picked by a window, other shapes
    ("G", "amount", ge0, "SELECT amount FROM (SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY created_at DESC) rn FROM orders WHERE amount >= 0) WHERE rn = 1"),
    ("G", "x", nn, "SELECT max(amount) x FROM orders WHERE amount IS NOT NULL GROUP BY country"),
    ("N", "x", nn, "SELECT max(amount) x FROM orders WHERE amount IS NOT NULL"),
    ("N", "country", nn, "SELECT country, count(*) n FROM orders WHERE country IS NOT NULL GROUP BY GROUPING SETS ((country), ())"),
    ("G", "amount", ge0, "SELECT amount FROM orders WHERE amount >= 0 ORDER BY amount LIMIT 10"),
    ("G", "amount", ge0, "SELECT amount FROM (SELECT * FROM orders WHERE amount >= 0) TABLESAMPLE (10 PERCENT)"),
    ("G", "zip", nn, "SELECT address.zip zip FROM orders WHERE address.zip IS NOT NULL"),
    ("G", "zip", "{ type: length, exact: 5 }", "SELECT address.zip zip FROM orders WHERE length(address.zip) = 5"),
    ("G", "tag", nn, "SELECT tag FROM orders LATERAL VIEW explode(tags) t AS tag WHERE tag IS NOT NULL"),
    ("G", "n", ge0, "SELECT size(tags) n FROM orders WHERE tags IS NOT NULL"),
    ("N", "x", ge0, "SELECT f(amount) x FROM orders WHERE amount >= 0"),
    ("N", "OPEN", ge0, "SELECT * FROM (SELECT country, status, amount FROM orders WHERE amount >= 0) PIVOT (sum(amount) FOR status IN ('OPEN', 'CLOSED'))"),
    ("N", "amount", "{ type: range, lte: 100 }", "SELECT amount FROM orders WHERE amount >= 0"),
    ("V", "status", oc, "SELECT CASE WHEN amount > 0 THEN 'OPEN' ELSE 'PENDING' END status FROM orders"),
    ("V", "amount", ge0, "SELECT -abs(amount) - 1 amount FROM orders"),
    ("V", "status", oc, "SELECT 'NEW' status FROM orders WHERE amount > 0"),
    ("V", "status", oc, "SELECT lower(status) status FROM orders WHERE status IN ('OPEN', 'CLOSED')"),
    // other spellings of a function
    ("G", "country", "{ type: length, exact: 2 }", "SELECT country FROM orders WHERE len(country) = 2"),
    ("G", "coupon", "{ type: length, max: 4 }", "SELECT substr(coupon, 1, 4) coupon FROM orders"),
    ("G", "status", oc, "SELECT ucase(status) status FROM orders WHERE ucase(status) IN ('OPEN', 'CLOSED')"),
    ("G", "country", cc, "SELECT country FROM orders WHERE regexp_like(country, '^[A-Z]{2}$')"),
    ("G", "x", ge0, "SELECT pow(amount, 2) x FROM orders"),
    ("G", "x", ge0, "SELECT std(amount) x FROM orders GROUP BY country"),
    ("G", "x", ge0, "SELECT date_diff(shipped_on, ordered_on) x FROM orders WHERE shipped_on >= ordered_on"),
    ("G", "due", dd, "SELECT ordered_on + INTERVAL '30' DAY due FROM orders WHERE ordered_on >= '2024-01-01'"),
    ("N", "due", dd, "SELECT ordered_on - INTERVAL '30' DAY due FROM orders WHERE ordered_on >= '2024-01-01'"),
    ("G", "x", ge0, "SELECT try_add(quantity, 1) x FROM orders WHERE quantity >= 0"),
    ("N", "x", nn, "SELECT try_add(quantity, 1) x FROM orders WHERE quantity >= 0"),
    // what a dialect of patterns or a null hides
    ("N", "email", "{ type: pattern, regex: '@' }", "SELECT email FROM orders WHERE email LIKE '%@%'"),
    ("N", "email", "{ type: pattern, regex: '@' }", "SELECT email FROM orders WHERE NOT (email RLIKE '@')")
  )

  private val meaning = Map("G" -> Set("Guaranteed"), "V" -> Set("Violated"), "N" -> Set("NotGuaranteed", "NotStaticallyVerifiable"))

  queries.foreach { case (expected, field, rule, sql) =>
    test(s"$expected: $field $rule: $sql") {
      val rows = spark.sql(sql)
      def inline(name: String, declared: String) = s"""{ name: $name, type: "${rows.schema(name).dataType.sql.toLowerCase.replace(":", ": ")}", $declared }"""
      // the others are declared too, as a key may name them; not one with fields of its own
      val others = rows.schema.fields.toList.filter(f => f.name != field && !f.dataType.sql.contains("STRUCT")).map(f => inline(f.name, "nullable: true"))
      val fields = inline(field, if (rule.startsWith("{")) s"nullable: true, constraints: [ $rule ]" else rule) :: others
      val contract = ContractParser.parse(
        s"""id: queries
           |version: "1.0.0"
           |outputs:
           |  - { name: o, location: $dir/out, schema: { fields: [ ${fields.mkString(", ")} ] } }
           |""".stripMargin)
      val plan = Write(DatasetRef(s"$dir/out"), SparkPlanAdapter.translate(rows.queryExecution.analyzed).plan, Some("parquet"), None)
      val verdicts = StaticDataQualityVerifier.verify(contract, plan).filter(_.field == field)
      assert(verdicts.size == 1 && meaning(expected)(verdicts.head.verdict.toString), s"${verdicts}\n$plan")
    }
  }
}
