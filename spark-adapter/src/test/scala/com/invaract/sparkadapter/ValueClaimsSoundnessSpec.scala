// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import com.invaract.ir._
import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files
import scala.util.{Failure, Random, Success, Try}

/** What `PropertyAnalysis` claims of a query's columns, held to the rows Spark gives for it: queries made at random, over data chosen to
  * break a claim that is not always true (nulls everywhere, zeros, an empty table, text that grows when its case changes, two branches of
  * a union with their columns in another order). So are its claims that one column is at least another, and that some columns tell the rows
  * apart. A claim is a promise about every row (docs/STATIC_DATA_QUALITY_VERIFICATION.md), so one
  * row that breaks one is a failure, printed with its query and seed.
  *
  * `INVARACT_VALUE_CLAIMS_QUERIES` sets how many queries are tried, `INVARACT_VALUE_CLAIMS_SEED` where they start.
  */
class ValueClaimsSoundnessSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val dir = Files.createTempDirectory("invaract-value-claims").toString.replace('\\', '/')
  private var spark: SparkSession = _

  /** The tables: `a` and `b` have the same columns with what is trusted of `a`'s holding in it; `e` is empty. */
  private val columns = "i INT, j INT, l BIGINT, d DOUBLE, m DECIMAL(10,2), s STRING, t STRING, k STRING, f BOOLEAN, y DATE"
  private val trusted: Map[String, ColumnPropertyState] = Map(
    "i" -> ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0), lte = Some(9)))),
    "d" -> ColumnPropertyState(range = Some(Property.Range(gte = Some(0)))),
    "s" -> ColumnPropertyState(notNull = NullabilityFact.Proven, oneOf = Some(Property.OneOf(Set("ACTIVE", "INACTIVE"), "string")), patterns = Set("ACTIVE$")),
    "y" -> ColumnPropertyState(dates = Some(Property.Range(gte = Some(-1)))),
    "k" -> ColumnPropertyState(length = Some(Property.Length(exact = Some(2))))
  )
  private val trustedKeys: Map[String, Set[Set[String]]] = Map("l" -> Set(Set.empty), "j" -> Set(Set("i")))

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("ValueClaimsSoundnessSpec").config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1").config("spark.sql.crossJoin.enabled", "true").config("spark.sql.ansi.enabled", "false")
      // Spark 3.5's Parquet reader fails on a null in an IN list that is pushed down to it
      .config("spark.sql.parquet.filterPushdown", "false").config("spark.sql.codegen.wholeStage", "false")
      .config("spark.sql.warehouse.dir", s"$dir/warehouse").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    val rows = Map(
      "a" -> """(0, NULL, 0L, 0.0D, 0.00, 'ACTIVE', '7', 'ß1', true, date'2024-01-31'), (3, -2, 5L, 2.5D, -1.25, 'INACTIVE', 'x', 'ab', false, NULL),
               |(9, 4, NULL, NULL, NULL, 'ACTIVE', '', NULL, NULL, date'1969-12-31'), (3, 0, -7L, 0.004D, 12.34, 'ACTIVE', NULL, '  ', true, date'2024-02-01')""".stripMargin,
      "b" -> """(-5, 1, 3L, -0.5D, 1.00, 'OLD', '12', 'abc', false, date'2024-01-31'), (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
               |(3, 3, 3L, 3.0D, 3.00, 'ACTIVE', '2024-01-31', 'éé', true, date'2024-01-01'), (12, 7, 0L, 99.995D, -3.10, '', ' z ', 'ŉ', false, NULL)""".stripMargin
    )
    Seq("a", "b", "e").foreach { name =>
      spark.sql(s"CREATE TABLE $name ($columns) USING parquet")
      rows.get(name).foreach(r => spark.sql(s"INSERT INTO $name VALUES $r"))
    }
  }
  override def afterAll(): Unit = spark.stop()

  /** Makes a query, `depth` levels of subquery deep, whose columns are always `names`. */
  private class Queries(random: Random) {
    private def oneOf[A](xs: A*): A = xs(random.nextInt(xs.size))
    private val kinds = Map("i" -> "n", "j" -> "n", "l" -> "n", "d" -> "n", "m" -> "n", "s" -> "t", "t" -> "t", "k" -> "t", "f" -> "b", "y" -> "y")
    val names: List[String] = kinds.keys.toList.sorted

    private def column(kind: String, from: List[String]): String = s"${oneOf(from: _*)}${oneOf(names.filter(kinds(_) == kind): _*)}"

    def expression(kind: String, depth: Int, from: List[String]): String = {
      def n(d: Int = depth - 1) = expression("n", d, from)
      def t(d: Int = depth - 1) = expression("t", d, from)
      def same = expression(kind, depth - 1, from)
      if (depth <= 0) if (random.nextInt(4) == 0) literal(kind) else column(kind, from)
      else random.nextInt(10) match {
        case 0 => column(kind, from)
        case 9 => s"decode(${column(kind, from)}, ${literal(kind)}, $same, $same)"
        case 1 => s"CASE WHEN ${condition(depth - 1, from)} THEN $same WHEN ${condition(depth - 1, from)} THEN $same ${oneOf("", s"ELSE $same", "ELSE NULL")} END"
        case 2 => s"${oneOf("coalesce", "nvl", "ifnull")}($same, $same)"
        case 3 => s"if(${condition(depth - 1, from)}, $same, $same)"
        case 4 => s"nullif($same, $same)"
        case 5 if kind != "b" => s"${oneOf("greatest", "least")}($same, $same)"
        case _ => kind match {
          case "n" => random.nextInt(13) match {
            case 9     => s"${oneOf("sign", "sqrt", "exp", "signum")}(${column("n", from)})"
            case 10    => s"${oneOf("power", "pow", "pmod")}(${n()}, ${oneOf("2", "3", "0.5", "-2", "10")})"
            case 11    => oneOf(s"${oneOf("datediff", "date_diff")}(${expression("y", depth - 1, from)}, ${column("y", from)})",
              s"${oneOf("try_add", "try_subtract", "try_multiply", "try_divide")}(${n()}, ${n()})", s"size(split(${t()}, 'I'))", { val x = n(); s"($x * $x)" }, { val x = n(); s"($x - $x)" })
            case 12    => s"${oneOf("quarter", "dayofweek", "weekday", "dayofyear", "weekofyear")}(${expression("y", depth - 1, from)})"
            case 0 | 1 => s"(${n()} ${oneOf("+", "-", "*")} ${n()})"
            case 2     => s"(${n()} ${oneOf("/", "%", "*", "+")} ${oneOf("2", "4", "0", "-2", "0.5", "10D")})"
            case 3     => s"${oneOf("abs", "-", "ceil", "ceiling", "floor", "round")}(${n()})"
            case 4     => s"round(${n()}, ${oneOf("0", "1", "2", "-1")})"
            case 5     => s"${oneOf("length", "char_length", "len")}(${t()})"
            case 6     => s"${oneOf("cast", "try_cast")}(${oneOf(n(), t())} AS ${oneOf("INT", "BIGINT", "DOUBLE", "FLOAT", "DECIMAL(12,2)", "DECIMAL(4,1)", "TINYINT")})"
            case 7     => s"${oneOf("year", "month", "dayofmonth")}(${expression("y", depth - 1, from)})"
            case _     => s"(${n()} + ${literal("n")})"
          }
          case "t" => random.nextInt(11) match {
            case 8     => s"regexp_replace(${t()}, 'I', '${oneOf("", "xy")}')"
            case 9     => oneOf(s"initcap(${t()})", s"translate(${t()}, 'AC', 'x')", s"regexp_extract(${t()}, '(A)(C)', 1)")
            case 10    => s"date_format(${column("y", from)}, 'yyyy-MM-dd')"
            case 0 | 1 => s"${oneOf("upper", "lower", "ucase", "lcase", "trim", "ltrim", "rtrim", "reverse")}(${t()})"
            case 2     => s"concat(${t()}, ${t()})"
            case 3     => s"${oneOf("substring", "substr")}(${t()}, ${oneOf("1", "2", "-1", "0")}, ${oneOf("1", "2", "0")})"
            case 4     => s"${oneOf("lpad", "rpad")}(${t()}, ${oneOf("3", "0")}, ${oneOf("'0'", "''", "'xy'")})"
            case 5     => s"${oneOf("left", "right")}(${t()}, 2)"
            case 6     => s"cast(${oneOf(column("n", from), column("y", from), column("b", from), t())} AS STRING)"
            case _     => oneOf(s"md5(${t()})", s"sha2(${t()}, ${oneOf("256", "512", "5")})", s"replace(${t()}, 'A', '')")
          }
          case "b" => s"(${condition(depth - 1, from)})"
          case _   => oneOf(s"to_date(${t()})", s"(${expression("y", depth - 1, from)} ${oneOf("+", "-")} INTERVAL '${oneOf("1", "30", "0")}' DAY)", s"${oneOf("date_add", "date_sub")}(${expression("y", depth - 1, from)}, ${oneOf("1", "30", "0", "-5", s"${oneOf(from: _*)}i")})", s"cast(${t()} AS DATE)", s"last_day(${column("y", from)})")
        }
      }
    }

    def literal(kind: String): String = kind match {
      case "n" => oneOf("0", "1", "3", "-1", "2.50", "0.004D", "7L", "NULL")
      case "t" => oneOf("'ACTIVE'", "'INACTIVE'", "'x'", "''", "'ß'", "'7'", "NULL")
      case "b" => oneOf("true", "false", "NULL")
      case _   => oneOf("date'2024-01-31'", "date'2024-02-01'", "NULL")
    }

    def condition(depth: Int, from: List[String]): String = {
      val kind = oneOf("n", "n", "t", "t", "y", "b")
      def side = if (random.nextInt(3) == 0) expression(kind, depth - 1, from) else column(kind, from)
      random.nextInt(if (depth > 0) 14 else 8) match {
        case 12        => s"coalesce($side, ${literal(kind)}) ${oneOf("=", "<>", "<", ">=")} ${literal(kind)}"
        case 13        => s"if(${condition(depth - 1, from)}, ${oneOf("true", "false", "NULL", condition(depth - 1, from))}, ${oneOf("true", "false", condition(depth - 1, from))})"
        case 0         => s"$side IS ${oneOf("", "NOT ")}NULL"
        case 1         => s"$side ${oneOf("", "NOT ")}IN (${literal(kind)}, ${literal(kind)})"
        case 2         => s"$side <=> ${oneOf(literal(kind), side)}"
        case 3 | 4 | 5 => s"$side ${oneOf("=", "<>", "<", "<=", ">", ">=")} ${oneOf(literal(kind), literal(kind), side)}"
        case 6         => s"${literal(kind)} ${oneOf("=", "<", ">=")} $side"
        case 7 if random.nextBoolean() => oneOf(s"${column("t", from)} RLIKE '${oneOf("^A", "ACTIVE$", "^..$", "[0-9]")}'", s"regexp_like(${column("t", from)}, '^A')", s"array_contains(array(${literal(kind)}, ${literal(kind)}), ${column(kind, from)})",
          s"year(${column("y", from)}) ${oneOf("=", "<", ">=", "<=", ">")} ${oneOf("2024", "1969", "2023")}", s"${column("y", from)} ${oneOf("=", "<", ">=", "<=", ">")} ${oneOf("'2024-01-31'", "date'2024-02-01'", "'1970-01-01'")}",
          s"${column(kind, from)} IN (SELECT ${oneOf(names.filter(kinds(_) == kind): _*)} FROM b)")
        case 7         => oneOf(column("b", from), s"${column("n", from)} BETWEEN 0 AND 5", s"${column("t", from)} LIKE 'A%'",
          s"length(${column("t", from)}) ${oneOf("=", "<>", "<", "<=", ">", ">=")} ${oneOf("0", "1", "2", "2.5", "6")}")
        case 8 | 9     => s"(${condition(depth - 1, from)} ${oneOf("AND", "OR")} ${condition(depth - 1, from)})"
        case _         => s"NOT (${condition(depth - 1, from)})"
      }
    }

    private def select(depth: Int, from: List[String]): String =
      random.shuffle(names).map(c => s"${if (random.nextBoolean()) s"${oneOf(from: _*)}$c" else expression(kinds(c), depth, from)} AS $c").sortBy(_.reverse).mkString(", ")

    private def where(from: List[String]): String = if (random.nextInt(3) > 0) s" WHERE ${condition(2, from)}" else ""

    /** A query that writes what it also has a condition on. */
    private def reused(table: String): String = {
      val kind = oneOf("n", "t", "y")
      val c = oneOf(names.filter(kinds(_) == kind): _*)
      val e = expression(kind, 2, List("x."))
      val compared = oneOf(s"$e ${oneOf("=", "<", "<=", ">", ">=", "<>")} ${literal(kind)}", s"$e IS NOT NULL", s"$e IN (${literal(kind)}, ${literal(kind)})") + oneOf("", s" AND ${condition(1, List("x."))}")
      s"SELECT ${names.map(n => s"${if (n == c) e else s"x.$n"} AS $n").mkString(", ")} FROM $table x WHERE $compared"
    }

    /** One row for each value of some columns, or so it looks. */
    private def deduplicated(table: String): String = random.nextInt(4) match {
      case 0 => s"SELECT DISTINCT ${names.map(n => s"${if (n == "l" || n == "s") s"x.$n" else s"CAST(NULL AS ${Map("i" -> "INT", "j" -> "INT", "d" -> "DOUBLE", "m" -> "DECIMAL(10,2)", "f" -> "BOOLEAN", "y" -> "DATE").getOrElse(n, "STRING")})"} AS $n").mkString(", ")} FROM $table x"
      case n => s"SELECT ${names.mkString(", ")} FROM (SELECT x.*, ${oneOf("row_number()", "row_number()", "rank()")} OVER (PARTITION BY ${oneOf("x.s", "x.i", "x.i, x.s")} ORDER BY x.l) rn FROM $table x) WHERE rn ${oneOf("= 1", "= 1", "<= 1", "< 2", "<= 2", "= 2")}"
    }

    /** A join that finds a row by its key, or by what only looks like it: a value the row itself takes part in. */
    private def lookedUp: String = {
      def side = oneOf("x", "z")
      val value = oneOf(s"x.i + CASE WHEN $side.f THEN 0 ELSE 5 END", s"x.i + CASE WHEN $side.f THEN 0 ELSE 5 END", s"CASE WHEN $side.f THEN $side.i ELSE 5 END", s"if($side.i > $side.j, $side.i, 5)", s"$side.i + CAST($side.f AS INT)", s"coalesce($side.j, $side.i)")
      s"SELECT ${names.map("x." + _).mkString(", ")} FROM a x ${oneOf("JOIN", "LEFT JOIN")} a z ON z.l = $value"
    }

    /** The columns in one order, so that a union matches them, or now and then in another, cast to match. */
    def query(depth: Int): String = {
      def table = if (depth <= 0) oneOf("a", "a", "b", "e") else s"(${query(depth - 1)})"
      random.nextInt(if (depth <= 0) 2 else 14) match {
        case 13     => lookedUp
        case 9 | 10 => reused(table)
        case 11     => deduplicated(table)
        case 12     => s"$table ${oneOf("INTERSECT", "EXCEPT")} $table".split(" (?=INTERSECT|EXCEPT)").map(_.trim).map(p => p.split(" ", 2)).map {
            case Array(op, rest) if op == "INTERSECT" || op == "EXCEPT" => s"$op SELECT ${names.mkString(", ")} FROM $rest"
            case other                                                 => s"SELECT ${names.mkString(", ")} FROM ${other.mkString(" ")}"
          }.mkString(" ")
        case 0 | 1 => s"SELECT ${select(2, List("x."))} FROM $table x${where(List("x."))}"
        case 2 | 3 =>
          val join = oneOf("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN")
          s"SELECT ${select(1, List("x.", "z."))} FROM $table x $join $table z ON x.${oneOf("i", "j", "s")} = z.${oneOf("i", "j", "s")} AND ${condition(1, List("x.", "z."))}${where(List("x.", "z."))}"
        case 4 => s"SELECT ${names.map("x." + _).mkString(", ")} FROM $table x LEFT ${oneOf("SEMI", "ANTI")} JOIN $table z ON x.i = z.i AND ${condition(1, List("x.", "z."))}"
        case 5 =>
          def branch(order: List[String]) = s"SELECT ${names.zip(order).map { case (as, c) => s"$c AS $as" }.mkString(", ")} FROM $table u"
          s"SELECT * FROM (${branch(names)} UNION ${oneOf("ALL", "")} ${branch(swapped)})${oneOf("", s" WHERE ${condition(1, List(""))}")}"
        case 6 => grouped(table)
        case 7 =>
          val over = s"OVER (PARTITION BY x.${oneOf("s", "i")} ORDER BY x.${oneOf("l", "d")})"
          val made = Map("j" -> s"${oneOf("row_number()", "rank()", "count(x.j)", "lag(x.i)", "max(x.i)", "lead(x.i, 1, 0)", "lag(x.i, 2, x.j)", "ntile(2)")} $over",
            "d" -> s"${oneOf("sum(x.d)", "min(x.d)", "avg(x.d)", "percent_rank()", "cume_dist()", "nth_value(x.d, 2)")} $over")
          s"SELECT ${names.map(c => s"${made.getOrElse(c, s"x.$c")} AS $c").mkString(", ")} FROM $table x"
        case _ => s"SELECT ${names.map(c => s"${if (c == "j") "g.v" else "x." + c} AS $c").mkString(", ")} FROM $table x LATERAL VIEW ${oneOf("", "OUTER ")}explode(array(x.i, x.j)) g AS v LIMIT 5"
      }
    }

    /** `names` with columns of one type changing places. */
    private def swapped: List[String] = {
      val swaps = if (random.nextBoolean()) Map("i" -> "j", "j" -> "i", "s" -> "t", "t" -> "s") else Map("s" -> "k", "k" -> "s")
      names.map(c => swaps.getOrElse(c, c))
    }

    private def grouped(table: String): String = {
      val keys = oneOf(List("s"), List("i", "s"), Nil)
      def made(c: String) = kinds(c) match {
        case "n" if random.nextInt(4) == 0 => oneOf(s"${oneOf("stddev", "std")}(x.$c)", s"variance(x.$c)", s"try_sum(x.$c)", s"percentile_approx(x.$c, 0.5)", s"median(x.$c)", s"max_by(x.$c, x.i)", s"count(DISTINCT x.$c)", "count(*)")
        case "n" => s"${oneOf("sum", "min", "max", "avg", "count", "first")}(${oneOf(s"x.$c", "x.i", "x.d", expression("n", 1, List("x.")))})"
        case _   => s"${oneOf("min", "max", "first", "any_value")}(x.$c)"
      }
      val by = if (keys.isEmpty) "" else s" GROUP BY ${oneOf(keys.map("x." + _).mkString(", "), s"ROLLUP(${keys.map("x." + _).mkString(", ")})")}"
      val having = if (random.nextBoolean()) s" HAVING ${oneOf("count(*) > 1", "min(x.i) >= 3", "max(x.d) IS NOT NULL")}" else ""
      s"SELECT ${names.map(c => s"${if (keys.contains(c)) s"x.$c" else made(c)} AS $c").mkString(", ")} FROM $table x$by$having"
    }
  }

  private def broken(state: ColumnPropertyState, value: Any): Option[String] =
    if (value == null) { if (state.notNull == NullabilityFact.Proven) Some("not null") else None }
    else {
      val held = ConstantValues.canonical(value match { case d: java.sql.Date => d.toLocalDate.toString; case other => other })
      def number = held match { case n: BigDecimal => Some(n); case _ => None }
      if (state.notNull == NullabilityFact.Refuted) Some("always null")
      else if (state.values.exists(!_(held))) Some(s"one of ${state.values.get}")
      else if (state.excluded(held)) Some(s"none of ${state.excluded}")
      // a double's rounding is not what this is about
      else if (state.range.exists(r => number.exists(n => !r.contains(n) && !r.least.exists(b => (b - n).abs < 1e-9) && !r.greatest.exists(b => (b - n).abs < 1e-9)))) Some(state.range.toString)
      else if (state.dates.exists(r => value match { case d: java.sql.Date => !r.contains(BigDecimal(d.toLocalDate.toEpochDay)); case _ => false })) Some(s"dates ${state.dates}")
      else if (state.patterns.exists(p => held match { case s: String => java.util.regex.Pattern.compile(p).matcher(s).find() == false; case _ => false })) Some(s"matches ${state.patterns}")
      else if (state.length.exists(l => held match { case s: String => !l.contains(ConstantValues.lengthOf(s)); case _ => false })) Some(state.length.toString)
      else None
    }

  private def outOfOrder(left: Any, right: Any, strictly: Boolean): Boolean = {
    def number(v: Any) = v match {
      case d: java.sql.Date => Some(BigDecimal(d.toLocalDate.toEpochDay))
      case other            => ConstantValues.canonical(other) match { case n: BigDecimal => Some(n); case _ => None }
    }
    (number(left), number(right)) match {
      case (Some(l), Some(r)) => if (strictly) l < r - 1e-9 || l == r else l < r - 1e-9
      case _                  => false
    }
  }

  test("every claim about a column's values holds for every row Spark gives") {
    val count = sys.env.get("INVARACT_VALUE_CLAIMS_QUERIES").fold(150)(_.toInt)
    val start = sys.env.get("INVARACT_VALUE_CLAIMS_SEED").fold(20260101L)(_.toLong)
    var (tried, claims, failures) = (0, 0, List.empty[String])
    var (orders, keys) = (0, 0)
    (0 until count).foreach { n =>
      val sql = new Queries(new Random(start + n)).query(1 + n % 3)
      Try { val df = spark.sql(sql); (df, df.collect()) } match {
        case Failure(e) => info(s"seed ${start + n}: Spark fails on the query: ${e.toString.takeWhile(_ != '\n').take(200)}")
        case Success((df, rows)) =>
          tried += 1
          val plan = SparkPlanAdapter.translate(df.queryExecution.analyzed).plan
          val reads = PlanWalks.reads(plan).filter(_.catalog.flatMap(_.table).contains("a")).map(r => r.alias.getOrElse(r.dataset.location))
          val others = PlanWalks.reads(plan).filterNot(_.catalog.flatMap(_.table).contains("a")).map(r => r.alias.getOrElse(r.dataset.location)).toSet
          def ofReads[A](declared: Map[String, A]) = (for (scope <- reads.distinct if !others(scope); (c, a) <- declared) yield ColumnRef(c, Some(scope)) -> a).toMap
          val analysis = new PropertyAnalysis.Analysis(plan, ofReads(trusted), ofReads(trustedKeys))
          val names = df.columns.toList
          val states = analysis.columns(names)
          claims += states.count(s => s.notNull != NullabilityFact.Unknown || s.values.isDefined || s.range.isDefined || s.length.isDefined || s.excluded.nonEmpty)
          names.zip(states).zipWithIndex.foreach { case ((name, state), i) =>
            rows.iterator.flatMap((r: Row) => broken(state, r.get(i)).map(_ -> r.get(i))).take(1).foreach { case (claim, value) =>
              failures ::= s"seed ${start + n}: $name is claimed $claim, and is $value\n  $sql"
            }
          }
          for (kind <- List(Set("i", "j", "l", "d", "m"), Set("y")); left <- kind; right <- kind; strictly <- List(false, true) if analysis.proves(left, right, strictly)) {
            orders += 1
            rows.find(r => outOfOrder(r.getAs[Any](left), r.getAs[Any](right), strictly)).foreach(r =>
              failures ::= s"seed ${start + n}: $left is claimed ${if (strictly) "above" else "at least"} $right, in $r\n  $sql")
          }
          val some = new Random(start + n)
          (names.map(List(_)) ++ List.fill(6)(some.shuffle(names).take(2 + some.nextInt(3)))).foreach { of =>
            analysis.uniqueKey(of).foreach { key =>
              keys += 1
              val values = rows.toList.map(r => key.toList.map(r.getAs[Any](_))).filterNot(_.contains(null))
              if (!key.subsetOf(of.toSet) || (if (key.isEmpty) rows.length > 1 else values.distinct.size < values.size)) failures ::= s"seed ${start + n}: $key of $of is claimed unique, in ${rows.toList}\n  $sql"
            }
          }
      }
    }
    assert(failures.isEmpty, failures.reverse.take(12).mkString(s"${failures.size} claims broken:\n", "\n", ""))
    info(s"$tried queries, $claims columns with a claim, $orders orders of two columns, $keys keys")
    assert(orders > tried / 4 && keys > tried / 4, "nor claims of these two kinds made so rarely that they are not tried")
    assert(tried > count * 9 / 10 && claims > tried * 2, "the queries must be ones Spark runs, with something to claim")
  }
}

/** The reads of a plan. */
private object PlanWalks {
  def reads(plan: Plan): List[Read] = plan match {
    case r: Read => List(r)
    case other   => other.children.flatMap(reads)
  }
}
