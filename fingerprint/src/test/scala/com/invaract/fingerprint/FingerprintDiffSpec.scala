// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import scala.util.Random

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** What changed between two runs (`FingerprintDiff`, docs/FINGERPRINT_CHANGE_REPORTS.md): the right place, the right
  * kind, nothing else. */
class FingerprintDiffSpec extends AnyFunSuite {

  private val q = "s3://lake/orders"
  private def col(name: String, scope: String = q) = ColumnReference(ColumnRef(name, Some(scope)))
  private def dec(s: String) = Literal(BigDecimal(s), "decimal")

  private case class Job(
    rate: String = "0.9",
    status: String = "paid",
    extraCondition: Boolean = false,
    code: String = "jvm:aaa",
    columns: List[(String, Expr)] = Nil,
    format: String = "parquet",
    source: String = q,
    join: JoinType = JoinType.Inner,
    groupKeys: List[String] = Nil,
    intermediate: String = "1",
    readCatalog: Option[CatalogIdentity] = None,
    writeCatalog: Option[CatalogIdentity] = None
  ) {
    def plan: Plan = {
      val read = Read(DatasetRef(source), catalog = readCatalog)
      def c(n: String) = col(n, source)
      val condition = Comparison("=", c("status"), Literal(status, "string"))
      val joined = Join(read, Read(DatasetRef("s3://lake/customers")), join, Some(Comparison("=", c("cid"), col("id", "s3://lake/customers"))))
      val staged = Project(joined, List(NamedExpr("tmp", Arithmetic("+", List(c("qty"), Literal(intermediate.toInt, "integer")))), NamedExpr("status", c("status")),
        NamedExpr("source", c("source")), NamedExpr("id", c("id")), NamedExpr("amount", c("amount")), NamedExpr("email", c("email"))))
      val filtered = Filter(staged, if (extraCondition) BooleanExpr("AND", List(condition, Comparison("<", ColumnReference(ColumnRef("tmp", None)), Literal(10, "integer"))))
        else condition)
      val projected = Project(filtered, List(
        NamedExpr("id", c("id")),
        NamedExpr("revenue", Arithmetic("*", List(c("amount"), dec(rate)))),
        NamedExpr("email_norm", UDF(Some("normalize_email"), List(c("email")), Some("ScalaUDF"), Some(code))),
        NamedExpr("score", UDF(Some("score"), List(c("amount")), Some("PythonUDF")))
      ) ++ columns.map { case (n, e) => NamedExpr(n, e) })
      val grouped = if (groupKeys.isEmpty) projected else Aggregate(projected, groupKeys.map(k => ColumnReference(ColumnRef(k, None))),
        List(NamedExpr("total", AggregateCall("SUM", ColumnReference(ColumnRef("revenue", None))))))
      Write(DatasetRef("s3://lake/gold/orders_daily"), grouped, Some(format), Some("overwrite"), writeCatalog)
    }
    def fp(policy: LiteralPolicy = LiteralPolicy.Numeric, settings: Set[String] = Set("evalMode=LEGACY"), manifest: Boolean = true): TransformationFingerprint =
      TransformationFingerprinter.fingerprint(plan, None, Some(settings), if (manifest) Some(policy) else None)
  }

  private def diff(before: Job, after: Job): ChangeReport = FingerprintDiff.diff(before.fp(), after.fp())

  test("the same job: unchanged, and the report says what it compared") {
    val r = diff(Job(), Job())
    assert(!r.changed && r.severity == Severity.Unchanged)
    assert(r.columns.isEmpty && r.rows.isEmpty && r.functions.isEmpty && r.datasets.isEmpty && r.upgrade.isEmpty && r.notes.isEmpty)
    assert(r.unchangedColumns == List("email_norm", "id", "revenue", "score"))
    assert(r.unidentified == List("score (PythonUDF)"))
    assert(r.levels.forall(!_._2))
    assert(r.render("orders_daily").startsWith("orders_daily: UNCHANGED\n  fingerprint version 6 on both sides\n"))
  }

  test("a column computed differently: that column, the expression before and after, nothing else") {
    val r = diff(Job(), Job(rate = "0.95"))
    assert(r.severity == Severity.ValueChanged)
    assert(r.columns == List(ColumnChange("revenue", ColumnChangeKind.ValueChanged,
      List(Edit(List("column revenue"), Some("orders.amount * 0.9"), Some("orders.amount * 0.95"), Some("Arithmetic"))))))
    assert(r.rows.isEmpty, "the rows are the same")
    assert(r.levels.toMap == Map("logic" -> true, "equivalent" -> true, "code" -> true, "configuration" -> false, "overall" -> true))
    assert(!r.rewritten)
  }

  test("a filter changed: the rows, at the filter's condition, every column unchanged") {
    val r = diff(Job(), Job(extraCondition = true))
    assert(r.severity == Severity.RowsChanged)
    assert(r.columns.isEmpty)
    assert(r.rows == List(Edit(List("filter", "condition"), Some("orders.status = <string>"),
      Some("orders.status = <string> AND tmp < 10"))))
    assert(r.render().contains("the job keeps different rows (this affects every column)"))
  }

  test("a hidden value changed: the report says a value changed it cannot show, and how to show it") {
    val r = diff(Job(), Job(status = "refunded"))
    assert(r.rows == List(Edit(List("filter", "condition"), Some("orders.status = <string>"), Some("orders.status = <string>"), Some("Comparison"))))
    assert(r.render().contains("a value here changed; the manifest does not show it (literal policy: numeric; fingerprintManifest=all shows more, never a value next to a column the contract classifies)"))
    val all = FingerprintDiff.diff(Job().fp(LiteralPolicy.All), Job(status = "refunded").fp(LiteralPolicy.All))
    assert(all.rows.head.before.contains("orders.status = 'paid'") && all.rows.head.after.contains("orders.status = 'refunded'"))
  }

  test("a join's type changed: the rows, at the join") {
    val r = diff(Job(), Job(join = JoinType.LeftOuter))
    assert(r.rows == List(Edit(List("join", "join type"), Some("Inner"), Some("LeftOuter"))))
  }

  test("an intermediate column no output reads: a step the report cannot show, and the rows may differ") {
    // tmp is computed and read by nothing the outputs are computed from: logic moves, no column does
    val r = diff(Job(), Job(intermediate = "2"))
    assert(r.columns.isEmpty && r.rows.isEmpty)
    assert(r.unplaced == Set("logic") && r.severity == Severity.RowsChanged, "a moved hash is never reported as unchanged")
    val text = r.render()
    assert(text.startsWith("the job: CHANGED - a step this report cannot show\n"), text)
    assert(text.contains("  - A step of the job changed where this report cannot show it (an intermediate column that only a filter, " +
      "a join or a grouping reads, for instance): the rows it keeps may differ\n"))
    assert(!text.contains("the rows it keeps;") && !text.contains("Unchanged: columns email_norm, id, revenue and score; the rows"))
    // the same, read by the filter: still no output column, still a step the report cannot place
    assert(diff(Job(extraCondition = true), Job(extraCondition = true, intermediate = "2")).unplaced == Set("logic"))
    // without manifests nothing is placed anywhere, and nothing is claimed unplaced
    assert(FingerprintDiff.diff(Job().fp(manifest = false), Job(intermediate = "2").fp(manifest = false)).unplaced.isEmpty)
  }

  test("a function's body edited: the column that calls it, the function, and nothing else") {
    val r = diff(Job(), Job(code = "jvm:bbb"))
    assert(r.severity == Severity.FunctionEdited)
    assert(r.columns == List(ColumnChange("email_norm", ColumnChangeKind.FunctionEdited,
      List(Edit(List("column email_norm"), Some("normalize_email(orders.email) [code jvm:aaa]"), Some("normalize_email(orders.email) [code jvm:bbb]"), Some("UDF"))))))
    assert(r.functions == List(FunctionChange("normalize_email (ScalaUDF)", Some("jvm:aaa"), Some("jvm:bbb"), List("email_norm"))))
    assert(r.levels.toMap == Map("logic" -> false, "equivalent" -> false, "code" -> true, "configuration" -> false, "overall" -> false))
    val text = r.render()
    assert(text.contains("  - Function normalize_email (ScalaUDF): its code was edited\n      jvm:aaa\n        -> jvm:bbb\n      used by: email_norm\n"), text)
  }

  test("names in words: one, two, several") {
    assert(ChangeReport.inWords(Nil) == "")
    assert(ChangeReport.inWords(List("a")) == "a")
    assert(ChangeReport.inWords(List("a", "b")) == "a and b")
    assert(ChangeReport.inWords(List("a", "b", "c", "d")) == "a, b, c and d")
  }

  test("columns added, removed and renamed") {
    val extra = Arithmetic("+", List(col("qty"), Literal(1, "integer")))
    val r = diff(Job(columns = List("old_name" -> extra, "gone" -> col("x"))), Job(columns = List("new_name" -> extra, "fresh" -> col("y"))))
    assert(r.columns.map(c => (c.column, c.kind, c.renamedFrom)).toSet == Set(
      ("new_name", ColumnChangeKind.Renamed, Some("old_name")), ("fresh", ColumnChangeKind.Added, None), ("gone", ColumnChangeKind.Removed, None)))
    val text = r.render()
    assert(text.contains("Column new_name: it was renamed from old_name\n") && text.contains("Column fresh: it is new") && text.contains("Column gone: it is gone"))
  }

  test("a grouping key changed: one key for another is shown as that key") {
    val r = FingerprintDiff.diff(Job(groupKeys = List("id")).fp(), Job(groupKeys = List("email_norm")).fp())
    assert(r.rows.contains(Edit(List("grouping", "grouping keys", "key"), Some("id"), Some("email_norm"), Some("ColumnReference"))), r.rows)
    val two = FingerprintDiff.diff(Job(groupKeys = List("id")).fp(), Job(groupKeys = List("id", "score", "revenue")).fp())
    assert(two.rows.filter(_.where == List("grouping", "grouping keys")).flatMap(_.after).toSet.size == 2, "keys added, each on its own")
  }

  test("a function given another argument: the call before and after") {
    def job(args: List[Expr]) = Job(columns = List("v" -> Function("CONCAT", args)))
    val r = diff(job(List(col("a"), col("b"))), job(List(col("a"), col("c"), col("b"))))
    assert(r.columns == List(ColumnChange("v", ColumnChangeKind.ValueChanged, List(Edit(List("column v"), None, Some("orders.c"))))))
    val shorter = diff(job(List(col("a"), col("b"), col("c"))), job(List(col("a"), col("d"))))
    // what is left over after the common part, paired in order
    assert(shorter.columns.head.edits.toSet == Set(Edit(List("column v"), Some("orders.b"), Some("orders.d"), Some("ColumnReference")), Edit(List("column v"), Some("orders.c"), None)),
      shorter.columns)
  }

  test("a rewrite Spark treats as the same: logic moved, equivalent did not, and the report says so") {
    val a = Comparison(">", col("amount"), Literal(1, "integer"))
    val b = Comparison("<", col("qty"), Literal(5, "integer"))
    val r = diff(Job(columns = List("flag" -> BooleanExpr("AND", List(a, b)))), Job(columns = List("flag" -> BooleanExpr("AND", List(b, a)))))
    assert(r.rewritten && r.severity == Severity.Rewritten)
    assert(r.render().startsWith("the job: REWRITTEN, SAME MEANING\n"))
    assert(r.render().contains("Every change is a rewrite Spark treats as the same expression"))
  }

  test("the write's format, and a dataset read from elsewhere: datasets, not rows") {
    val r = diff(Job(), Job(format = "delta"))
    assert(r.rows.isEmpty && r.columns.isEmpty)
    assert(r.datasets == List(Edit(List("write format"), Some("parquet"), Some("delta"))))
    assert(r.severity == Severity.DatasetsChanged)
    val moved = diff(Job(), Job(source = "s3://lake-v2/orders"))
    assert(moved.datasets.toSet == Set(Edit(List("read"), Some(q), None), Edit(List("read"), None, Some("s3://lake-v2/orders"))))
    assert(moved.columns.isEmpty && moved.rows.isEmpty, "the same code against another dataset")
    assert(moved.render().contains("Datasets: what it reads or writes changed (the code may be the same)"))
  }

  test("the tables a job reads and writes by catalog: the write's catalog is a dataset change; a read's, unplaced") {
    def table(name: String) = Some(CatalogIdentity(Some("hive"), Some("spark_catalog"), None, List("gold"), Some(name)))
    val w = diff(Job(writeCatalog = table("daily")), Job(writeCatalog = table("daily_v2")))
    assert(w.datasets.map(_.where) == List(List("write catalog")), w.datasets)
    assert(w.datasets.head.before.exists(_.contains("daily")) && w.datasets.head.after.exists(_.contains("daily_v2")))
    assert(w.rows.isEmpty && w.columns.isEmpty && w.unplaced.isEmpty && w.severity == Severity.DatasetsChanged)
    val r = diff(Job(readCatalog = table("orders")), Job(readCatalog = table("orders_v2")))
    assert(r.columns.isEmpty && r.rows.isEmpty && r.datasets.isEmpty)
    assert(r.levels.toMap.apply("overall") && !r.levels.toMap.apply("logic"), "a read's catalog names the dataset, not the code")
    assert(r.unplaced == Set("overall") && r.severity == Severity.DatasetsChanged, "a moved hash is never reported as unchanged")
    val text = r.render()
    assert(text.startsWith("the job: CHANGED - datasets\n"), text)
    assert(text.contains("  - Datasets: what it reads or writes changed where this report cannot show it (a table's catalog, for instance)\n"))
    assert(text.contains("Unchanged: columns email_norm, id, revenue and score; the rows it keeps; configuration\n"), text)
  }

  test("a function's callers come from the columns' code, every column that calls it, changed or not") {
    val twice = List("email_again" -> (UDF(Some("normalize_email"), List(col("email")), Some("ScalaUDF"), Some("jvm:aaa")): Expr))
    val r = diff(Job(columns = twice), Job(code = "jvm:bbb", columns = twice))
    assert(r.functions == List(FunctionChange("normalize_email (ScalaUDF)", Some("jvm:aaa"), Some("jvm:bbb"), List("email_again", "email_norm"))),
      "email_again still calls the old code, email_norm the new: both call the function")
    val gone = diff(Job(columns = twice), Job(columns = List("email_again" -> col("email"))).copy(code = "jvm:aaa"))
    assert(gone.functions.isEmpty, "the function is still called with the same code by email_norm")
    val plain = FingerprintDiff.diff(Job().fp(manifest = false), Job(code = "jvm:bbb").fp(manifest = false))
    assert(plain.functions.map(_.usedBy) == List(Nil), "without manifests no caller is known")
  }

  test("the report's text: one unchanged column, many, configuration and datasets alone, no unidentified functions") {
    val one = FingerprintDiff.diff(Job().fp(), Job().fp(settings = Set("evalMode=ANSI")))
    assert(one.render() ==
      """the job: CHANGED - configuration
        |  fingerprint version 6 on both sides
        |
        |What changed
        |  - Configuration: a setting the results depend on changed
        |      was: evalMode=LEGACY
        |      now: evalMode=ANSI
        |
        |Unchanged: columns email_norm, id, revenue and score; the rows it keeps; the datasets read and written
        |Not compared (their code is unknown, so an edit inside them would not show): score (PythonUDF)
        |""".stripMargin)
    val many = (1 to 6).map(i => s"c$i" -> (col(s"x$i"): Expr)).toList
    val wide = diff(Job(columns = many), Job(columns = many, rate = "0.95")).render()
    assert(wide.contains("Unchanged: 9 columns; the rows it keeps; configuration; the datasets read and written\n"), wide)
    val single = FingerprintDiff.diff(TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(
      NamedExpr("a", col("a")), NamedExpr("b", col("b"))))), None, None, Some(LiteralPolicy.Numeric)),
      TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(
      NamedExpr("a", col("a")), NamedExpr("b", col("c"))))), None, None, Some(LiteralPolicy.Numeric)))
    val text = single.render()
    assert(text.contains("Unchanged: column a; the rows it keeps;"), text)
    assert(!text.contains("Not compared"), "no function's code is unknown")
    assert(!text.contains("used by"))
    val called = diff(Job(columns = List("v" -> col("x"))), Job(columns = List("v" -> UDF(Some("f"), List(col("x")), Some("ScalaUDF"), Some("jvm:f")))))
    assert(called.render().contains("  - Function f (ScalaUDF): it is newly called\n      used by: v\n"), called.render())
    val dropped = diff(Job(columns = List("v" -> UDF(Some("f"), List(col("x")), Some("ScalaUDF"), Some("jvm:f")))), Job(columns = List("v" -> col("x"))))
    assert(dropped.render().contains("  - Function f (ScalaUDF): it is no longer called\n      used by: v\n"), dropped.render())
  }

  test("exactly as many changes in one place as a report lists: no note") {
    def args(n: Int) = (1 to n).map(i => Arithmetic("+", List(col(s"x$i"), Literal(i, "integer"))): Expr).toList
    val at = diff(Job(columns = List("v" -> Function("F", args(10)))), Job(columns = List("v" -> Function("F", args(10 + FingerprintDiff.MaxEdits)))))
    assert(at.columns.head.edits.size == FingerprintDiff.MaxEdits && at.notes.isEmpty, at.notes)
    val past = diff(Job(columns = List("v" -> Function("F", args(10)))), Job(columns = List("v" -> Function("F", args(11 + FingerprintDiff.MaxEdits)))))
    assert(past.notes == List("1 more changes in column v are not listed"))
  }

  test("a read's place keeps every '#' of its location but the last") {
    val r = diff(Job(source = "s3://lake/a#b"), Job(source = "s3://lake/c#d"))
    assert(r.datasets.toSet == Set(Edit(List("read"), Some("s3://lake/a#b"), None), Edit(List("read"), None, Some("s3://lake/c#d"))))
  }

  test("a list whose length changed keeps its longest common run, wherever it is") {
    def job(names: String*) = Job(columns = List("v" -> Function("F", names.map(n => col(n): Expr).toList)))
    // b c d kept; a before it dropped, e and f after it added
    val r = diff(job("a", "b", "c", "d"), job("b", "c", "d", "e", "f"))
    assert(r.columns.head.edits == List(Edit(List("column v"), Some("orders.a"), None), Edit(List("column v"), None, Some("orders.e")),
      Edit(List("column v"), None, Some("orders.f"))))
    // the common run is the longer one: x y z over w
    val longer = diff(job("w", "x", "y", "z"), job("x", "y", "z", "w", "v"))
    assert(longer.columns.head.edits.toSet == Set(Edit(List("column v"), Some("orders.w"), None),
      Edit(List("column v"), None, Some("orders.w")), Edit(List("column v"), None, Some("orders.v"))), longer.columns)
    val ahead = diff(job("p", "q", "r"), job("q", "r", "p", "s"))
    assert(ahead.columns.head.edits.toSet == Set(Edit(List("column v"), Some("orders.p"), None),
      Edit(List("column v"), None, Some("orders.p")), Edit(List("column v"), None, Some("orders.s"))), ahead.columns)
  }

  test("the report's text, exactly: unchanged; a rewrite's rows; the edges of the unchanged list") {
    assert(diff(Job(), Job()).render() ==
      """the job: UNCHANGED
        |  fingerprint version 6 on both sides
        |
        |Unchanged: columns email_norm, id, revenue and score; the rows it keeps; configuration; the datasets read and written
        |Not compared (their code is unknown, so an edit inside them would not show): score (PythonUDF)
        |""".stripMargin)
    val a = Comparison(">", col("amount"), Literal(1, "integer"))
    val b = Comparison("<", col("qty"), Literal(5, "integer"))
    val swapped = diff(Job(extraCondition = true), Job(extraCondition = true)).copy(rows = List(Edit(List("filter"), Some("x"), Some("y"))), rewritten = true)
    assert(swapped.render().contains("  - Rows: rewritten, keeping the same rows\n"))
    // five unchanged columns are named; a sixth makes them a count; none, no columns at all
    def unchangedLine(n: Int) = diff(Job(columns = (1 to n).map(i => s"c$i" -> (col(s"x$i"): Expr)).toList.drop(4)), Job()).copy(
      unchangedColumns = (1 to n).map(i => s"c$i").toList).render().split("\n").find(_.startsWith("Unchanged:")).get
    assert(unchangedLine(5).startsWith("Unchanged: columns c1, c2, c3, c4 and c5;"))
    assert(unchangedLine(6).startsWith("Unchanged: 6 columns;"))
    assert(unchangedLine(0).startsWith("Unchanged: the rows it keeps;") || !unchangedLine(0).contains("column"), unchangedLine(0))
    // without manifests, logic unchanged: the rows are the same all the same
    val plain = FingerprintDiff.diff(Job().fp(manifest = false), Job().fp(settings = Set("evalMode=ANSI"), manifest = false))
    assert(plain.render().contains("Unchanged: columns email_norm, id, revenue and score; the rows it keeps; the datasets read and written\n"), plain.render())
    // a function whose callers are not known lists none
    val noCallers = FingerprintDiff.diff(Job().fp(manifest = false), Job(code = "jvm:bbb").fp(manifest = false))
    assert(!noCallers.render().contains("used by"), noCallers.render())
  }

  test("a column whose expression and sources both changed is computed differently, not merely reading other columns") {
    val r = diff(Job(columns = List("v" -> Arithmetic("*", List(col("amount"), dec("0.9"))))), Job(columns = List("v" -> Arithmetic("*", List(col("qty"), dec("0.9"))))))
    assert(r.columns.map(c => (c.column, c.kind)) == List("v" -> ColumnChangeKind.ValueChanged))
  }

  test("a key swapped for two: the one removed and the two added, each on its own") {
    val r = FingerprintDiff.diff(Job(groupKeys = List("id")).fp(), Job(groupKeys = List("score", "revenue")).fp())
    val keys = r.rows.filter(_.where == List("grouping", "grouping keys"))
    assert(keys.map(e => (e.before, e.after)).toSet == Set((Some("id"), None), (None, Some("score")), (None, Some("revenue"))), r.rows)
  }

  test("the longest common run decides what is kept, and what is left over is paired in order") {
    def job(names: String*) = Job(columns = List("v" -> Function("F", names.map(n => col(n): Expr).toList)))
    // a b c (3) is longer than x y (2): x and y moved from the end to the front, and z is new
    val r = diff(job("a", "b", "c", "x", "y"), job("x", "y", "a", "b", "c", "z"))
    assert(r.columns.head.edits.map(e => (e.before, e.after)) == List(
      (None, Some("orders.x")), (None, Some("orders.y")), (Some("orders.y"), None), (Some("orders.x"), Some("orders.z"))), r.columns.head.edits)
  }

  test("a setting the results depend on: configuration, both values") {
    val r = FingerprintDiff.diff(Job().fp(), Job().fp(settings = Set("evalMode=ANSI")))
    assert(r.settingsRemoved == List("evalMode=LEGACY") && r.settingsAdded == List("evalMode=ANSI"))
    assert(r.severity == Severity.ConfigurationChanged)
    assert(r.render().contains("      was: evalMode=LEGACY\n      now: evalMode=ANSI\n"))
  }

  test("without manifests: which levels and columns, not where, and a note that says so") {
    val r = FingerprintDiff.diff(Job().fp(manifest = false), Job(rate = "0.95").fp(manifest = false))
    assert(r.columns == List(ColumnChange("revenue", ColumnChangeKind.ValueChanged, Nil)))
    assert(r.notes.exists(_.contains("without a manifest")))
    val oneSide = FingerprintDiff.diff(Job().fp(), Job(rate = "0.95").fp(manifest = false))
    assert(oneSide.columns.head.edits.isEmpty && oneSide.notes.nonEmpty)
  }

  test("a column whose expression is the same but reads another way: its dependencies") {
    val base = Job().fp(manifest = false)
    val o = base.outputs("revenue")
    val moved = base.copy(outputs = base.outputs + ("revenue" -> o.copy(lineage = Fingerprint(6, "SHA-256", "x"), combined = Fingerprint(6, "SHA-256", "y"))))
    val r = FingerprintDiff.diff(base, moved)
    assert(r.columns == List(ColumnChange("revenue", ColumnChangeKind.DependenciesChanged, Nil)))
    assert(r.severity == Severity.DependenciesChanged)
  }

  test("more changes in one place than the report lists: the rest counted in a note") {
    val many = (1 to 30).map(i => s"c$i" -> (Arithmetic("+", List(col("a"), Literal(i, "integer"))): Expr)).toList
    val r = diff(Job(columns = many), Job(columns = many.map { case (n, _) => n -> (col("b"): Expr) }))
    assert(r.columns.size == 30)
    // thirty arguments added to a function: thirty separate changes in column v, twenty of them listed
    def args(from: Int, to: Int) = (from to to).map(i => Arithmetic("+", List(col(s"x$i"), Literal(i, "integer"))): Expr).toList
    val w = diff(Job(columns = List("v" -> Function("F", args(1, 30)))), Job(columns = List("v" -> Function("F", args(1, 60)))))
    assert(w.columns.head.edits.size == FingerprintDiff.MaxEdits)
    assert(w.columns.head.edits.forall(_.before.isEmpty))
    assert(w.notes.contains("10 more changes in column v are not listed"), w.notes)
    val keys = diff(Job(groupKeys = List("k2", "k1")), Job(groupKeys = List("k3", "k1")))
    assert(keys.columns.head.edits.map(_.after) == List(Some("(k1, k3)")), "a grouping's keys print in alphabetical order")
    // an expression with many changed parts is one change, shown whole
    def wide(k: Int) = (1 to 30).map(i => Arithmetic("+", List(col(s"x$i"), Literal(k, "integer"))): Expr).toList
    val whole = diff(Job(columns = List("v" -> Function("F", wide(1)))), Job(columns = List("v" -> Function("F", wide(2)))))
    assert(whole.columns.head.edits.size == 1 && whole.notes.isEmpty)
  }

  test("a reordered condition is one change, shown whole; one changed part of an expression is shown alone") {
    val (a, b) = (Comparison("=", col("status"), Literal("paid", "string")), Comparison(">", col("amount"), dec("0")))
    val r = diff(Job(columns = List("ok" -> BooleanExpr("AND", List(a, b)))), Job(columns = List("ok" -> BooleanExpr("AND", List(b, a)))))
    assert(r.columns.head.edits.map(e => (e.before, e.after)) ==
      List(Some("orders.status = <string> AND orders.amount > 0") -> Some("orders.amount > 0 AND orders.status = <string>")))
    val one = diff(Job(columns = List("ok" -> BooleanExpr("AND", List(a, b)))),
      Job(columns = List("ok" -> BooleanExpr("AND", List(a, Comparison(">", col("amount"), dec("1")))))))
    assert(one.columns.head.edits.map(e => (e.before, e.after)) == List(Some("orders.amount > 0") -> Some("orders.amount > 1")))
  }

  test("only one side reports the configuration: a note") {
    val r = FingerprintDiff.diff(Job().fp(), TransformationFingerprinter.fingerprint(Job().plan, None, None, Some(LiteralPolicy.Numeric)))
    assert(r.notes.contains("only one side reports the configuration its results depend on"))
  }

  test("across an upgrade: a change at a node the new version fingerprints differently is the upgrade's, the rest the job's") {
    // a hypothetical version 7 that names column references differently: the reference's change is its, the rate the job's
    val versions = VersionChanges.All + (7 -> VersionChanges.Change("names column references differently", Set("ColumnReference")))
    val before = Job(columns = List("m" -> ColumnReference(ColumnRef("max(status#431)", None)))).fp()
    val after = Job(rate = "0.95", columns = List("m" -> ColumnReference(ColumnRef("max(status)", None)))).fp()
    val r = FingerprintDiff.diff(before, after.copy(version = 7, manifest = after.manifest.map(_.copy(version = 7))), versions)
    assert(!r.comparable && r.severity == Severity.Incomparable)
    assert(r.columns.map(_.column) == List("revenue"), "the job's own change")
    assert(r.upgrade.map(e => (e.before, e.after, e.tag)) == List((Some("max(status#431)"), Some("max(status)"), Some("ColumnReference"))))
    assert(r.unchangedColumns.contains("m"), "a column all of whose changes the upgrade explains is not the job's change")
    assert(r.unplaced.isEmpty, "across versions a moved hash proves nothing about the job")
    val text = r.render()
    assert(text.contains("fingerprint version 6 before, 7 after: Invaract was upgraded between the runs"))
    assert(r.notes.contains("fingerprint versions 6 and 7 fingerprint some things differently; the changes the upgrade explains are listed apart"))
    assert(!diff(Job(), Job(rate = "0.95")).notes.exists(_.startsWith("fingerprint versions")))
    assert(text.contains("Changed by the Invaract upgrade, not by the job"))
    // the same runs, the table as it is: version 7 declares nothing, so every change is the job's
    assert(FingerprintDiff.diff(before, after.copy(version = 7, manifest = after.manifest.map(_.copy(version = 7)))).columns.map(_.column) ==
      List("m", "revenue"))
  }

  test("which version explains which change: a version strictly after the earlier one, up to the later, either way round") {
    val versions = Map(7 -> VersionChanges.Change("seven", Set("Cast")), 8 -> VersionChanges.Change("eight", Set("Window")))
    def at(tag: String) = Edit(Nil, Some("x"), Some("y"), Some(tag))
    assert(VersionChanges.explains(6, 7, at("Cast"), versions))
    assert(VersionChanges.explains(7, 6, at("Cast"), versions), "either way round")
    assert(!VersionChanges.explains(7, 8, at("Cast"), versions), "version 7's change is not after 7")
    assert(VersionChanges.explains(6, 8, at("Window"), versions) && VersionChanges.explains(6, 8, at("Cast"), versions), "every version between")
    assert(!VersionChanges.explains(6, 8, at("Arithmetic"), versions))
    assert(!VersionChanges.explains(6, 7, Edit(Nil, Some("x"), Some("y")), versions), "an edit at no one tag is the job's")
    assert(!VersionChanges.explains(7, 7, at("Cast"), versions), "the same version explains nothing")
    assert(VersionChanges.All.contains(FingerprintHasher.CurrentVersion), "every fingerprint version says what it changed")
    assert(VersionChanges.All.keys.min == 6, "the first version with a manifest: none before it is ever compared node by node")
  }

  test("severity, most serious first") {
    assert(Severity.Values.head == Severity.Incomparable && Severity.Values.last == Severity.Unchanged)
    assert(Severity.ValueChanged.rank < Severity.RowsChanged.rank && Severity.Rewritten.rank < Severity.Unchanged.rank)
    val base = diff(Job(), Job())
    assert(base.copy(rows = List(Edit(Nil, None, Some("x")))).severity == Severity.RowsChanged)
    assert(base.copy(rows = List(Edit(Nil, None, Some("x"))), rewritten = true).severity == Severity.Rewritten)
    assert(base.copy(columns = List(ColumnChange("c", ColumnChangeKind.Added, Nil)), rows = List(Edit(Nil, None, None))).severity == Severity.ValueChanged)
    assert(base.copy(functions = List(FunctionChange("f", None, Some("x"), Nil))).severity == Severity.FunctionEdited)
    assert(base.copy(datasets = List(Edit(Nil, Some("a"), None))).severity == Severity.DatasetsChanged)
    assert(base.copy(levels = List("overall" -> true), detailed = false).severity == Severity.DatasetsChanged, "without manifests, overall alone")
    assert(base.copy(levels = List("overall" -> true, "logic" -> true), detailed = false).severity == Severity.Unchanged)
    assert(base.copy(levels = List("overall" -> true)).severity == Severity.Unchanged, "with manifests, the writes and reads say")
    assert(!base.copy(levels = List("overall" -> true), detailed = false).render().contains("the datasets read and written"))
    assert(base.copy(afterVersion = 7).severity == Severity.Unchanged, "an upgrade that changed nothing the job did")
    assert(base.copy(afterVersion = 7, functions = List(FunctionChange("f", None, Some("x"), Nil))).severity == Severity.Incomparable)
  }

  test("as data, for a CI step: every part under its own key") {
    val m = diff(Job(), Job(rate = "0.95")).toMap
    assert(m.keySet == Set("changed", "severity", "versions", "levels", "columns", "unchangedColumns", "rows", "rewritten", "functions", "unidentified",
      "configuration", "datasets", "upgrade", "notes", "unplaced"))
    assert(m("severity") == "column values changed" && m("changed") == true)
    assert(m("columns") == List(Map("column" -> "revenue", "change" -> "its values are computed differently", "renamedFrom" -> null,
      "edits" -> List(Map("where" -> "column revenue", "before" -> "orders.amount * 0.9", "after" -> "orders.amount * 0.95")))))
  }

  test("the worked example of the user guide, as text") {
    val r = FingerprintDiff.diff(Job().fp(), Job(rate = "0.95", extraCondition = true, code = "jvm:bbb").fp())
    assert(r.render("orders_daily") ==
      """orders_daily: CHANGED - 2 columns, the rows it keeps, 1 function
        |  fingerprint version 6 on both sides
        |
        |What changed
        |  - Column email_norm: a function it calls was edited
        |      normalize_email(orders.email) [code jvm:aaa]
        |        -> normalize_email(orders.email) [code jvm:bbb]
        |  - Column revenue: its values are computed differently
        |      orders.amount * 0.9
        |        -> orders.amount * 0.95
        |  - Rows: the job keeps different rows (this affects every column)
        |      orders.status = <string>
        |        -> orders.status = <string> AND tmp < 10
        |      (in filter > condition)
        |  - Function normalize_email (ScalaUDF): its code was edited
        |      jvm:aaa
        |        -> jvm:bbb
        |      used by: email_norm
        |
        |Unchanged: columns id and score; configuration; the datasets read and written
        |Not compared (their code is unknown, so an edit inside them would not show): score (PythonUDF)
        |""".stripMargin)
  }

  // --- property: one edit, found where it was made -------------------------------------------------------------------

  test("a random single edit to a column is reported at that column, and only there") {
    val r = new Random(1210L)
    (1 to 60).foreach { i =>
      val n = 3 + r.nextInt(6)
      val exprs = (0 until n).map(k => s"k$k" -> (Arithmetic("*", List(col(s"a$k"), Literal(r.nextInt(100), "integer"))): Expr)).toList
      val target = r.nextInt(n)
      val edited = exprs.updated(target, exprs(target)._1 -> (Arithmetic("*", List(col(s"a$target"), Literal(1000 + i, "integer"))): Expr))
      val report = diff(Job(columns = exprs), Job(columns = edited))
      assert(report.columns.map(_.column) == List(s"k$target"), s"case $i")
      assert(report.columns.head.edits.size == 1 && report.columns.head.edits.head.after.exists(_.contains(s"${1000 + i}")), s"case $i")
      assert(report.rows.isEmpty, s"case $i")
    }
  }

  test("the report is symmetric: before and after swapped, the same places, the values swapped") {
    val a = Job().fp()
    val b = Job(rate = "0.95", extraCondition = true, code = "jvm:bbb").fp()
    val (ab, ba) = (FingerprintDiff.diff(a, b), FingerprintDiff.diff(b, a))
    assert(ab.columns.map(_.column) == ba.columns.map(_.column))
    assert(ab.rows.map(e => (e.where, e.before, e.after)) == ba.rows.map(e => (e.where, e.after, e.before)))
  }

  test("a deep plan is walked without recursion") {
    def deep(literal: Int) = (1 to 3000).foldLeft(Read(DatasetRef(q)): Plan)((p, k) => Filter(p, Comparison(">", col("a"), Literal(if (k == 1) literal else k, "integer"))))
    def fp(p: Plan) = TransformationFingerprinter.fingerprint(Write(DatasetRef("out"), Project(p, List(NamedExpr("a", col("a"))))), None, None, Some(LiteralPolicy.All))
    val r = FingerprintDiff.diff(fp(deep(1)), fp(deep(2)))
    assert(r.rows.size == 1 && r.rows.head.after.contains("orders.a > 2"))
  }
}
