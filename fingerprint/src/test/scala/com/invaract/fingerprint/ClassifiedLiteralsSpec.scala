// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** A classified column hides the literals of every expression that reads it, whatever the literal policy
  * (`SensitiveColumns`, docs/FINGERPRINT_CHANGE_REPORTS.md, "Literals and data classification"). */
class ClassifiedLiteralsSpec extends AnyFunSuite {

  private val people = "s3://lake/people"
  private val orders = "s3://lake/orders"
  private def col(name: String, q: String = people) = ColumnReference(ColumnRef(name, Some(q)))
  private def int(i: Int) = Literal(i, "int")
  private def str(s: String) = Literal(s, "string")

  /** Classifies `name` of `people`, as the plan has it (the dataset's own place, not the label the fingerprint gives it). */
  private def classified(names: String*): ColumnRef => Boolean = r => r.qualifier.contains(people) && names.contains(r.name)

  private def manifest(plan: Plan, sensitive: SensitiveColumns, policy: LiteralPolicy = LiteralPolicy.All,
                       mutation: Option[RowMutation] = None): FingerprintManifest =
    TransformationFingerprinter.fingerprint(plan, mutation, None, Some(policy), sensitive, None).manifest.get

  /** The literal values the manifest shows, as a person reads them; and the number it hides. */
  private def shown(m: FingerprintManifest): Set[String] =
    m.nodes.values.collect { case ManifestNode(Some("Literal"), value :: _, _) => m.nodes(value) }
      .flatMap(v => v.children.map(m.nodes)).flatMap(_.display).toSet
  private def hiddenCount(m: FingerprintManifest): Int =
    m.nodes.values.count { case ManifestNode(Some("Literal"), value :: _, _) => m.nodes(value).children.isEmpty; case _ => false }

  private def write(input: Plan) = Write(DatasetRef("s3://lake/out"), input, Some("parquet"), Some("overwrite"))

  test("a literal compared with a classified column is hidden; one in an expression that reads none is shown") {
    val plan = write(Filter(Filter(Read(DatasetRef(people)), Comparison("=", col("ssn"), str("123-45-6789"))),
      Comparison("=", col("status"), str("active"))))
    val m = manifest(plan, new SensitiveColumns(classified("ssn"), Set.empty))
    assert(shown(m) == Set("active"))
    assert(hiddenCount(m) == 1)
    val open = manifest(plan, SensitiveColumns.None)
    assert(shown(open) == Set("123-45-6789", "active"))
    assert(hiddenCount(open) == 0)
  }

  test("the column is recognised by the dataset it was read from, not only its name") {
    val plan = write(Join(Read(DatasetRef(people)), Read(DatasetRef(orders)), JoinType.Inner,
      Some(BooleanExpr("AND", List(Comparison("=", col("id"), col("id", orders)), Comparison(">", col("ssn", orders), int(7)))))))
    // `ssn` of orders is not classified: only people's is
    assert(shown(manifest(plan, new SensitiveColumns(classified("ssn"), Set.empty))) == Set("7"))
    val m = manifest(plan, new SensitiveColumns(r => r.qualifier.contains(orders) && r.name == "ssn", Set.empty))
    assert(shown(m).isEmpty && hiddenCount(m) == 1)
  }

  test("each expression of a plan is judged on its own: a classified column hides nothing in its neighbours") {
    val plan = write(Project(Read(DatasetRef(people)), List(
      NamedExpr("a", Arithmetic("+", List(col("salary"), int(1000)))),
      NamedExpr("b", Arithmetic("*", List(col("qty"), int(9)))))))
    val m = manifest(plan, new SensitiveColumns(classified("salary"), Set.empty))
    assert(shown(m) == Set("9"))
    // `a` is computed from salary, so it is classified too: its own column hides its literal, `b` does not
    assert(hiddenCount(m) == 1)
  }

  test("a column computed from a classified one is classified too, through any number of steps") {
    val derived = Project(Project(Read(DatasetRef(people)), List(
      NamedExpr("age", Function("years_since", List(col("dob")))), NamedExpr("qty", col("qty")))), List(
      NamedExpr("band", Arithmetic("/", List(ColumnReference(ColumnRef("age", None)), int(10)))),
      NamedExpr("qty", ColumnReference(ColumnRef("qty", None)))))
    val plan = write(Filter(Filter(derived, Comparison(">", ColumnReference(ColumnRef("BAND", None)), int(3))),
      Comparison(">", ColumnReference(ColumnRef("qty", None)), int(5))))
    val m = manifest(plan, new SensitiveColumns(classified("dob"), Set.empty))
    // 10 (band from age) and 3 (a filter on band) read dob's data; 5 (a filter on qty) does not
    assert(shown(m) == Set("5"))
    assert(shown(manifest(plan, SensitiveColumns.None)) == Set("3", "5", "10"))
  }

  test("an aliased value inside an expression classifies the alias's name") {
    val plan = write(Filter(Project(Read(DatasetRef(people)), List(
      NamedExpr("x", Function("coalesce", List(Alias("hidden_id", col("ssn")), col("qty")))))),
      Comparison("=", ColumnReference(ColumnRef("hidden_id", None)), int(4))))
    assert(shown(manifest(plan, new SensitiveColumns(classified("ssn"), Set.empty))).isEmpty)
  }

  test("an output column the contract classifies hides every literal of its expression, whatever it reads") {
    val plan = write(Project(Read(DatasetRef(people)), List(
      NamedExpr("email", Function("concat", List(col("user"), str("@corp.example")))),
      NamedExpr("plan", Function("concat", List(col("tier"), str("-gold")))))))
    val m = manifest(plan, new SensitiveColumns(_ => false, Set("EMAIL")))
    assert(shown(m) == Set("-gold"), "outputs are matched without regard to case")
    assert(hiddenCount(m) == 1)
  }

  test("an output column whose name holds a slash is still recognised") {
    val plan = write(Project(Read(DatasetRef(people)), List(NamedExpr("a/b", Function("concat", List(col("user"), str("x")))))))
    val m = manifest(plan, new SensitiveColumns(_ => false, Set("a/b")))
    assert(shown(m).isEmpty)
  }

  test("two output columns of the same expression: the classified one's literals are hidden, in either order") {
    def plan(first: String, second: String) = write(Project(Read(DatasetRef(people)), List(
      NamedExpr(first, Function("concat", List(col("user"), str("@x")))),
      NamedExpr(second, Function("concat", List(col("user"), str("@x")))))))
    assert(shown(manifest(plan("a", "b"), new SensitiveColumns(_ => false, Set("a")))).isEmpty)
    assert(shown(manifest(plan("a", "b"), new SensitiveColumns(_ => false, Set("b")))).isEmpty)
    assert(shown(manifest(plan("b", "a"), new SensitiveColumns(_ => false, Set("a")))).isEmpty)
  }

  test("a value hidden in one place is hidden everywhere it appears") {
    val plan = write(Filter(Filter(Read(DatasetRef(people)), Comparison("=", col("ssn"), int(42))),
      Comparison("=", col("qty"), int(42))))
    val m = manifest(plan, new SensitiveColumns(classified("ssn"), Set.empty))
    assert(shown(m).isEmpty)
    assert(hiddenCount(m) == 1, "one literal node, shared by both filters")
  }

  test("sort keys and row mutations are each judged on their own; a grouping by a classified column classifies its aggregates") {
    val grouped = Aggregate(Read(DatasetRef(people)), List(Arithmetic("%", List(col("salary"), int(11))), Arithmetic("%", List(col("qty"), int(13)))),
      List(NamedExpr("n", AggregateCall("count", col("qty")))))
    val sorted = Sort(grouped, List(SortOrder(Arithmetic("+", List(col("salary"), int(17)))), SortOrder(Arithmetic("+", List(col("qty"), int(19))))))
    val plan = write(sorted)
    val mutation = RowMutation(matchCondition = Some(Comparison("=", col("salary"), int(23))),
      delete = DeleteScope.Conditional(Comparison("<", col("qty"), int(29))))
    val m = manifest(plan, new SensitiveColumns(classified("salary"), Set.empty), mutation = Some(mutation))
    // 13 too: `n` is counted per group, and a group is keyed by salary, so what `n` depends on reads salary
    assert(shown(m) == Set("19", "29"))
    assert(shown(manifest(plan, SensitiveColumns.None, mutation = Some(mutation))) == Set("11", "13", "17", "19", "23", "29"))
  }

  test("classification hides under every policy, and the policy still hides what it hides") {
    val plan = write(Filter(Filter(Read(DatasetRef(people)), Comparison("=", col("ssn"), int(1))),
      Comparison("=", col("status"), str("on"))))
    val s = new SensitiveColumns(classified("ssn"), Set.empty)
    assert(shown(manifest(plan, s, LiteralPolicy.All)) == Set("on"))
    assert(shown(manifest(plan, s, LiteralPolicy.Numeric)).isEmpty, "the number is classified, the string is a string")
    assert(hiddenCount(manifest(plan, s, LiteralPolicy.Numeric)) == 2)
    assert(shown(manifest(plan, s, LiteralPolicy.NoLiterals)).isEmpty)
    assert(shown(manifest(plan, SensitiveColumns.None, LiteralPolicy.Numeric)) == Set("1"))
  }

  test("classification moves no hash, and changes nothing without a manifest") {
    val plan = write(Filter(Read(DatasetRef(people)), Comparison("=", col("ssn"), int(1))))
    val s = new SensitiveColumns(classified("ssn"), Set("ssn"))
    val withIt = TransformationFingerprinter.fingerprint(plan, None, None, Some(LiteralPolicy.All), s, None)
    val without = TransformationFingerprinter.fingerprint(plan, None, None, Some(LiteralPolicy.All))
    assert(withIt.copy(manifest = None) == without.copy(manifest = None))
    assert(withIt.manifest.get.roots == without.manifest.get.roots)
    val only = without.manifest.get.nodes.keySet -- withIt.manifest.get.nodes.keySet
    assert(withIt.manifest.get.nodes.keySet.subsetOf(without.manifest.get.nodes.keySet))
    assert(only.toList.map(without.manifest.get.nodes).map(_.display) == List(Some("1")), "the same nodes, but the hidden value's")
    val noManifest = TransformationFingerprinter.fingerprint(plan, None, None, None, s, None)
    assert(noManifest.manifest.isEmpty && noManifest == without.copy(manifest = None))
  }

  test("a classified column only names what it classifies") {
    assert(new SensitiveColumns(_ => false, Set("b", "a")).toString == "SensitiveColumns(outputs = a, b)")
    assert(!SensitiveColumns.None.column(ColumnRef("x", None)) && SensitiveColumns.None.outputs.isEmpty)
  }

  test("a report says why a changed value is not shown") {
    def plan(n: Int) = write(Filter(Read(DatasetRef(people)), Comparison("=", col("ssn"), int(n))))
    def why(policy: LiteralPolicy, s: SensitiveColumns) = FingerprintDiff.diff(
      TransformationFingerprinter.fingerprint(plan(1), None, None, Some(policy), s, None),
      TransformationFingerprinter.fingerprint(plan(2), None, None, Some(policy), s, None)).render("t")
    val ssn = new SensitiveColumns(classified("ssn"), Set.empty)
    assert(why(LiteralPolicy.All, ssn).contains("the manifest does not show it (it is next to a column the contract classifies)\n"))
    assert(why(LiteralPolicy.NoLiterals, SensitiveColumns.None).contains("the manifest does not show it (literal policy: hidden)\n"))
    assert(why(LiteralPolicy.Numeric, ssn).contains("the manifest does not show it (literal policy: numeric; fingerprintManifest=all shows more, " +
      "never a value next to a column the contract classifies)\n"))
    assert(why(LiteralPolicy.All, SensitiveColumns.None).contains("-> people.ssn = 2"))
  }

  test("an output column is recognised whatever the case of its name in the plan") {
    val plan = write(Project(Read(DatasetRef(people)), List(NamedExpr("Email", Function("concat", List(col("user"), str("@x")))))))
    assert(shown(manifest(plan, new SensitiveColumns(_ => false, Set("email")))).isEmpty)
    // 13 is in no expression naming the column, only in what the column's value depends on: its root's
    val grouped = write(Aggregate(Read(DatasetRef(people)), List(Arithmetic("%", List(col("qty"), int(13)))),
      List(NamedExpr("Email", AggregateCall("count", col("qty"))))))
    assert(shown(manifest(grouped, new SensitiveColumns(_ => false, Set("email")))).isEmpty)
    assert(shown(manifest(grouped, SensitiveColumns.None)) == Set("13"))
  }

  test("a classified output whose expression another output shares hides it, whichever is listed first") {
    def plan(first: String, second: String) = write(Project(
      Project(Read(DatasetRef(people)), List(NamedExpr("a", Function("concat", List(col("user"), str("@x")))))),
      List(NamedExpr(first, ColumnReference(ColumnRef("a", None))), NamedExpr(second, ColumnReference(ColumnRef("a", None))))))
    assert(shown(manifest(plan("b", "a"), new SensitiveColumns(_ => false, Set("b")))).isEmpty)
    assert(shown(manifest(plan("a", "b"), new SensitiveColumns(_ => false, Set("b")))).isEmpty)
    assert(shown(manifest(plan("b", "a"), SensitiveColumns.None)) == Set("@x"))
  }

  test("a column named as a classified output is classified where it is defined, even if the job then drops it") {
    val plan = write(Project(
      Project(Read(DatasetRef(people)), List(NamedExpr("email", Function("concat", List(col("user"), str("@x")))), NamedExpr("id", col("id")))),
      List(NamedExpr("id", ColumnReference(ColumnRef("id", None))))))
    assert(shown(manifest(plan, new SensitiveColumns(_ => false, Set("email")))).isEmpty)
    assert(shown(manifest(plan, SensitiveColumns.None)) == Set("@x"))
  }

  test("an expression reading a classified column and an unclassified one is classified; one reading neither, or nothing, is not") {
    val plan = write(Filter(Filter(Project(Read(DatasetRef(people)), List(
      NamedExpr("age", Function("years_since", List(col("dob")))), NamedExpr("qty", col("qty")), NamedExpr("k", int(77)))),
      Comparison(">", Arithmetic("+", List(ColumnReference(ColumnRef("age", None)), ColumnReference(ColumnRef("qty", None)))), int(3))),
      Comparison(">", ColumnReference(ColumnRef("qty", None)), int(5))))
    assert(shown(manifest(plan, new SensitiveColumns(classified("dob"), Set.empty))) == Set("5", "77"))
  }

  test("classifiedOutput: an output the contract classifies, by name without regard to case; no other") {
    val sensitive = new SensitiveColumns(_ => false, Set("Email"))
    assert(sensitive.classifiedOutput("email") && sensitive.classifiedOutput("EMAIL") && sensitive.classifiedOutput("Email"))
    assert(!sensitive.classifiedOutput("emails") && !sensitive.classifiedOutput(""))
    assert(!SensitiveColumns.None.classifiedOutput("email"))
  }
}
