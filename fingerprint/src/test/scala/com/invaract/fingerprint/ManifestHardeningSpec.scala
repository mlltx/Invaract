// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** A manifest read from a file is input, not something Invaract wrote: it may be cut short, edited by hand, put together
  * from two events, or shaped so that walking it naively never ends. Each of those must be a clear `Left`, or a report
  * that finishes, never a crash or a hang (docs/FINGERPRINT_CHANGE_REPORTS.md, "As built"). */
class ManifestHardeningSpec extends AnyFunSuite {

  private val v = FingerprintHasher.CurrentVersion
  private def leaf(text: String) = ManifestNode(None, Nil, Some(text))
  private def tag(t: String, children: String*) = ManifestNode(Some(t), children.toList, None)
  private def manifest(roots: Map[String, String], nodes: Map[String, ManifestNode]) =
    FingerprintManifest(v, LiteralPolicy.All, roots, nodes, Map.empty)

  private val q = "s3://lake/orders"
  private def real(rate: String = "0.9"): TransformationFingerprint =
    TransformationFingerprinter.fingerprint(
      Write(DatasetRef("s3://lake/gold"), Filter(Project(Read(DatasetRef(q)), List(
        NamedExpr("id", ColumnReference(ColumnRef("id", Some(q)))),
        NamedExpr("revenue", Arithmetic("*", List(ColumnReference(ColumnRef("amount", Some(q))), Literal(BigDecimal(rate), "decimal")))))),
        Comparison(">", ColumnReference(ColumnRef("id", None)), Literal(0, "integer")))),
      None, Some(Set("evalMode=LEGACY")), Some(LiteralPolicy.Numeric))

  // -- structure ----------------------------------------------------------------------------------------------------

  test("a manifest Invaract writes has no structural problem, and reads back as it was") {
    val fp = real()
    val m = fp.manifest.get
    assert(FingerprintManifest.problem(m).isEmpty)
    assert(FingerprintManifest.fromMap(m.toMap) == Right(m))
    assert(TransformationFingerprinter.fromMap(fp.toMap) == Right(fp))
  }

  test("a root that names no node is the problem, the first by name when there are several") {
    val nodes = Map("a" -> leaf("x"))
    assert(FingerprintManifest.problem(manifest(Map("logic" -> "a", "overall" -> "gone"), nodes)) ==
      Some("the root overall names no node (gone)"))
    assert(FingerprintManifest.problem(manifest(Map("zeta" -> "z1", "alpha" -> "a1"), nodes)) == Some("the root alpha names no node (a1)"))
    assert(FingerprintManifest.fromMap(manifest(Map("logic" -> "gone"), nodes).toMap) == Left("the root logic names no node (gone)"))
  }

  test("a child that names no node is the problem, wherever it is") {
    val nodes = Map("r" -> tag("Filter", "a", "b"), "a" -> leaf("x"), "b" -> tag("Not", "gone"))
    assert(FingerprintManifest.problem(manifest(Map("logic" -> "r"), nodes)) == Some("node b names a child that is no node (gone)"))
  }

  test("a node that is its own descendant is a cycle, whatever its length") {
    assert(FingerprintManifest.problem(manifest(Map("logic" -> "a"), Map("a" -> tag("Not", "a")))) ==
      Some("node a is its own descendant: the manifest has a cycle"))
    val longer = Map("a" -> tag("Not", "b"), "b" -> tag("Not", "c"), "c" -> tag("Not", "a"))
    assert(FingerprintManifest.problem(manifest(Map("logic" -> "a"), longer)) == Some("node a is its own descendant: the manifest has a cycle"))
    assert(FingerprintManifest.fromMap(manifest(Map("logic" -> "a"), longer).toMap).isLeft)
  }

  test("a node shared by several parents is not a cycle: only a node on its own path is") {
    // a diamond, and a node reached first from one root and again from another
    val nodes = Map("top" -> tag("Join", "l", "r"), "l" -> tag("Not", "d"), "r" -> tag("Not", "d"), "d" -> leaf("x"), "other" -> tag("Not", "d"))
    assert(FingerprintManifest.problem(manifest(Map("logic" -> "top", "overall" -> "other", "code" -> "top"), nodes)).isEmpty)
  }

  test("every root is checked, not only the first: a problem under a later root is found") {
    val nodes = Map("good" -> leaf("x"), "bad" -> tag("Not", "gone"))
    assert(FingerprintManifest.problem(manifest(Map("a" -> "good", "b" -> "bad"), nodes)) == Some("node bad names a child that is no node (gone)"))
    assert(FingerprintManifest.problem(manifest(Map("a" -> "bad", "b" -> "good"), nodes)) == Some("node bad names a child that is no node (gone)"))
  }

  test("a chain far deeper than any plan is checked without a deep recursion") {
    val depth = 200000
    val nodes = (1 to depth).map(i => s"n$i" -> tag("Not", s"n${i - 1}")).toMap + ("n0" -> leaf("x"))
    assert(FingerprintManifest.problem(manifest(Map("logic" -> s"n$depth"), nodes)).isEmpty)
    val cyclic = nodes + ("n0" -> tag("Not", s"n$depth"))
    assert(FingerprintManifest.problem(manifest(Map("logic" -> s"n$depth"), cyclic)) == Some(s"node n$depth is its own descendant: the manifest has a cycle"))
  }

  // -- the manifest against its fingerprint ------------------------------------------------------------------------

  test("a manifest whose root is not the start of its fingerprint's hash is refused: edited, or from another event") {
    val fp = real()
    def tampered(root: String) = fp.copy(manifest = fp.manifest.map(m => m.copy(roots = m.roots + (root -> m.roots("output/id/combined")))))
    Seq("overall", "logic", "equivalent", "code", "configuration", "output/revenue/combined", "output/revenue/expression",
      "output/revenue/lineage", "output/revenue/code", s"input/$q#0").foreach { root =>
      assert(fp.manifest.get.roots.contains(root), root)
      assert(TransformationFingerprinter.mismatch(fp, fp.manifest.get).isEmpty)
      assert(TransformationFingerprinter.mismatch(tampered(root), tampered(root).manifest.get) ==
        Some(s"the manifest's root $root is not the start of the fingerprint's $root hash: the manifest was edited, or comes from another event"), root)
      assert(TransformationFingerprinter.fromMap(tampered(root).toMap).isLeft, root)
    }
  }

  test("a manifest from another run of the same job is refused; one of another version too") {
    val (fp, other) = (real("0.9"), real("0.95"))
    assert(TransformationFingerprinter.mismatch(fp, other.manifest.get).exists(_.startsWith("the manifest's root ")))
    val older = fp.manifest.get.copy(version = v - 1)
    assert(TransformationFingerprinter.mismatch(fp, older) == Some(s"the manifest is of fingerprint version ${v - 1}, but its fingerprint of version $v"))
  }

  test("a level the manifest has no root for is not a mismatch: an older manifest may lack one") {
    val fp = real()
    val fewer = fp.manifest.get.copy(roots = fp.manifest.get.roots - "configuration" - "output/revenue/code")
    assert(TransformationFingerprinter.mismatch(fp, fewer).isEmpty)
  }

  // -- walking two manifests -------------------------------------------------------------------------------------------

  /** A fingerprint whose only column `v` is the tree at `root` of `nodes`, with every level's value starting at its
    * root, so the manifest is consistent with it. */
  private def fingerprintOf(root: String, nodes: Map[String, ManifestNode]): TransformationFingerprint = {
    def f(id: String) = Fingerprint(v, FingerprintHasher.Algorithm, id + "0" * 48)
    val roots = Map("output/v/expression" -> root, "output/v/lineage" -> root, "output/v/combined" -> root, "output/v/code" -> root)
    TransformationFingerprint(v, f(root), Map.empty, Map("v" -> OutputFingerprint(f(root), f(root), f(root), None, Some(f(root)))),
      manifest = Some(manifest(roots, nodes)))
  }

  test("a subtree shared at every level is compared once, not once per path: 2^40 paths take no time") {
    // a dataset joined with itself forty times over, as its manifest stores it (each join's two sides are one node), with
    // the innermost read changed: a plan node is compared child by child, so every path down reaches the change
    def id(prefix: String, i: Int) = prefix + "%015d".format(i)
    def chain(prefix: String, bottom: String) =
      (1 to 40).map(i => id(prefix, i) -> tag("Join", id(prefix, i - 1), id(prefix, i - 1))).toMap + (id(prefix, 0) -> leaf(bottom))
    val started = System.nanoTime()
    val report = FingerprintDiff.diff(fingerprintOf(id("b", 40), chain("b", "1")), fingerprintOf(id("a", 40), chain("a", "2")))
    val seconds = (System.nanoTime() - started) / 1e9
    assert(seconds < 10, s"took $seconds s")
    assert(report.changed && report.columns.map(_.column) == List("v"))
    assert(report.columns.head.edits.nonEmpty, "the change is still reported, once")
  }

  private def listOf(children: List[String]): Map[String, ManifestNode] =
    Map("list" -> tag("Union", children: _*)) ++ children.map(c => c -> leaf(c))

  private def unionEdits(before: List[String], after: List[String]): List[Edit] = {
    def keyed(m: Map[String, ManifestNode], root: String) = fingerprintOf(root, m)
    val (bn, an) = (listOf(before).map { case (k, n) => (if (k == "list") "listbefore000000" else k) -> n },
      listOf(after).map { case (k, n) => (if (k == "list") "listafter0000000" else k) -> n })
    FingerprintDiff.diff(keyed(bn, "listbefore000000"), keyed(an, "listafter0000000")).columns.flatMap(_.edits)
  }

  test("a list too long to align in full keeps what it shares at both ends: one inserted item is one edit") {
    val items = (1 to 2500).map(i => "c" + "%015d".format(i)).toList
    val inserted = items.take(1250) ++ List("inserted00000000") ++ items.drop(1250)
    val edits = unionEdits(items, inserted)
    assert(edits.size == 1 && edits.head.before.isEmpty && edits.head.after.contains("inserted00000000"), edits.take(3))
  }

  test("a list too long to align in full is paired in order past its shared ends, and still finishes") {
    // the first item moved to the end, and one added: aligned in full that is three edits; too long, it is item by item
    val items = (1 to 2500).map(i => "c" + "%015d".format(i)).toList
    val moved = items.tail ++ List(items.head, "added00000000000")
    val started = System.nanoTime()
    val edits = unionEdits(items, moved)
    assert((System.nanoTime() - started) / 1e9 < 20)
    assert(edits.size > 3, edits.size)
    // a short list is aligned in full: the same move is the three edits
    val few = items.take(10)
    assert(unionEdits(few, few.tail ++ List(few.head, "added00000000000")).size == 3)
  }

  test("a node not laid out as its tag's are reads as its tag, and a missing one as '?', never as an exception") {
    val nodes = Map("cmp" -> tag("Comparison"), "fn" -> tag("Function"), "x" -> leaf("x"))
    val printer = new ManifestPrinter(manifest(Map("logic" -> "cmp"), nodes))
    assert(printer.render("cmp") == "<Comparison>")
    assert(printer.render("gone") == "?")
  }

  test("a row mutation's root is held to its fingerprint too") {
    val mutation = RowMutation(Some(Comparison("=", ColumnReference(ColumnRef("id", Some(q))), ColumnReference(ColumnRef("key", None)))))
    val fp = TransformationFingerprinter.fingerprint(Write(DatasetRef("s3://lake/gold"), Read(DatasetRef(q))), Some(mutation), None,
      Some(LiteralPolicy.All))
    val m = fp.manifest.get
    assert(m.roots.contains("rowMutation") && TransformationFingerprinter.mismatch(fp, m).isEmpty)
    val tampered = m.copy(roots = m.roots + ("rowMutation" -> m.roots("overall")))
    assert(TransformationFingerprinter.mismatch(fp, tampered) ==
      Some("the manifest's root rowMutation is not the start of the fingerprint's rowMutation hash: the manifest was edited, or comes from another event"))
  }

  test("at exactly MaxAlignment cells a list is still aligned in full; one cell more and it is not") {
    // the first item moved to the end and the rest appended: in full, three edits plus one per appended item
    def edits(beforeSize: Int, afterSize: Int) = {
      val items = (1 to beforeSize).map(i => "c" + "%015d".format(i)).toList
      val appended = (1 to afterSize - beforeSize).map(i => "z" + "%015d".format(i)).toList
      unionEdits(items, items.tail ++ List(items.head) ++ appended)
    }
    // (a column lists its first edits only): aligned in full, the first is the moved item removed; paired in order, every
    // item is paired with the one at its place and compared further, so the first listed is an appended one
    val (c1, z1) = ("c" + "%015d".format(1), "z" + "%015d".format(1))
    assert(edits(1000, 4000).head == Edit(List("union"), Some(c1), None), "1000 x 4000 cells: aligned in full")
    assert(edits(1000, 4001).head == Edit(List("union"), None, Some(z1)), "1000 x 4001 cells: paired in order")
  }

  test("a long list of one repeated child, one longer: one edit, its shared start and end never overlapping") {
    val same = "c" + "%015d".format(1)
    val edits = unionEdits(List.fill(2500)(same), List.fill(2501)(same))
    assert(edits.size == 1 && edits.head.before.isEmpty, edits)
  }

  test("an item removed from the end of a short list, or added at its end, is that one edit") {
    val items = (1 to 4).map(i => "c" + "%015d".format(i)).toList
    val removed = unionEdits(items, items.take(2))
    assert(removed.size == 2 && removed.forall(_.after.isEmpty), removed)
    val added = unionEdits(items.take(2), items)
    assert(added.size == 2 && added.forall(_.before.isEmpty), added)
  }
}
