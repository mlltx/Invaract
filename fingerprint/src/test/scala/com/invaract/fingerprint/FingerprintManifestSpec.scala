// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** The manifest: the canonical trees a fingerprint was hashed from, every node by its hash (docs/FINGERPRINT_CHANGE_REPORTS.md). */
class FingerprintManifestSpec extends AnyFunSuite {

  private val q = "s3://lake/orders"
  private def col(name: String) = ColumnReference(ColumnRef(name, Some(q)))

  private def job(status: String = "paid", rate: BigDecimal = BigDecimal("0.9"), code: Option[String] = Some("jvm:aaa")): Plan =
    Write(DatasetRef("s3://lake/out"), Project(
      Filter(Read(DatasetRef(q)), Comparison("=", col("status"), Literal(status, "string"))),
      List(
        NamedExpr("id", col("id")),
        NamedExpr("revenue", Arithmetic("*", List(col("amount"), Literal(rate, "decimal")))),
        NamedExpr("day", Literal(java.sql.Date.valueOf("2026-01-02"), "date")),
        NamedExpr("email", UDF(Some("clean"), List(col("email")), Some("ScalaUDF"), code))
      )), Some("parquet"), Some("overwrite"))

  private def fp(plan: Plan = job(), policy: LiteralPolicy = LiteralPolicy.Numeric, mutation: Option[RowMutation] = None) =
    TransformationFingerprinter.fingerprint(plan, mutation, Some(Set("evalMode=LEGACY")), Some(policy))

  /** The hash a subtree of `manifest` would have: recomputed from its nodes' tags and children, for the tags only. */
  private def leaves(m: FingerprintManifest): Map[String, Option[String]] =
    m.nodes.collect { case (h, n) if n.isLeaf => h -> n.display }

  test("every root is the very hash the fingerprint publishes for that level") {
    val f = fp(mutation = Some(RowMutation(matchCondition = Some(Comparison("=", col("id"), col("key"))))))
    val m = f.manifest.get
    assert(m.roots("overall") == f.overall.value)
    assert(m.roots("logic") == f.logic.get.value)
    assert(m.roots("equivalent") == f.equivalent.get.value)
    assert(m.roots("code") == f.code.get.fingerprint.value)
    assert(m.roots("configuration") == f.configuration.get.fingerprint.value)
    assert(m.roots("rowMutation") == f.rowMutation.get.value)
    f.inputs.foreach { case (k, v) => assert(m.roots(s"input/$k") == v.value, k) }
    f.outputs.foreach { case (name, o) =>
      assert(m.roots(s"output/$name/expression") == o.expression.value)
      assert(m.roots(s"output/$name/lineage") == o.lineage.value)
      assert(m.roots(s"output/$name/combined") == o.combined.value)
      assert(m.roots(s"output/$name/code") == o.code.get.value)
    }
    assert(m.outputColumns == List("day", "email", "id", "revenue"))
    assert(m.version == FingerprintHasher.CurrentVersion)
  }

  test("every child a node names is in the manifest, and every root's node is") {
    val m = fp().manifest.get
    m.roots.values.foreach(h => assert(h.length == 64 && m.node(h).isDefined && m.nodes.contains(h.take(16)), h))
    m.nodes.values.flatMap(_.children).foreach(h => assert(m.nodes.contains(h), h))
    assert(m.nodes.keys.forall(_.length == FingerprintManifest.IdLength), "a node's id is the first 16 digits of its hash")
    assert(FingerprintManifest.id("0123456789abcdef0123") == "0123456789abcdef")
    assert(m.node(m.roots("overall")) == m.node(m.roots("overall").take(16)), "a root's full hash and its id name one node")
    assert(m.node("f" * 64).isEmpty)
  }

  test("asking for a manifest moves no fingerprint") {
    val plain = TransformationFingerprinter.fingerprint(job(), None, Some(Set("evalMode=LEGACY")))
    assert(plain.manifest.isEmpty)
    assert(fp().copy(manifest = None) == plain)
    assert(TransformationFingerprinter.fingerprint(job(), None, Some(Set("evalMode=LEGACY")), None).manifest.isEmpty)
  }

  test("a subtree several levels share is stored once") {
    val m = fp().manifest.get
    val references = m.nodes.values.flatMap(_.children).groupBy(identity).count(_._2.size > 1)
    assert(references > 0, "the same expression is under logic, overall, equivalent and each column's levels")
    assert(m.nodes.size < 120, m.nodes.size)
  }

  test("the sources name each dataset by the place logic gives it") {
    assert(fp().manifest.get.sources == Map("src0" -> q))
  }

  test("numeric: numbers, booleans, nulls, dates and times shown; strings hidden") {
    val shown = leaves(fp().manifest.get).values.flatten.toSet
    assert(shown.contains("2026-01-02"), "a date")
    assert(shown.contains("9"), "a decimal's digits")
    assert(!shown.contains("paid"), "a string literal")
    assert(shown.contains("status") && shown.contains("revenue"), "names are never hidden")
    val printed = new ManifestPrinter(fp().manifest.get)
    assert(printed.render(fp().manifest.get.roots("output/revenue/expression")) == "orders.amount * 0.9")
  }

  test("all: every value shown; hidden: no value shown, not even a number") {
    assert(leaves(fp(policy = LiteralPolicy.All).manifest.get).values.flatten.toSet.contains("paid"))
    val none = leaves(fp(policy = LiteralPolicy.NoLiterals).manifest.get).values.flatten.toSet
    assert(!none.contains("9") && !none.contains("2026-01-02") && !none.contains("paid"))
    assert(none.contains("amount"))
  }

  test("a hidden value is one opaque node: its hash tells a change apart, nothing under it can be looked up") {
    val m = fp().manifest.get
    val literal = m.nodes.values.find(n => n.tag.contains("Literal") && n.children.headOption.flatMap(m.node).exists(_.tag.contains("String"))).get
    val value = m.node(literal.children.head).get
    assert(value.children.isEmpty && value.display.isEmpty)
    assert(fp(job(status = "refunded")).manifest.get.roots("logic") != m.roots("logic"))
  }

  test("a hidden value stays hidden where the same text is also a name") {
    // a column named status, and a string literal 'status': one leaf, the literal's value node opaque
    val plan = Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(NamedExpr("s", Comparison("=", col("status"), Literal("status", "string"))))))
    val m = TransformationFingerprinter.fingerprint(plan, None, None, Some(LiteralPolicy.Numeric)).manifest.get
    assert(new ManifestPrinter(m).render(m.roots("output/s/expression")) == "orders.status = <string>")
  }

  test("toMap and fromMap give the same manifest back, from Scala or Java maps and any number") {
    val m = fp().manifest.get
    assert(FingerprintManifest.fromMap(m.toMap) == Right(m))
    import scala.collection.JavaConverters._
    def toJava(v: Any): Any = v match {
      case map: Map[_, _] => map.map { case (k, x) => k -> toJava(x) }.asJava
      case l: List[_]     => l.map(toJava).asJava
      case i: Int         => java.lang.Long.valueOf(i.toLong)
      case other          => other
    }
    assert(FingerprintManifest.fromMap(toJava(m.toMap)) == Right(m))
  }

  test("fromMap names what is wrong") {
    val good = fp().manifest.get.toMap
    Seq(
      "x" -> "the manifest is not an object",
      (good - "version") -> "no version",
      (good + ("literals" -> "some")) -> "no literal policy",
      (good - "roots") -> "no roots",
      (good + ("roots" -> 3)) -> "roots is not an object",
      (good - "nodes") -> "no nodes",
      (good + ("nodes" -> Map("h" -> 1))) -> "node h is not an object",
      (good + ("nodes" -> Map("h" -> Map("t" -> "X", "c" -> 1)))) -> "node h's children is not a list"
    ).foreach { case (bad, message) =>
      assert(FingerprintManifest.fromMap(bad).left.exists(_.contains(message)), message)
    }
    assert(FingerprintManifest.fromMap(good - "sources").isRight, "sources may be absent")
  }

  test("the literal policy a setting names") {
    assert(LiteralPolicy.parse("true") == Some(LiteralPolicy.Numeric))
    assert(LiteralPolicy.parse(" Numeric ") == Some(LiteralPolicy.Numeric))
    assert(LiteralPolicy.parse("ALL") == Some(LiteralPolicy.All))
    assert(LiteralPolicy.parse("hidden") == Some(LiteralPolicy.NoLiterals))
    assert(LiteralPolicy.parse("none").isEmpty, "none would read as no manifest at all: not a policy")
    Seq("false", "", "yes").foreach(v => assert(LiteralPolicy.parse(v).isEmpty, v))
  }

  test("a leaf is shown as its text, a one-byte boolean as true or false, anything else in hexadecimal") {
    assert(FingerprintManifest.display("amount".getBytes("UTF-8").toVector) == "amount")
    assert(FingerprintManifest.display(Vector(1.toByte)) == "true")
    assert(FingerprintManifest.display(Vector(0.toByte)) == "false")
    assert(FingerprintManifest.display(Vector(2.toByte, 0xff.toByte)) == "0x02ff")
    assert(FingerprintManifest.display("a\tb\nc".getBytes("UTF-8").toVector) == "a\tb\nc")
  }

  test("which literals each policy shows, by kind and type") {
    import LiteralPolicy._
    assert(shows(Numeric, "Int", "integer") && shows(Numeric, "Null", "string") && shows(Numeric, "Boolean", "boolean"))
    assert(shows(Numeric, "UnrecognizedLiteralValueType", "timestamp") && shows(Numeric, "UnrecognizedLiteralValueType", "DATE"))
    assert(!shows(Numeric, "UnrecognizedLiteralValueType", "map<string,int>"))
    assert(!shows(Numeric, "String", "date"), "a string is hidden whatever type it is cast to")
    assert(!shows(Numeric, "Binary", "binary"))
    assert(shows(All, "String", "string") && !shows(NoLiterals, "Int", "integer"))
  }
}

/** A fingerprint read back from what an event publishes (`TransformationFingerprint.fromMap`). */
class TransformationFingerprintFromMapSpec extends AnyFunSuite {
  private val q = "s3://lake/orders"
  private val plan = Write(DatasetRef("out"), Project(Read(DatasetRef(q)), List(
    NamedExpr("v", UDF(Some("f"), List(ColumnReference(ColumnRef("a", Some(q)))), Some("ScalaUDF"), Some("jvm:1"))),
    NamedExpr("p", UDF(Some("g"), Nil, Some("PythonUDF"))))))

  test("toMap and fromMap give the same fingerprint back, every level, with or without a manifest") {
    val mutation = Some(RowMutation(matchCondition = Some(Comparison("=", ColumnReference(ColumnRef("a", Some(q))), Literal(1, "integer")))))
    val full = TransformationFingerprinter.fingerprint(plan, mutation, Some(Set("evalMode=ANSI")), Some(LiteralPolicy.All))
    assert(TransformationFingerprint.fromMap(full.toMap) == Right(full))
    val bare = TransformationFingerprinter.fingerprint(plan)
    assert(TransformationFingerprint.fromMap(bare.toMap) == Right(bare))
  }

  test("a level an older Invaract did not publish reads as absent, null or missing alike") {
    val f = TransformationFingerprinter.fingerprint(plan)
    val old = f.toMap - "code" - "equivalent" + ("logic" -> null)
    val read = TransformationFingerprint.fromMap(old).toOption.get
    assert(read.code.isEmpty && read.equivalent.isEmpty && read.logic.isEmpty && read.overall == f.overall)
    val noColumnCode = f.toMap + ("outputs" -> f.outputs.map { case (k, o) => k -> (o.toMap - "code") })
    assert(TransformationFingerprint.fromMap(noColumnCode).toOption.get.outputs.values.forall(_.code.isEmpty))
  }

  test("what is wrong, named") {
    val good = TransformationFingerprinter.fingerprint(plan).toMap
    Seq(
      "x" -> "the fingerprints is not an object",
      (good - "version") -> "have no version",
      (good - "overall") -> "no overall",
      (good + ("overall" -> Map("version" -> 6, "algorithm" -> "SHA-256"))) -> "overall has no value",
      (good + ("overall" -> Map("version" -> 6, "value" -> "x"))) -> "overall has no algorithm",
      (good + ("overall" -> Map("value" -> "x"))) -> "overall has no version",
      (good + ("inputs" -> 1)) -> "inputs is not an object",
      (good + ("outputs" -> Map("v" -> Map()))) -> "column v has no expression",
      (good + ("outputs" -> Map("v" -> 3))) -> "column v is not an object",
      (good + ("code" -> 3)) -> "code is not an object"
    ).foreach { case (bad, message) =>
      assert(TransformationFingerprint.fromMap(bad).left.exists(_.contains(message)), message)
    }
  }
}
