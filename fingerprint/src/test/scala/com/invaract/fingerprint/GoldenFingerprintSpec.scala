// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** The exact fingerprints of one plan that has every kind of node and expression, pinned. A change to what any of them
  * canonicalises to - a tag's name, a field's order, a marker, how a read is named in `logic` - changes these values
  * for every job that has such a node. That is a new fingerprint version (`FingerprintHasher.CurrentVersion`, and say
  * why in its doc), never a silent change: two fingerprints with the same version must have been computed alike. Update
  * the values below together with the version, from this test's own failure message.
  */
class GoldenFingerprintSpec extends AnyFunSuite {

  private def col(name: String, scope: String) = ColumnReference(ColumnRef(name, Some(scope)))

  private val orders = Read(DatasetRef("s3://lake/orders"), Some("o"), Some(CatalogIdentity(Some("hive"), Some("spark_catalog"), None, List("sales"), Some("orders"))))
  private val customers = Read(DatasetRef("s3://lake/customers"))

  private val joined = Join(orders, customers, JoinType.LeftOuter, Some(Comparison("=", col("customer_id", "o"), col("id", "s3://lake/customers"))))
  private val filtered = Filter(joined, BooleanExpr("AND", List(Comparison(">", col("amount", "o"), Literal(BigDecimal("1.20"), "decimal")),
    Function("RAND", List(Literal(42L, "long"))))))
  private val projected = Project(filtered, List(
    NamedExpr("id", col("id", "o")),
    NamedExpr("amount", Cast(col("amount", "o"), "decimal(18,2)")),
    NamedExpr("tier", Conditional(List(Comparison(">", col("amount", "o"), Literal(100, "integer")) -> Literal("high", "string")), Some(Literal(null, "string")))),
    NamedExpr("name", UDF(Some("clean"), List(col("name", "s3://lake/customers")), Some("ScalaUDF"))),
    NamedExpr("city", StructField(col("address", "s3://lake/customers"), "city")),
    NamedExpr("pair", StructConstruct(List("a" -> Literal(true, "boolean"), "b" -> Alias("x", Literal(1.5, "double"))))),
    NamedExpr("other", UnknownExpression("something", "Weird", List(col("id", "o")))),
    NamedExpr("tags", Arithmetic("+", List(col("qty", "o"), Literal(1, "integer"))))
  ))
  private val generated = Generate(projected, Function("EXPLODE", List(col("tags", "o"))), List("tag"), outer = true)
  private val windowed = Window(generated, List(NamedExpr("rn", Function("ROW_NUMBER", Nil))), List(col("id", "o")), List(SortOrder(col("amount", "o"), ascending = false)))
  private val aggregated = Aggregate(windowed, List(col("tier", "o"), col("city", "o")),
    List(NamedExpr("tier", col("tier", "o")), NamedExpr("total", AggregateCall("SUM", col("amount", "o"), distinct = true))))
  private val expanded = Expand(aggregated, List(List(col("tier", "o"), Literal(0, "integer")), List(Literal(null, "string"), Literal(1, "integer"))), List("tier", "gid"))
  private val unioned = Union(List(Project(expanded, List(NamedExpr("tier", col("tier", "o")))), UnknownPlan("a view", "View", List(customers))))
  private val plan = Write(DatasetRef("s3://lake/out"), Limit(Sort(unioned, List(SortOrder(col("tier", "o")))), 10, 2), Some("parquet"), Some("overwrite"),
    Some(CatalogIdentity(Some("hive"), Some("spark_catalog"), None, List("gold"), Some("out"))))
  private val mutation = RowMutation(Some(Comparison("=", col("id", "o"), col("id", "s3://lake/customers"))), DeleteScope.Conditional(Literal(true, "boolean")), List("b", "a"))

  private val golden = Map(
    "overall" -> "8901c06097de6b9064936c1623c3b06df1804b4899398e398e353708d087216e",
    "logic" -> "1e198f387c0b7c2eb6f4dd94f66202492d1a8bcf069bfd52f371d175ebb77f08",
    "rowMutation" -> "a977681ccc0084c07cb6cb58fef5b214bcaa9f05724e62835cce88ab6a319595",
    "input s3://lake/orders#0" -> "9e2ce3c905fc5598bcbd1dec51f688310f814b17778612e92d01692f6b743838",
    "input s3://lake/customers#0" -> "a3d57a88e679308f34c337259c20e0439199328752a2b9d853865d1d28d4380d",
    "input s3://lake/customers#1" -> "a3d57a88e679308f34c337259c20e0439199328752a2b9d853865d1d28d4380d",
    "output tier" -> "ae5bf0eaeed37e735f7cea67dafe27d2750c6fc5beb3d45b85c0f1cb4d429d9b"
  )

  test("the fingerprints of a plan with every kind of node are the pinned ones, under the pinned version") {
    val fp = TransformationFingerprinter.fingerprint(plan, Some(mutation))
    val actual = Map(
      "overall" -> fp.overall.value,
      "logic" -> fp.logic.get.value,
      "rowMutation" -> fp.rowMutation.get.value
    ) ++ fp.inputs.map { case (k, v) => s"input $k" -> v.value } ++ fp.outputs.map { case (k, v) => s"output $k" -> v.combined.value }
    assert(fp.version == 7, "the pinned values are version 7's (unchanged from 5: versions 6 and 7 changed spark-adapter's translation, not the canonical form)")
    assert(actual == golden, "a canonical form changed: bump FingerprintHasher.CurrentVersion and pin the new values:\n" +
      actual.toList.sorted.map { case (k, v) => s"""    "$k" -> "$v",""" }.mkString("\n"))
  }

  test("a window column's fingerprint, which carries its partitioning and ordering, is the pinned one") {
    val read = Read(DatasetRef("s3://lake/orders"))
    val q = "s3://lake/orders"
    val w = Window(read, List(NamedExpr("rn", Function("ROW_NUMBER", Nil))), List(ColumnReference(ColumnRef("id", Some(q)))),
      List(SortOrder(ColumnReference(ColumnRef("amount", Some(q))), ascending = false)))
    val fp = TransformationFingerprinter.fingerprint(Write(DatasetRef("s3://lake/out"), Project(w, List(NamedExpr("rn", ColumnReference(ColumnRef("rn", None))))), None, None))
    assert(fp.outputs("rn").expression.value == "e664fa643c995e892b71616dca08ebc10ab4a965c57ff3a9c5f193c93e5d6542", "a canonical form changed: bump FingerprintHasher.CurrentVersion and pin " + fp.outputs("rn").expression.value)
  }

  test("a code fingerprint, the job's and a column's, is the pinned one") {
    val coded = Write(DatasetRef("s3://lake/out"), Project(Read(DatasetRef("s3://lake/orders")), List(
      NamedExpr("name", UDF(Some("clean"), List(ColumnReference(ColumnRef("name", Some("s3://lake/orders")))), Some("ScalaUDF"), Some("jvm:0123abcd"))))))
    val fp = TransformationFingerprinter.fingerprint(coded)
    val actual = (fp.code.get.fingerprint.value, fp.outputs("name").code.get.value)
    assert(actual == ("376649eb161cddfb28359e736d9f416f04acc882eb17b50bf073277ce3df7a3a", "2792282af12cb89144cea92dc882ccb2a739ac96abaddf6c066acc83e4d9102c"), "a canonical form changed: bump FingerprintHasher.CurrentVersion and pin " + actual)
    val withMutation = TransformationFingerprinter.fingerprint(coded, Some(RowMutation(matchCondition = Some(Comparison("=",
      ColumnReference(ColumnRef("id", Some("s3://lake/orders"))), Literal(1, "integer"))))))
    assert(withMutation.code.get.fingerprint.value == "216834a60d59ee1c8cce8015c700985505f19b5d2a91ff612b935976fa939ece", "a canonical form changed: bump FingerprintHasher.CurrentVersion and pin " +
      withMutation.code.get.fingerprint.value)
  }

  test("a configuration's fingerprint is the pinned one") {
    val fp = TransformationFingerprinter.fingerprint(plan, Some(mutation), Some(Set("timeZoneId=UTC", "evalMode=ANSI", "failOnError=true")))
    assert(fp.configuration.get.fingerprint.value == "72016a019dcf9cd843f16479f64221a81c4b6f165a13382eecb32206531d2444", "a canonical form changed: bump FingerprintHasher.CurrentVersion and pin " +
      fp.configuration.get.fingerprint.value)
  }
}
