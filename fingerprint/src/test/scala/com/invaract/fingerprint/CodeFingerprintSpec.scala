// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** The code level (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 18): `logic`, and each column's `combined`, with
  * the code of the functions they call folded in, as the adapter identified it (`UDF.code`). */
class CodeFingerprintSpec extends AnyFunSuite {

  private val q = "raw.orders"
  private def col(name: String) = ColumnReference(ColumnRef(name, Some(q)))
  private def udf(name: Option[String], code: Option[String], engineType: Option[String] = Some("ScalaUDF")) =
    UDF(name, List(col("email")), engineType, code)

  /** `email` cleaned by `f`, `domain` by `g`, `id` passed through. */
  private def job(f: Expr, g: Expr = Function("LOWER", List(col("email")))): Plan =
    Write(DatasetRef("gold.customers"), Project(Read(DatasetRef(q)), List(
      NamedExpr("id", col("id")), NamedExpr("email", f), NamedExpr("domain", g))))

  private def fp(plan: Plan, mutation: Option[RowMutation] = None) = TransformationFingerprinter.fingerprint(plan, mutation)

  test("with no function at all, code is logic and each column's code its combined; nothing is listed") {
    val f = fp(job(Function("TRIM", List(col("email")))))
    assert(f.code.get.fingerprint == f.logic.get)
    assert(f.code.get.functions.isEmpty && f.code.get.unidentified.isEmpty)
    f.outputs.values.foreach(o => assert(o.code.get == o.combined))
  }

  test("a function no identity was computed for leaves code equal to logic, and is listed as unidentified") {
    val f = fp(job(udf(Some("clean"), None)))
    assert(f.code.get.fingerprint == f.logic.get)
    assert(f.code.get.functions.isEmpty)
    assert(f.code.get.unidentified == List("clean (ScalaUDF)"))
    assert(f.outputs("email").code.get == f.outputs("email").combined)
  }

  test("an identified function's code moves code - the job's and the column's - and no other fingerprint") {
    val before = fp(job(udf(Some("clean"), Some("jvm:aaa"))))
    val edited = fp(job(udf(Some("clean"), Some("jvm:bbb"))))
    assert(before.logic == edited.logic && before.overall == edited.overall)
    def combinedByOutput(t: TransformationFingerprint) = t.outputs.map { case (name, output) => name -> output.combined }
    assert(combinedByOutput(before) == combinedByOutput(edited))
    assert(before.code.get.fingerprint != edited.code.get.fingerprint, "the body was edited")
    assert(before.outputs("email").code != edited.outputs("email").code, "the column that calls it")
    assert(before.outputs("id").code == edited.outputs("id").code, "a column that does not call it")
    assert(before.outputs("domain").code == edited.outputs("domain").code)
  }

  test("with a function identified, code differs from logic, and a column that calls none still has its combined") {
    val f = fp(job(udf(Some("clean"), Some("jvm:aaa"))))
    assert(f.code.get.fingerprint != f.logic.get)
    assert(f.outputs("email").code.get != f.outputs("email").combined)
    assert(f.outputs("id").code.get == f.outputs("id").combined)
    assert(f.outputs("domain").code.get == f.outputs("domain").combined)
    assert(f.code.get.functions == List("clean (ScalaUDF) jvm:aaa"))
    assert(f.code.get.unidentified.isEmpty)
  }

  test("the same code fingerprints the same, from plans built separately") {
    assert(fp(job(udf(Some("clean"), Some("jvm:aaa")))).code == fp(job(udf(Some("clean"), Some("jvm:aaa")))).code)
    assert(fp(job(udf(Some("clean"), Some("jvm:aaa")))).outputs("email").code == fp(job(udf(Some("clean"), Some("jvm:aaa")))).outputs("email").code)
  }

  test("which function has which code counts: two functions swapping their bodies moves code") {
    val one = fp(job(udf(Some("clean"), Some("jvm:aaa")), udf(Some("domain"), Some("jvm:bbb"))))
    val swapped = fp(job(udf(Some("clean"), Some("jvm:bbb")), udf(Some("domain"), Some("jvm:aaa"))))
    assert(one.logic == swapped.logic)
    assert(one.code.get.fingerprint != swapped.code.get.fingerprint)
    assert(one.code.get.functions == List("clean (ScalaUDF) jvm:aaa", "domain (ScalaUDF) jvm:bbb"), "sorted")
    assert(swapped.code.get.functions == List("clean (ScalaUDF) jvm:bbb", "domain (ScalaUDF) jvm:aaa"))
  }

  test("one identified function among unidentified ones: code differs from logic, and both lists are filled") {
    val f = fp(job(udf(Some("clean"), Some("jvm:aaa")), udf(None, None, Some("PythonUDF"))))
    assert(f.code.get.fingerprint != f.logic.get)
    assert(f.code.get.functions == List("clean (ScalaUDF) jvm:aaa"))
    assert(f.code.get.unidentified == List("<anonymous> (PythonUDF)"))
    assert(f.outputs("domain").code.get == f.outputs("domain").combined, "an unidentified function adds nothing")
  }

  test("each function is listed once, sorted; one without an engine type has no parentheses") {
    val f = fp(job(udf(Some("zeta"), None, None), udf(Some("alpha"), None, None)))
    assert(f.code.get.unidentified == List("alpha", "zeta"))
    val twice = fp(job(udf(Some("clean"), Some("jvm:aaa")), udf(Some("clean"), Some("jvm:aaa"))))
    assert(twice.code.get.functions == List("clean (ScalaUDF) jvm:aaa"))
  }

  test("a function in a MERGE's condition counts: its code moves code, not logic") {
    def mutation(code: String) = RowMutation(matchCondition = Some(Comparison("=", UDF(Some("key"), List(col("id")), Some("ScalaUDF"), Some(code)), col("id"))))
    val plan = job(Function("TRIM", List(col("email"))))
    val a = fp(plan, Some(mutation("jvm:aaa")))
    val b = fp(plan, Some(mutation("jvm:bbb")))
    assert(a.logic == b.logic && a.rowMutation == b.rowMutation)
    assert(a.code.get.fingerprint != b.code.get.fingerprint)
    assert(a.code.get.functions == List("key (ScalaUDF) jvm:aaa"))
    val withoutMutation = fp(plan)
    assert(withoutMutation.code.get.fingerprint == withoutMutation.logic.get)
  }

  test("a function in a filter decides which rows there are: its code moves the job's code, and no column's") {
    def filtered(code: String) = Write(DatasetRef("out"), Project(Filter(Read(DatasetRef(q)), UDF(None, List(col("id")), Some("TypedFilter"), Some(code))),
      List(NamedExpr("id", col("id")))))
    val a = fp(filtered("jvm:aaa"))
    val b = fp(filtered("jvm:bbb"))
    assert(a.code.get.fingerprint != b.code.get.fingerprint)
    assert(a.outputs("id").code == b.outputs("id").code)
    assert(a.code.get.functions == List("<anonymous> (TypedFilter) jvm:aaa"))
  }

  test("the code level of the same job is the same whatever datasets it reads and writes, as logic is") {
    def at(source: String, target: String) = Write(DatasetRef(target), Project(Read(DatasetRef(source)),
      List(NamedExpr("e", UDF(Some("clean"), List(ColumnReference(ColumnRef("email", Some(source)))), Some("ScalaUDF"), Some("jvm:aaa"))))))
    assert(fp(at("dev.orders", "dev.out")).code == fp(at("prod.orders", "prod.out")).code)
  }

  test("CodeFingerprint.toMap carries the fingerprint and both lists") {
    val c = CodeFingerprint(Fingerprint(6, "SHA-256", "abc"), List("f jvm:1"), List("g"))
    assert(c.toMap == Map("version" -> 6, "algorithm" -> "SHA-256", "value" -> "abc", "functions" -> List("f jvm:1"), "unidentified" -> List("g")))
  }
}
