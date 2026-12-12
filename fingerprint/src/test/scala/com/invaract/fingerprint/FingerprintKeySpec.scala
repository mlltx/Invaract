// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._
import org.scalatest.funsuite.AnyFunSuite

/** A keyed fingerprint: every hash an HMAC under a secret, so what a hash hides cannot be guessed back without it
  * (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, "Keyed fingerprints"). */
class FingerprintKeySpec extends AnyFunSuite {

  private val secret = "k" * 32
  private val key = FingerprintKey(secret).toOption.get
  private val other = FingerprintKey("o" * 32).toOption.get

  private val q = "s3://lake/orders"
  private def col(name: String) = ColumnReference(ColumnRef(name, Some(q)))
  private def job(status: String = "paid", code: String = "jvm:aaa"): Plan =
    Write(DatasetRef("s3://lake/out"), Project(
      Filter(Read(DatasetRef(q)), Comparison("=", col("status"), Literal(status, "string"))),
      List(NamedExpr("id", col("id")), NamedExpr("email", UDF(Some("clean"), List(col("email")), Some("ScalaUDF"), Some(code))))),
      Some("parquet"), Some("overwrite"))
  private val mutation = Some(RowMutation(matchCondition = Some(Comparison("=", col("id"), col("key")))))

  private def fp(plan: Plan = job(), k: Option[FingerprintKey] = Some(key), policy: Option[LiteralPolicy] = Some(LiteralPolicy.Numeric)) =
    TransformationFingerprinter.fingerprint(plan, mutation, Some(Set("evalMode=LEGACY")), policy, SensitiveColumns.None, k)

  /** Every hash a fingerprint publishes. */
  private def all(f: TransformationFingerprint): List[Fingerprint] =
    List(f.overall) ++ f.inputs.values ++ f.outputs.values.flatMap(o => List(o.expression, o.lineage, o.combined) ++ o.code) ++
      f.rowMutation ++ f.logic ++ f.code.map(_.fingerprint) ++ f.configuration.map(_.fingerprint) ++ f.equivalent

  test("a key has at least 32 characters, surrounding whitespace not counted") {
    assert(FingerprintKey("k" * 31) == Left("a fingerprint key needs at least 32 characters, and this one has 31; make a random one with: openssl rand -hex 32"))
    assert(FingerprintKey(s"  ${"k" * 31}\n").isLeft)
    assert(FingerprintKey("k" * 32).isRight)
    assert(FingerprintKey(s" $secret\n").toOption.get.id == key.id, "the same key, read from a file with a newline")
    assert(FingerprintKey.MinLength == 32)
  }

  test("a key is never shown: its id tells two keys apart and nothing about either") {
    assert(key.id.matches("[0-9a-f]{8}"))
    assert(key.id != other.id)
    assert(key.toString == s"FingerprintKey(${key.id})" && !key.toString.contains(secret))
    assert(key.algorithm == s"HMAC-SHA256/${key.id}")
    assert(FingerprintKey.idOf(key.algorithm).contains(key.id) && FingerprintKey.idOf("SHA-256").isEmpty)
  }

  test("keyed, every hash is an HMAC under the key, and the algorithm says which key") {
    val keyed = fp()
    val plain = fp(k = None)
    assert(all(keyed).size == all(plain).size && all(keyed).size > 10)
    assert(all(keyed).forall(_.algorithm == key.algorithm), all(keyed).map(_.algorithm).distinct)
    assert(all(plain).forall(_.algorithm == "SHA-256"))
    assert(all(keyed).forall(_.value.matches("[0-9a-f]{64}")))
    assert(all(keyed).map(_.value).toSet.intersect(all(plain).map(_.value).toSet).isEmpty, "no hash is the plain one")
    assert(all(fp(k = Some(other))).map(_.value).toSet.intersect(all(keyed).map(_.value).toSet).isEmpty, "nor another key's")
    assert(fp() == keyed, "the same key, the same fingerprint")
  }

  test("keyed hashes tell the same changes apart as plain ones") {
    def same(a: Plan, b: Plan, k: Option[FingerprintKey]) = fp(a, k).overall == fp(b, k).overall
    assert(same(job(), job(), Some(key)) && same(job(), job(), None))
    assert(!same(job(), job(status = "open"), Some(key)) && !same(job(), job(status = "open"), None))
    val report = FingerprintDiff.diff(fp(), fp(job(status = "open"))).render("t")
    assert(report == FingerprintDiff.diff(fp(k = None), fp(job(status = "open"), k = None)).render("t"))
  }

  test("a hidden literal's hash is keyed: it cannot be matched against the hash of a guess") {
    val m = fp().manifest.get
    val hiddenValues = m.nodes.collect { case (_, ManifestNode(Some("Literal"), v :: _, _)) if m.nodes(v).children.isEmpty => v }.toSet
    assert(hiddenValues.nonEmpty, "'paid' is a string: hidden under numeric")
    val guess = FingerprintManifest.id(FingerprintHasher.hash(LiteralEncoding.encode("paid", "string") match {
      case CTag("Literal", value :: _) => value
      case other                       => other
    }).value)
    assert(fp(k = None).manifest.get.nodes.contains(guess), "unkeyed, the guess is found")
    assert(!m.nodes.contains(guess), "keyed, it is not")
  }

  test("keyed, a function's code identity is published as its MAC, never as the identity itself") {
    val f = fp()
    val listed = f.code.get.functions
    assert(listed.size == 1 && listed.head.matches("clean \\(ScalaUDF\\) hmac:[0-9a-f]{32}"), listed)
    assert(!f.manifest.get.nodes.values.exists(_.display.exists(_.contains("jvm:aaa"))))
    assert(fp(k = None).code.get.functions == List("clean (ScalaUDF) jvm:aaa"))
    assert(fp(job(code = "jvm:bbb")).code.get.functions != listed, "an edited function still shows")
    assert(fp(job(code = "jvm:bbb")).code.get.fingerprint != f.code.get.fingerprint)
  }

  test("a keyed fingerprint reads back as it was published, its manifest's roots its own") {
    val f = fp()
    assert(TransformationFingerprinter.fromMap(f.toMap) == Right(f))
    assert(f.manifest.get.roots("overall") == FingerprintManifest.id(f.overall.value))
  }
}
