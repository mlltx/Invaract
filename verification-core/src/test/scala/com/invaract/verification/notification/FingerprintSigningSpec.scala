// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import java.security.KeyPairGenerator
import java.security.spec.ECGenParameterSpec
import java.util.Base64

import com.invaract.fingerprint.{FingerprintAttestation, LiteralPolicy, SensitiveColumns, TransformationFingerprint, TransformationFingerprinter}
import com.invaract.ir._
import com.invaract.verification.{AttachSetup, ConfigSource, FingerprintDiffCommand, InvaractConf}
import org.scalatest.funsuite.AnyFunSuite

/** A published fingerprint signed by a key the platform holds, and checked with `fingerprint-diff --verify`. */
class FingerprintSigningSpec extends AnyFunSuite {

  private def pem(label: String, der: Array[Byte]) =
    s"-----BEGIN $label-----\n${Base64.getMimeEncoder(64, "\n".getBytes).encodeToString(der)}\n-----END $label-----\n"
  private def pair(family: String) = {
    val g = KeyPairGenerator.getInstance(family)
    if (family == "EC") g.initialize(new ECGenParameterSpec("secp256r1")) else if (family == "RSA") g.initialize(2048)
    val p = g.generateKeyPair()
    (pem("PRIVATE KEY", p.getPrivate.getEncoded), pem("PUBLIC KEY", p.getPublic.getEncoded))
  }
  private lazy val (ecPrivate, ecPublic) = pair("EC")
  private lazy val (_, otherPublic) = pair("EC")
  private def key = FingerprintSigning.signingKey(ecPrivate).toOption.get

  private val q = "s3a://AKIA1:s3cr3t@lake/orders"
  private def col(n: String) = ColumnReference(ColumnRef(n, Some(q)))
  private def fingerprint(rate: String) = TransformationFingerprinter.fingerprint(
    Write(DatasetRef("s3://lake/out"), Project(Read(DatasetRef(q)), List(NamedExpr("revenue", Arithmetic("*", List(col("amount"), Literal(BigDecimal(rate), "decimal"))))))),
    None, None, Some(LiteralPolicy.All), SensitiveColumns.None, None)
  private def event(rate: String, timestamp: Long = 1000L) =
    ContractValidationEvent("orders@1.0.0", "PASSED", Nil, timestamp, Map.empty, runId = Some("run-1"), fingerprints = Some(fingerprint(rate)),
      job = Some(JobInfo(jobId = Some("orders_daily"), name = Some("orders"))), writeKey = Some("w1"))

  /** The JSON line a sink writes for `e`, signed. */
  private def published(e: NotificationEvent): String = {
    val sink = new TestNotificationSink
    new SigningNotificationSink(sink, key).publish(e)
    NotificationJson.toJson(sink.events.head)
  }
  private def diff(files: (String, String)*)(args: String*) =
    FingerprintDiffCommand.run(args.toList, files.toMap.get(_).toRight("there is no such file."))

  test("keys: EC, RSA and Ed25519, in PEM; anything else says what is wrong and how to make one") {
    assert(FingerprintSigning.signingKey(ecPrivate).map(_.algorithm) == Right("SHA256withECDSA"))
    assert(FingerprintSigning.verifyingKey(ecPublic).map(_.algorithm) == Right("SHA256withECDSA"))
    val (rsaPrivate, rsaPublic) = pair("RSA")
    assert(FingerprintSigning.signingKey(rsaPrivate).map(_.algorithm) == Right("SHA256withRSA"))
    assert(FingerprintSigning.verifyingKey(rsaPublic).map(_.algorithm) == Right("SHA256withRSA"))
    if (scala.util.Try(KeyPairGenerator.getInstance("Ed25519")).isSuccess) {
      val (edPrivate, edPublic) = pair("Ed25519")
      assert(FingerprintSigning.signingKey(edPrivate).map(_.algorithm) == Right("Ed25519"))
      assert(FingerprintSigning.verifyingKey(edPublic).map(_.algorithm) == Right("Ed25519"))
    }
    assert(FingerprintSigning.signingKey(ecPublic) == Left("it holds no private key in PEM form (-----BEGIN PRIVATE KEY----- ... -----END PRIVATE KEY-----); " +
      "make one with: openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256"))
    assert(FingerprintSigning.verifyingKey(ecPrivate).left.exists(_.contains("make one with: openssl pkey -in private.pem -pubout")))
    assert(FingerprintSigning.signingKey("-----BEGIN PRIVATE KEY-----\n%%%\n-----END PRIVATE KEY-----") == Left("its PRIVATE KEY block is not base64"))
    assert(FingerprintSigning.signingKey(pem("PRIVATE KEY", Array[Byte](1, 2, 3))) == Left("it is not an EC, RSA or Ed25519 private key"))
    assert(FingerprintSigning.verifyingKey(pem("PUBLIC KEY", Array[Byte](1, 2, 3))) == Left("it is not an EC, RSA or Ed25519 public key"))
    assert(FingerprintSigning.signingKey("-----END PRIVATE KEY----- -----BEGIN PRIVATE KEY-----").isLeft, "an end before the beginning")
    assert(key.toString == "SigningKey(SHA256withECDSA)")
  }

  test("a signed run verifies as published, credentials scrubbed and all; the report is as without --verify") {
    val files = Seq("b" -> published(event("0.9")), "a" -> published(event("0.95", 2000L)), "k.pub" -> ecPublic)
    assert(!files.map(_._2).mkString.contains("s3cr3t"), "published scrubbed")
    val verified = diff(files: _*)("--verify", "k.pub", "b", "a")
    assert(verified.status == 0 && verified.err == "", verified)
    assert(verified.out == diff(files: _*)("b", "a").out)
    assert(verified.out.contains("orders.amount * 0.9\n        -> orders.amount * 0.95"))
  }

  test("an event changed after it was signed, or another run's fingerprint put in it, does not verify") {
    val signed = published(event("0.9"))
    val mismatch = "its signature does not match the public key: the event was changed after it was signed, or signed with another key."
    def check(text: String) = diff("b" -> text, "a" -> published(event("0.95")), "k.pub" -> ecPublic)("--verify", "k.pub", "b", "a")
    assert(check(signed).status == 0)
    Seq(
      signed.replace("\"v\": \"0.9\"", "\"v\": \"0.8\"").replace("\"v\": \"9\"", "\"v\": \"8\""), // a manifest value
      signed.replace("\"timestamp\": 1000", "\"timestamp\": 1001"),                              // the run
      signed.replace("\"runId\": \"run-1\"", "\"runId\": \"run-2\""),
      signed.replace("\"writeKey\": \"w1\"", "\"writeKey\": \"w2\""),
      signed.replace("\"contract\": \"orders@1.0.0\"", "\"contract\": \"orders@2.0.0\""),
      signed.replace("\"jobId\": \"orders_daily\"", "\"jobId\": \"other\""),
      signed.replace("\"name\": \"orders\"", "\"name\": \"other\"")
    ).foreach { tampered =>
      assert(tampered != signed)
      val o = check(tampered)
      assert(o.status == 2 && o.err == s"BEFORE (b): $mismatch", o)
    }
    // another run's signed fingerprint, moved into this event
    val other = published(event("0.9", 5000L))
    val moved = signed.replace(signed.substring(signed.indexOf("\"fingerprints\"")), other.substring(other.indexOf("\"fingerprints\"")))
    assert(check(moved).err == s"BEFORE (b): $mismatch")
    // the right event, checked against another key
    assert(diff("b" -> signed, "a" -> signed, "o.pub" -> otherPublic)("--verify", "o.pub", "b", "a").err == s"BEFORE (b): $mismatch")
  }

  test("--verify refuses what it cannot check: an unsigned run, a fingerprint on its own, a key it cannot read") {
    val unsigned = NotificationJson.toJson(event("0.9"))
    val signed = published(event("0.9"))
    val alone = NotificationJson.anyToJson(fingerprint("0.9").toMap)
    val files = Seq("u" -> unsigned, "s" -> signed, "f" -> alone, "k.pub" -> ecPublic, "bad.pub" -> "not a key")
    assert(diff(files: _*)("--verify", "k.pub", "s", "u") == FingerprintDiffCommand.Outcome("",
      "AFTER (u): its fingerprint is not signed.\n  Sign runs with the fingerprintSigningKeyEnv setting, and compare runs made after that.", 2))
    assert(diff(files: _*)("--verify", "k.pub", "f", "s").err ==
      "BEFORE (f): it is a fingerprint saved on its own: a signature covers the event it was published in, so give the events file.")
    assert(diff(files: _*)("--verify", "none.pub", "s", "s") == FingerprintDiffCommand.Outcome("", "--verify (none.pub): there is no such file.", 2))
    assert(diff(files: _*)("--verify", "bad.pub", "s", "s").err.startsWith("--verify (bad.pub): it holds no public key in PEM form"))
    assert(diff(files: _*)("u", "s").status == 0, "without --verify, signed or not is no matter")
    assert(FingerprintDiffCommand.parse(List("a", "b", "--verify")) ==
      Left("--verify needs the public key file the runs were signed for, as in: --verify signing.pub"))
    assert(FingerprintDiffCommand.parse(List("--verify", "k", "a", "b")).map(_.verify) == Right(Some("k")))
    assert(FingerprintDiffCommand.Usage.contains("--verify KEY"))
  }

  test("every event that carries a fingerprint is signed, an inference event's too; others pass as they are") {
    val sink = new TestNotificationSink
    val signing = new SigningNotificationSink(sink, key)
    val inference = ContractInferenceEvent("INFERRED", None, Some("s3://lake/out"), None, None, Nil, Nil, Some(fingerprint("0.9")),
      JobInfo(jobId = Some("j")), 1L, Map.empty)
    val write = WriteEvent(None, "s3://lake/out", Some("parquet"), None, Nil, 1L, Map.empty)
    signing.publish(inference)
    signing.publish(write)
    signing.publish(event("0.9").copy(fingerprints = None))
    val List(signedInference: ContractInferenceEvent, w, plain: ContractValidationEvent) = sink.events
    val attestation = signedInference.fingerprints.flatMap(_.attestation).get
    assert(FingerprintSigning.verifyingKey(ecPublic).toOption.get.verifies(
      FingerprintSigning.statement(NotificationJson.fields(signedInference), signedInference.fingerprints.get), attestation))
    assert(w == write && plain.fingerprints.isEmpty)
    // a fingerprint read back carries its attestation
    assert(TransformationFingerprinter.fromMap(signedInference.fingerprints.get.toMap).map(_.attestation) == Right(Some(attestation)))
    assert(TransformationFingerprinter.fromMap(fingerprint("0.9").toMap ++ Map("attestation" -> Map("algorithm" -> "x"))) ==
      Left("the attestation has no signature"))
    assert(TransformationFingerprinter.fromMap(fingerprint("0.9").toMap ++ Map("attestation" -> Map("signature" -> "x"))) ==
      Left("the attestation has no algorithm"))
    assert(!FingerprintSigning.verifyingKey(ecPublic).toOption.get.verifies("anything", FingerprintAttestation("SHA256withRSA", attestation.signature)),
      "a signature of another algorithm than the key's never verifies")
    assert(!FingerprintSigning.verifyingKey(ecPublic).toOption.get.verifies("anything", FingerprintAttestation("SHA256withECDSA", "%%")))
  }

  test("the signing sink delivers what it signs through the inner sink's deliver") {
    var delivered: List[NotificationEvent] = Nil
    val inner = new NotificationSink {
      def publish(event: NotificationEvent): Unit = fail("deliver must not fall back to publish")
      override def deliver(event: NotificationEvent): Unit = delivered :+= event
    }
    new SigningNotificationSink(inner, key).deliver(event("0.9"))
    val List(signed: ContractValidationEvent) = delivered
    assert(signed.fingerprints.flatMap(_.attestation).isDefined)
  }

  test("the signing sink passes flush and the run's end on") {
    var flushed = 0L
    var ended: Option[JobInfo] = None
    val inner = new NotificationSink {
      def publish(event: NotificationEvent): Unit = ()
      override def flush(timeoutMs: Long): Unit = flushed = timeoutMs
      override def endRun(job: Option[JobInfo]): Unit = ended = job
    }
    val sink = new SigningNotificationSink(inner, key)
    sink.flush(42L)
    sink.endRun(Some(JobInfo(jobId = Some("j"))))
    assert(flushed == 42L && ended.flatMap(_.jobId).contains("j"))
  }

  test("fingerprintSigningKeyEnv: the variable holding the key; every sink the settings build signs; a key it cannot use stops the job") {
    def config(entries: Map[String, String], env: Map[String, String]) = new ConfigSource {
      def get(name: String): Option[String] = entries.get(name)
      override def environment(name: String): Option[String] = env.get(name)
    }
    val notify = java.nio.file.Files.createTempFile("notify", ".properties")
    java.nio.file.Files.write(notify, "sink.enabled=true\nsink.class=com.invaract.verification.notification.LoggingNotificationSink\n".getBytes)
    try {
      val settings = Map(InvaractConf.NotifyConfig -> notify.toString, InvaractConf.FingerprintSigningKeyEnv -> "SIGNING_KEY")
      val withKey = config(settings, Map("SIGNING_KEY" -> ecPrivate))
      assert(AttachSetup.signingKey(withKey).map(_.algorithm).contains("SHA256withECDSA"))
      assert(AttachSetup.strictSink(withKey).exists(_.isInstanceOf[SigningNotificationSink]))
      assert(AttachSetup.lenientSink(withKey).exists(_.isInstanceOf[SigningNotificationSink]))
      val given = new TestNotificationSink
      val joined = AttachSetup.withOpenLineage(Some(given), withKey)
      assert(joined.collect { case s: SigningNotificationSink => s.inner }.contains(given), "a sink the job's code gives is signed too")
      assert(AttachSetup.withOpenLineage(joined, withKey).exists(_ eq joined.get), "never signed twice")
      assert(AttachSetup.signingKey(config(Map.empty, Map.empty)).isEmpty)
      assert(!AttachSetup.strictSink(config(settings - InvaractConf.FingerprintSigningKeyEnv, Map.empty)).exists(_.isInstanceOf[SigningNotificationSink]))
      assert(AttachSetup.signingKey(config(settings.updated(InvaractConf.FingerprintSigningKeyEnv, " "), Map.empty)).isEmpty)
      val unset = intercept[IllegalArgumentException](AttachSetup.strictSink(config(settings, Map.empty)))
      assert(unset.getMessage == "'fingerprintSigningKeyEnv' names the environment variable 'SIGNING_KEY', which is not set.")
      val bad = intercept[IllegalArgumentException](AttachSetup.signingKey(config(settings, Map("SIGNING_KEY" -> ecPublic))))
      assert(bad.getMessage.startsWith("'fingerprintSigningKeyEnv' names the environment variable 'SIGNING_KEY', but it holds no private key in PEM form"))
      // dry run: a key it cannot use costs a warning, never the job; events are published unsigned
      val lenient = AttachSetup.lenientSink(config(settings, Map("SIGNING_KEY" -> " ")))
      assert(lenient.isDefined && !lenient.exists(_.isInstanceOf[SigningNotificationSink]))
    } finally java.nio.file.Files.delete(notify)
  }
}
