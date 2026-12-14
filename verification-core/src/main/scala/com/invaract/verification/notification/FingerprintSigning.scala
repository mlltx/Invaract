// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification.notification

import java.nio.charset.StandardCharsets.UTF_8
import java.security.{KeyFactory, PrivateKey, PublicKey, Signature}
import java.security.spec.{PKCS8EncodedKeySpec, X509EncodedKeySpec}
import java.util.Base64

import scala.util.Try

import com.invaract.fingerprint.{FingerprintAttestation, TransformationFingerprint}

/** Signing published fingerprints (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 20), so a fingerprint read from an
  * event store can be shown to be the one a run published: not edited since, and not copied from another run's event.
  *
  * What is signed is `statement`: the run the event is about (its type, contract, timestamp, run, job and write) and a
  * hash of the fingerprint with its manifest, every string as published (`JsonText.publishedCanonical`). A signature proves that
  * whoever held the private key published it; it says nothing of whether the job that ran was the one meant to - anyone
  * who can read the key where jobs run can sign what they like. */
object FingerprintSigning {

  /** The signature algorithm for each kind of key, in the order a key is tried. Ed25519 needs Java 15 or later. */
  private val Algorithms = List("EC" -> "SHA256withECDSA", "RSA" -> "SHA256withRSA", "Ed25519" -> "Ed25519")

  /** A private key to sign with, read from PEM (`-----BEGIN PRIVATE KEY-----`, PKCS#8), as `openssl genpkey` writes it. */
  final class SigningKey private[FingerprintSigning] (key: PrivateKey, val algorithm: String) {
    def sign(statement: String): String = {
      val s = Signature.getInstance(algorithm)
      s.initSign(key)
      s.update(statement.getBytes(UTF_8))
      Base64.getEncoder.encodeToString(s.sign())
    }
    override def toString: String = s"SigningKey($algorithm)"
  }

  /** A public key to check signatures with, read from PEM (`-----BEGIN PUBLIC KEY-----`), as `openssl pkey -pubout`
    * writes it. */
  final class VerifyingKey private[FingerprintSigning] (key: PublicKey, val algorithm: String) {
    def verifies(statement: String, attestation: FingerprintAttestation): Boolean =
      attestation.algorithm == algorithm && Try {
        val s = Signature.getInstance(algorithm)
        s.initVerify(key)
        s.update(statement.getBytes(UTF_8))
        s.verify(Base64.getDecoder.decode(attestation.signature))
      }.getOrElse(false)
  }

  def signingKey(pem: String): Either[String, SigningKey] =
    decode(pem, "PRIVATE KEY", "private key", "openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256").flatMap { der =>
      parse(der, (f, d) => f.generatePrivate(new PKCS8EncodedKeySpec(d))).map { case (k, a) => new SigningKey(k, a) }
        .toRight("it is not an EC, RSA or Ed25519 private key")
    }

  def verifyingKey(pem: String): Either[String, VerifyingKey] =
    decode(pem, "PUBLIC KEY", "public key", "openssl pkey -in private.pem -pubout").flatMap { der =>
      parse(der, (f, d) => f.generatePublic(new X509EncodedKeySpec(d))).map { case (k, a) => new VerifyingKey(k, a) }
        .toRight("it is not an EC, RSA or Ed25519 public key")
    }

  /** The bytes of the `label` block of `pem`, or what is wrong. */
  private def decode(pem: String, label: String, what: String, howToMake: String): Either[String, Array[Byte]] = {
    val begin = s"-----BEGIN $label-----"
    val end = s"-----END $label-----"
    val from = pem.indexOf(begin)
    val to = pem.indexOf(end)
    if (from < 0 || to < from)
      Left(s"it holds no $what in PEM form ($begin ... $end); make one with: $howToMake")
    else Try(Base64.getDecoder.decode(pem.substring(from + begin.length, to).replaceAll("\\s", ""))).toOption.toRight(s"its $label block is not base64")
  }

  private def parse[K](der: Array[Byte], generate: (KeyFactory, Array[Byte]) => K): Option[(K, String)] =
    Algorithms.iterator.flatMap { case (family, algorithm) =>
      Try(generate(KeyFactory.getInstance(family), der)).toOption.map(_ -> algorithm)
    }.find(_ => true)

  /** What a signature covers, from an event's fields as `NotificationJson` publishes them (or as a reader parses them back)
    * and the fingerprint it carries. The same text on both sides: every string as published (`JsonText.publishedCanonical`),
    * the fingerprint by the hash of its canonical JSON without its attestation. */
  def statement(event: Map[String, Any], fingerprint: TransformationFingerprint): String = {
    def text(v: Any): String = v match {
      case null | None => ""
      case Some(x)     => text(x)
      case n: Number   => n.longValue.toString
      case other       => String.valueOf(other)
    }
    // the job as an event holds it (`JobInfo.toMap`, maybe in an Option) or as a reader parses it back (a Java map)
    val job: Any => Option[Any] = event.get("job") match {
      case Some(Some(m: Map[_, _]))     => m.asInstanceOf[Map[Any, Any]].get
      case Some(m: Map[_, _])           => m.asInstanceOf[Map[Any, Any]].get
      case Some(m: java.util.Map[_, _]) => k => Option(m.get(k))
      case _                            => _ => None
    }
    JsonText.publishedCanonical(Map(
      "statement" -> "invaract-fingerprint-attestation/1",
      "eventType" -> text(event.get("eventType")),
      "contract" -> text(event.get("contract")),
      "timestamp" -> text(event.get("timestamp")),
      "runId" -> text(event.get("runId")),
      "writeKey" -> text(event.get("writeKey")),
      "writeLocation" -> text(event.get("writeLocation")),
      "jobId" -> text(job("jobId")),
      "jobName" -> text(job("name")),
      "jobRunId" -> text(job("runId")),
      "fingerprint" -> NotificationJson.sha256Hex(JsonText.publishedCanonical(fingerprint.copy(attestation = None).toMap))
    ))
  }

  /** `event` with its fingerprint signed by `key`, for an event that carries one; any other as it is. */
  def signed(event: NotificationEvent, key: SigningKey): NotificationEvent = {
    // the statement reads the event's own fields; the fingerprint is passed apart, so it is not rendered into them
    def attest(fields: Map[String, Any], fp: TransformationFingerprint) =
      fp.copy(attestation = Some(FingerprintAttestation(key.algorithm, key.sign(statement(fields, fp)))))
    event match {
      case e: ContractValidationEvent if e.fingerprints.isDefined =>
        e.copy(fingerprints = e.fingerprints.map(attest(NotificationJson.fields(e.copy(fingerprints = None)), _)))
      case e: ContractInferenceEvent if e.fingerprints.isDefined =>
        e.copy(fingerprints = e.fingerprints.map(attest(NotificationJson.fields(e.copy(fingerprints = None)), _)))
      case other => other
    }
  }
}

/** Publishes every event to `inner`, each fingerprint in it signed with `key` (`FingerprintSigning`). */
final class SigningNotificationSink(val inner: NotificationSink, key: FingerprintSigning.SigningKey) extends NotificationSink {
  override def publish(event: NotificationEvent): Unit = inner.publish(FingerprintSigning.signed(event, key))
  override def deliver(event: NotificationEvent): Unit = inner.deliver(FingerprintSigning.signed(event, key))
  override def flush(timeoutMs: Long): Unit = inner.flush(timeoutMs)
  override def endRun(job: Option[JobInfo]): Unit = inner.endRun(job)
}
