// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import java.nio.charset.StandardCharsets.UTF_8

import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/** A secret that keys every hash of a fingerprint (HMAC-SHA256 instead of SHA-256: docs/SEMANTIC_LINEAGE_FINGERPRINTING.md,
  * "Keyed fingerprints"). A plain hash of a short value can be guessed back: anyone holding a fingerprint can hash
  * `'bob@example.com'`, or every date of birth in a century, and find which one a hidden literal is. Keyed, they cannot
  * without the key. Runs compare only with runs keyed by the same key: `algorithm` says which (`HMAC-SHA256/<id>`).
  *
  * The key is never shown: `toString` gives its id, which tells two keys apart and nothing about either.
  */
final class FingerprintKey private (secret: Array[Byte]) {

  private val spec = new SecretKeySpec(secret, FingerprintKey.MacAlgorithm)

  /** A new MAC under this key: one per user at a time, as a `MessageDigest` is. */
  private[fingerprint] def mac(): Mac = {
    val m = Mac.getInstance(FingerprintKey.MacAlgorithm)
    m.init(spec)
    m
  }

  /** Which key this is: the first 8 hexadecimal digits of the key's own MAC of a fixed text. */
  val id: String = FingerprintHasher.toHex(mac().doFinal("invaract fingerprint key id".getBytes(UTF_8)), 4)

  /** What a fingerprint's `algorithm` says of the hashes this key made. */
  val algorithm: String = FingerprintKey.Prefix + id

  /** A function's code identity as a keyed fingerprint publishes it: its MAC, so a known build cannot be matched against
    * it without the key. */
  private[fingerprint] def code(identity: String): String =
    codes.computeIfAbsent(identity, i => "hmac:" + FingerprintHasher.toHex(mac().doFinal(i.getBytes(UTF_8)), 16))

  // a job's functions are few, and each is met by several canonicalisations
  private val codes = new java.util.concurrent.ConcurrentHashMap[String, String]

  override def toString: String = s"FingerprintKey($id)"
}

object FingerprintKey {
  private val MacAlgorithm = "HmacSHA256"

  private val Prefix = "HMAC-SHA256/"

  /** The id of the key a fingerprint's `algorithm` names (`HMAC-SHA256/<id>`); `None` for one not keyed (`SHA-256`). */
  def idOf(algorithm: String): Option[String] = if (algorithm.startsWith(Prefix)) Some(algorithm.stripPrefix(Prefix)) else None

  /** The fewest characters a key may have: 32, as `openssl rand -hex 16` gives - 128 bits, when random. */
  val MinLength = 32

  /** The key `secret` is (its UTF-8 bytes), or why it cannot be one: shorter than `MinLength`. Surrounding whitespace,
    * as an environment variable set from a file often has, is not part of it. */
  def apply(secret: String): Either[String, FingerprintKey] = {
    val trimmed = secret.trim
    if (trimmed.length < MinLength)
      Left(s"a fingerprint key needs at least $MinLength characters, and this one has ${trimmed.length}; make a random one with: openssl rand -hex 32")
    else Right(new FingerprintKey(trimmed.getBytes(UTF_8)))
  }
}
