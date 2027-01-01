// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

/** A single hash, tagged with the exact canonicalisation/hash ruleset that
  * produced it — see docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §10. `version`
  * is bumped on *any* change that could change output bytes for some input
  * (a new/renamed/reordered tag, a changed field-order or literal-encoding
  * rule, a changed hash algorithm, ...); comparing two `Fingerprint`s with
  * different `version`s is a decision for a future, out-of-scope
  * comparison stage, not this module — but this shape exists so that stage
  * always has the information to detect the mismatch rather than assume
  * comparability.
  */
final case class Fingerprint(version: Int, algorithm: String, value: String) {

  /** The same field-map shape `Violation.toMap` already establishes for
    * crossing the `spark-adapter` notification JSON boundary (see
    * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §14.5) — kept here, next to
    * the type it describes, rather than in `spark-adapter`, so any future
    * consumer of this module gets the same JSON-friendly shape for free.
    */
  def toMap: Map[String, Any] = Map("version" -> version, "algorithm" -> algorithm, "value" -> value)
}

object FingerprintHasher {

  /** The canonicalisation/encoding ruleset version this object's `hash`
    * implements. See `Fingerprint`'s own doc for what bumping it means.
    * 4: a node's hash is computed from its children's hashes (`Digests`), so a plan that shares nodes is hashed in
    * time and space in proportion to its distinct nodes; every value changed.
    * 5: an output's expression is resolved by ir.Lineage's rule (a union's and an expansion's every candidate, the
    * side of a join a column is from, names matched ignoring case) and carries what its value depends on beside it (an
    * aggregate's grouping keys, a window function's partitioning and ordering); spark-adapter's translation keeps what
    * it used to drop (a cast's full target type and TRY mode, a window frame, a function's written parameters, a
    * sample). Any change to what spark-adapter translates a job into that moves a fingerprint bumps this too (the
    * lineage cross-check's fingerprint baseline holds it).
    * 6: spark-adapter names an alias Spark's analyzer generates (an aggregate `HAVING` or `ORDER BY` uses but the query
    * does not select, `max(status#431)`) without Spark's expression ids, which depend on what else the JVM analyzed:
    * such a job's fingerprint was not the same from run to run (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, §15.1).
    * 7: the same for such an alias in a query that reads a table twice (a subquery, a self-join), where the analyzer had
    * given the columns new ids since it made the name (§15.2).
    */
  val CurrentVersion: Int = 7

  val Algorithm: String = "SHA-256"

  def hash(node: CanonicalNode): Fingerprint = new Digests().fingerprint(node)

  private val HexDigits = "0123456789abcdef".toCharArray

  /** `bytes` as lowercase hexadecimal, two digits a byte. (Formatting each byte with `%02x` was a quarter of a wide
    * table's fingerprint time: docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, "Performance".) */
  private[fingerprint] def toHex(bytes: Array[Byte], length: Int = -1): String = {
    val n = if (length < 0) bytes.length else math.min(length, bytes.length)
    val chars = new Array[Char](n * 2)
    var i = 0
    while (i < n) {
      chars(2 * i) = HexDigits((bytes(i) >> 4) & 0xf)
      chars(2 * i + 1) = HexDigits(bytes(i) & 0xf)
      i += 1
    }
    new String(chars)
  }
}

/** The hash of each canonical node, worked out from its own tag or bytes and its children's hashes (a Merkle hash),
  * and remembered per node object - see docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §10. Hashing the full encoding of
  * the tree instead would cost as much as the tree drawn out in full, which for a plan whose branches rejoin (see
  * `ir.Plan`) is exponential in its size; a node object shared by several parents is hashed here once, and its hash
  * is the same as that of an equal copy, so sharing never changes a fingerprint.
  *
  * What is hashed for a node is self-delimiting, as `Encoding` is: a kind byte, then for a leaf its length and
  * bytes, for a tag its name's length and bytes, the number of its fields, and each field's 32-byte hash. The work
  * is an explicit stack, not recursion: a canonical tree is as deep as the plan it came from.
  *
  * One instance belongs to one fingerprint: it holds on to every node it has hashed.
  */
private[fingerprint] final class Digests(key: Option[FingerprintKey] = None) {
  private val memo = new com.invaract.ir.IdentityMemo[CanonicalNode, Array[Byte]]
  // one digest - or, keyed, one MAC - for every node: each leaves itself reset (looking one up per node was a tenth of
  // the time). Exactly one of the two is set.
  private val md = if (key.isEmpty) java.security.MessageDigest.getInstance(FingerprintHasher.Algorithm) else null
  private val mac = key.map(_.mac()).orNull
  private val algorithm = key.fold(FingerprintHasher.Algorithm)(_.algorithm)

  def fingerprint(node: CanonicalNode): Fingerprint =
    Fingerprint(FingerprintHasher.CurrentVersion, algorithm, hex(node))

  def hex(node: CanonicalNode): String = FingerprintHasher.toHex(of(node))

  /** `node`'s full hash, from the memo when it is already hashed. */
  def full(node: CanonicalNode): Array[Byte] = memo.get(node).getOrElse(of(node))

  /** A manifest's id for `node` (`FingerprintManifest.id`): the first 8 bytes of its hash, from the memo when it is
    * already hashed, as every node is by the time a manifest records it. */
  def id(node: CanonicalNode): String =
    FingerprintHasher.toHex(full(node), FingerprintManifest.IdLength / 2)

  def of(root: CanonicalNode): Array[Byte] = {
    // (node, its fields already hashed?)
    val stack = scala.collection.mutable.Stack[(CanonicalNode, Boolean)]((root, false))
    while (stack.nonEmpty) {
      val (node, ready) = stack.pop()
      if (memo.get(node).isEmpty) node match {
        case CLeaf(bytes) =>
          memo.getOrElseUpdate(node, digest(Encoding.LeafKind, bytes.toArray, Nil))
        case CTag(tag, fields) if ready =>
          memo.getOrElseUpdate(node, digest(Encoding.TagKind, tag.getBytes(java.nio.charset.StandardCharsets.UTF_8), fields.map(f => memo.get(f).get)))
        case CTag(_, fields) =>
          stack.push((node, true))
          fields.foreach(f => stack.push((f, false))) // one already hashed is skipped when it is popped
      }
    }
    memo.get(root).get
  }

  private def digest(kind: Byte, bytes: Array[Byte], children: List[Array[Byte]]): Array[Byte] = {
    if (mac != null) mac.update(kind) else md.update(kind)
    put(Encoding.varInt(bytes.length))
    put(bytes)
    if (kind == Encoding.TagKind) {
      put(Encoding.varInt(children.length))
      children.foreach(put)
    }
    if (mac != null) mac.doFinal() else md.digest()
  }

  private def put(bytes: Array[Byte]): Unit = if (mac != null) mac.update(bytes) else md.update(bytes)
}
