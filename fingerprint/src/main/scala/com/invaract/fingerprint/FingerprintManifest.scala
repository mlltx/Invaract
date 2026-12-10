// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import java.nio.charset.StandardCharsets.UTF_8

import com.invaract.ir.IdentityMemo

/** Which literal values a manifest shows (docs/FINGERPRINT_CHANGE_REPORTS.md, "Literals and privacy"). Every literal is
  * hashed whatever the policy, so a change to one is always found; the policy decides whether a report can show its
  * value (`amount * 0.9 -> amount * 0.95`) or only that it changed (`a string literal changed`).
  *
  *  - `Numeric` (the default): numbers, booleans, nulls, dates and times. Strings and bytes, which are where personal
  *    data usually is (`WHERE email = 'bob@example.com'`), are hidden.
  *  - `All`: every literal.
  *  - `NoLiterals`: none.
  */
sealed abstract class LiteralPolicy(val name: String)

object LiteralPolicy {
  case object Numeric extends LiteralPolicy("numeric")
  case object All extends LiteralPolicy("all")
  case object NoLiterals extends LiteralPolicy("hidden")

  val Values: List[LiteralPolicy] = List(Numeric, All, NoLiterals)

  /** The policy a setting's value names: `numeric`, `all` or `hidden`, any case, surrounding space ignored; `true` is
    * `numeric`. `None` for any other value: `false` (the manifest is off), or one a caller refuses (`VerificationSetup`). */
  def parse(value: String): Option[LiteralPolicy] = value.trim.toLowerCase match {
    case "true"  => Some(Numeric)
    case other   => Values.find(_.name == other)
  }

  /** The value kinds `Numeric` shows (`LiteralEncoding`'s tags), and the literal types it shows besides them. */
  private[fingerprint] val NumericKinds = Set("Int", "Decimal", "Double", "Float", "Boolean", "Null")
  private[fingerprint] val TemporalTypes = Set("date", "timestamp", "timestamp_ntz", "interval", "time")

  private[fingerprint] def shows(policy: LiteralPolicy, kind: String, literalType: String): Boolean = policy match {
    case All        => true
    case NoLiterals => false
    // a date or a time Spark gives as an object (`LiteralEncoding`'s unrecognised kind), never a string or bytes
    case Numeric    => NumericKinds(kind) || (kind == "UnrecognizedLiteralValueType" && TemporalTypes.exists(t => literalType.toLowerCase.startsWith(t)))
  }
}

/** One node of a manifest: a tag and its children's hashes, or a leaf with what a person reads for it. A leaf's `display`
  * is `None` when the literal policy hides it: its hash still tells a change apart, its value is not published. */
final case class ManifestNode(tag: Option[String], children: List[String], display: Option[String]) {
  def isLeaf: Boolean = tag.isEmpty
}

/** The canonical trees a fingerprint was computed from, with every node's hash (docs/FINGERPRINT_CHANGE_REPORTS.md):
  * the fingerprint's hashes are a Merkle tree, and this keeps the nodes it would otherwise throw away, so two runs can
  * be compared node by node (`FingerprintDiff`) with nothing but what was published.
  *
  * @param roots each level's root hash, the very value the fingerprint publishes: `logic`, `overall`, `equivalent`,
  *   `code`, `configuration`, `rowMutation`, `input/<key>`, and per output column `output/<name>/expression`,
  *   `/lineage`, `/combined` and `/code`.
  * @param nodes every node reachable from a root, once, by its id (`FingerprintManifest.id`: the first 16 hexadecimal
  *   digits of its hash): a subtree several levels or columns share is stored once. A node lists its children by id.
  * @param sources the datasets the plan reads, by the place `logic` names them by (`src0` -> `s3://lake/orders`), so a
  *   report can say `orders.amount` rather than `src0.amount`.
  * @param literals the literal policy the leaves were shown under.
  */
final case class FingerprintManifest(
  version: Int,
  literals: LiteralPolicy,
  roots: Map[String, String],
  nodes: Map[String, ManifestNode],
  sources: Map[String, String]
) {

  /** The node a hash or an id names (a root's full hash names its node too). */
  def node(hash: String): Option[ManifestNode] = nodes.get(FingerprintManifest.id(hash))

  /** The roots of the output columns, by column name. */
  def outputColumns: List[String] =
    roots.keys.collect { case k if k.startsWith("output/") && k.endsWith("/combined") => k.stripPrefix("output/").stripSuffix("/combined") }.toList.sorted

  /** As plain maps and lists, for the event a manifest is published in (`NotificationJson`), and back
    * (`FingerprintManifest.fromMap`). Each node is `{"t": tag, "c": [hash, ...]}`, or a leaf `{"v": display}` (`{}`
    * when hidden). */
  def toMap: Map[String, Any] = Map(
    "version" -> version,
    "literals" -> literals.name,
    "roots" -> roots,
    "sources" -> sources,
    "nodes" -> nodes.map { case (hash, n) =>
      hash -> (n.tag match {
        case Some(t) => Map("t" -> t, "c" -> n.children)
        case None    => n.display.fold(Map.empty[String, Any])(d => Map("v" -> d))
      })
    }
  )
}

object FingerprintManifest {

  /** A manifest read back from `toMap`'s shape, as a JSON or YAML reader gives it (maps and lists, numbers as any
    * `Number`). `Left` with what is wrong, for anything else. */
  def fromMap(map: Any): Either[String, FingerprintManifest] = {
    def obj(v: Any, what: String): Either[String, Map[String, Any]] = v match {
      case m: scala.collection.Map[_, _]   => Right(m.map { case (k, x) => k.toString -> x }.toMap)
      case m: java.util.Map[_, _]          =>
        import scala.collection.JavaConverters._
        Right(m.asScala.map { case (k, x) => k.toString -> x }.toMap)
      case _                               => Left(s"$what is not an object")
    }
    def list(v: Any, what: String): Either[String, List[Any]] = v match {
      case l: scala.collection.Seq[_] => Right(l.toList)
      case l: java.util.List[_]       =>
        import scala.collection.JavaConverters._
        Right(l.asScala.toList)
      case _                          => Left(s"$what is not a list")
    }
    def strings(v: Any, what: String): Either[String, Map[String, String]] =
      obj(v, what).map(_.map { case (k, x) => k -> String.valueOf(x) })
    for {
      m <- obj(map, "the manifest")
      version <- m.get("version").collect { case n: Number => n.intValue }.toRight("the manifest has no version")
      literals <- m.get("literals").flatMap(l => LiteralPolicy.Values.find(_.name == l)).toRight("the manifest names no literal policy")
      roots <- m.get("roots").toRight("the manifest has no roots").flatMap(strings(_, "roots"))
      sources <- strings(m.getOrElse("sources", Map.empty), "sources")
      rawNodes <- m.get("nodes").toRight("the manifest has no nodes").flatMap(obj(_, "nodes"))
      nodes <- rawNodes.foldLeft[Either[String, Map[String, ManifestNode]]](Right(Map.empty)) { case (acc, (hash, raw)) =>
        for {
          done <- acc
          n <- obj(raw, s"node $hash")
          children <- n.get("c").fold[Either[String, List[Any]]](Right(Nil))(list(_, s"node $hash's children"))
        } yield done + (hash -> ManifestNode(n.get("t").map(String.valueOf), children.map(String.valueOf), n.get("v").map(String.valueOf)))
      }
    } yield FingerprintManifest(version, literals, roots, nodes, sources)
  }

  /** Collects the nodes of each root as a fingerprint is computed: `add` is given each canonical tree with the `Digests`
    * that hashed it, so no node is hashed twice. */
  /** A node's id: the first `IdLength` hexadecimal digits (64 bits) of its SHA-256. The full hash is needed where a
    * fingerprint is compared with every other one ever published; a node is only ever compared with the nodes of one
    * other manifest, where two of a million nodes share 64 bits about once in ten billion comparisons of two such
    * manifests. A quarter of the size: a manifest is mostly its nodes' ids. */
  val IdLength = 16
  def id(hash: String): String = hash.take(IdLength)

  private[fingerprint] final class Builder(literals: LiteralPolicy) {
    private val roots = scala.collection.mutable.LinkedHashMap.empty[String, String]
    private val nodes = scala.collection.mutable.HashMap.empty[String, ManifestNode]
    private val hidden = scala.collection.mutable.HashSet.empty[String]

    def add(name: String, root: CanonicalNode, digests: Digests): Unit = {
      roots(name) = digests.hex(root)
      val seen = new IdentityMemo[CanonicalNode, Unit]
      val stack = scala.collection.mutable.Stack[CanonicalNode](root)
      while (stack.nonEmpty) {
        val node = stack.pop()
        if (seen.get(node).isEmpty) {
          seen.getOrElseUpdate(node, ())
          val hash = id(digests.hex(node))
          node match {
            case CLeaf(bytes) =>
              if (!hidden.contains(hash)) nodes(hash) = ManifestNode(None, Nil, Some(display(bytes)))
            case CTag("Literal", (value @ CTag(kind, _)) :: (literalType @ CLeaf(typeBytes)) :: Nil)
                if !LiteralPolicy.shows(literals, kind, new String(typeBytes.toArray, UTF_8)) =>
              // The value is kept as one opaque node, its kind and no more: its hash tells a change apart, and nothing
              // below it can be looked up. A value hidden once is hidden wherever the same value appears.
              val valueHash = id(digests.hex(value))
              hidden += valueHash
              nodes(hash) = ManifestNode(Some("Literal"), List(valueHash, id(digests.hex(literalType))), None)
              nodes(valueHash) = ManifestNode(Some(kind), Nil, None)
              stack.push(literalType)
            case CTag(tag, fields) =>
              if (!hidden.contains(hash)) nodes(hash) = ManifestNode(Some(tag), fields.map(f => id(digests.hex(f))), None)
              fields.foreach(stack.push)
          }
        }
      }
    }

    def result(sources: Map[String, String]): FingerprintManifest =
      FingerprintManifest(FingerprintHasher.CurrentVersion, literals, roots.toMap, nodes.toMap, sources)
  }

  /** What a person reads for a leaf's bytes: the text they are (every name and most values are UTF-8 text), a boolean
    * for the one-byte leaves `CanonicalNode.boolLeaf` writes, or hexadecimal for anything else. */
  private[fingerprint] def display(bytes: Vector[Byte]): String =
    if (bytes == Vector(0.toByte)) "false"
    else if (bytes == Vector(1.toByte)) "true"
    else {
      val decoder = UTF_8.newDecoder()
      scala.util.Try(decoder.decode(java.nio.ByteBuffer.wrap(bytes.toArray)).toString).toOption
        .filter(_.forall(c => !Character.isISOControl(c) || c == '\n' || c == '\t'))
        .getOrElse("0x" + bytes.map(b => f"${b & 0xff}%02x").mkString)
    }
}
