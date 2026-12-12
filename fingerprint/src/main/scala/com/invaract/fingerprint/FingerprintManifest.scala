// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import java.nio.charset.StandardCharsets.UTF_8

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

  /** The policy named `name` (`numeric`, `all`, `hidden`), as a manifest and a setting spell it. */
  def byName(name: String): Option[LiteralPolicy] = Values.find(_.name == name)

  /** The one of `a` and `b` that shows less: `hidden` before `numeric` before `all`. Where a policy is chosen in two
    * places (a job's code and its configuration, which a platform can pin), the more restrictive holds, so neither can
    * loosen what the other set. */
  def mostRestrictive(a: LiteralPolicy, b: LiteralPolicy): LiteralPolicy = if (rank(b) < rank(a)) b else a

  private def rank(p: LiteralPolicy): Int = p match {
    case NoLiterals => 0
    case Numeric    => 1
    case All        => 2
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
  * @param roots each level's root node, by its id (the start of the very value the fingerprint publishes): `logic`,
  *   `overall`, `equivalent`, `code`, `configuration`, `rowMutation`, `input/<key>`, and per output column
  *   `output/<name>/expression`, `/lineage`, `/combined` and `/code`.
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

  /** The node a hash or an id names (a published fingerprint's full hash names its node too). */
  def node(hash: String): Option[ManifestNode] = nodes.get(FingerprintManifest.id(hash))

  /** This manifest showing no more than `policy` would have: each literal value it shows and `policy` hides is hidden
    * (its value node kept, its kind and no more), and what only such a value held is dropped. Ids and roots are
    * unchanged, so the result compares with any other manifest as this one does. For a report that is to show less
    * than the runs published (`fingerprint-diff --literals`); it never shows more. */
  def restrict(policy: LiteralPolicy): FingerprintManifest = {
    val narrowed = LiteralPolicy.mostRestrictive(literals, policy)
    if (narrowed == literals) this
    else {
      val hide = nodes.values.collect {
        case ManifestNode(Some("Literal"), value :: literalType :: Nil, _)
            if nodes.get(value).exists(v => v.children.nonEmpty &&
              !LiteralPolicy.shows(narrowed, v.tag.getOrElse(""), nodes.get(literalType).flatMap(_.display).getOrElse(""))) => value
      }.toSet
      val hidden = nodes.map { case (id, n) => id -> (if (hide(id)) ManifestNode(n.tag, Nil, None) else n) }
      // only what a root still reaches: a hidden value's leaves are dropped, not left behind unreferenced
      val kept = scala.collection.mutable.HashSet.empty[String]
      val stack = scala.collection.mutable.Stack[String](roots.values.toSeq: _*)
      while (stack.nonEmpty) {
        val id = stack.pop()
        if (kept.add(id)) hidden.get(id).foreach(_.children.foreach(stack.push))
      }
      copy(literals = narrowed, nodes = hidden.filter { case (id, _) => kept(id) })
    }
  }

  /** The roots of the output columns, by column name. */
  def outputColumns: List[String] =
    roots.keys.collect { case k if k.startsWith("output/") && k.endsWith("/combined") => k.stripPrefix("output/").stripSuffix("/combined") }.toList.sorted

  /** As plain maps and lists, for the event a manifest is published in (`NotificationJson`), and back
    * (`FingerprintManifest.fromMap`). Each node is `{"t": tag, "c": [hash, ...]}`, or a leaf `{"v": display}` (`{}`
    * when hidden). Built once: an event is written once per sink, and a wide job's manifest is megabytes. */
  lazy val toMap: Map[String, Any] = Map(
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
    * `Number`). `Left` with what is wrong, for anything else: a manifest that is not one, or a structure no manifest
    * Invaract writes has - a root or a child that names no node, or a node that is its own descendant - so what reads
    * it (`FingerprintDiff`, `ManifestPrinter`) can walk it without meeting either. */
  def fromMap(map: Any): Either[String, FingerprintManifest] = read(map).flatMap(m => problem(m).toLeft(m))

  /** What is structurally wrong with `m`, if anything: the first root or child naming no node, or the first cycle. One
    * pass over the nodes, iterative, so a manifest as deep as any plan is checked without a deep recursion. */
  private[fingerprint] def problem(m: FingerprintManifest): Option[String] = {
    val missingRoot = m.roots.toList.sortBy(_._1).collectFirst { case (name, id) if !m.nodes.contains(id) => s"the root $name names no node ($id)" }
    missingRoot.orElse {
      // 1: being walked (on the path from a root), 2: done
      val state = scala.collection.mutable.HashMap.empty[String, Int]
      var found: Option[String] = None
      val starts = m.roots.values.toList.distinct.sorted.iterator
      while (found.isEmpty && starts.hasNext) {
        val start = starts.next()
        if (!state.contains(start)) {
          // (node, index of the next child to visit)
          val path = scala.collection.mutable.ArrayStack((start, 0))
          state(start) = 1
          while (found.isEmpty && path.nonEmpty) {
            val (id, i) = path.pop()
            val children = m.nodes(id).children
            if (i < children.size) {
              path.push((id, i + 1))
              val child = children(i)
              state.get(child) match {
                case _ if !m.nodes.contains(child) => found = Some(s"node $id names a child that is no node ($child)")
                case Some(1)                       => found = Some(s"node $child is its own descendant: the manifest has a cycle")
                case Some(_)                       => ()
                case None                          => state(child) = 1; path.push((child, 0))
              }
            } else state(id) = 2
          }
        }
      }
      found
    }
  }

  private def read(map: Any): Either[String, FingerprintManifest] = {
    import Untyped._
    for {
      m <- obj(map, "the manifest")
      version <- int(m, "version", "the manifest")
      literals <- m.get("literals").map(String.valueOf).flatMap(LiteralPolicy.byName).toRight("the manifest names no literal policy")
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

  /** A node's id: the first `IdLength` hexadecimal digits (64 bits) of its SHA-256. The full hash is needed where a
    * fingerprint is compared with every other one ever published; a node is only ever compared with the nodes of one
    * other manifest, where two of a million nodes share 64 bits about once in ten billion comparisons of two such
    * manifests. A quarter of the size: a manifest is mostly its nodes' ids. */
  val IdLength = 16
  def id(hash: String): String = hash.take(IdLength)

  /** Two different nodes of one manifest whose ids are the same: about once in ten billion manifests of a million nodes
    * by chance, or a job made to collide on purpose. The manifest is not built - it would show one node in the other's
    * place - and the fingerprint, whose hashes are full length, is published without it. */
  final class IdCollision(val id: String) extends RuntimeException(
    s"two different parts of the plan share the manifest id $id, so the manifest would show one in the other's place")

  /** Each id's full hash, as nodes are stored: two different nodes whose ids are the same would otherwise be stored as
    * one (`IdCollision`). */
  private[fingerprint] final class IdRegistry {
    private val full = scala.collection.mutable.HashMap.empty[String, Array[Byte]]

    /** Whether `id` is new; `false` for one already claimed by the same hash; `IdCollision` for another hash. */
    def claim(id: String, hash: Array[Byte]): Boolean = full.get(id) match {
      case None                                                => full(id) = hash; true
      case Some(known) if java.util.Arrays.equals(known, hash) => false
      case Some(_)                                             => throw new IdCollision(id)
    }
  }

  /** Collects the nodes of each root as a fingerprint is computed: `add` is given each canonical tree with the `Digests`
    * that hashed it, so no node is hashed twice; `result` then decides which literals to hide and stores the nodes.
    * Nodes are stored by content, so a subtree already recorded - under another root, or as an equal copy elsewhere -
    * is not walked again: the levels share most of their trees.
    *
    * @param marks the column references the canonicalisations marked as reading a classified column (`SensitiveColumns`)
    * @param sensitiveOutputs the output columns the contract classifies, by lowercased name
    */
  private[fingerprint] final class Builder(literals: LiteralPolicy, marks: java.util.Set[CanonicalNode] = SensitiveMarks.none,
                                           sensitiveOutputs: Set[String] = Set.empty) {
    private val roots = scala.collection.mutable.LinkedHashMap.empty[String, String]
    private val trees = scala.collection.mutable.ListBuffer.empty[Classified.Tree]

    /** `root`, kept as `name`; `classifiedOutput` for a root of an output column the contract classifies, whose every
      * literal is hidden. */
    def add(name: String, root: CanonicalNode, digests: Digests, classifiedOutput: Boolean = false): Unit = {
      roots(name) = digests.id(root)
      trees += Classified.Tree(root, digests, classifiedOutput)
    }

    def result(sources: Map[String, String]): FingerprintManifest = {
      val hidden = if (marks.isEmpty && sensitiveOutputs.isEmpty) Set.empty[String] else Classified.hiddenValues(trees.toList, marks, sensitiveOutputs)
      val nodes = scala.collection.mutable.HashMap.empty[String, ManifestNode]
      val ids = new IdRegistry
      val seen = IdentitySet()
      trees.foreach { case Classified.Tree(root, digests, _) =>
        val stack = scala.collection.mutable.Stack[CanonicalNode](root)
        while (stack.nonEmpty) {
          val node = stack.pop()
          if (seen.add(node)) {
            val hash = digests.id(node)
            // recorded already: with its whole subtree, or, for a hidden value, deliberately without it
            if (ids.claim(hash, digests.full(node))) node match {
              case CLeaf(bytes) =>
                nodes(hash) = ManifestNode(None, Nil, Some(display(bytes)))
              case CTag("Literal", (value @ CTag(kind, _)) :: (literalType @ CLeaf(typeBytes)) :: Nil)
                  if !LiteralPolicy.shows(literals, kind, new String(typeBytes.toArray, UTF_8)) || (hidden.nonEmpty && hidden(digests.id(value))) =>
                // The value is kept as one opaque node, its kind and no more: its hash tells a change apart, and nothing
                // below it can be looked up. A value hidden once is hidden wherever the same value appears.
                val valueHash = digests.id(value)
                nodes(hash) = ManifestNode(Some("Literal"), List(valueHash, digests.id(literalType)), None)
                ids.claim(valueHash, digests.full(value))
                nodes(valueHash) = ManifestNode(Some(kind), Nil, None)
                stack.push(literalType)
              case CTag(tag, fields) =>
                nodes(hash) = ManifestNode(Some(tag), fields.map(digests.id), None)
                fields.foreach(stack.push)
            }
          }
        }
      }
      FingerprintManifest(FingerprintHasher.CurrentVersion, literals, roots.toMap, nodes.toMap, sources)
    }
  }

  /** Which literals a classified column hides (`SensitiveColumns`), whatever the literal policy.
    *
    * A plan's tree is made of plan nodes (`Project`, `Filter`, `Join`, ...) and the expressions they hold: each
    * expression directly under a plan node (a projected column, a filter's or a join's condition, a grouping key, a sort
    * key, all of an aggregate's grouping keys), and each root that is not a plan (a column's expression and lineage, which
    * holds what the column's value depends on: its grouping keys, its window's partitioning), is a unit. A unit reads classified data
    * when it holds a marked reference, refers to or names a column computed from one (`age` from `dob`, through any
    * number of steps), or is the root of a classified output column; every literal in such a unit is hidden. */
  private[fingerprint] object Classified {
    /** A tree the manifest keeps, with the `Digests` that hashed it; `classifiedOutput` for a classified output's root. */
    final case class Tree(root: CanonicalNode, digests: Digests, classifiedOutput: Boolean)

    private val PlanTags = Set("Read", "Write", "Project", "Filter", "Join", "Aggregate", "Union", "Sort", "Limit", "Window",
      "Generate", "Expand", "UnknownPlan", "Transformation", "RowMutation")
    private def boundary(node: CanonicalNode): Boolean = node match {
      case CTag(tag, _) => PlanTags(tag)
      case _            => false
    }
    private def text(node: CanonicalNode): Option[String] = node match {
      case CLeaf(bytes) => Some(new String(bytes.toArray, UTF_8).toLowerCase(java.util.Locale.ROOT))
      case _            => None
    }

    /** What a unit's expression holds: whether a marked reference, and the column names it refers to or defines. */
    private final case class Summary(marked: Boolean, names: Set[String])
    private val Empty = Summary(marked = false, Set.empty)

    /** The ids of the literal values to hide, from every tree the manifest keeps. */
    def hiddenValues(trees: List[Tree], marks: java.util.Set[CanonicalNode], sensitiveOutputs: Set[String]): Set[String] = {
      // Every unit, with the Digests of a tree it was found in and whether a classified output's root holds it.
      val units = new java.util.IdentityHashMap[CanonicalNode, (Digests, Boolean)]
      val visited = IdentitySet()
      trees.foreach { case Tree(root, digests, classifiedOutput) =>
        if (!boundary(root)) units.put(root, (digests, classifiedOutput || Option(units.get(root)).exists(_._2)))
        val stack = scala.collection.mutable.Stack[CanonicalNode](root)
        while (stack.nonEmpty) {
          val node = stack.pop()
          if (visited.add(node)) node match {
            case CTag(_, children) =>
              val holds = boundary(node)
              children.foreach { child =>
                if (holds && !boundary(child) && !units.containsKey(child)) units.put(child, (digests, false))
                stack.push(child)
              }
            case _ => ()
          }
        }
      }

      // Each unit's summary, and each column a unit defines (`NamedExpr`, `Alias`) with what its value holds.
      val summaries = new java.util.IdentityHashMap[CanonicalNode, Summary]
      val definitions = scala.collection.mutable.ListBuffer.empty[(String, Summary)]
      def summary(unit: CanonicalNode): Summary = {
        // iterative post-order: a node is summarised once its children are
        val stack = scala.collection.mutable.Stack[(CanonicalNode, Boolean)]((unit, false))
        while (stack.nonEmpty) {
          val (node, childrenDone) = stack.pop()
          if (!summaries.containsKey(node)) node match {
            case CTag("ColumnRef", nameLeaf :: _) =>
              summaries.put(node, Summary(marks.contains(node), text(nameLeaf).toSet))
            case CTag(tag, children) if childrenDone =>
              // summarised before its parent (post-order); a child with no names adds none
              val inner = children.foldLeft(Empty) { (acc, c) =>
                val s = summaries.get(c)
                if (s.names.isEmpty) (if (s.marked && !acc.marked) acc.copy(marked = true) else acc)
                else Summary(acc.marked || s.marked, if (acc.names.isEmpty) s.names else acc.names ++ s.names)
              }
              val own = (tag, children) match {
                case ("NamedExpr" | "Alias", nameLeaf :: value :: Nil) =>
                  val defined = text(nameLeaf)
                  defined.foreach(d => definitions += (d -> summaries.getOrDefault(value, Empty)))
                  defined.toSet
                case _ => Set.empty[String]
              }
              summaries.put(node, if (own.isEmpty) inner else inner.copy(names = inner.names ++ own))
            case CTag(_, children) =>
              stack.push((node, true))
              children.foreach(c => stack.push((c, false)))
            case _ => summaries.put(node, Empty)
          }
        }
        summaries.get(unit)
      }
      import scala.collection.JavaConverters._
      val unitList = units.asScala.toList
      unitList.foreach { case (unit, _) => summary(unit) }

      // The columns computed from classified data: each defined from a marked reference or a classified column, and
      // each classified output, then (to a fixed point) each defined from one of those.
      val tainted = scala.collection.mutable.HashSet.empty[String]
      val definedFrom = definitions.toList.flatMap { case (name, s) => s.names.toList.map(_ -> name) }.groupBy(_._1)
      val queue = scala.collection.mutable.Queue.empty[String]
      def taint(name: String): Unit = if (tainted.add(name)) queue.enqueue(name)
      sensitiveOutputs.foreach(taint)
      definitions.foreach { case (name, s) => if (s.marked) taint(name) }
      while (queue.nonEmpty) definedFrom.getOrElse(queue.dequeue(), Nil).foreach { case (_, name) => taint(name) }

      // Every literal value in a unit that reads classified data. Hiding does not depend on which unit reaches a
      // literal, so a node shared by several such units is walked once.
      val hidden = scala.collection.mutable.HashSet.empty[String]
      val walked = IdentitySet()
      unitList.foreach { case (unit, (digests, isForced)) =>
        val s = summaries.get(unit)
        if (isForced || s.marked || s.names.exists(tainted)) {
          val stack = scala.collection.mutable.Stack[CanonicalNode](unit)
          while (stack.nonEmpty) {
            val node = stack.pop()
            if (walked.add(node)) node match {
              case CTag("Literal", (value @ CTag(_, _)) :: _) => hidden += digests.id(value)
              case CTag(_, children) => children.foreach(stack.push)
              case _ => ()
            }
          }
        }
      }
      hidden.toSet
    }
  }

  /** What a person reads for a leaf's bytes: the text they are (every name and most values are UTF-8 text), a boolean
    * for the one-byte leaves `CanonicalNode.boolLeaf` writes, or hexadecimal for anything else. */
  private[fingerprint] def display(bytes: Vector[Byte]): String =
    if (bytes.length == 1 && bytes(0) == 0) "false"
    else if (bytes.length == 1 && bytes(0) == 1) "true"
    else {
      val array = bytes.toArray
      scala.util.Try(UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(array)).toString).toOption
        .filter(_.forall(c => !Character.isISOControl(c) || c == '\n' || c == '\t'))
        .getOrElse("0x" + FingerprintHasher.toHex(array))
    }
}

/** Reading the plain maps and lists a JSON or YAML reader gives back (Scala's or Java's), for `fromMap`. An `Option`
  * a Scala map holds (as `toMap` writes them) reads as its value, or as null when empty. */
private[fingerprint] object Untyped {
  import scala.collection.JavaConverters._

  private def unwrap(v: Any): Any = v match {
    case Some(x) => unwrap(x)
    case None    => null
    case other   => other
  }

  def obj(v: Any, what: String): Either[String, Map[String, Any]] = unwrap(v) match {
    case m: scala.collection.Map[_, _] => Right(m.map { case (k, x) => k.toString -> unwrap(x) }.toMap)
    case m: java.util.Map[_, _]        => Right(m.asScala.map { case (k, x) => k.toString -> unwrap(x) }.toMap)
    case _                             => Left(s"$what is not an object")
  }

  def list(v: Any, what: String): Either[String, List[Any]] = unwrap(v) match {
    case l: scala.collection.Seq[_] => Right(l.toList)
    case l: java.util.List[_]       => Right(l.asScala.toList)
    case _                          => Left(s"$what is not a list")
  }

  def strings(v: Any, what: String): Either[String, Map[String, String]] =
    obj(v, what).map(_.map { case (k, x) => k -> String.valueOf(x) })

  /** A list's items as text; anything that is not a list reads as none. */
  def texts(v: Any): List[String] = list(v, "").fold(_ => Nil, _.map(String.valueOf))

  /** `key`'s value, unless absent or null. */
  def present(m: Map[String, Any], key: String): Option[Any] = m.get(key).filter(_ != null)

  def int(m: Map[String, Any], key: String, what: String): Either[String, Int] =
    m.get(key).collect { case n: Number => n.intValue }.toRight(s"$what has no $key")
}
