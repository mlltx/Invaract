// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import com.invaract.ir._

import CanonicalNode._
import scala.util.control.TailCalls._

/** One `Read` occurrence found while walking a `Plan`, in encounter order.
  * `positionalId` is the canonical, alias-string-independent label
  * (`"src0"`, `"src1"`, ...) that `ScopeInfo.substitution` maps this
  * occurrence's raw scope string to; `inputKey` (`"<location>#<index>"`,
  * indexed per distinct `location` — not deduplicated the way
  * `positionalId` is) is what `TransformationFingerprinter` keys the
  * `inputs` map by.
  */
final case class ReadOccurrence(location: String, positionalId: String, inputKey: String)

/** The result of one pre-order walk over a `Plan`, gathering everything
  * needed to make `ColumnRef.qualifier` alias-relabelling-invariant — see
  * docs/SEMANTIC_LINEAGE_FINGERPRINTING.md §2.3.
  *
  * `substitution` maps a raw scope string (`Read.alias.getOrElse(Read.
  * dataset.location)`, exactly what `ir.Lineage` itself uses as a
  * `ColumnRef.qualifier`) to a positional id assigned by first occurrence
  * of that *string* — so relabelling a self-join's aliases consistently
  * throughout a plan produces the same substitution targets, while two
  * genuinely different `Read`s (different `location`, or the same
  * `location` read twice under distinct aliases) always get distinct ids.
  */
final case class ScopeInfo(substitution: Map[String, String], reads: List[ReadOccurrence])

/** Turns an `ir.Plan`/`ir.Expr`/`ir.Lineage.ColumnLineage` value into a
  * `CanonicalNode` tree suitable for hashing — the canonicalisation
  * strategy specified in docs/SEMANTIC_LINEAGE_FINGERPRINTING.md. Pure and
  * total over every node kind in `ir` (including `UnknownPlan`/
  * `UnknownExpression`, which must never silently disappear — see §8).
  *
  * `ColumnRef.id` is never read anywhere in this file. That omission is
  * deliberate and load-bearing (§2.2): `id` is populated from Spark's own
  * `exprId.id`, a per-session runtime-assigned integer, and including it
  * anywhere in a canonical form would break the "same model → same
  * fingerprint, independent of runtime identifiers" guarantee this whole
  * module exists to provide.
  *
  * Every genuinely recursive traversal here (`canonicalizeExpr`,
  * `canonicalizePlan`, `resolveExprDeep`/`resolveRefDeep`, and
  * `resolvedOutputs`'s own dispatch) is implemented via
  * `scala.util.control.TailCalls` internally, trampolining the recursion
  * onto the heap instead of the JVM call stack. This is load-bearing, not
  * defensive-only: measured directly (a forked JVM, default stack size),
  * a plain-recursive version of this code stack-overflowed on a chain of
  * roughly 700-1700 nested nodes — well within reach of a real generated
  * pipeline with hundreds of chained `.withColumn()` calls (exactly the
  * shape docs/TRANSFORMATION_IR.md's own "Derivation classification"
  * section describes as an ordinary, expected translation output, not an
  * edge case). The public API below is unaffected by this — every method
  * still takes and returns plain values (`CanonicalNode`, `Expr`,
  * `Option[Expr]`, `Map[String, Expr]`); the trampoline is purely an
  * internal implementation detail, run to completion via `.result` at
  * each public entry point, never exposed as `TailRec` itself.
  */
object Canonicalizer {

  // ---------------------------------------------------------------------
  // Scope table (§2.3)
  // ---------------------------------------------------------------------

  def buildScopeInfo(plan: Plan): ScopeInfo = {
    val substitution = scala.collection.mutable.LinkedHashMap.empty[String, String]
    val reads = scala.collection.mutable.ArrayBuffer.empty[ReadOccurrence]
    val locationCounts = scala.collection.mutable.HashMap.empty[String, Int].withDefaultValue(0)

    // A plain `foreach`-based walk over `children`, not a recursive
    // descent this object defines itself - `Plan.children`'s own
    // depth is exactly the same "long .withColumn() chain" shape the
    // rest of this file trampolines, so this walk inherits the same
    // stack-safety concern. Rewritten as an explicit worklist (a
    // mutable stack, LIFO) rather than recursion for exactly that
    // reason - `scala.collection.mutable.Stack`, not `ArrayDeque`
    // (2.13-only; this module targets 2.12).
    // A node with children that several parents share (see `ir.Plan`) is walked once, where it is first reached; a
    // `Read` is an occurrence each time it is reached, as `PlanFacts` in verification-core counts reads.
    val walked = new IdentityMemo[Plan, Unit]
    val worklist = scala.collection.mutable.Stack(plan)
    while (worklist.nonEmpty) {
      worklist.pop() match {
        case Read(dataset, alias, _) =>
          val scopeString = alias.getOrElse(dataset.location)
          val positionalId = substitution.getOrElseUpdate(scopeString, s"src${substitution.size}")
          val index = locationCounts(dataset.location)
          locationCounts(dataset.location) = index + 1
          reads += ReadOccurrence(dataset.location, positionalId, s"${dataset.location}#$index")
        case other =>
          // Pushed in reverse so popping (LIFO) still visits children in
          // the same left-to-right, top-to-bottom pre-order a recursive
          // walk would.
          if (walked.get(other).isEmpty) {
            walked.getOrElseUpdate(other, ())
            worklist.pushAll(other.children.reverse)
          }
      }
    }
    ScopeInfo(substitution.toMap, reads.toList)
  }

  private def substituteQualifier(qualifier: String, scope: Map[String, String]): String =
    // A qualifier matching no known Read scope is left untouched rather
    // than treated as an error - a bare, not-yet-resolved reference (e.g.
    // one sitting in a Filter condition, resolved only by ir.Lineage's own
    // structural walk, not by this best-effort substitution table) is a
    // real, valid state, not a malformed one. See §2.3's own doc.
    scope.getOrElse(qualifier, qualifier)

  /** Runs `f` over every element of `xs`, left to right, trampolined -
    * building the whole `TailRec[List[B]]` value is itself O(1) JVM stack
    * regardless of `xs`'s length (each recursive call to `traverseT`
    * returns immediately, deferring its own recursive step inside a
    * closure `TailRec.flatMap` stores rather than invokes); the actual
    * work only unwinds, iteratively, once `.result` runs the whole
    * trampoline. Shared by every list-shaped field this object
    * canonicalizes/resolves (`Expr` argument lists, `Plan` children,
    * branches, ...).
    */
  private def traverseT[A, B](xs: List[A])(f: A => TailRec[B]): TailRec[List[B]] = {
    // each element's result onto an accumulator, the continuation in tail position: recursing first and prepending
    // after (`b :: bs`) left every element one continuation deeper, which TailCalls reassociates at every step -
    // quadratic in the list's length (a thousand columns cost seconds; docs/SEMANTIC_LINEAGE_FINGERPRINTING.md,
    // "Performance")
    def go(rest: List[A], acc: List[B]): TailRec[List[B]] = rest match {
      case Nil          => done(acc.reverse)
      case head :: tail => tailcall(f(head)).flatMap(b => go(tail, b :: acc))
    }
    go(xs, Nil)
  }

  // ---------------------------------------------------------------------
  // Expressions
  // ---------------------------------------------------------------------

  // Why `ir.FunctionCatalog`'s seed-bearing functions (RAND, RANDN) are hashed without their argument:
  //
  // `rand()`/`random()`/`randn()`, called with no explicit seed, get a
  // fresh random `Long` baked in as a genuine child `Expression` by
  // Spark's own analyzer (Catalyst's `ResolveRandomSeed` rule) - confirmed
  // directly against a real Spark session: analyzing the exact same
  // `.withColumn("r", rand())` twice in one JVM produces two different
  // seed `Literal`s every time, and there is no way to tell "the analyzer
  // assigned this" apart from "the user wrote this exact literal" once
  // the plan is analyzed - Invaract translates only the analyzed plan
  // (see ARCHITECTURE.md), so that distinction is already gone by the
  // time this canonicalizer ever sees it. Hashing that seed like any
  // other `Function` argument would make the fingerprint of the exact
  // same code - arguably the single most common non-deterministic
  // construct in real jobs - different on every run, the "same model ->
  // same fingerprint" guarantee this whole module exists to provide,
  // broken by the one function family whose own analyzer-injected
  // argument masquerades as ordinary user-written data.
  //
  // `uuid()`/`shuffle()` do *not* need this treatment - confirmed
  // directly too: Catalyst's `Uuid`/`Shuffle` expressions store their own
  // analyzer-assigned seed in a field that is never exposed via
  // `Expression.children`, so it never reaches `Function.args` at all
  // (`uuid()` always translates to `Function("UUID", Nil)`, seed or not).
  // `rand`/`randn`'s seed is different: `Rand`/`Randn` model the seed as
  // a real child `Expression`, so it does reach `args` - confirmed by
  // inspecting the actual translated `ir.Expr` both ways.
  //
  // The adapter maps an engine's own spelling (Spark reports `random()` as a
  // `Function` named "RANDOM", a different `prettyName` per call-site alias for
  // the identical `Rand` class) onto the catalog's one name, "RAND", when it
  // translates - so this module only ever sees the canonical name.
  //
  // The accepted trade-off (§9 of docs/SEMANTIC_LINEAGE_FINGERPRINTING.md):
  // changing an *explicit* seed (`rand(42)` -> `rand(43)`) is no longer
  // detected either, since nothing post-analysis can tell that case apart
  // from the unseeded one. A much smaller loss than the alternative - a
  // fingerprint that never matches itself for the overwhelmingly more
  // common unseeded call.

  def canonicalizeColumnRef(ref: ColumnRef, scope: Map[String, String]): CanonicalNode = {
    val qualifierNode = optionNode(ref.qualifier.map(q => stringLeaf(substituteQualifier(q, scope))))
    // ref.id is intentionally never referenced - see this object's own doc.
    CTag("ColumnRef", List(stringLeaf(ref.name), qualifierNode))
  }

  /** One canonicalisation, under one scope table: what it has already canonicalised is remembered per plan and
    * expression object, so a node shared by several parents (see `ir.Plan`), or an expression shared by several
    * resolved columns (`resolvedOutputs`), becomes one `CanonicalNode` object, made once. `Digests` then hashes it
    * once too. `digests` is the instance a fingerprint hashes with, so the set-like fields sorted here by hash are
    * not hashed twice.
    *
    * `withCode`: a UDF carries its code identity (`UDF.code`) too, for the code level
    * (`TransformationFingerprint.code`). A UDF with none is canonicalised as without `withCode`, so a plan in which no
    * function is identified has the same canonical form either way.
    *
    * `equivalent`: the rewrites Spark's own `Canonicalize` treats as the same expression are undone, for the equivalent
    * level (`TransformationFingerprint.equivalent`, docs/SEMANTIC_LINEAGE_FINGERPRINTING.md section 19): an `AND`'s or
    * `OR`'s operands, nested `AND`s (`OR`s) taken as one, in any order when every one is deterministic; `a > b` as
    * `b < a` and `a >= b` as `b <= a`; `NOT (a > b)` as `a <= b`, and `NOT (NOT (a > b))` as `a > b` (and so for each
    * comparison but `=` and `<=>`, under any number of NOTs); the two
    * sides of `=` and `<=>` in any order when both are deterministic. Nothing else.
    */
  private[fingerprint] final class Canon(scope: Map[String, String], logical: Boolean = false, withCode: Boolean = false,
                                         equivalent: Boolean = false, sensitive: SensitiveColumns = SensitiveColumns.None,
                                         marks: java.util.Set[CanonicalNode] = SensitiveMarks.none,
                                         key: Option[FingerprintKey] = None) {
    private val exprs = new IdentityMemo[Expr, CanonicalNode]
    private val plans = new IdentityMemo[Plan, CanonicalNode]
    val digests = new Digests(key)
    private val seenFunctions = scala.collection.mutable.LinkedHashSet.empty[(Option[String], Option[String], Option[String])]

    /** Every UDF canonicalised so far, once each: its name, engine type and code identity. */
    def functions: List[(Option[String], Option[String], Option[String])] = seenFunctions.toList

    def expr(e: Expr): CanonicalNode = exprT(e).result
    def plan(p: Plan): CanonicalNode = planT(p).result

    private def exprT(e: Expr): TailRec[CanonicalNode] = exprs.getOrElseUpdateT(e)(exprUncachedT(e))
    private def planT(p: Plan): TailRec[CanonicalNode] = plans.getOrElseUpdateT(p)(planUncachedT(p))
    // A reference to a classified column is marked, for the manifest to hide the literals of what reads it.
    private def canonicalizeColumnRef(ref: ColumnRef): CanonicalNode = {
      val node = Canonicalizer.canonicalizeColumnRef(ref, scope)
      if (sensitive.column(ref)) marks.add(node)
      node
    }
    private def sorted(nodes: List[CanonicalNode]): List[CanonicalNode] = canonicallySorted(nodes, digests)

    private lazy val determinism = new NonDeterminism.Classifier
    private def deterministic(e: Expr): Boolean = determinism.classify(e).contains(false)

    /** `operands`, each nested `op` of them replaced by its own operands, in order; a worklist, as a chain of a thousand
      * `AND`s is as deep. */
    private def flattened(op: String, operands: List[Expr]): List[Expr] = {
      val out = scala.collection.mutable.ListBuffer.empty[Expr]
      val stack = scala.collection.mutable.Stack[Expr]()
      stack.pushAll(operands.reverse)
      while (stack.nonEmpty) stack.pop() match {
        case BooleanExpr(`op`, inner) => stack.pushAll(inner.reverse)
        case other                    => out += other
      }
      out.toList
    }

    private def exprUncachedT(expr: Expr): TailRec[CanonicalNode] = if (equivalent) equivalentT(expr) else exactT(expr)

    /** The rewrites of `equivalent` (see the class doc), each turned into the form it is canonicalised as. */
    private def equivalentT(expr: Expr): TailRec[CanonicalNode] = expr match {
      case BooleanExpr(op @ ("AND" | "OR"), operands) =>
        val flat = flattened(op, operands)
        traverseT(flat)(exprT(_)).map { nodes =>
          CTag("BooleanExpr", stringLeaf(op) :: (if (flat.forall(deterministic)) sorted(nodes) else nodes))
        }
      case not @ BooleanExpr("NOT", List(_)) =>
        // Any number of NOTs around an ordering comparison: the comparison, negated once per NOT (each negation undoes
        // the one before), so the form does not depend on which NOTs were already written as a comparison. Around
        // anything else, the NOTs stay.
        var base: Expr = not
        var count = 0
        while (base match { case BooleanExpr("NOT", List(_)) => true; case _ => false }) {
          base = base.asInstanceOf[BooleanExpr].operands.head
          count += 1
        }
        base match {
          case Comparison(op, left, right) if Equivalence.Negated.contains(op) =>
            tailcall(exprT(if (count % 2 == 0) base else Comparison(Equivalence.Negated(op), left, right)))
          case _ => exactT(not)
        }
      case Comparison(op, left, right) if Equivalence.Mirrored.contains(op) =>
        tailcall(exprT(Comparison(Equivalence.Mirrored(op), right, left)))
      case Comparison(op, left, right) if Equivalence.Symmetric(op) && deterministic(left) && deterministic(right) =>
        for {
          l <- tailcall(exprT(left))
          r <- tailcall(exprT(right))
        } yield CTag("Comparison", stringLeaf(op) :: sorted(List(l, r)))
      case other => exactT(other)
    }

    private def exactT(expr: Expr): TailRec[CanonicalNode] = expr match {
      case ColumnReference(ref) => done(CTag("ColumnReference", List(canonicalizeColumnRef(ref))))
      case Literal(value, literalType) => done(LiteralEncoding.encode(value, literalType))
      case Alias(name, inner) =>
        tailcall(exprT(inner)).map(n => CTag("Alias", List(stringLeaf(name), n)))
      case Cast(inner, targetType, _) =>
        tailcall(exprT(inner)).map(n => CTag("Cast", List(n, stringLeaf(targetType))))
      // Operand order always preserved - never sorted, even for an
      // abstractly-commutative operator. See §2.4/§6: floating-point
      // rounding and evaluation-order hazards make blanket commutative
      // normalisation unsafe as a default.
      case Arithmetic(operator, operands) =>
        traverseT(operands)(exprT(_)).map(nodes => CTag("Arithmetic", stringLeaf(operator) :: nodes))
      case Comparison(operator, left, right) =>
        for {
          l <- tailcall(exprT(left))
          r <- tailcall(exprT(right))
        } yield CTag("Comparison", List(stringLeaf(operator), l, r))
      case BooleanExpr(operator, operands) =>
        traverseT(operands)(exprT(_)).map(nodes => CTag("BooleanExpr", stringLeaf(operator) :: nodes))
      case Conditional(branches, elseValue) =>
        // Branch order always preserved - first-matching-branch-wins makes
        // it observable, unlike Aggregate.groupBy's set-like keys.
        for {
          branchNodes <- traverseT(branches) { case (cond, value) =>
            for {
              c <- tailcall(exprT(cond))
              v <- tailcall(exprT(value))
            } yield CTag("Branch", List(c, v)): CanonicalNode
          }
          elseNode <- elseValue match {
            case Some(e) => tailcall(exprT(e)).map(n => CTag("Else", List(CTag("Option", List(n)))): CanonicalNode)
            case None    => done(CTag("Else", List(CTag("Option"))): CanonicalNode)
          }
        } yield CTag("Conditional", branchNodes :+ elseNode)
      // See the seed note above `canonicalizeColumnRef`: RAND/RANDN's
      // sole argument is an analyzer-injected random seed when the call is
      // unseeded, indistinguishable post-analysis from a genuinely
      // user-written literal - excluded from the hash entirely for exactly
      // these three names, never for any other Function.
      case Function(name, _) if FunctionCatalog.isSeedBearing(name) =>
        done(CTag("Function", List(stringLeaf(name))))
      case Function(name, args) if Markers.SetLike(name) =>
        traverseT(args)(exprT(_)).map(nodes => CTag("Function", stringLeaf(name) :: sorted(nodes)))
      case Function(name, args) =>
        traverseT(args)(exprT(_)).map(nodes => CTag("Function", stringLeaf(name) :: nodes))
      case UDF(name, args, engineType, code) =>
        // engineType is never hashed - reported as metadata (the code level's lists, NonDeterminism), never
        // hash-affecting. See §7's rationale (translator-classification noise risk). code is hashed only by the code
        // level (section 18), and only when there is one.
        // keyed, a code identity is its MAC (FingerprintKey.code), in the tree and in the code level's lists alike
        val identity = code.map(c => key.fold(c)(_.code(c)))
        seenFunctions += ((name, engineType, identity))
        traverseT(args)(exprT(_)).map { nodes =>
          val fields = List(optionNode(name.map(stringLeaf)), CTag("Args", nodes))
          CTag("UDF", identity.filter(_ => withCode).fold(fields)(c => fields :+ CTag("Code", List(stringLeaf(c)))))
        }
      case AggregateCall(function, arg, distinct) =>
        tailcall(exprT(arg)).map(n => CTag("AggregateCall", List(stringLeaf(function), boolLeaf(distinct), n)))
      case UnknownExpression(_description, sourceType, children) =>
        // description is deliberately never read here - free text, excluded
        // from the hash per §8 (surfaced as metadata elsewhere, never hash
        // input). sourceType (a stable structural label for *what kind* of
        // construct this is) and children are always included.
        traverseT(children)(exprT(_)).map { nodes =>
          CTag("UnknownExpression", List(stringLeaf(sourceType), CTag("Children", nodes)))
        }
      case StructField(struct, fieldName) =>
        tailcall(exprT(struct)).map(n => CTag("StructField", List(n, stringLeaf(fieldName))))
      case StructConstruct(fields) =>
        // Field order always preserved, never sorted - the same "never
        // normalize an abstractly-reorderable operand" discipline
        // Arithmetic/Conditional's own comments above already document.
        traverseT(fields) { case (name, value) =>
          tailcall(exprT(value)).map(n => CTag("Field", List(stringLeaf(name), n)): CanonicalNode)
        }.map(nodes => CTag("StructConstruct", nodes))
    }


    private def namedExprT(ne: NamedExpr): TailRec[CanonicalNode] =
      tailcall(exprT(ne.expr)).map(n => CTag("NamedExpr", List(stringLeaf(ne.name), n)))

    private def sortOrderT(order: SortOrder): TailRec[CanonicalNode] =
      tailcall(exprT(order.expr)).map(n => CTag("SortOrder", List(n, boolLeaf(order.ascending), boolLeaf(order.nullsFirst))))

    private def planUncachedT(plan: Plan): TailRec[CanonicalNode] = plan match {
      case Read(dataset, _alias, catalog) =>
        // alias is deliberately never read here - it never affects the hash
        // directly, only (via ScopeInfo.substitution, applied at every
        // ColumnRef site) which positional label downstream references are
        // normalized to. See §2.3. catalog, unlike alias, does affect the
        // hash - see canonicalizeCatalogIdentity's own doc.
        // Logical: a read is its place among the plan's reads, not the dataset it reads (see
        // TransformationFingerprint.logic).
        if (logical) done(CTag("Read", List(stringLeaf(substituteQualifier(_alias.getOrElse(dataset.location), scope)))))
        else done(CTag("Read", List(stringLeaf(dataset.location), canonicalizeCatalogIdentity(catalog))))
      case Write(dataset, input, format, saveMode, catalog) =>
        tailcall(planT(input)).map { inputNode =>
          CTag(
            "Write",
            List(
              stringLeaf(if (logical) "" else dataset.location),
              inputNode,
              optionNode(format.map(stringLeaf)),
              optionNode(saveMode.map(stringLeaf)),
              if (logical) optionNode(None) else canonicalizeCatalogIdentity(catalog)
            )
          )
        }
      case Project(input, columns) =>
        for {
          inputNode <- tailcall(planT(input))
          columnNodes <- traverseT(columns)(namedExprT(_))
        } yield CTag("Project", inputNode :: columnNodes)
      case Filter(input, condition) =>
        for {
          inputNode <- tailcall(planT(input))
          conditionNode <- tailcall(exprT(condition))
        } yield CTag("Filter", List(inputNode, conditionNode))
      case Join(left, right, joinType, condition) =>
        // left/right order always preserved - never reordered, even for a
        // relationally-commutative Inner/Cross join. See §2.3/§2.4/§11: this
        // is a deliberately accepted conservatism, not an oversight.
        for {
          leftNode <- tailcall(planT(left))
          rightNode <- tailcall(planT(right))
          conditionNode <- condition match {
            case Some(c) => tailcall(exprT(c)).map(n => optionNode(Some(n)))
            case None    => done(optionNode(None))
          }
        } yield CTag("Join", List(leftNode, rightNode, stringLeaf(joinType.toString), conditionNode))
      case Aggregate(input, groupBy, aggregates) =>
        // groupBy is set-like (a plain GROUP BY's key order doesn't change
        // which rows fall in which group - this IR models no ROLLUP/CUBE/
        // GROUPING SETS) - canonically sorted, unlike every ordered field
        // above. See §2.4.
        for {
          inputNode <- tailcall(planT(input))
          groupByNodes <- traverseT(groupBy)(exprT(_))
          aggregateNodes <- traverseT(aggregates)(namedExprT(_))
        } yield CTag("Aggregate", inputNode :: CTag("GroupBy", sorted(groupByNodes)) :: aggregateNodes)
      case Union(inputs) =>
        // Branch order always preserved - the IR's own doc: "Output column
        // names follow the first branch."
        traverseT(inputs)(planT(_)).map(nodes => CTag("Union", nodes))
      case Sort(input, order) =>
        for {
          inputNode <- tailcall(planT(input))
          orderNodes <- traverseT(order)(sortOrderT(_))
        } yield CTag("Sort", inputNode :: orderNodes)
      case Limit(input, limit, offset) =>
        tailcall(planT(input)).map(n => CTag("Limit", List(n, intLeaf(limit), intLeaf(offset))))
      case Window(input, windowExprs, partitionBy, orderBy) =>
        // partitionBy is set-like, same reasoning as Aggregate.groupBy above;
        // orderBy is not (it defines window-function ordering, e.g. RANK) -
        // preserved, mirroring Sort.order.
        for {
          inputNode <- tailcall(planT(input))
          partitionNodes <- traverseT(partitionBy)(exprT(_))
          orderNodes <- traverseT(orderBy)(sortOrderT(_))
          windowNodes <- traverseT(windowExprs)(namedExprT(_))
        } yield CTag(
          "Window",
          inputNode :: CTag("PartitionBy", sorted(partitionNodes)) :: CTag("OrderBy", orderNodes) :: windowNodes
        )
      case Generate(input, generator, outputs, outer) =>
        // The generated columns' names are part of the output, in order, as a Project's are.
        for {
          inputNode <- tailcall(planT(input))
          generatorNode <- tailcall(exprT(generator))
        } yield CTag("Generate", List(inputNode, generatorNode, CTag("Outputs", outputs.map(stringLeaf)), stringLeaf(outer.toString)))
      case Expand(input, projections, outputs) =>
        // Projection order is not meaning (each makes its own rows), but a projection's expression order is (column i).
        for {
          inputNode <- tailcall(planT(input))
          projectionNodes <- traverseT(projections)(p => traverseT(p)(exprT(_)).map(nodes => CTag("Projection", nodes)))
        } yield CTag("Expand", List(inputNode, CTag("Projections", sorted(projectionNodes)), CTag("Outputs", outputs.map(stringLeaf))))
      case UnknownPlan(_description, sourceType, children) =>
        // Same description/sourceType split as UnknownExpression above.
        traverseT(children)(planT(_)).map(nodes => CTag("UnknownPlan", stringLeaf(sourceType) :: nodes))
    }
  }

  def canonicalizeExpr(expr: Expr, scope: Map[String, String]): CanonicalNode = new Canon(scope).expr(expr)

  /** The comparisons the equivalent level rewrites (`Canon`'s `equivalent`): one written the other way round, one under a
    * `NOT`, and the two whose sides can be swapped. As Spark's `Canonicalize` rewrites them: under SQL's three-valued
    * logic each pair is null exactly when the other is, and Spark orders NaN like any other value. */
  private[fingerprint] object Equivalence {
    val Mirrored: Map[String, String] = Map(">" -> "<", ">=" -> "<=")
    val Negated: Map[String, String] = Map(">" -> "<=", ">=" -> "<", "<" -> ">=", "<=" -> ">")
    val Symmetric: Set[String] = Set("=", "<=>")
  }

  /** Sorts a set-like list of already-canonicalized expressions by their
    * own hash (§2.4, `Encoding.sortKey`) - used only for `Aggregate.groupBy`/
    * `Window.partitionBy`, whose declared order carries no relational
    * meaning (unlike every other ordered field in the IR).
    */
  private def canonicallySorted(nodes: List[CanonicalNode], digests: Digests = new Digests): List[CanonicalNode] =
    nodes.sortBy(digests.hex)

  // ---------------------------------------------------------------------
  // Plans
  // ---------------------------------------------------------------------

  /** `catalog`'s registration identity (technology/catalogName/location/
    * namespace/table) folded into the hash the same way `Write.format`/
    * `saveMode` already are - it describes where data is registered, not
    * any column's business logic, the same "report vs. hash" bucket those
    * two fields are already documented in (see docs/SEMANTIC_LINEAGE_FINGERPRINTING.md
    * §2.2/§3). Applied identically on `Read` and `Write`: two reads (or
    * writes) of the same `location` but genuinely different catalog
    * registrations are treated as observably different, the same way
    * `Write.format`/`saveMode` already distinguish two writes to the same
    * location under a different format/mode.
    */
  private def canonicalizeCatalogIdentity(catalog: Option[CatalogIdentity]): CanonicalNode =
    optionNode(catalog.map { c =>
      CTag(
        "CatalogIdentity",
        List(
          optionNode(c.technology.map(stringLeaf)),
          optionNode(c.catalogName.map(stringLeaf)),
          optionNode(c.location.map(stringLeaf)),
          CTag("Namespace", c.namespace.map(stringLeaf)),
          optionNode(c.table.map(stringLeaf))
        )
      )
    })

  def canonicalizePlan(plan: Plan, scope: Map[String, String]): CanonicalNode = new Canon(scope).plan(plan)

  // ---------------------------------------------------------------------
  // Lineage summary layer (§3's "lineage" fingerprint)
  // ---------------------------------------------------------------------

  def canonicalizeLineage(lineage: ColumnLineage, scope: Map[String, String]): CanonicalNode = {
    // sources/aggregations are Scala Sets - never iterated directly (their
    // iteration order is hash-based, not guaranteed stable - see §2.2/
    // §2.4), always canonically sorted by encoded bytes first. Both are
    // small in practice (one entry per source column/aggregate function a
    // single output touches, not per plan node), so this is left as plain
    // (non-trampolined) recursion via canonicalizeColumnRef, which is
    // itself non-recursive.
    val sortedSources = canonicallySorted(lineage.sources.toList.map(canonicalizeColumnRef(_, scope)))
    val sortedAggregations = canonicallySorted(
      lineage.aggregations.toList.map(a => CTag("AggregationDetail", List(stringLeaf(a.function), boolLeaf(a.distinct))))
    )
    // lineage.output is not included here - in TransformationFingerprinter
    // it is the output map's own key, not part of any node's content.
    CTag(
      "ColumnLineage",
      List(
        CTag("Sources", sortedSources),
        stringLeaf(lineage.derivation.toString),
        CTag("Aggregations", sortedAggregations)
      )
    )
  }

  // ---------------------------------------------------------------------
  // Row mutation facts (MERGE/UPDATE/DELETE) - see
  // docs/SEMANTIC_LINEAGE_FINGERPRINTING.md's RowMutation section
  // ---------------------------------------------------------------------

  /** Canonicalizes an `ir.RowMutation` - the MERGE `ON` condition, DELETE
    * predicate, and UPDATE-touched-column facts that `spark-adapter`'s
    * `RowMutationSupport` extracts *separately* from `ir.Plan` (a `Write`'s
    * own `input` never contains them - see `WriteCommandSupport`'s own
    * doc: for MERGE, `query = source`, never the ON condition; for
    * UPDATE/DELETE, `query` is a bare target reference with no predicate
    * at all). Left as plain (non-trampolined) recursion via
    * `canonicalizeExpr`/`canonicalizePlan`, whose own trampolines already
    * make each individual call stack-safe - `RowMutation` itself has no
    * recursive structure of its own to trampoline.
    *
    * `updatedColumns` is set-like (an UPDATE's assigned-column list carries
    * no meaningful order - the affected columns, not the order Spark
    * happened to declare them in), so it is canonically sorted, like
    * `Aggregate.groupBy`/`Window.partitionBy` above.
    */
  def canonicalizeRowMutation(mutation: RowMutation, scope: Map[String, String]): CanonicalNode =
    canonicalizeRowMutationWith(mutation, (e: Expr) => canonicalizeExpr(e, scope))

  /** The same, each expression canonicalised by `expr` (one `Canon`'s, so its code identities count). */
  private[fingerprint] def canonicalizeRowMutationWith(mutation: RowMutation, expr: Expr => CanonicalNode): CanonicalNode = {
    val matchConditionNode = optionNode(mutation.matchCondition.map(expr))
    val deleteNode = mutation.delete match {
      case DeleteScope.NotApplicable     => CTag("NotApplicable")
      case DeleteScope.Unconditional     => CTag("Unconditional")
      case DeleteScope.Conditional(cond) => CTag("Conditional", List(expr(cond)))
    }
    val updatedColumnsNode = CTag("UpdatedColumns", canonicallySorted(mutation.updatedColumns.map(stringLeaf)))
    CTag("RowMutation", List(matchConditionNode, deleteNode, updatedColumnsNode))
  }

  // ---------------------------------------------------------------------
  // Deep expression resolution, for the per-output "expression" layer
  // ---------------------------------------------------------------------
  //
  // Because Invaract translates Spark's *analyzed* (not optimized) plan,
  // a chain of `.withColumn()` calls produces nested Projects - an
  // outermost Project's own declaration for an untouched column is often
  // nothing more than a bare passthrough reference to an inner Project's
  // real computation (see docs/TRANSFORMATION_IR.md's own "Derivation
  // classification" section, and ir.Lineage's identical resolution
  // reasoning). Canonicalizing only the outermost NamedExpr.expr would
  // therefore frequently produce a bare ColumnReference for a column whose
  // real computation lives several plan stages down - missing exactly the
  // "amount * 1.20 -> 1.25" kind of change this module exists to catch.
  //
  // This mirrors ir.Lineage's own resolveExpr/resolveInScope structural
  // walk, but reconstructs an actual (passthrough-inlined) Expr rather
  // than a Provenance summary - it does not claim any two expressions are
  // *equivalent*; it reconstructs what one specific column's one specific
  // computation actually is, the same descriptive (not rewriting) move
  // ir.Lineage's DerivationKind classification already makes. Duplicated
  // here rather than added to ir.Lineage itself (whose private resolution
  // logic isn't part of that module's public API) - a small, stable
  // structural pattern match over Plan's own public case classes, the same
  // kind of plan-shape-aware logic spark-adapter itself already writes
  // against ir's public surface.

  /** One resolution: what each column name resolves to below each plan node is remembered (by node object), so a
    * column several expressions refer to (`v = v + v`, repeated) or a node shared by several parents is resolved
    * once. The expressions it returns share those results as objects: the inlined definition of such a column is a
    * graph of expressions, not a tree, which `Canon` then canonicalises once per object.
    *
    * It follows `ir.Lineage`'s resolution rule for rule (a name matched case-insensitively when that is unambiguous; a
    * union's and an expansion's column i taken from every input or projection; a name both sides of a join have taken
    * from the side whose column it is, else from both), so a column's `expression` fingerprint covers what its
    * `lineage` does. Where a column's value depends on more than its own expression it carries that too, under a
    * marker function (`Markers`): an aggregate's grouping keys, a window function's partitioning and ordering, a
    * union's or an expansion's every candidate, both sides of a join that cannot be told apart.
    */
  private final class Resolve {
    import Markers._
    private val refs = new IdentityMemo[Plan, scala.collection.mutable.HashMap[ColumnRef, Option[Expr]]]
    private val declared = new IdentityMemo[Plan, List[(String, Expr)]]
    private val indexes = new IdentityMemo[List[NamedExpr], NameIndex[NamedExpr]]

    /** The column of `columns` a reference to `name` means (`matching`'s rule), through an index built once per node. */
    private def named(name: String, columns: List[NamedExpr]): Option[NamedExpr] =
      indexes.getOrElseUpdate(columns, NameIndex.of(columns)).named(name)

    def resolveExprDeepT(expr: Expr, input: Plan): TailRec[Expr] = expr match {
      case ColumnReference(ref) => tailcall(resolveRefDeepT(ref, input)).map(_.getOrElse(expr))
      case literal: Literal     => done(literal)
      case Alias(name, inner)   => tailcall(resolveExprDeepT(inner, input)).map(Alias(name, _))
      case Cast(inner, targetType, source) => tailcall(resolveExprDeepT(inner, input)).map(Cast(_, targetType, source))
      case Arithmetic(operator, operands) => traverseT(operands)(resolveExprDeepT(_, input)).map(Arithmetic(operator, _))
      case Comparison(operator, left, right) =>
        for {
          l <- tailcall(resolveExprDeepT(left, input))
          r <- tailcall(resolveExprDeepT(right, input))
        } yield Comparison(operator, l, r)
      case BooleanExpr(operator, operands) => traverseT(operands)(resolveExprDeepT(_, input)).map(BooleanExpr(operator, _))
      case Conditional(branches, elseValue) =>
        for {
          resolvedBranches <- traverseT(branches) { case (cond, value) =>
            for {
              c <- tailcall(resolveExprDeepT(cond, input))
              v <- tailcall(resolveExprDeepT(value, input))
            } yield (c, v)
          }
          resolvedElse <- elseValue match {
            case Some(e) => tailcall(resolveExprDeepT(e, input)).map(Some(_): Option[Expr])
            case None    => done(None: Option[Expr])
          }
        } yield Conditional(resolvedBranches, resolvedElse)
      case Function(name, args) => traverseT(args)(resolveExprDeepT(_, input)).map(Function(name, _))
      case UDF(name, args, engineType, code) => traverseT(args)(resolveExprDeepT(_, input)).map(UDF(name, _, engineType, code))
      case AggregateCall(function, arg, distinct) => tailcall(resolveExprDeepT(arg, input)).map(AggregateCall(function, _, distinct))
      case UnknownExpression(description, sourceType, children) =>
        traverseT(children)(resolveExprDeepT(_, input)).map(UnknownExpression(description, sourceType, _))
      case StructField(struct, fieldName) =>
        tailcall(resolveExprDeepT(struct, input)).map(StructField(_, fieldName))
      case StructConstruct(fields) =>
        traverseT(fields) { case (name, value) =>
          tailcall(resolveExprDeepT(value, input)).map(name -> _)
        }.map(StructConstruct(_))
    }

    private def resolveRefDeepT(ref: ColumnRef, plan: Plan): TailRec[Option[Expr]] = {
      val byRef = refs.getOrElseUpdate(plan, scala.collection.mutable.HashMap.empty)
      byRef.get(ref) match {
        case Some(resolved) => done(resolved)
        case None           => resolveRefDeepUncachedT(ref, plan).map { resolved => byRef(ref) = resolved; resolved }
      }
    }

    /** A column of an aggregate: its expression, with the grouping keys it is computed over. */
    private def groupedT(nc: NamedExpr, a: Aggregate): TailRec[Expr] =
      for {
        value <- tailcall(resolveExprDeepT(nc.expr, a.input))
        keys <- traverseT(a.groupBy)(resolveExprDeepT(_, a.input))
      } yield Function(GroupedBy, List(value, Function(GroupBy, keys)))

    /** A window column: its function, with the partitioning and ordering it is computed over. */
    private def windowedT(nc: NamedExpr, w: Window): TailRec[Expr] =
      for {
        value <- tailcall(resolveExprDeepT(nc.expr, w.input))
        partition <- traverseT(w.partitionBy)(resolveExprDeepT(_, w.input))
        order <- traverseT(w.orderBy) { o =>
          tailcall(resolveExprDeepT(o.expr, w.input)).map(e => Function(SortKey, List(e, Literal(o.ascending, "boolean"), Literal(o.nullsFirst, "boolean"))): Expr)
        }
      } yield Function(Windowed, List(value, Function(PartitionBy, partition), Function(OrderBy, order)))

    /** Every candidate of a column that several inputs give: one alone is itself. */
    private def either(candidates: List[Expr]): Option[Expr] = candidates match {
      case Nil         => None
      case only :: Nil => Some(only)
      case several     => Some(Function(Either, several))
    }

    /** A union's column `i`: each input's column `i`, or, for an input that declares none, the name. */
    private def unionColumnT(inputs: List[Plan], i: Int, ref: ColumnRef): TailRec[Option[Expr]] =
      traverseT(inputs) { input =>
        tailcall(declaredT(input)).flatMap { columns =>
          columns.lift(i) match {
            case Some((_, e)) => done(Some(e))
            case None         => tailcall(resolveRefDeepT(ref.copy(qualifier = None), input))
          }
        }
      }.map(found => either(found.flatten))

    private def resolveRefDeepUncachedT(ref: ColumnRef, plan: Plan): TailRec[Option[Expr]] = plan match {
      case Read(dataset, alias, _) =>
        val scope = alias.getOrElse(dataset.location)
        done(if (ref.qualifier.forall(_ == scope)) Some(ColumnReference(ColumnRef(ref.name, Some(scope)))) else None)
      case Project(input, columns) =>
        named(ref.name, columns) match {
          case Some(nc) => tailcall(resolveExprDeepT(nc.expr, input)).map(Some(_))
          case None     => done(None)
        }
      case a @ Aggregate(_, _, aggregates) =>
        named(ref.name, aggregates) match {
          case Some(nc) => tailcall(groupedT(nc, a)).map(Some(_))
          case None     => done(None)
        }
      case w @ Window(input, windowExprs, _, _) =>
        named(ref.name, windowExprs) match {
          case Some(nc) => tailcall(windowedT(nc, w)).map(Some(_))
          case None     => tailcall(resolveRefDeepT(ref, input))
        }
      case Filter(input, _)   => tailcall(resolveRefDeepT(ref, input))
      case Sort(input, _)     => tailcall(resolveRefDeepT(ref, input))
      case Limit(input, _, _) => tailcall(resolveRefDeepT(ref, input))
      // A union matches its inputs' columns by position, as ir.Lineage does; one whose first input declares no columns
      // (a read), or does not declare the name, is asked for the name in every input.
      case Union(Nil) => done(None)
      case Union(inputs) =>
        tailcall(declaredT(inputs.head)).flatMap { first =>
          matching(ref.name, first.map(_._1)) match {
            case Some(name) if !inputs.forall(_.isInstanceOf[Read]) => tailcall(unionColumnT(inputs, first.indexWhere(_._1 == name), ref))
            case _ =>
              val asked = if (inputs.forall(_.isInstanceOf[Read])) ref.copy(qualifier = None) else ref
              traverseT(inputs)(resolveRefDeepT(asked, _)).map(found => either(found.flatten))
          }
        }
      // A name both sides have is the side whose column it is (ir.Lineage's rule: a side that projects another read's
      // column of that name is ruled out); when that cannot tell, both.
      case Join(left, right, _, _) =>
        for {
          l <- tailcall(resolveRefDeepT(ref, left))
          r <- tailcall(resolveRefDeepT(ref, right))
        } yield (l, r) match {
          case (Some(lv), None) => Some(lv)
          case (None, Some(rv)) => Some(rv)
          case (Some(lv), Some(rv)) =>
            (namesAnother(ref, left), namesAnother(ref, right)) match {
              case (true, false) => Some(rv)
              case (false, true) => Some(lv)
              case _             => either(List(lv, rv))
            }
          case (None, None) => None
        }
      case Write(_, input, _, _, _) => tailcall(resolveRefDeepT(ref, input))
      // A generated column is its generator, resolved; any other passes through.
      case Generate(input, generator, outputs, _) =>
        if (matching(ref.name, outputs).isDefined) tailcall(resolveExprDeepT(generator, input)).map(Some(_))
        else tailcall(resolveRefDeepT(ref, input))
      // An expanded column takes its value from each projection's expression at its position: every one of them.
      case Expand(input, projections, outputs) =>
        matching(ref.name, outputs).fold(-1)(outputs.indexOf(_)) match {
          case -1 => done(None)
          case i  => traverseT(projections.flatMap(_.lift(i)))(resolveExprDeepT(_, input)).map(either)
        }
      case UnknownPlan(_, _, _) => done(None)
    }

    /** The columns `plan` declares at its top, each resolved: what `resolvedOutputs` reports, and a union's inputs are
      * matched by. */
    def declaredT(plan: Plan): TailRec[List[(String, Expr)]] = declared.getOrElseUpdateT(plan)(declaredUncachedT(plan))

    private def declaredUncachedT(p: Plan): TailRec[List[(String, Expr)]] = p match {
      case Project(input, columns) =>
        traverseT(columns)(nc => tailcall(resolveExprDeepT(nc.expr, input)).map(nc.name -> _))
      case a @ Aggregate(_, _, aggregates) =>
        traverseT(aggregates)(nc => tailcall(groupedT(nc, a)).map(nc.name -> _))
      case w @ Window(input, windowExprs, _, _) =>
        for {
          base <- tailcall(declaredT(input))
          windowOnes <- traverseT(windowExprs)(nc => tailcall(windowedT(nc, w)).map(nc.name -> _))
        } yield base ++ windowOnes
      case Filter(input, _)   => tailcall(declaredT(input))
      case Sort(input, _)     => tailcall(declaredT(input))
      case Limit(input, _, _) => tailcall(declaredT(input))
      case Union(Nil) => done(Nil)
      case Union(inputs) =>
        // column i of every input (one input's alone is itself; a first input that declares none declares nothing)
        tailcall(declaredT(inputs.head)).flatMap { first =>
          traverseT(first.zipWithIndex) { case ((name, _), i) =>
            tailcall(unionColumnT(inputs, i, ColumnRef(name))).map(e => name -> e.getOrElse(ColumnReference(ColumnRef(name))))
          }
        }
      case Join(left, right, _, _) =>
        for {
          l <- tailcall(declaredT(left))
          r <- tailcall(declaredT(right))
        } yield l ++ r
      case Write(_, input, _, _, _) => tailcall(declaredT(input))
      case Generate(input, generator, outputs, _) =>
        for {
          base <- tailcall(declaredT(input))
          resolved <- tailcall(resolveExprDeepT(generator, input))
        } yield base ++ outputs.map(_ -> resolved)
      case e @ Expand(_, _, outputs) =>
        traverseT(outputs.distinct)(name => tailcall(resolveRefDeepT(ColumnRef(name), e)).map(r => name -> r.getOrElse(ColumnReference(ColumnRef(name)))))
      case Read(_, _, _)        => done(Nil)
      case UnknownPlan(_, _, _) => done(Nil)
    }
  }

  /** A name among `names`: itself, else the one name equal to it ignoring case (ir.Lineage's rule). */
  private def matching(name: String, names: List[String]): Option[String] =
    new NameIndex[String](names, identity).matching(name)


  /** Whether `plan` projects, under `ref`'s name, a column of another read than `ref`'s qualifier (ir.Lineage's rule
    * for telling the sides of a join apart). */
  private def namesAnother(ref: ColumnRef, plan: Plan): Boolean = ref.qualifier.exists { qualifier =>
    @scala.annotation.tailrec
    def at(current: Plan): Boolean = current match {
      case Project(_, columns) =>
        columns.find(_.name == ref.name) match {
          case Some(NamedExpr(_, ColumnReference(passed))) => passed.qualifier.exists(_ != qualifier)
          case _                                         => false
        }
      case Filter(input, _)   => at(input)
      case Sort(input, _)     => at(input)
      case Limit(input, _, _) => at(input)
      case _                  => false
    }
    at(plan)
  }

  /** The functions the per-output resolution marks what a column's value depends on beside its own expression with.
    * A `$` begins none of an engine's function names, so none can be mistaken for one. */
  private[fingerprint] object Markers {
    val GroupedBy = "$GROUPED_BY"
    val GroupBy = "$GROUP_BY"
    val Windowed = "$WINDOWED"
    val PartitionBy = "$PARTITION_BY"
    val OrderBy = "$ORDER_BY"
    val SortKey = "$SORT_KEY"
    val Either = "$EITHER"
    /** Whose arguments carry no order (a grouping's or a partitioning's keys): sorted when canonicalised. */
    val SetLike = Set(GroupBy, PartitionBy)
  }

  def resolveExprDeep(expr: Expr, input: Plan): Expr = new Resolve().resolveExprDeepT(expr, input).result

  /** The per-output deep-resolved expression for every output name a `Write`'s (or a bare plan's) top-level plan
    * declares - the same columns `ir.Lineage.trace` reports, resolved by the same rule (see `Resolve`).
    */
  def resolvedOutputs(plan: Plan): Map[String, Expr] =
    // Later entries win on a duplicate name, matching Map's own to-Map-from-list convention - a real, well-formed plan
    // does not declare the same output name twice at one boundary regardless.
    new Resolve().declaredT(plan).result.toMap
}

/** The canonical column references the canonicalisations of one fingerprint marked as reading a classified column
  * (`SensitiveColumns`), by identity. */
private[fingerprint] object SensitiveMarks {
  def apply(): java.util.Set[CanonicalNode] = IdentitySet()

  /** Nothing marked, ever: what a canonicalisation for no manifest adds to. */
  val none: java.util.Set[CanonicalNode] = java.util.Collections.unmodifiableSet(apply())
}

/** A set of canonical nodes by identity: a node shared by several parents is one member, two equal copies two. */
private[fingerprint] object IdentitySet {
  def apply(): java.util.Set[CanonicalNode] = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[CanonicalNode, java.lang.Boolean])
}
