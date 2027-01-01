// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import scala.util.control.TailCalls._

/** Works out what must be true of the values in each column a plan produces (`ColumnPropertyState`: not null, one of a set of
  * constants, within a range), from the plan's own logic and from the `axioms` trusted of the columns it reads. The counterpart
  * for values of what `Lineage.trace` works out for sources; docs/STATIC_DATA_QUALITY_VERIFICATION.md is the design.
  *
  * A fact is only claimed when it holds for every row the plan can produce. What has no rule here gives none: a function not listed
  * in `functionState` may be null whatever it is given. Two things are assumed of the engine, and said so in the user guide:
  * arithmetic does not overflow, and numbers are exact (a double's rounding is ignored).
  *
  * Resolution is structural, as `Lineage`'s is (no symbol table): a reference is looked for by name in the node below, and where a
  * name is not enough to tell two columns apart by the read or the identity (`ColumnRef.id`) it carries; still undecided, only what
  * is true of all of them is claimed. Every recursive walk is trampolined (`TailCalls`), as a generated pipeline's thousands of nested
  * projections overflow the stack otherwise.
  *
  * This module knows nothing of `Contract`: `StaticDataQualityVerifier` turns a contract's inputs into `axioms`.
  */
object PropertyAnalysis {

  case class ColumnPropertyResult(output: ColumnRef, state: ColumnPropertyState)

  /** The state of each column `plan` declares, in order. A plan that ends in a read, with no projection above it, declares none
    * (`Read` has no column list): ask for those by name, with `analyzeColumn`. */
  def analyze(plan: Plan, axioms: Map[ColumnRef, ColumnPropertyState]): List[ColumnPropertyResult] =
    new Run(axioms).outputsOfT(plan).result

  /** The state of the column `plan` produces as `name`, whether the plan declares it or only passes it on from a read. */
  def analyzeColumn(plan: Plan, name: String, axioms: Map[ColumnRef, ColumnPropertyState]): ColumnPropertyState =
    analyzeColumns(plan, List(name), axioms).head

  /** `analyzeColumn` for each of `names`, the plan being walked once. */
  def analyzeColumns(plan: Plan, names: List[String], axioms: Map[ColumnRef, ColumnPropertyState]): List[ColumnPropertyState] =
    new Analysis(plan, axioms).columns(names)

  /** Whether `plan`'s own conditions make its column `left` at least its column `right` in every row where neither is null
    * (`strictly`: more than it): both come unchanged from columns a filter or an inner join compares (`WHERE end_date >= start_date`). */
  def provesOrder(plan: Plan, left: String, right: String, strictly: Boolean): Boolean = new Analysis(plan, Map.empty).proves(left, right, strictly)

  /** Several questions of one plan, each answered with what the ones before it worked out.
    *
    * @param keys what is trusted to tell the rows of the plan's inputs apart (`UniqueKeys`) */
  final class Analysis(plan: Plan, axioms: Map[ColumnRef, ColumnPropertyState], keys: Map[ColumnRef, Set[Set[String]]] = Map.empty) {
    private val run = new Run(axioms)
    private lazy val order = new ColumnOrder(run.indexOf, Some((e, input) => run.resolveExprT(e, Scope(input)).result))
    private lazy val outputs = new ByName[ColumnPropertyResult](run.outputsOfT(plan).result, _.output.name)

    /** `analyzeColumn` for each of `names`. */
    def columns(names: List[String]): List[ColumnPropertyState] = names.map { name =>
      outputs(name) match {
        case Nil     => run.resolveInScopeT(ColumnRef(name), plan).result.getOrElse(ColumnPropertyState.Unknown)
        case columns => ColumnPropertyState.union(columns.map(_.state))
      }
    }

    /** `provesOrder`, also by what the job makes each column of: `greatest(a, b)` is at least `a`, and `net + tax` at least `net` where `tax` is
      * never negative. */
    def proves(left: String, right: String, strictly: Boolean): Boolean = order.proves(plan, ColumnRef(left), ColumnRef(right), strictly)

    /** Those of `columns` that, by the plan's shape, tell its rows apart where none of them is null: a `GROUP BY` or `DISTINCT` of them,
      * `row_number()` over them kept at 1, an input's own key no join has repeated. Empty for a plan of one row; `None` where nothing shows it. */
    def uniqueKey(columns: List[String]): Option[Set[String]] = new UniqueKeys(keys, run.indexOf).of(plan, columns)

    /** `analyzeExpr`, of an expression over a part of the plan. */
    def expression(expr: Expr, input: Plan): ColumnPropertyState = run.resolveExprT(expr, Scope(input)).result
  }

  /** The raw `Expr` that defines the named column immediately produced by
    * `plan` (walking through the same rename-preserving pass-through nodes
    * `resolveInScopeT` already does — `Filter`/`Sort`/`Limit`/`Write` — and
    * chasing a bare `ColumnReference` back to *its* own defining `Expr` the
    * same way `resolveExprT`'s own `ColumnReference` case would), paired
    * with the `Plan` any `ColumnReference` inside that `Expr` should itself
    * resolve against. Exists so a caller that already has a `Plan` (rather
    * than reducing straight to a `ColumnPropertyState`) can wrap the result
    * in a further access — e.g. `StructField(_, fieldName)`, to reach one
    * level into a nested field a `Field.properties` obligation declares —
    * and resolve *that* via `analyzeExpr` below.
    *
    * Deliberately narrow, the same scope `resolveExprT`'s own
    * `StructField(StructConstruct(...), ...)` case commits to: `None` for
    * `Aggregate`/`Window`/`Union`/`Join` (none of these has one single
    * defining `Expr` in the same sense — an aggregate's output is a
    * function of a whole grouped input, a union/join's of multiple
    * branches), a bare `Read` (declares no output list of its own — see
    * `outputsOfT`'s own comment), or a name nothing above defines. A caller
    * of this method (`StaticDataQualityVerifier`'s nested-field tracing)
    * gets an honest `unsupported = true` for exactly this reason, not a
    * guess — see docs/STATIC_DATA_QUALITY_VERIFICATION.md's own nested-field
    * section for why the harder case (an axiom for a nested field on a
    * struct read directly from an input `Read`, with no intervening
    * `Project` at all) stays out of scope for now.
    */
  def definingExpr(plan: Plan, name: String): Option[(Expr, Plan)] =
    definingExprT(ColumnRef(name), plan).result

  private def definingExprT(ref: ColumnRef, plan: Plan): TailRec[Option[(Expr, Plan)]] = plan match {
    case Project(input, columns) =>
      new ByName[NamedExpr](columns, _.name)(ref.name).headOption match {
        case Some(NamedExpr(_, ColumnReference(innerRef))) => tailcall(definingExprT(innerRef, input))
        case Some(NamedExpr(_, expr))                       => done(Some((expr, input)))
        case None                                            => done(None)
      }
    case Filter(input, _)         => tailcall(definingExprT(ref, input))
    case Sort(input, _)           => tailcall(definingExprT(ref, input))
    case Limit(input, _, _)       => tailcall(definingExprT(ref, input))
    case Write(_, input, _, _, _) => tailcall(definingExprT(ref, input))
    case Aggregate(_, _, _) | Window(_, _, _, _) | Union(_) | Join(_, _, _, _) | Read(_, _, _) | Generate(_, _, _, _) | Expand(_, _, _) |
        UnknownPlan(_, _, _) => done(None)
  }

  /** Resolves a single, already-extracted `Expr` into its `ColumnPropertyState`
    * — the same resolution every `analyze` result is itself computed from —
    * the public entry point a caller needs once it already has an `Expr`
    * (typically one built by wrapping `definingExpr`'s own result in a
    * further access) rather than a whole `Plan` to analyze from scratch.
    */
  def analyzeExpr(expr: Expr, input: Plan, axioms: Map[ColumnRef, ColumnPropertyState]): ColumnPropertyState =
    new Analysis(input, axioms).expression(expr, input)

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

  /** What an expression's columns are resolved against: the plan below it, whether an aggregate in it is one of a group (which has a
    * row, where the whole of an empty input has none), and what the `CASE` branch it is in lets it know of them. */
  private final case class Scope(
    input: Plan,
    grouped: Boolean = false,
    facts: Map[ColumnRef, ColumnPropertyState] = Map.empty,
    expressions: List[(Expr, ColumnPropertyState)] = Nil
  )

  /** One analysis: the walk below, with what it has already worked out for each node, as `Lineage`'s own trace does
    * (and for the same reason: a shared node, or a column several expressions refer to, is resolved once).
    */
  private final class Run(axioms: Map[ColumnRef, ColumnPropertyState]) {
    private val outputs = new IdentityMemo[Plan, List[ColumnPropertyResult]]
    private val scopes = new IdentityMemo[Plan, scala.collection.mutable.HashMap[ColumnRef, Option[ColumnPropertyState]]]
    private val factsOf = new IdentityMemo[Expr, Map[ColumnRef, ColumnPropertyState]]
    private val indexes = new IdentityMemo[List[NamedExpr], ByName[NamedExpr]]
    private val axiomsByScope: Map[Option[String], ByName[(ColumnRef, ColumnPropertyState)]] =
      axioms.toList.groupBy(_._1.qualifier).map { case (scope, columns) => scope -> new ByName[(ColumnRef, ColumnPropertyState)](columns, _._1.name) }

    private val expressionsOf = new IdentityMemo[Expr, List[(Expr, ColumnPropertyState)]]
    private val comparedIn = new IdentityMemo[Expr, List[(String, Expr, Expr)]]
    private val byConditions = ColumnOrder.byConditions(indexOf)

    def indexOf(columns: List[NamedExpr]): ByName[NamedExpr] = indexes.getOrElseUpdate(columns, new ByName[NamedExpr](columns, _.name))

    /** What the conditions right above `plan`'s rows say of values that are no column's (`PredicateFacts.ofExpressions`). */
    private def expressionsWhere(condition: Expr): List[(Expr, ColumnPropertyState)] = expressionsOf.getOrElseUpdate(condition, PredicateFacts.ofExpressions(condition))
    @scala.annotation.tailrec
    private def expressionsIn(plan: Plan, found: List[(Expr, ColumnPropertyState)] = Nil): List[(Expr, ColumnPropertyState)] = plan match {
      case Filter(input, condition) => expressionsIn(input, expressionsWhere(condition) ++ found)
      case Sort(input, _)           => expressionsIn(input, found)
      case Limit(input, _, _)       => expressionsIn(input, found)
      case _                        => found
    }

    /** What `ref`, a column of `plan`, has for what `condition` compares it with (`amount >= discount`): the other's facts, each resolved by
      * `other`, which gives none for a value it cannot place. */
    private def relativeT(ref: ColumnRef, condition: Expr, plan: Plan)(other: Expr => TailRec[Option[ColumnPropertyState]]): TailRec[ColumnPropertyState] = {
      val compared = comparedIn.getOrElseUpdate(condition, PredicateFacts.betweenValues(condition))
        .filter { case (_, a, _) => ColumnOrder.plainColumn(a).exists(ColumnIdentity.areSame(_, ref, plan)) }
      if (compared.isEmpty) done(ColumnPropertyState.Unknown)
      else traverseT(compared) { case (op, _, b) => tailcall(other(b)).map(_.fold(ColumnPropertyState.Unknown)(PredicateFacts.relative(op, _))) }.map(ColumnPropertyState.merge(_))
    }
    /** All that a filter's `condition` says of `ref`, a column of its `input`. */
    private def filterFactsT(ref: ColumnRef, condition: Expr, input: Plan): TailRec[ColumnPropertyState] = {
      val facts = factsWhere(condition)
      relativeT(ref, condition, input)(e => tailcall(resolveExprT(e, Scope(input, facts = facts))).map(Some(_)))
        .map(relative => about(ref, facts, input).tightenWith(relative).tightenWith(throughEqual(ref, facts, input)))
    }

    /** What `facts`, of a filter's, say of `ref` because a condition below made it equal to another column: `ON o.country = c.country WHERE
      * c.country = 'GB'`. */
    private def throughEqual(ref: ColumnRef, facts: Map[ColumnRef, ColumnPropertyState], input: Plan): ColumnPropertyState =
      if (facts.isEmpty) ColumnPropertyState.Unknown
      else ColumnPropertyState.merge(equatedIn.getOrElseUpdate(input, equated(List(input), Nil)).collect {
        case (a, b) if ColumnIdentity.same(a, ref) => PredicateFacts.relative("=", about(b, facts, input))
      })
    private val equatedIn = new IdentityMemo[Plan, List[(ColumnRef, ColumnRef)]]

    /** The pairs of columns that are equal in every row, by the conditions the rows came through as they are. */
    @scala.annotation.tailrec
    private def equated(plans: List[Plan], found: List[(ColumnRef, ColumnRef)]): List[(ColumnRef, ColumnRef)] = {
      def pairs(condition: Expr) =
        for ((op, a, b) <- PredicateFacts.betweenValues(condition) if op == "="; x <- ColumnOrder.plainColumn(a); y <- ColumnOrder.plainColumn(b)) yield (x, y)
      plans match {
        case Nil => found
        case plan :: rest => plan match {
          case Filter(input, condition)                       => equated(input :: rest, pairs(condition) ++ found)
          case Sort(input, _)                                 => equated(input :: rest, found)
          case Limit(input, _, _)                             => equated(input :: rest, found)
          case Join(left, right, JoinType.Inner, condition)   => equated(left :: right :: rest, condition.toList.flatMap(pairs) ++ found)
          case Join(left, _, JoinType.LeftSemi | JoinType.LeftAnti | JoinType.LeftOuter, _) => equated(left :: rest, found)
          case _                                              => equated(rest, found)
        }
      }
    }

    /** All that a join's condition says of `ref`, a column of either side, in a row that has a match; by what it is compared with only where
      * every row has one. */
    private def joinFactsT(ref: ColumnRef, join: Join): TailRec[ColumnPropertyState] =
      join.condition.fold(done(ColumnPropertyState.Unknown): TailRec[ColumnPropertyState]) { condition =>
        val facts = factsWhere(condition)
        val said = about(ref, facts, join)
        if (join.joinType != JoinType.Inner && join.joinType != JoinType.LeftSemi) done(said)
        else relativeT(ref, condition, join) { e =>
          ColumnOrder.plainColumn(e).fold(done(None): TailRec[Option[ColumnPropertyState]]) { c =>
            tailcall(ofEitherT(c, join.left, join.right)()).map(_.map(_.tightenWith(about(c, facts, join))))
          }
        }.map(said.tightenWith(_))
      }

    private def factsWhere(condition: Expr): Map[ColumnRef, ColumnPropertyState] =
      factsOf.getOrElseUpdate(condition, PredicateFacts.requiredFacts(condition))

    /** The columns of `columns` that `ref` can be: by name, and where several have it, the one passing on the very column `ref` is. */
    private def named(ref: ColumnRef, columns: List[NamedExpr]): List[NamedExpr] =
      indexOf(columns)(ref.name) match {
        case several @ _ :: _ :: _ =>
          several.filter { case NamedExpr(_, ColumnReference(passed)) => ColumnIdentity.same(passed, ref); case _ => false } match {
            case Nil  => several
            case same => same.take(1)
          }
        case oneOrNone => oneOrNone
      }

    private def anyOfT(columns: List[NamedExpr], scope: Scope): TailRec[Option[ColumnPropertyState]] =
      if (columns.isEmpty) done(None)
      else traverseT(columns)(c => tailcall(resolveExprT(c.expr, scope))).map(states => Some(ColumnPropertyState.union(states)))

    private def eachT(columns: List[NamedExpr], scope: Scope): TailRec[List[ColumnPropertyResult]] =
      traverseT(columns) { case NamedExpr(name, expr) => tailcall(resolveExprT(expr, scope)).map(ColumnPropertyResult(ColumnRef(name), _)) }

    def outputsOfT(plan: Plan): TailRec[List[ColumnPropertyResult]] = outputs.getOrElseUpdateT(plan)(outputsOfUncachedT(plan))

    private def outputsOfUncachedT(plan: Plan): TailRec[List[ColumnPropertyResult]] = {
      def each(input: Plan)(f: ColumnPropertyResult => ColumnPropertyState) =
        tailcall(outputsOfT(input)).map(_.map(r => ColumnPropertyResult(r.output, f(r))))
      plan match {
        case Project(input, columns)              => eachT(columns, Scope(input))
        case Aggregate(input, groupBy, columns)   => eachT(columns, Scope(input, grouped = groupBy.nonEmpty))
        case Window(input, columns, _, _)         => for (base <- tailcall(outputsOfT(input)); own <- eachT(columns, Scope(input))) yield base ++ own
        case Filter(input, condition)             =>
          tailcall(outputsOfT(input)).flatMap(results => traverseT(results) { r =>
            tailcall(filterFactsT(r.output, condition, input)).map(said => ColumnPropertyResult(r.output, r.state.ofSomeRows.tightenWith(said)))
          })
        case Sort(input, _)                       => tailcall(outputsOfT(input))
        case Limit(input, _, _)                   => each(input)(_.state.ofSomeRows)
        case Write(_, input, _, _, _)             => tailcall(outputsOfT(input))
        case Union(inputs)                        =>
          traverseT(inputs)(i => tailcall(outputsOfT(i))).map { branches =>
            // named by the first input, and matched by position (Union's own doc)
            val width = if (branches.isEmpty) 0 else branches.map(_.size).min
            (0 until width).toList.map(i => ColumnPropertyResult(branches.head(i).output, ColumnPropertyState.union(branches.map(_(i).state))))
          }
        case join @ Join(left, right, joinType, _) =>
          def joinedT(results: List[ColumnPropertyResult], onLeft: Boolean) = traverseT(results) { c =>
            tailcall(joinFactsT(c.output, join)).map(said => ColumnPropertyResult(c.output, afterJoin(c.state, said, joinType, onLeft)))
          }
          for {
            l <- tailcall(outputsOfT(left)).flatMap(joinedT(_, onLeft = true))
            r <- if (isHalf(joinType)) done(Nil) else tailcall(outputsOfT(right)).flatMap(joinedT(_, onLeft = false))
          } yield l ++ r
        case Generate(input, _, names, outer)     =>
          each(input)(r => if (outer) r.state else r.state.ofSomeRows).map(_ ++ names.map(n => ColumnPropertyResult(ColumnRef(n), ColumnPropertyState.Unsupported)))
        case Expand(input, projections, names)    =>
          traverseT(names.indices.toList)(i => tailcall(expandedT(i, projections, input))).map(names.map(ColumnRef(_)).zip(_).map { case (c, s) => ColumnPropertyResult(c, s) })
        // neither declares a column list
        case Read(_, _, _) | UnknownPlan(_, _, _) => done(Nil)
      }
    }

    /** Each row of an expansion takes column `i` from one of its projections. */
    private def expandedT(i: Int, projections: List[List[Expr]], input: Plan): TailRec[ColumnPropertyState] =
      traverseT(projections.flatMap(_.lift(i)))(e => tailcall(resolveExprT(e, Scope(input)))).map(ColumnPropertyState.union(_))

    private val NoFacts = Map.empty[ColumnRef, ColumnPropertyState]

    /** What `facts` say of `ref`, a column of `plan`: those about the same column, or about the only column of that name. */
    private def about(ref: ColumnRef, facts: Map[ColumnRef, ColumnPropertyState], plan: Plan): ColumnPropertyState = {
      val ofThatName = facts.filter { case (c, _) => c.name.equalsIgnoreCase(ref.name) }
      if (ofThatName.isEmpty) ColumnPropertyState.Unknown
      else if (ColumnIdentity.isOnly(ref.name, plan)) ColumnPropertyState.merge(ofThatName.values)
      else ColumnPropertyState.merge(ofThatName.collect { case (c, state) if ColumnIdentity.same(c, ref) => state })
    }

    /** Whether a join gives its left input's columns only. */
    private def isHalf(joinType: JoinType): Boolean = joinType == JoinType.LeftSemi || joinType == JoinType.LeftAnti

    /** What is left of a column's state on one side of a join: `facts` of the condition where a row of that side only appears with a match,
      * and no `notNull` where the side can be filled with nulls. A semi join's right side is a subquery's: with no row, its value is null. */
    private def afterJoin(state: ColumnPropertyState, facts: ColumnPropertyState, joinType: JoinType, onLeft: Boolean): ColumnPropertyState = {
      val (keepingItsRows, fillingIt) = if (onLeft) (JoinType.LeftOuter, JoinType.RightOuter) else (JoinType.RightOuter, JoinType.LeftOuter)
      val subquery = isHalf(joinType) && !onLeft
      val keepsRows = joinType == JoinType.FullOuter || joinType == keepingItsRows
      val filled = joinType == JoinType.FullOuter || joinType == fillingIt || subquery
      val matched = !keepsRows && !subquery && joinType != JoinType.LeftAnti
      val rows = if (keepsRows) state else state.ofSomeRows
      val held = if (matched) rows.tightenWith(facts) else rows
      if (filled) held.orNull else held
    }

    /** What is known of `expr`'s values: from what it is made of, and from any condition on that very expression. */
    def resolveExprT(expr: Expr, scope: Scope): TailRec[ColumnPropertyState] = expr match {
      case ColumnReference(_) | Literal(_, _) => tailcall(resolvePartsT(expr, scope))
      case _                                  =>
        expressionsIn(scope.input, scope.expressions) match {
          case Nil        => tailcall(resolvePartsT(expr, scope))
          case conditions =>
            val value = ColumnOrder.bare(expr)
            tailcall(resolvePartsT(expr, scope)).map(state => conditions.collect { case (e, known) if e == value => known }.foldLeft(state)(_.tightenWith(_)))
        }
    }

    private def resolvePartsT(expr: Expr, scope: Scope): TailRec[ColumnPropertyState] = {
      def allT(exprs: List[Expr]): TailRec[List[ColumnPropertyState]] = traverseT(exprs)(e => tailcall(resolveExprT(e, scope)))
      expr match {
        case ColumnReference(ref) =>
          tailcall(resolveInScopeT(ref, scope.input)).map { found =>
            val state = found.getOrElse(ColumnPropertyState.Unknown)
            if (scope.facts.isEmpty) state else state.tightenWith(about(ref, scope.facts, scope.input))
          }
        case Literal(v, t)               => done(literalState(v, t))
        case Alias(_, inner)             => tailcall(resolveExprT(inner, scope))
        case Cast(inner, target, source) => tailcall(resolveExprT(inner, scope)).map(ValueCasts.cast(_, source, target))
        case Arithmetic(op, operands)    => allT(operands).map(arithmeticState(op, operands, _, scope.input))
        // null-safe: true or false whatever it compares
        case Comparison("<=>", left, right) => allT(List(left, right)).map(states => allNotNull(Nil).copy(unsupported = states.exists(_.unsupported)))
        case Comparison(_, left, right)     => allT(List(left, right)).map(allNotNull)
        case BooleanExpr(_, operands)       => allT(operands).map(allNotNull)
        case Conditional(branches, elseValue) => tailcall(conditionalT(branches, elseValue.getOrElse(Literal(null, "void")), scope))
        case Function(name, args) =>
          // a `parameter` is how the function is written, not a value it is given (docs/SEMANTIC_LINEAGE_FINGERPRINTING.md)
          val values = args.filter { case Literal(_, "parameter") => false; case _ => true }
          allT(values).map(FunctionStates.of(name, values, _)).map { state =>
            (KnownCall.nameOf(name), values) match {
              case ("DATEDIFF", List(end, start)) if inOrder(end, start, scope.input) => state.tightenWith(AtLeastZero)
              case _                                                                  => state
            }
          }
        case AggregateCall(function, arg, _) => tailcall(resolveExprT(ColumnOrder.ofArguments(arg), scope)).map(FunctionStates.aggregate(function, _, scope.grouped))
        // opaque by design: never assumed to keep anything
        case UDF(_, _, _, _) | UnknownExpression(_, _, _) => done(ColumnPropertyState.Unsupported)
        case StructField(struct, fieldName) =>
          // A field of a struct built in the same expression is the value it was built with. Nothing is known of the fields of any other
          // (docs/STATIC_DATA_QUALITY_VERIFICATION.md §3.8).
          reduceToStructConstruct(struct).flatMap(_.fields.find(_._1 == fieldName)) match {
            case Some((_, value)) => tailcall(resolveExprT(value, scope))
            case None             => done(ColumnPropertyState.Unsupported)
          }
        // a struct is not null, whatever its fields are
        case StructConstruct(_) => done(ColumnPropertyState(notNull = NullabilityFact.Proven))
      }
    }

    /** Statically reduces a struct-valued `Expr` to its own `StructConstruct`
      * shape, when that's possible without evaluating anything Spark-side —
      * `expr` itself, if it already is one, or a `StructField(inner,
      * fieldName)` chain whose own `inner` reduces to a `StructConstruct`
      * whose `fieldName` entry is *itself* a `StructConstruct` (recursing to
      * any depth: `struct(struct(...) as g).g.h` reduces the same way a
      * single-level `struct(...).field` does). `None` the moment any link in
      * the chain isn't statically a struct construction — a bare
      * `ColumnReference`, a `UDF` result, a field whose own value isn't a
      * further `StructConstruct`, or `fieldName` simply not present.
      * Ordinary `Expr`s aren't deep enough to need trampolining the way a
      * real generated pipeline's chain of nested `Project`s can (see this
      * module's own doc) — struct nesting in a real schema is a handful of
      * levels at most.
      */
    private def reduceToStructConstruct(expr: Expr): Option[StructConstruct] = expr match {
      case sc: StructConstruct => Some(sc)
      case StructField(inner, fieldName) =>
        reduceToStructConstruct(inner).flatMap(_.fields.collectFirst { case (name, v: StructConstruct) if name == fieldName => v })
      case _ => None
    }

    /** A `CASE`: its value is one of its branches', each worked out knowing that its condition was true and every earlier one was not
      * (`CASE WHEN amount < 0 THEN 0 ELSE amount END` is never negative). A branch no row can reach is left out, so that a `CASE` that
      * covers every value its column has needs no `ELSE`; without one, the rows no branch takes are null. */
    private def conditionalT(branches: List[(Expr, Expr)], elseValue: Expr, scope: Scope): TailRec[ColumnPropertyState] = {
      def branchT(facts: Map[ColumnRef, ColumnPropertyState], value: Expr, expressions: List[(Expr, ColumnPropertyState)] = Nil): TailRec[Option[ColumnPropertyState]] =
        tailcall(reachableT(facts, scope)).flatMap { reachable =>
          if (reachable) tailcall(resolveExprT(value, scope.copy(facts = PredicateFacts.merge(scope.facts, facts), expressions = expressions ++ scope.expressions))).map(Some(_)) else done(None)
        }
      def go(rest: List[(Expr, Expr)], notTaken: Map[ColumnRef, ColumnPropertyState], acc: List[ColumnPropertyState]): TailRec[List[ColumnPropertyState]] =
        rest match {
          case Nil => branchT(notTaken, elseValue, branches.flatMap(b => PredicateFacts.ofExpressions(b._1, negated = true))).map(_.toList ++ acc)
          case (condition, value) :: later =>
            branchT(PredicateFacts.merge(notTaken, factsWhere(condition)), value, expressionsWhere(condition)).flatMap { state =>
              tailcall(go(later, PredicateFacts.merge(notTaken, PredicateFacts.requiredFacts(condition, negated = true)), state.toList ++ acc))
            }
        }
      go(branches, NoFacts, Nil).map(ColumnPropertyState.union(_))
    }

    /** Whether some row can have what `facts` say, as far as is known of its columns. */
    private def reachableT(facts: Map[ColumnRef, ColumnPropertyState], scope: Scope): TailRec[Boolean] =
      traverseT(facts.toList) { case (ref, fact) =>
        tailcall(resolveExprT(ColumnReference(ref), scope)).map { state =>
          val needs = Set(state.notNull, fact.notNull)
          !(needs(NullabilityFact.Proven) && needs(NullabilityFact.Refuted)) && !state.tightenWith(fact).isImpossible
        }
      }.map(_.forall(identity))

    /** The state of the column `ref` names, `None` when `plan` has none of that name. */
    def resolveInScopeT(ref: ColumnRef, plan: Plan): TailRec[Option[ColumnPropertyState]] = {
      val byRef = scopes.getOrElseUpdate(plan, scala.collection.mutable.HashMap.empty)
      byRef.get(ref) match {
        case Some(resolved) => done(resolved)
        case None           => resolveInScopeUncachedT(ref, plan).map { resolved => byRef(ref) = resolved; resolved }
      }
    }

    /** What is known of a column of one of two plans: of both, where it cannot be told which. */
    private def ofEitherT(ref: ColumnRef, left: Plan, right: Plan)(joined: (ColumnPropertyState, Boolean) => ColumnPropertyState = (s, _) => s): TailRec[Option[ColumnPropertyState]] =
      for (l <- tailcall(resolveInScopeT(ref, left)); r <- tailcall(resolveInScopeT(ref, right)))
        yield (l.map(joined(_, true)), r.map(joined(_, false))) match {
          case (Some(lv), Some(rv)) =>
            val onLeft = ColumnIdentity.has(ref, left)
            Some(if (onLeft == ColumnIdentity.has(ref, right)) ColumnPropertyState.union(List(lv, rv)) else if (onLeft) lv else rv)
          case (lv, rv) => lv.orElse(rv)
        }

    private def resolveInScopeUncachedT(ref: ColumnRef, plan: Plan): TailRec[Option[ColumnPropertyState]] = plan match {
      case Read(dataset, alias, _) =>
        val scope = Some(alias.getOrElse(dataset.location))
        done(
          if (ref.qualifier.isEmpty || ref.qualifier == scope)
            Some(ColumnPropertyState.merge(axiomsByScope.get(scope).toList.flatMap(_(ref.name)).map(_._2)))
          else None
        )

      case Project(input, columns)            => tailcall(anyOfT(named(ref, columns), Scope(input)))
      case Aggregate(input, groupBy, columns) => tailcall(anyOfT(named(ref, columns), Scope(input, grouped = groupBy.nonEmpty)))
      case Window(input, columns, _, _)       =>
        named(ref, columns) match {
          case Nil => tailcall(resolveInScopeT(ref, input))
          case own => tailcall(anyOfT(own, Scope(input)))
        }

      case Filter(input, condition) =>
        for (found <- tailcall(resolveInScopeT(ref, input)); said <- tailcall(filterFactsT(ref, condition, input)))
          yield found.map(_.ofSomeRows.tightenWith(said))
      case Sort(input, _)           => tailcall(resolveInScopeT(ref, input))
      case Limit(input, _, _)       => tailcall(resolveInScopeT(ref, input)).map(_.map(_.ofSomeRows))
      case Write(_, input, _, _, _) => tailcall(resolveInScopeT(ref, input))

      // A union's column i is each input's column i, whatever they call it. An input that declares no columns (a read) is asked for the name.
      case Union(inputs) =>
        traverseT(inputs)(i => tailcall(outputsOfT(i))).flatMap { branches =>
          val names = branches.headOption.toList.flatten.map(_.output.name).zipWithIndex
          new ByName[(String, Int)](names, _._1)(ref.name).map(_._2) match {
            case Nil if names.nonEmpty => done(None)
            case positions =>
              traverseT(inputs.zip(branches)) { case (input, columns) =>
                positions.flatMap(columns.lift(_)).map(_.state) match {
                  case Nil    => tailcall(resolveInScopeT(ColumnRef(ref.name), input)).map(_.getOrElse(ColumnPropertyState.Unknown))
                  case states => done(ColumnPropertyState.union(states))
                }
              }.map(states => Some(ColumnPropertyState.union(states)))
          }
        }

      // a name both sides have is the side's whose column it is; when that cannot be told, only what is true of both is claimed
      case join @ Join(left, right, joinType, _) =>
        for {
          said  <- tailcall(joinFactsT(ref, join))
          found <- ofEitherT(ref, left, right)((state, onLeft) => afterJoin(state, said, joinType, onLeft))
        } yield found

      case Generate(input, _, names, outer) =>
        if (names.exists(_.equalsIgnoreCase(ref.name)) && !ColumnIdentity.has(ref, input)) done(Some(ColumnPropertyState.Unsupported))
        else tailcall(resolveInScopeT(ref, input)).map(_.map(s => if (outer) s else s.ofSomeRows))

      case Expand(input, projections, names) =>
        // a grouping key can be there twice, as it was and with the nulls of its subtotals: either may be meant
        names.indices.toList.filter(i => names(i).equalsIgnoreCase(ref.name)) match {
          case Nil     => done(None)
          case columns => traverseT(columns)(i => tailcall(expandedT(i, projections, input))).map(states => Some(ColumnPropertyState.union(states)))
        }

      // it may have the column, and nothing is known of it
      case UnknownPlan(_, _, _) => done(Some(ColumnPropertyState.Unsupported))
    }

    private def allNotNull(states: List[ColumnPropertyState]): ColumnPropertyState = FunctionStates.strict(states)

    private def literalState(v: Any, t: String): ColumnPropertyState =
      if (v == null) ColumnPropertyState(notNull = NullabilityFact.Refuted)
      else ConstantValues.ofLiteral(v, t) match {
        case Some(value) =>
          val constant = Property.EqualsConstant(value, t)
          ColumnPropertyState(notNull = NullabilityFact.Proven, equalsConstant = Some(constant), written = Set(value)).withBoundsOfValues
        case None => ColumnPropertyState(notNull = NullabilityFact.Proven)
      }

    private val AtLeastZero = ColumnPropertyState(range = Some(Property.Range(gte = Some(0))))

    /** Whether the rows' conditions keep `end` at least `start`, two columns. */
    private def inOrder(end: Expr, start: Expr, input: Plan): Boolean = (ColumnOrder.plainColumn(end), ColumnOrder.plainColumn(start)) match {
      case (Some(e), Some(s)) => byConditions.proves(input, e, s, strictly = false)
      case _                  => false
    }

    private def arithmeticState(operator: String, operands: List[Expr], states: List[ColumnPropertyState], input: Plan): ColumnPropertyState = {
      val known = (operator, states.map(_.range)) match {
        case ("NEGATE", List(Some(a)))        => Some(a.negate)
        case ("+", List(Some(a), Some(b)))    => Some(a.plus(b))
        case ("-", List(Some(a), Some(b)))    => Some(a.plus(b.negate))
        case ("*", List(Some(a), Some(b)))    => Some(b.only.map(scaled(a, _)).orElse(a.only.map(scaled(b, _))).getOrElse(a.times(b)))
        case ("/", List(Some(a), Some(b)))    => b.only.filter(_ != 0).flatMap(divided(a, _)).orElse(signOfQuotient(a, b))
        // the remainder has the sign of what is divided, and is smaller than what it is divided by
        case ("%", List(a, Some(b)))          => b.only.filter(_ != 0).map(n => Property.Range(
          gte = a.flatMap(_.least).filter(_ >= 0).map(_ => BigDecimal(0)), gt = if (a.exists(_.least.exists(_ >= 0))) None else Some(-n.abs), lt = Some(n.abs)))
        case ("pmod", List(_, Some(b)))       => b.only.filter(_ > 0).map(n => Property.Range(gte = Some(0), lt = Some(n)))
        case _                                => None
      }
      val bySign = (operator, operands) match {
        case ("*", List(x, y)) if ColumnOrder.bare(x) == ColumnOrder.bare(y) && Repeatable(x) => AtLeastZero.range
        case ("-", List(x, y)) if inOrder(x, y, input)                                       => AtLeastZero.range
        case _                                                                              => None
      }
      // dividing by zero gives null
      val divides = !Set("+", "-", "*", "NEGATE")(operator)
      val safe = !divides || operands.lastOption.flatMap(ConstantValues.of).exists { case n: BigDecimal => n != 0; case _ => false }
      val strict = allNotNull(states)
      (if (safe) strict else strict.orNull).copy(range = Property.tightened(known, bySign).filterNot(_ == Property.Range()))
    }

    private def scaled(r: Property.Range, k: BigDecimal): Property.Range = if (k >= 0) r.scale(k) else r.negate.scale(-k)

    private def signOfQuotient(a: Property.Range, b: Property.Range): Option[Property.Range] = {
      def positive(r: Property.Range) = r.least.exists(_ >= 0)
      def negative(r: Property.Range) = r.greatest.exists(_ <= 0)
      if ((positive(a) && positive(b)) || (negative(a) && negative(b))) Some(Property.Range(gte = Some(0)))
      else if ((positive(a) && negative(b)) || (negative(a) && positive(b))) Some(Property.Range(lte = Some(0)))
      else None
    }

    /** Only where dividing the bounds is exact. */
    private def divided(r: Property.Range, k: BigDecimal): Option[Property.Range] = {
      val inverse = BigDecimal(1) / k
      if (inverse * k == 1) Some(scaled(r, inverse)) else None
    }
  }
}
