// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

/** The facts a condition establishes about the columns it names: what a `Filter`, a join's condition and a `CASE` branch let
  * `PropertyAnalysis` know of a column (docs/STATIC_DATA_QUALITY_VERIFICATION.md §3.4).
  *
  * A SQL condition is true, false or null, and only a row for which it is true passes a filter. A `CASE` branch that was not taken
  * is one whose condition was false *or null*, which says less: `amount < 0` not being true leaves a null amount possible. So a
  * condition is read under one of four assumptions (`Is`).
  *
  * Whatever it does not recognise establishes nothing.
  */
object PredicateFacts {

  private sealed abstract class Is(val opposite: () => Is)
  private object Is {
    case object True extends Is(() => False)
    case object False extends Is(() => True)

    /** False or null. */
    case object NotTrue extends Is(() => NotFalse)

    /** True or null. */
    case object NotFalse extends Is(() => NotTrue)
  }

  /** What holds of each column where `expr` is true; `negated`, where it is not true (false or null), as for a `CASE` branch that was
    * not taken. */
  def requiredFacts(expr: Expr, negated: Boolean = false): Map[ColumnRef, ColumnPropertyState] =
    facts(expr, if (negated) Is.NotTrue else Is.True)

  private def facts(expr: Expr, is: Is): Map[ColumnRef, ColumnPropertyState] = expr match {
    case BooleanExpr("AND", List(left, right)) => if (is == Is.True || is == Is.NotFalse) both(left, right, is) else either(left, right, is)
    case BooleanExpr("OR", List(left, right))  => if (is == Is.False || is == Is.NotTrue) both(left, right, is) else either(left, right, is)
    case BooleanExpr("NOT", List(child))       => facts(child, is.opposite())

    // never null themselves, so not true is false
    case Function("ISNOTNULL", List(e)) => nullness(e, isNull = is == Is.False || is == Is.NotTrue)
    case Function("ISNULL", List(e))    => nullness(e, isNull = is == Is.True || is == Is.NotFalse)

    case Function("IN", e :: candidates) if candidates.nonEmpty => merge(notNull(List(e), is), about(e, membership(candidates, is)))

    case Comparison("<=>", left, right) =>
      if (is == Is.True || is == Is.NotFalse) constantSide(left, right).fold(NoFacts) { case (e, v, _) =>
        merge(about(e, Some(equalTo(v))), strictColumns(e).map(_ -> Proven).toMap)
      }
      else constantSide(left, right).fold(NoFacts) { case (e, v, _) => about(e, Some(ColumnPropertyState(excluded = Set(v)))) }

    case Comparison(op, left, right) =>
      merge(notNull(List(left, right), is), constantSide(left, right).fold(NoFacts) { case (e, v, flipped) => about(e, compared(if (flipped) flip(op) else op, v, is)) })

    case ColumnReference(c) => is match {
      case Is.True  => Map(c -> equalTo(true).tightenWith(Proven))
      case Is.False => Map(c -> equalTo(false).tightenWith(Proven))
      case _        => NoFacts
    }

    // LIKE, RLIKE, startswith(...): a null argument makes them null
    case Function(name, args) if NullStrict(name) => notNull(args, is)

    case _ => NoFacts
  }

  private val NoFacts = Map.empty[ColumnRef, ColumnPropertyState]
  private val Proven = ColumnPropertyState(notNull = NullabilityFact.Proven)

  private def both(left: Expr, right: Expr, is: Is): Map[ColumnRef, ColumnPropertyState] = merge(facts(left, is), facts(right, is))

  /** One of the two holds, not which: what they agree on (`status = 'A' OR status = 'B'` is one of the two). */
  private def either(left: Expr, right: Expr, is: Is): Map[ColumnRef, ColumnPropertyState] = {
    val l = facts(left, is)
    val r = facts(right, is)
    (l.keySet intersect r.keySet).map(c => c -> l(c).unionWith(r(c))).toMap
  }

  def merge(a: Map[ColumnRef, ColumnPropertyState], b: Map[ColumnRef, ColumnPropertyState]): Map[ColumnRef, ColumnPropertyState] =
    b.foldLeft(a) { case (m, (c, state)) => m.updated(c, m.get(c).fold(state)(_.tightenWith(state))) }

  private def nullness(e: Expr, isNull: Boolean): Map[ColumnRef, ColumnPropertyState] =
    if (!isNull) strictColumns(e).map(_ -> Proven).toMap
    else e match {
      case ColumnReference(c) => Map(c -> ColumnPropertyState(notNull = NullabilityFact.Refuted))
      case _                  => NoFacts // which of its columns is null, or whether it is a cast that failed, is not known
    }

  /** A condition that is true or false (not null) has no null in it: none of `exprs` is null, nor any column that would make one so. */
  private def notNull(exprs: List[Expr], is: Is): Map[ColumnRef, ColumnPropertyState] =
    if (is == Is.True || is == Is.False) exprs.flatMap(strictColumns).map(_ -> Proven).toMap else NoFacts

  /** The columns of which a null makes `expr` null. */
  private def strictColumns(expr: Expr): Set[ColumnRef] = expr match {
    case ColumnReference(c)                       => Set(c)
    case Alias(_, inner)                          => strictColumns(inner)
    case Cast(inner, _, _)                        => strictColumns(inner)
    case Arithmetic(_, operands)                  => operands.flatMap(strictColumns).toSet
    case Function(name, args) if NullStrict(name) => args.flatMap(strictColumns).toSet
    case _                                        => Set.empty
  }

  /** Functions that are null whenever an argument is. */
  private val NullStrict: Set[String] = Set("UPPER", "LOWER", "TRIM", "LTRIM", "RTRIM", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "ABS", "SUBSTRING",
    "LIKE", "RLIKE", "CONTAINS", "STARTSWITH", "ENDSWITH")

  /** The column whose values `expr` has, unchanged: itself, or cast to a type that keeps them all. */
  private def column(expr: Expr): Option[ColumnRef] = expr match {
    case ColumnReference(c)                                                   => Some(c)
    case Alias(_, inner)                                                      => column(inner)
    case Cast(inner, target, source) if ValueCasts.keepsValues(source, target) => column(inner)
    case _                                                                    => None
  }

  /** What `state`, which holds of the value of `expr`, says of the column it is the value of, or the length of. */
  private def about(expr: Expr, state: Option[ColumnPropertyState]): Map[ColumnRef, ColumnPropertyState] = column(expr) match {
    case Some(c) => state.map(c -> _).toMap
    case None    => (for (c <- measured(expr); s <- state; r <- s.range; lengths <- lengthsIn(r)) yield c -> ColumnPropertyState(length = Some(lengths))).toMap
  }

  /** The column whose length `expr` is. */
  private def measured(expr: Expr): Option[ColumnRef] = expr match {
    case Function("LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH", List(e))      => column(e)
    case Alias(_, inner)                                                       => measured(inner)
    case Cast(inner, target, source) if ValueCasts.keepsValues(source, target) => measured(inner)
    case _                                                                     => None
  }

  /** The lengths within `range`; `None` when that says nothing (`length(x) >= 0`), or no text has one. */
  private def lengthsIn(range: Property.Range): Option[Property.Length] = {
    val whole = range.ofIntegers
    val (shortest, longest) = (whole.gte.filter(_ > 0), whole.lte)
    val possible = !whole.isEmpty && longest.forall(_ >= 0) && (shortest ++ longest).forall(_.isValidInt)
    if (possible && (shortest ++ longest).nonEmpty) Some(Property.Length(min = shortest.map(_.toInt), max = longest.map(_.toInt)).normalized) else None
  }

  /** The side of a comparison that is not a constant, the constant, and whether the constant is on the left. */
  private def constantSide(left: Expr, right: Expr): Option[(Expr, Any, Boolean)] =
    ConstantValues.of(right).map((left, _, false)).orElse(ConstantValues.of(left).map((right, _, true)))

  private def equalTo(v: Any): ColumnPropertyState =
    ColumnPropertyState(equalsConstant = Some(Property.EqualsConstant(v, typeOf(v)))).withBoundsOfValues

  /** A null in the list makes no row's `IN` true, and no value in it. */
  private def membership(candidates: List[Expr], is: Is): Option[ColumnPropertyState] = {
    val values = candidates.filter { case Literal(null, _) => false; case Cast(Literal(null, _), _, _) => false; case _ => true }.map(ConstantValues.of)
    if (is == Is.True || is == Is.NotFalse) {
      // under NotFalse a null in the list can be what kept it from being false
      if (values.isEmpty || values.exists(_.isEmpty) || (is == Is.NotFalse && values.size < candidates.size)) None
      else Some(ColumnPropertyState(oneOf = Some(Property.OneOf(values.flatten.toSet, typeOf(values.head.get)))).withBoundsOfValues)
    } else Some(ColumnPropertyState(excluded = values.flatten.toSet))
  }

  private def typeOf(v: Any): String = v match {
    case _: BigDecimal => "decimal"
    case _: Boolean    => "boolean"
    case _             => "string"
  }

  /** What `column op v` says of the column, `op` being as it reads with the column on the left. */
  private def compared(op: String, v: Any, is: Is): Option[ColumnPropertyState] = {
    val holds = is == Is.True || is == Is.NotFalse
    (op, v) match {
      case ("=", _)                     => Some(if (holds) equalTo(v) else ColumnPropertyState(excluded = Set(v)))
      case ("!=", _)                    => Some(if (holds) ColumnPropertyState(excluded = Set(v)) else equalTo(v))
      case (_, n: BigDecimal)           => bound(if (holds) op else negation(op), n).map(r => ColumnPropertyState(range = Some(r)))
      case _                            => None
    }
  }

  private def bound(op: String, v: BigDecimal): Option[Property.Range] = op match {
    case ">"  => Some(Property.Range(gt = Some(v)))
    case ">=" => Some(Property.Range(gte = Some(v)))
    case "<"  => Some(Property.Range(lt = Some(v)))
    case "<=" => Some(Property.Range(lte = Some(v)))
    case _    => None
  }

  private def negation(op: String): String = op match {
    case ">"   => "<="
    case ">="  => "<"
    case "<"   => ">="
    case "<="  => ">"
    case other => other
  }

  private def flip(op: String): String = op match {
    case ">"   => "<"
    case ">="  => "<="
    case "<"   => ">"
    case "<="  => ">="
    case other => other
  }
}
