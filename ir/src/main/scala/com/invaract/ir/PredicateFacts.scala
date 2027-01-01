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
    // as a join `USING` several columns has it
    case BooleanExpr(op @ ("AND" | "OR"), first :: second :: more) => facts(BooleanExpr(op, BooleanExpr(op, List(first, second)) :: more), is)
    case BooleanExpr("NOT", List(child))       => facts(child, is.opposite())

    // never null themselves, so not true is false
    case KnownCall("ISNOTNULL", List(e)) => nullness(e, isNull = is == Is.False || is == Is.NotTrue)
    case KnownCall("ISNULL", List(e))    => nullness(e, isNull = is == Is.True || is == Is.NotFalse)

    // a subquery with no rows makes `NOT IN` true for a null too
    case KnownCall("INSUBQUERY", operands) if operands.nonEmpty => if (is == Is.True) notNull(operands.init, is) else NoFacts
    case KnownCall("RLIKE", List(e, pattern)) if is == Is.True  =>
      merge(notNull(List(e), is), about(e, ConstantValues.of(pattern).collect { case p: String => ColumnPropertyState(patterns = Set(p)) }))
    // true for one of its branches, each given where its condition is true and no earlier one is
    case Conditional(branches, otherwise) => ofBranches(branches, otherwise, is)

    case KnownCall("ARRAY_CONTAINS", List(KnownCall("ARRAY", candidates), e)) if is == Is.True && candidates.nonEmpty => facts(Function("IN", e :: candidates), is)
    case KnownCall("IN", e :: candidates) if candidates.nonEmpty => merge(notNull(List(e), is), about(e, membership(candidates, is)))

    case Comparison("<=>", left, right) =>
      if (is == Is.True || is == Is.NotFalse) constantSide(left, right).fold(NoFacts) { case (e, v, _) =>
        merge(about(e, Some(equalTo(v))), strictColumns(e).map(_ -> Proven).toMap)
      }
      else constantSide(left, right).fold(NoFacts) { case (e, v, _) => about(e, Some(ColumnPropertyState(excluded = Set(v)))) }

    case Comparison(op, left, right) =>
      merge(notNull(List(left, right), is), constantSide(left, right).fold(NoFacts) { case (e, v, flipped) =>
        val says = if (flipped) flip(op) else op
        // against a constant that is a date, not a text that looks like one
        val state = ConstantValues.dayIn(if (flipped) left else right).fold(compared(says, v, is))(day => dated(says, v, day, is))
        merge(about(e, state), behindDefault(e, state, is))
      })

    case ColumnReference(c) => is match {
      case Is.True  => Map(c -> equalTo(true).tightenWith(Proven))
      case Is.False => Map(c -> equalTo(false).tightenWith(Proven))
      case _        => NoFacts
    }

    // LIKE, RLIKE, startswith(...): a null argument makes them null
    case KnownCall(name, args) if NullStrict(name) => notNull(args, is)

    case _ => NoFacts
  }

  private val NoFacts = Map.empty[ColumnRef, ColumnPropertyState]
  private val Proven = ColumnPropertyState(notNull = NullabilityFact.Proven)

  private def both(left: Expr, right: Expr, is: Is): Map[ColumnRef, ColumnPropertyState] = merge(facts(left, is), facts(right, is))

  /** One of the two holds, not which: what they agree on (`status = 'A' OR status = 'B'` is one of the two). */
  private def either(left: Expr, right: Expr, is: Is): Map[ColumnRef, ColumnPropertyState] = {
    oneOf(facts(left, is), facts(right, is))
  }
  private def oneOf(l: Map[ColumnRef, ColumnPropertyState], r: Map[ColumnRef, ColumnPropertyState]): Map[ColumnRef, ColumnPropertyState] =
    (l.keySet intersect r.keySet).map(c => c -> l(c).unionWith(r(c))).toMap

  def merge(a: Map[ColumnRef, ColumnPropertyState], b: Map[ColumnRef, ColumnPropertyState]): Map[ColumnRef, ColumnPropertyState] =
    b.foldLeft(a) { case (m, (c, state)) => m.updated(c, m.get(c).fold(state)(_.tightenWith(state))) }

  private def nullness(e: Expr, isNull: Boolean): Map[ColumnRef, ColumnPropertyState] =
    if (!isNull) strictColumns(e).map(_ -> Proven).toMap
    else e match {
      case ColumnReference(c) => Map(c -> ColumnPropertyState(notNull = NullabilityFact.Refuted))
      case _                  => NoFacts // which of its columns is null, or whether it is a cast that failed, is not known
    }

  private def ofBranches(branches: List[(Expr, Expr)], otherwise: Option[Expr], is: Is): Map[ColumnRef, ColumnPropertyState] = {
    def possible(value: Expr): Boolean = ColumnOrder.bare(value) match {
      case Literal(true, _)  => is == Is.True || is == Is.NotFalse
      case Literal(false, _) => is == Is.False || is == Is.NotTrue
      case Literal(null, _)  => is == Is.NotTrue || is == Is.NotFalse
      case _                 => true
    }
    def go(rest: List[(Expr, Expr)], notTaken: Map[ColumnRef, ColumnPropertyState], acc: List[Map[ColumnRef, ColumnPropertyState]]): List[Map[ColumnRef, ColumnPropertyState]] = rest match {
      case Nil => otherwise.orElse(Some(Literal(null, "void"))).filter(possible).map(v => merge(notTaken, facts(v, is))).toList ++ acc
      case (condition, value) :: later =>
        val taken = if (possible(value)) List(merge(merge(notTaken, facts(condition, Is.True)), facts(value, is))) else Nil
        go(later, merge(notTaken, facts(condition, Is.NotTrue)), taken ++ acc)
    }
    go(branches, NoFacts, Nil).reduceOption(oneOf).getOrElse(NoFacts)
  }

  /** `coalesce(status, '') <> ''`: where the default would not do, the value is the column's own, and there is one. */
  private def behindDefault(e: Expr, state: Option[ColumnPropertyState], is: Is): Map[ColumnRef, ColumnPropertyState] = ColumnOrder.bare(e) match {
    case KnownCall("NVL", List(inner)) => behindDefault(inner, state, is)
    case KnownCall("COALESCE", List(x, default)) if is == Is.True || is == Is.False =>
      val ruledOut = for (s <- state; d <- ConstantValues.of(default)) yield s.rulesOut(d)
      if (ruledOut.contains(true)) merge(about(x, state), strictColumns(x).map(_ -> Proven).toMap) else NoFacts
    case _ => NoFacts
  }

  /** What `expr`, true (`negated`: not true), says of values that are no column's: `upper(status) IN ('A', 'B')` of `upper(status)`, which the job may go on to
    * write. Each with the expression it is about. */
  def ofExpressions(expr: Expr, negated: Boolean = false): List[(Expr, ColumnPropertyState)] = {
    val is = if (negated) Is.NotTrue else Is.True
    // one not true may be null
    val there = if (negated) ColumnPropertyState.Unknown else Proven
    def of(e: Expr, state: Option[ColumnPropertyState]): List[(Expr, ColumnPropertyState)] = {
      val value = ColumnOrder.bare(e)
      val measured = value match {
        case KnownCall("LENGTH", List(x)) => for (s <- state; r <- s.range; l <- lengthsIn(r)) yield ColumnOrder.bare(x) -> ColumnPropertyState(length = Some(l))
        case _                                                                => None
      }
      (state.map(s => value -> s.tightenWith(there)).toList ++ measured).filter { case (ColumnReference(_) | Literal(_, _), _) => false; case (x, _) => Repeatable(x) }
    }
    @scala.annotation.tailrec
    def go(rest: List[Expr], acc: List[(Expr, ColumnPropertyState)]): List[(Expr, ColumnPropertyState)] = rest match {
      case Nil => acc
      case condition :: more => condition match {
        case BooleanExpr(both, operands) if both == (if (negated) "OR" else "AND") => go(operands ++ more, acc)
        case KnownCall("ISNOTNULL", List(e)) if !negated             => go(more, of(e, Some(Proven)) ++ acc)
        case KnownCall("IN", e :: candidates) if candidates.nonEmpty => go(more, of(e, membership(candidates, is)) ++ acc)
        case KnownCall("RLIKE", List(e, pattern)) if !negated        =>
          go(more, of(e, ConstantValues.of(pattern).collect { case p: String => ColumnPropertyState(patterns = Set(p)) }) ++ acc)
        case Comparison(op, left, right) if op != "<=>" =>
          val said = constantSide(left, right).toList.flatMap { case (e, v, flipped) =>
            val says = if (flipped) flip(op) else op
            of(e, ConstantValues.dayIn(if (flipped) left else right).fold(compared(says, v, is))(day => dated(says, v, day, is)))
          }
          go(more, said ++ acc)
        case _ => go(more, acc)
      }
    }
    go(List(expr), Nil)
  }

  /** The comparisons `expr`, true, makes between two values neither of which is a constant (`amount >= discount`). */
  private[ir] def betweenValues(expr: Expr): List[(String, Expr, Expr)] = {
    @scala.annotation.tailrec
    def go(rest: List[Expr], acc: List[(String, Expr, Expr)]): List[(String, Expr, Expr)] = rest match {
      case Nil => acc
      case BooleanExpr("AND", operands) :: more => go(operands ++ more, acc)
      case Comparison(op, a, b) :: more if op != "!=" && constantSide(a, b).isEmpty => go(more, (op, a, b) :: (flip(op), b, a) :: acc)
      case _ :: more => go(more, acc)
    }
    go(List(expr), Nil)
  }

  /** What a value has for being `op` another, in every row, of which `other` is known. */
  private[ir] def relative(op: String, other: ColumnPropertyState): ColumnPropertyState = {
    def above(r: Option[Property.Range], strictly: Boolean) =
      r.flatMap(b => b.least.map(l => if (strictly || b.gt.isDefined) Property.Range(gt = Some(l)) else Property.Range(gte = Some(l))))
    def below(r: Option[Property.Range], strictly: Boolean) =
      r.flatMap(b => b.greatest.map(g => if (strictly || b.lt.isDefined) Property.Range(lt = Some(g)) else Property.Range(lte = Some(g))))
    op match {
      case "=" | "<=>" => other.copy(unsupported = false, written = Set.empty, keyWith = Set.empty, notNull = if (op == "=") NullabilityFact.Proven else other.notNull)
      case ">=" | ">"  => ColumnPropertyState(range = above(other.range, op == ">"), dates = above(other.dates, op == ">"))
      case "<=" | "<"  => ColumnPropertyState(range = below(other.range, op == "<"), dates = below(other.dates, op == "<"))
      case _           => ColumnPropertyState.Unknown
    }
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
    case KnownCall(name, args) if NullStrict(name) => args.flatMap(strictColumns).toSet
    case _                                        => Set.empty
  }

  /** Functions that are null whenever an argument is. */
  private val NullStrict: Set[String] = Set("UPPER", "LOWER", "TRIM", "LTRIM", "RTRIM", "LENGTH", "ABS", "SUBSTRING",
    "LIKE", "RLIKE", "CONTAINS", "STARTSWITH", "ENDSWITH", "CONCAT", "REPLACE", "REVERSE", "INITCAP", "TRANSLATE", "REGEXP_REPLACE", "REGEXP_EXTRACT",
    "LEFT", "RIGHT", "ROUND", "BROUND", "FLOOR", "CEIL", "SIGN", "SQRT", "EXP", "POWER", "DATE_ADD", "DATE_SUB", "DATEDIFF", "LAST_DAY",
    "YEAR", "QUARTER", "MONTH", "WEEKOFYEAR", "DAY", "DAYOFWEEK", "WEEKDAY", "DAYOFYEAR", "HOUR", "MINUTE", "SECOND")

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
    case None    => ColumnOrder.bare(expr) match {
      case KnownCall("LENGTH", List(e)) =>
        (for (c <- column(e); s <- state; r <- s.range; lengths <- lengthsIn(r)) yield c -> ColumnPropertyState(length = Some(lengths))).toMap
      case KnownCall("YEAR", List(e)) => (for (c <- column(e); s <- state; r <- s.range; days <- daysOfYears(r)) yield c -> ColumnPropertyState(dates = Some(days))).toMap
      case _                         => NoFacts
    }
  }

  /** The days of the years within `range`; `None` when that says nothing, or for years no calendar has. */
  private def daysOfYears(range: Property.Range): Option[Property.Range] = {
    val whole = range.ofIntegers
    def day(year: Option[BigDecimal], month: Int, dayOfMonth: Int) =
      year.filter(y => y >= 1 && y <= 9999).map(y => BigDecimal(java.time.LocalDate.of(y.toInt, month, dayOfMonth).toEpochDay))
    val days = Property.Range(gte = day(whole.gte, 1, 1), lte = day(whole.lte, 12, 31))
    if (days == Property.Range()) None else Some(days)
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

  /** `compared`, for a date `v` which is `day`. */
  private def dated(op: String, v: Any, day: BigDecimal, is: Is): Option[ColumnPropertyState] = op match {
    case "=" | "!=" => compared(op, v, is)
    case _          => bound(if (is == Is.True || is == Is.NotFalse) op else negation(op), day).map(r => ColumnPropertyState(dates = Some(r)))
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
