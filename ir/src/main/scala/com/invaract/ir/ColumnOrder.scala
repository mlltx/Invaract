// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import scala.annotation.tailrec
import scala.collection.mutable

/** Which of two columns is the larger in every row where neither is null: from the conditions the rows have passed, and from how the job
  * works the two out (`greatest(a, b)` is at least `a`, `max(x)` at least `min(x)`, `date_add(d, 30)` after `d`).
  *
  * @param indexOf a projection's columns by name; a caller that asks often keeps them
  * @param stateOf what is known of an expression over a plan, where a proof needs a sign (`amount + tax` is at least `amount` when `tax` is
  *                never negative); `None` asks for a proof from the conditions alone
  */
private[ir] final class ColumnOrder(indexOf: List[NamedExpr] => ByName[NamedExpr], stateOf: Option[(Expr, Plan) => ColumnPropertyState]) {
  import ColumnOrder._

  /** What `worksOut` has asked of a column below: the ways two values are compared meet again at the same columns, twice as often at each step. */
  private val proven = new IdentityMemo[Plan, mutable.HashMap[(ColumnRef, ColumnRef, Boolean), Boolean]]
  private def provesOnce(plan: Plan, left: ColumnRef, right: ColumnRef, strictly: Boolean): Boolean = {
    val known = proven.getOrElseUpdate(plan, mutable.HashMap.empty)
    known.getOrElse((left, right, strictly), { val holds = proves(plan, left, right, strictly); known((left, right, strictly)) = holds; holds })
  }

  @tailrec
  def proves(plan: Plan, left: ColumnRef, right: ColumnRef, strictly: Boolean): Boolean = plan match {
    case Write(_, input, _, _, _) => proves(input, left, right, strictly)
    case Sort(input, _)           => proves(input, left, right, strictly)
    case Limit(input, _, _)       => proves(input, left, right, strictly)
    case Project(input, columns)  =>
      (defining(columns, left), defining(columns, right)) match {
        case (Some(l), Some(r)) => (plainColumn(l), plainColumn(r)) match {
          case (Some(a), Some(b)) => if (a == b) !strictly else proves(input, a, b, strictly)
          case _                  => stateOf.isDefined && worksOut(l, r, strictly, input, MostNested)
        }
        case _                  => false
      }
    case Aggregate(input, _, columns) =>
      (defining(columns, left), defining(columns, right)) match {
        case (Some(l), Some(r)) => (plainColumn(l), plainColumn(r)) match {
          // a plain column of an aggregation is one of its keys
          case (Some(a), Some(b)) => proves(input, a, b, strictly)
          case _                  => !strictly && ofOneGroup(l, r)
        }
        case _                  => false
      }
    case Window(input, columns, _, _) =>
      if (columns.exists(c => c.name.equalsIgnoreCase(left.name) || c.name.equalsIgnoreCase(right.name))) false else proves(input, left, right, strictly)
    case Filter(input, condition) => if (compares(condition, left, right, strictly, input)) true else proves(input, left, right, strictly)
    case Join(l, r, joinType, condition) =>
      val matched = joinType == JoinType.Inner || joinType == JoinType.LeftSemi
      if (matched && condition.exists(compares(_, left, right, strictly, plan))) true
      else if (ColumnIdentity.has(left, l) && ColumnIdentity.has(right, l)) proves(l, left, right, strictly)
      else if (ColumnIdentity.has(left, r) && ColumnIdentity.has(right, r)) proves(r, left, right, strictly)
      else false
    case _ => false
  }

  private def defining(columns: List[NamedExpr], ref: ColumnRef): Option[Expr] = ColumnOrder.defining(indexOf(columns), ref)

  /** Whether `l` is at least (`strictly`: more than) `r` by what each is made of, both over `input`. It may say so of a row where either is
    * null, as a rule between two fields does. */
  private def worksOut(l: Expr, r: Expr, strictly: Boolean, input: Plan, depth: Int): Boolean = {
    def atLeast(a: Expr, b: Expr, more: Boolean = strictly) = worksOut(a, b, more, input, depth - 1)
    def range(e: Expr) = stateOf.flatMap(_(e, input).range)
    // above it, or below it, where the order asked for is strict
    def atLeastZero(e: Expr) = range(e).exists(r => r.least.exists(v => v > 0 || (v == 0 && (!strictly || r.gt.isDefined))))
    def atMostZero(e: Expr) = range(e).exists(r => r.greatest.exists(v => v < 0 || (v == 0 && (!strictly || r.lt.isDefined))))
    // `greatest` and `least` leave nulls out, so the argument compared with has to be there whenever the other side is
    def there(e: Expr, other: Expr) = bare(e) == bare(other) || stateOf.exists(_(e, input).notNull == NullabilityFact.Proven)
    def days(e: Expr) = ConstantValues.of(e).collect { case n: BigDecimal => n }
    def moves(n: Option[BigDecimal], forward: Boolean) = n.exists(d => if (d == 0) !strictly else (d > 0) == forward)

    def fromLeft: Boolean = bare(l) match {
      case KnownCall("GREATEST", args)              => args.exists(a => there(a, r) && atLeast(a, r))
      case KnownCall("COALESCE", args)              => args.forall(atLeast(_, r))
      case KnownCall("NVL", List(e))     => atLeast(e, r)
      case KnownCall("CEIL" | "LAST_DAY", List(x)) => atLeast(x, r)
      case KnownCall("DATE_ADD", List(x, n))        => moves(days(n), forward = true) && atLeast(x, r, more = false)
      case KnownCall("DATE_SUB", List(x, n))        => moves(days(n), forward = false) && atLeast(x, r, more = false)
      case Conditional(branches, otherwise)        => eachBranch(branches, otherwise)(r)((v, o) => atLeast(v, o), (c, v, o, sign) => saysAtLeast(c, v, o, strictly, sign))
      case Arithmetic("+", List(x, y))             => (atLeast(x, r, more = false) && atLeastZero(y)) || (atLeast(y, r, more = false) && atLeastZero(x))
      case Arithmetic("-", List(x, y))             => atLeast(x, r, more = false) && atMostZero(y)
      case Arithmetic("*", List(x, y))             => !strictly && (scales(x, y, r) || scales(y, x, r))
      case _                                       => false
    }
    // x * k is at least x for an x never negative and a k of 1 or more
    def scales(x: Expr, k: Expr, other: Expr) = bare(x) == bare(other) && atLeastZero(x) && range(k).exists(_.least.exists(_ >= 1))
    def shrinks(x: Expr, k: Expr, other: Expr) = bare(x) == bare(other) && atLeastZero(x) && atLeastZero(k) && range(k).exists(_.greatest.exists(_ <= 1))

    def fromRight: Boolean = bare(r) match {
      case KnownCall("LEAST", args)                 => args.exists(a => there(a, l) && atLeast(l, a))
      case KnownCall("COALESCE", args)              => args.forall(atLeast(l, _))
      case KnownCall("NVL", List(e))     => atLeast(l, e)
      case KnownCall("FLOOR", List(x))              => atLeast(l, x)
      case KnownCall("DATE_ADD", List(x, n))        => moves(days(n), forward = false) && atLeast(l, x, more = false)
      case KnownCall("DATE_SUB", List(x, n))        => moves(days(n), forward = true) && atLeast(l, x, more = false)
      case Conditional(branches, otherwise)        => eachBranch(branches, otherwise)(l)((v, o) => atLeast(o, v), (c, v, o, sign) => saysAtLeast(c, o, v, strictly, sign))
      case Arithmetic("-", List(x, y))             => atLeast(l, x, more = false) && atLeastZero(y)
      case Arithmetic("+", List(x, y))             => (atLeast(l, x, more = false) && atMostZero(y)) || (atLeast(l, y, more = false) && atMostZero(x))
      case Arithmetic("*", List(x, y))             => !strictly && (shrinks(x, y, l) || shrinks(y, x, l))
      case _                                       => false
    }

    (plainColumn(l), plainColumn(r)) match {
      case _ if bare(l) == bare(r) && Repeatable(l) => !strictly
      case _ if depth == 0                          => false
      case (Some(a), Some(b))                       => provesOnce(input, a, b, strictly)
      case _                                        => isNull(l) || isNull(r) || fromLeft || fromRight
    }
  }

  /** Whether each value a `CASE` gives stands in the order to `other`, by itself or because of the condition it is given under: that of a
    * branch taken, or, for the last, the one of the only branch not taken. That one may have been null rather than false, and then so is one
    * of the two compared. */
  private def eachBranch(branches: List[(Expr, Expr)], otherwise: Option[Expr])(other: Expr)(ordered: (Expr, Expr) => Boolean, said: (Expr, Expr, Expr, Boolean) => Boolean): Boolean =
    branches.forall { case (condition, value) => ordered(value, other) || said(condition, value, other, true) } &&
      otherwise.forall(value => ordered(value, other) || (branches.size == 1 && said(branches.head._1, value, other, false)))

  /** Whether `condition`, true (`sign`) or not true, says that `l` is at least `r`, the two being what it compares. */
  private def saysAtLeast(condition: Expr, l: Expr, r: Expr, strictly: Boolean, sign: Boolean): Boolean = condition match {
    case BooleanExpr("AND", operands) if sign  => operands.exists(saysAtLeast(_, l, r, strictly, sign))
    case Comparison(op, a, b) if Flipped.contains(op) =>
      val holds = if (sign) Some(op) else Negated.get(op)
      (bare(a) == bare(l) && bare(b) == bare(r) && holds.exists(wanted(strictly))) ||
        (bare(a) == bare(r) && bare(b) == bare(l) && holds.flatMap(Flipped.get).exists(wanted(strictly)))
    case _ => false
  }

  /** Whether `condition`, true, makes `left` at least (`strictly`: more than) `right`, both columns of `plan`. */
  private def compares(condition: Expr, left: ColumnRef, right: ColumnRef, strictly: Boolean, plan: Plan): Boolean = {
    def is(expr: Expr, ref: ColumnRef) = plainColumn(expr).exists(ColumnIdentity.areSame(_, ref, plan))
    PredicateFacts.betweenValues(condition).exists { case (op, a, b) => wanted(strictly)(op) && is(a, left) && is(b, right) }
  }
}

private[ir] object ColumnOrder {

  /** How deep an expression is looked into: enough for what people write, and a bound on the work. */
  private val MostNested = 6

  /** A proof from the conditions alone. */
  def byConditions(indexOf: List[NamedExpr] => ByName[NamedExpr]): ColumnOrder = new ColumnOrder(indexOf, None)

  /** What `ref` is made of in a projection: what every column of its name is, where an engine lists one twice. */
  def defining(columns: ByName[NamedExpr], ref: ColumnRef): Option[Expr] = columns(ref.name).map(_.expr).distinct match {
    case List(expr) => Some(expr)
    case _          => None
  }

  /** The column `expr` is, unchanged. */
  def plainColumn(expr: Expr): Option[ColumnRef] = bare(expr) match {
    case ColumnReference(c) => Some(c)
    case _                  => None
  }

  /** `expr` without what leaves its value as it is: a name, or a cast to a type that keeps every value. */
  @tailrec
  def bare(expr: Expr): Expr = expr match {
    case Alias(_, inner)                                                       => bare(inner)
    case Cast(inner, target, source) if ValueCasts.keepsValues(source, target) => bare(inner)
    case other                                                                 => other
  }

  private def isNull(e: Expr): Boolean = bare(e) match {
    case Literal(null, _)        => true
    case Cast(inner, _, _)       => isNull(inner)
    case _                       => false
  }

  private val Middle = Set("AVG", "MEDIAN", "PERCENTILE", "PERCENTILE_APPROX", "FIRST", "LAST", "ANY_VALUE", "MODE")

  /** Whether one aggregate of a group is at least another: its greatest value, its others and its least, all of one argument; and a count of
    * all its rows, of those with a value, and of the different ones. */
  private def ofOneGroup(l: Expr, r: Expr): Boolean = (bare(l), bare(r)) match {
    case (AggregateCall("COUNT", a, da), AggregateCall("COUNT", b, db)) =>
      val rows = ConstantValues.of(a).isDefined && !da
      rows || (bare(a) == bare(b) && Repeatable(a) && (!da || db))
    case (AggregateCall(f, a, _), AggregateCall(g, b, _)) =>
      val (upper, lower) = (named(f), named(g))
      val ordered = (upper == "MAX" && (lower == "MIN" || lower == "MAX" || Middle(lower))) || (lower == "MIN" && (upper == "MIN" || Middle(upper)))
      ordered && bare(ofArguments(a)) == bare(ofArguments(b)) && Repeatable(ofArguments(a))
    case _ => false
  }

  /** The value an aggregate is of: the first of its arguments, where it has several. */
  def ofArguments(arg: Expr): Expr = arg match {
    case KnownCall("ARGS", value :: _) => value
    case other                        => other
  }

  /** An aggregate's main name, without the parameter that follows it: `FIRST[ignoreNulls=true]`. */
  def named(function: String): String = KnownCall.nameOf(function.takeWhile(_ != '['))

  private def wanted(strictly: Boolean): Set[String] = if (strictly) Set(">") else Set(">", ">=", "=")
  /** A comparison that is false, as the one that is then true; and with its sides changed over. */
  private[ir] val Negated = Map(">" -> "<=", ">=" -> "<", "<" -> ">=", "<=" -> ">")
  private[ir] val Flipped = Map(">" -> "<", ">=" -> "<=", "<" -> ">", "<=" -> ">=", "=" -> "=")
}

/** Whether an expression worked out twice on one row gives one value: a condition on `upper(status)` is then also one on the `upper(status)`
  * the job goes on to write. Not one with a random part, or something not looked inside. */
private[ir] object Repeatable {
  private val Random: Set[String] = FunctionCatalog.nonDeterministicNames -- Set(FunctionCatalog.CurrentDate.name, FunctionCatalog.CurrentTimestamp.name)

  def apply(expr: Expr): Boolean = {
    @tailrec def go(exprs: List[Expr]): Boolean = exprs match {
      case Nil => true
      case e :: rest => e match {
        case ColumnReference(_) | Literal(_, _) => go(rest)
        case Alias(_, inner)                    => go(inner :: rest)
        case Cast(inner, _, _)                  => go(inner :: rest)
        case Arithmetic(_, operands)            => go(operands ++ rest)
        case Comparison(_, a, b)                => go(a :: b :: rest)
        case BooleanExpr(_, operands)           => go(operands ++ rest)
        case Conditional(branches, otherwise)   => go(branches.flatMap { case (c, v) => List(c, v) } ++ otherwise ++ rest)
        case KnownCall(name, args)               => if (Random(name)) false else go(args ++ rest)
        case StructField(struct, _)             => go(struct :: rest)
        case StructConstruct(fields)            => go(fields.map(_._2) ++ rest)
        case AggregateCall(_, _, _) | UDF(_, _, _, _) | UnknownExpression(_, _, _) => false
      }
    }
    go(List(expr))
  }
}
