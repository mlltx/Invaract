// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import scala.annotation.tailrec

/** Named things looked up as an engine looks up a column: by the exact name, else ignoring case when that leaves one name. All that
  * have it, in order. */
private[ir] final class ByName[A](entries: List[A], nameOf: A => String) {
  private val byFold: Map[String, List[A]] = entries.groupBy(e => NameIndex.fold(nameOf(e)))

  def apply(name: String): List[A] = {
    val alike = byFold.getOrElse(NameIndex.fold(name), Nil)
    alike.filter(nameOf(_) == name) match {
      case Nil   => if (alike.map(nameOf).distinct.size == 1) alike else Nil
      case exact => exact
    }
  }
}

/** Telling apart columns that have the same name. */
private[ir] object ColumnIdentity {

  /** Whether two references are to the same column: by the engine's own identity where both have one, else by read and name. */
  def same(a: ColumnRef, b: ColumnRef): Boolean = (a.id, b.id) match {
    case (Some(x), Some(y)) => x == y
    case _                  => a.name.equalsIgnoreCase(b.name) && a.qualifier.isDefined && a.qualifier == b.qualifier
  }

  /** Whether `plan` surely has the very column `ref` is: it reads it, or passes it on. */
  def has(ref: ColumnRef, plan: Plan): Boolean = {
    def passes(columns: List[NamedExpr]) = columns.exists {
      case NamedExpr(name, ColumnReference(passed)) => name.equalsIgnoreCase(ref.name) && same(passed, ref)
      case _                                        => false
    }
    @tailrec def go(plans: List[Plan]): Boolean = plans match {
      case Nil => false
      case plan :: rest => plan match {
        case Read(dataset, alias, _)    => if (ref.qualifier.contains(alias.getOrElse(dataset.location))) true else go(rest)
        case Project(_, columns)        => if (passes(columns)) true else go(rest)
        case Aggregate(_, _, columns)   => if (passes(columns)) true else go(rest)
        case Union(inputs)              => go(inputs.take(1) ++ rest)
        case Expand(_, _, _) | UnknownPlan(_, _, _) => go(rest)
        case other                      => go(other.children ++ rest)
      }
    }
    go(List(plan))
  }

  /** Whether `plan` has at most one column called `name`, whichever case it is written in. */
  def isOnly(name: String, plan: Plan): Boolean = {
    def count(columns: List[NamedExpr]) = columns.count(_.name.equalsIgnoreCase(name))
    @tailrec def go(plans: List[Plan], found: Int): Boolean = plans match {
      case _ if found > 1 => false
      case Nil            => true
      case plan :: rest   => plan match {
        case Read(_, _, _)                 => go(rest, found + 1)
        case Project(_, columns)           => go(rest, found + count(columns))
        case Aggregate(_, _, columns)      => go(rest, found + count(columns))
        case Window(input, columns, _, _)  => go(input :: rest, found + count(columns))
        case Generate(input, _, names, _)  => go(input :: rest, found + names.count(_.equalsIgnoreCase(name)))
        case Expand(_, _, names)           => go(rest, found + names.count(_.equalsIgnoreCase(name)))
        case Union(inputs)                 => go(inputs.take(1) ++ rest, found)
        case UnknownPlan(_, _, _)          => false
        case other                         => go(other.children ++ rest, found)
      }
    }
    go(List(plan), 0)
  }
}

/** Which of two columns is the larger, from the conditions a plan's rows have passed. */
private[ir] object ColumnOrder {

  @tailrec
  def proves(plan: Plan, left: ColumnRef, right: ColumnRef, strictly: Boolean): Boolean = plan match {
    case Write(_, input, _, _, _) => proves(input, left, right, strictly)
    case Sort(input, _)           => proves(input, left, right, strictly)
    case Limit(input, _, _)       => proves(input, left, right, strictly)
    case Project(input, columns)  =>
      (passed(columns, left), passed(columns, right)) match {
        case (Some(l), Some(r)) => if (l == r) !strictly else proves(input, l, r, strictly)
        case _                  => false
      }
    case Aggregate(input, _, columns) =>
      // a plain column of an aggregation is one of its keys
      (passed(columns, left), passed(columns, right)) match {
        case (Some(l), Some(r)) => proves(input, l, r, strictly)
        case _                  => false
      }
    case Filter(input, condition) => compares(condition, left, right, strictly, input) || proves(input, left, right, strictly)
    case Join(l, r, joinType, condition) =>
      val matched = joinType == JoinType.Inner || joinType == JoinType.LeftSemi
      if (matched && condition.exists(compares(_, left, right, strictly, plan))) true
      else if (ColumnIdentity.has(left, l) && ColumnIdentity.has(right, l)) proves(l, left, right, strictly)
      else if (ColumnIdentity.has(left, r) && ColumnIdentity.has(right, r)) proves(r, left, right, strictly)
      else false
    case _ => false
  }

  /** The column of the node below that `ref` is, unchanged. */
  private def passed(columns: List[NamedExpr], ref: ColumnRef): Option[ColumnRef] =
    new ByName[NamedExpr](columns, _.name)(ref.name) match {
      case List(NamedExpr(_, expr)) => plainColumn(expr)
      case _                        => None
    }

  private def plainColumn(expr: Expr): Option[ColumnRef] = expr match {
    case ColumnReference(c) => Some(c)
    case Alias(_, inner)    => plainColumn(inner)
    case Cast(inner, target, source) if ValueCasts.keepsValues(source, target) => plainColumn(inner)
    case _                  => None
  }

  /** Whether `condition`, true, makes `left` at least (`strictly`: more than) `right`, both columns of `plan`. */
  private def compares(condition: Expr, left: ColumnRef, right: ColumnRef, strictly: Boolean, plan: Plan): Boolean = {
    def is(expr: Expr, ref: ColumnRef) = plainColumn(expr).exists(c =>
      ColumnIdentity.same(c, ref) || (c.name.equalsIgnoreCase(ref.name) && ColumnIdentity.isOnly(ref.name, plan)))
    @tailrec def go(conditions: List[Expr]): Boolean = conditions match {
      case Nil                                   => false
      case BooleanExpr("AND", operands) :: rest  => go(operands ++ rest)
      case BooleanExpr("NOT", List(Comparison(op, a, b))) :: rest if Negated.contains(op) => go(Comparison(Negated(op), a, b) :: rest)
      case Comparison(op, a, b) :: rest =>
        val wanted = if (strictly) Set(">") else Set(">", ">=", "=")
        if ((wanted(op) && is(a, left) && is(b, right)) || (Flipped.get(op).exists(wanted) && is(a, right) && is(b, left))) true else go(rest)
      case _ :: rest => go(rest)
    }
    go(List(condition))
  }

  private val Negated = Map(">" -> "<=", ">=" -> "<", "<" -> ">=", "<=" -> ">")
  private val Flipped = Map(">" -> "<", ">=" -> "<=", "<" -> ">", "<=" -> ">=", "=" -> "=")
}
