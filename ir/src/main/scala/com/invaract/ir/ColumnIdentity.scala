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

  /** Whether two references to columns of `plan` are to one: the same column, or the only one of that name. */
  def areSame(a: ColumnRef, b: ColumnRef, plan: Plan): Boolean = same(a, b) || (a.name.equalsIgnoreCase(b.name) && isOnly(b.name, plan))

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
