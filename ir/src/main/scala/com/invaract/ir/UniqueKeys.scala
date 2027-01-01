// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import scala.annotation.tailrec

/** Whether a plan gives at most one row for each value of some of its columns, by its shape: a `GROUP BY` or `SELECT DISTINCT` of them,
  * `row_number()` over them kept at 1, or an input's own key that no join since has repeated.
  *
  * Rows where one of the columns is null are not counted, as a SQL `UNIQUE` does not. That is also what makes an outer join's answer the
  * inner's: the rows it fills have a null for every column of the side that did not match.
  *
  * @param keys    of a column read, what is trusted to tell its input's rows apart: the other columns, each set of them, that do so with it (an
  *                empty set: it does by itself)
  * @param indexOf a projection's columns by name
  */
private[ir] final class UniqueKeys(keys: Map[ColumnRef, Set[Set[String]]], indexOf: List[NamedExpr] => ByName[NamedExpr]) {
  import ColumnOrder.plainColumn

  /** A column of the plan being looked at, and the asked columns it stands for: none for one that is the same in every row. */
  private type Column = (ColumnRef, Set[String])

  /** A join can be looked at from either side, and each of its inputs again: the work is bounded, and giving up proves nothing. */
  private var steps = 0
  private val MostSteps = 20000

  /** Those of `columns` that are enough to tell `plan`'s rows apart; `None` when nothing shows they do. Empty when the plan has one row. */
  def of(plan: Plan, columns: List[String]): Option[Set[String]] = unique(plan, columns.map(c => ColumnRef(c) -> Set(c)), Set.empty)

  /** @param first columns that no row still here has above 1, for a `row_number()` further down */
  @tailrec
  private def unique(plan: Plan, columns: List[Column], first: Set[ColumnRef]): Option[Set[String]] = {
    steps += 1
    if (steps > MostSteps) None
    else plan match {
      case Write(_, input, _, _, _)   => unique(input, columns, first)
      case Sort(input, _)             => unique(input, columns, first)
      case Limit(_, limit, _) if limit <= 1 => Some(Set.empty)
      case Limit(input, _, _)         => unique(input, columns, first)

      case Project(input, projected) =>
        val numbered = columns.collectFirst { case (c, asked) if asked.nonEmpty && defining(projected, c).exists(numbersRows) => asked }
        if (numbered.isDefined) numbered
        // `mapPartitions` and its like give any number of rows for one, and are a projection of nothing but what their function makes
        else if (projected.forall(c => opaque(c.expr))) None
        else unique(input, columns.flatMap { case (c, asked) => below(projected, c).map(_ -> asked) }, first.flatMap(below(projected, _)))

      case Filter(input, condition) =>
        val facts = PredicateFacts.requiredFacts(condition)
        val atMostOne = facts.collect { case (c, s) if s.range.exists(r => r.greatest.exists(g => g <= 1 || (g <= 2 && r.lt.isDefined))) => c }
        unique(input, columns ++ fixedBy(facts), first ++ atMostOne)

      case Window(input, own, partitionBy, _) =>
        def isOwn(c: ColumnRef) = own.exists(_.name.equalsIgnoreCase(c.name))
        def numbered(c: ColumnRef) = own.exists(n => n.name.equalsIgnoreCase(c.name) && (ColumnOrder.bare(n.expr) match { case Function("ROW_NUMBER", _) => true; case _ => false })) &&
          ColumnIdentity.isOnly(c.name, plan)
        // the number of a row in its partition tells it from the others there: either asked for, or held at 1
        val number = if (first.exists(numbered)) Some(Set.empty[String]) else columns.collectFirst { case (c, asked) if asked.nonEmpty && numbered(c) => asked }
        val ofPartition = covering(partitionBy, columns.filterNot(c => isOwn(c._1)), input)
        (number, ofPartition) match {
          case (Some(n), Some(p)) => Some(n ++ p)
          case _                  => unique(input, columns.filterNot(c => isOwn(c._1)), first.filterNot(isOwn))
        }

      case Aggregate(input, groupBy, produced) =>
        // with no keys, they are all there: one row
        val whole = groupBy.map(key => columns.collectFirst { case (c, asked) if defining(produced, c).exists(sameKey(_, key, input)) => asked })
        // a key of the input is one of its groups too
        val ofGroups = together(whole)
        if (ofGroups.isDefined) ofGroups
        else unique(input, columns.flatMap { case (c, asked) => below(produced, c).filter(b => groupBy.exists(sameKey(ColumnReference(b), _, input))).map(_ -> asked) }, Set.empty)

      case Union(List(input))                => unique(input, columns, first)
      case Join(left, right, JoinType.LeftSemi | JoinType.LeftAnti, _) => unique(left, columns.filter(c => ColumnIdentity.has(c._1, left)), Set.empty)
      case join: Join                        => ofJoin(join, columns)

      case Read(dataset, alias, _) =>
        val scope = Some(alias.getOrElse(dataset.location))
        val here = columns.collect { case (c, asked) if c.qualifier.isEmpty || c.qualifier == scope => c.name.toLowerCase(java.util.Locale.ROOT) -> asked }.toMap
        keys.iterator.collect { case (c, sets) if c.qualifier == scope => sets.map(_ + c.name) }.flatten
          .map(key => together(key.toList.map(name => here.get(name.toLowerCase(java.util.Locale.ROOT)))))
          .collectFirst { case Some(key) => key }

      case Union(_) | Generate(_, _, _, _) | Expand(_, _, _) | UnknownPlan(_, _, _) => None
    }
  }

  /** A join repeats a row of one side once for each match on the other. So a key of one side is the join's when the other side has at most
    * one match for a row; and a key of each side, together, are the join's whatever matches. */
  private def ofJoin(join: Join, columns: List[Column]): Option[Set[String]] = {
    val Join(left, right, joinType, condition) = join
    // each both ways round
    val equated = condition.toList.flatMap(PredicateFacts.betweenValues).collect { case ("=", a, b) => (a, b) }
    val constant = condition.fold(List.empty[Column])(c => fixedBy(PredicateFacts.requiredFacts(c)))
    def on(side: Plan, c: ColumnRef) = ColumnIdentity.has(c, side)
    def allOn(side: Plan, e: Expr) = { val of = columnsOf(e); of.nonEmpty && of.forall(on(side, _)) }
    val inner = joinType == JoinType.Inner

    /** What `side` has of the asked columns; after an inner join, also the columns it was matched on to one of the other side's. */
    def asked(side: Plan): List[Column] = columns.filter(c => on(side, c._1)) ++
      (if (!inner) Nil else equated.flatMap { case (a, b) =>
        for (ours <- plainColumn(a).toList if on(side, ours); other <- plainColumn(b).toList; (c, names) <- columns if ColumnIdentity.same(c, other)) yield ours -> names
      }) ++ (if (inner) constant.filter(c => on(side, c._1)) else Nil)
    /** The columns that are fixed for a row of the other side, by what it is matched on. */
    def matchedOn(side: Plan, other: Plan): List[Column] =
      equated.collect { case (a, b) if allOn(other, b) => plainColumn(a) }.flatten.filter(on(side, _)).map(_ -> Set.empty[String]) ++
        constant.filter(c => on(side, c._1))
    def oneMatch(side: Plan, other: Plan) = unique(side, matchedOn(side, other), Set.empty).isDefined

    /** A key of `side` in the join's rows. Where the other side's rows are kept without a match, they are only left out by a column of this
      * side that is then null, so there has to be one. */
    def keyOf(side: Plan, filled: Boolean): Option[Set[String]] = {
      val here = asked(side)
      unique(side, here, Set.empty).flatMap { key =>
        if (!filled || key.nonEmpty) Some(key) else here.collectFirst { case (_, names) if names.nonEmpty => names }
      }
    }
    lazy val ofLeft = keyOf(left, filled = joinType == JoinType.RightOuter || joinType == JoinType.FullOuter)
    lazy val ofRight = keyOf(right, filled = joinType == JoinType.LeftOuter || joinType == JoinType.FullOuter)
    if (ofLeft.isDefined && oneMatch(right, left)) ofLeft
    else if (ofRight.isDefined && oneMatch(left, right)) ofRight
    else for (l <- ofLeft; r <- ofRight) yield l ++ r
  }

  /** The asked columns that `exprs`, all of them, are among `columns`. */
  private def covering(exprs: List[Expr], columns: List[Column], plan: Plan): Option[Set[String]] =
    together(exprs.map(e => columns.collectFirst { case (c, asked) if sameKey(ColumnReference(c), e, plan) => asked }))

  /** The asked columns of every part of a key, when each part has been found. */
  private def together(parts: List[Option[Set[String]]]): Option[Set[String]] =
    if (parts.forall(_.isDefined)) Some(parts.flatten.flatten.toSet) else None

  /** The columns a condition leaves one value. */
  private def fixedBy(facts: Map[ColumnRef, ColumnPropertyState]): List[Column] =
    facts.toList.collect { case (c, state) if state.values.exists(_.size == 1) => c -> Set.empty[String] }

  private def sameKey(produced: Expr, key: Expr, plan: Plan): Boolean = (plainColumn(produced), plainColumn(key)) match {
    case (Some(a), Some(b)) => ColumnIdentity.areSame(a, b, plan)
    case _                  => ColumnOrder.bare(produced) == ColumnOrder.bare(key) && Repeatable(key)
  }

  private def defining(columns: List[NamedExpr], ref: ColumnRef): Option[Expr] = ColumnOrder.defining(indexOf(columns), ref)
  private def below(columns: List[NamedExpr], ref: ColumnRef): Option[ColumnRef] = defining(columns, ref).flatMap(plainColumn)

  /** A number or an identifier made anew for each row. */
  private def numbersRows(expr: Expr): Boolean = ColumnOrder.bare(expr) match {
    case Function(name, _) => name == FunctionCatalog.RowId.name || name == FunctionCatalog.Uuid.name
    case _                 => false
  }

  private def opaque(expr: Expr): Boolean = ColumnOrder.bare(expr) match {
    case UDF(_, _, _, _) | UnknownExpression(_, _, _) => true
    case _                                            => false
  }

  /** The columns `expr`'s value is made of; none for one that is not the same each time. */
  private def columnsOf(expr: Expr): Set[ColumnRef] = if (Repeatable(expr)) expr.references else Set.empty
}
