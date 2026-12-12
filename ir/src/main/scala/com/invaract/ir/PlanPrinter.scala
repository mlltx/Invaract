// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

/** Renders a `Plan` as an indented ASCII tree, for debugging and for
  * demonstrating that the IR captures a transformation's real structure.
  * Rendering is a separate concern from the plan/expression model itself —
  * `Plan.scala` and `Expr.scala` carry no display logic.
  *
  * A node object that more than one parent holds (an engine that describes a
  * job as a graph, such as Beam, shares the plan of a collection read by two
  * branches) is drawn in full where it is first reached; each later time it is
  * one line, its label marked `(shown above)`. Drawn as a tree, `k` branches
  * that rejoin in a row would be `2^k` copies. Nodes are told apart by
  * reference: two equal plans that are not the same object are both drawn.
  */
object PlanPrinter {

  /** The mark on a node drawn earlier in the same rendering. */
  val ShownAbove = "(shown above)"

  def render(plan: Plan): String = render(plan, AsWritten)

  /** `plan` with each literal shown as `literal` says: it is given the literal and the whole expression it sits in (a
    * filter's condition, a join condition, a sort key, ...; a column a `Project`, `Aggregate` or `Window` outputs is given
    * as an `Alias` of its expression to the column's name), so a caller can hide a value that is not safe to show, such
    * as one compared with, or written as, a column the contract classifies.
    */
  def render(plan: Plan, literal: (Literal, Expr) => String): String = new Renderer(literal).render(plan)

  /** Every literal as it is written: its value, or `NULL`. */
  val AsWritten: (Literal, Expr) => String = (l, _) => if (l.value == null) "NULL" else String.valueOf(l.value)

  private final class Renderer(literal: (Literal, Expr) => String) {

    def render(plan: Plan): String = {
      val sb = new StringBuilder
      val drawn = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[Plan, java.lang.Boolean]())
      drawn.add(plan)
      sb.append(label(plan)).append("\n")
      renderChildren(contentOf(plan), sb, "", drawn)
      sb.toString()
    }

    /** A whole expression: the context its literals are shown in. */
    private def renderExpr(expr: Expr): String = renderPart(expr, expr)

    /** An output column: its expression, in the context of the column's name. */
    private def renderColumn(column: NamedExpr): String = s"${column.name} = ${renderPart(column.expr, Alias(column.name, column.expr))}"

    /** The lines directly nested under a node: for `Project`/`Aggregate`/
      * `Window`, its input plan followed by its declared output columns
      * (each shown fully on one line rather than expanded into its own
      * subtree); for every other node, its child plans.
      */
    private def contentOf(plan: Plan): List[Either[String, Plan]] = plan match {
      case Project(input, columns) =>
        Right(input) :: columns.map(nc => Left(renderColumn(nc)))

      case Aggregate(input, groupBy, aggregates) =>
        val groupLine =
          if (groupBy.nonEmpty) List(Left(s"GROUP BY ${groupBy.map(renderExpr).mkString(", ")}")) else Nil
        Right(input) :: groupLine ++ aggregates.map(nc => Left(renderColumn(nc)))

      case Window(input, windowExprs, _, _) =>
        Right(input) :: windowExprs.map(nc => Left(renderColumn(nc)))

      case other => other.children.map(Right(_))
    }

    private def renderChildren(items: List[Either[String, Plan]], sb: StringBuilder, prefix: String, drawn: java.util.Set[Plan]): Unit =
      items.zipWithIndex.foreach { case (item, idx) =>
        val isLast = idx == items.length - 1
        val branch = if (isLast) "└─ " else "├─ "
        val childPrefix = prefix + (if (isLast) "   " else "│  ")
        item match {
          case Left(line) =>
            sb.append(prefix).append(branch).append(line).append("\n")
          case Right(child) =>
            val content = contentOf(child)
            // a node with nothing under it is the same line either way
            if (drawn.add(child) || content.isEmpty) {
              sb.append(prefix).append(branch).append(label(child)).append("\n")
              renderChildren(content, sb, childPrefix, drawn)
            } else sb.append(prefix).append(branch).append(label(child)).append(" ").append(ShownAbove).append("\n")
        }
      }

    private def renderPart(expr: Expr, whole: Expr): String = expr match {
      case ColumnReference(ref) => ref.toString
      case l: Literal           => literal(l, whole)
      case Alias(name, inner)   => s"${renderPart(inner, whole)} AS $name"
      case Cast(inner, targetType) => s"CAST(${renderPart(inner, whole)} AS $targetType)"
      case Arithmetic(op, List(single))     => s"$op(${renderPart(single, whole)})"
      case Arithmetic(op, List(left, right)) => s"(${renderPart(left, whole)} $op ${renderPart(right, whole)})"
      case Arithmetic(op, args)              => s"$op(${args.map(renderPart(_, whole)).mkString(", ")})"
      case Comparison(op, left, right) => s"${renderPart(left, whole)} $op ${renderPart(right, whole)}"
      case BooleanExpr(op, List(single)) => s"$op ${renderPart(single, whole)}"
      case BooleanExpr(op, List(left, right)) => s"${renderPart(left, whole)} $op ${renderPart(right, whole)}"
      case BooleanExpr(op, args) => s"$op(${args.map(renderPart(_, whole)).mkString(", ")})"
      case Conditional(branches, elseValue) =>
        val when = branches.map { case (c, v) => s"WHEN ${renderPart(c, whole)} THEN ${renderPart(v, whole)}" }.mkString(" ")
        val otherwise = elseValue.map(e => s" ELSE ${renderPart(e, whole)}").getOrElse("")
        s"CASE $when$otherwise END"
      case Function(name, args) =>
        s"$name(${args.map(renderPart(_, whole)).mkString(", ")})"
      case UDF(name, args, _, _) =>
        s"UDF[${name.getOrElse("?")}](${args.map(renderPart(_, whole)).mkString(", ")})"
      case AggregateCall(function, arg, distinct) =>
        val d = if (distinct) "DISTINCT " else ""
        s"$function($d${renderPart(arg, whole)})"
      case UnknownExpression(description, _, _) => s"<unknown: $description>"
      case StructField(struct, fieldName) => s"${renderPart(struct, whole)}.$fieldName"
      case StructConstruct(fields) =>
        s"STRUCT(${fields.map { case (name, value) => s"$name: ${renderPart(value, whole)}" }.mkString(", ")})"
    }

    private def label(plan: Plan): String = plan match {
      case Read(dataset, alias, _) => s"Read(${dataset.location}${alias.map(a => s" AS $a").getOrElse("")})"
      case Write(dataset, _, format, saveMode, _) =>
        val details = format.map(f => s", format=$f").getOrElse("") + saveMode.map(m => s", saveMode=$m").getOrElse("")
        s"Write(${dataset.location}$details)"
      case Project(_, _)        => "Project"
      case Filter(_, condition) => s"Filter(${renderExpr(condition)})"
      case Join(_, _, joinType, condition) =>
        s"Join($joinType${condition.map(c => s", ${renderExpr(c)}").getOrElse("")})"
      case Aggregate(_, _, _) => "Aggregate"
      case Union(_)           => "Union"
      case Sort(_, order) =>
        s"Sort(${order.map(o => s"${renderExpr(o.expr)} ${if (o.ascending) "ASC" else "DESC"}").mkString(", ")})"
      case Limit(_, limit, offset) =>
        if (offset > 0) s"Limit($limit, offset=$offset)" else s"Limit($limit)"
      case Window(_, _, partitionBy, orderBy) =>
        val p = if (partitionBy.nonEmpty) s"PARTITION BY ${partitionBy.map(renderExpr).mkString(", ")}" else ""
        val o = if (orderBy.nonEmpty) s"ORDER BY ${orderBy.map(so => renderExpr(so.expr)).mkString(", ")}" else ""
        val spec = List(p, o).filter(_.nonEmpty).mkString(" ")
        s"Window($spec)"
      case Generate(_, generator, outputs, outer) =>
        s"Generate(${if (outer) "OUTER " else ""}${renderExpr(generator)} AS ${outputs.mkString(", ")})"
      case Expand(_, projections, outputs) => s"Expand(${projections.size} projections AS ${outputs.mkString(", ")})"
      case UnknownPlan(description, _, _) => s"UnknownPlan($description)"
    }
  }
}
