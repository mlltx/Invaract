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

  def render(plan: Plan): String = {
    val sb = new StringBuilder
    val drawn = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[Plan, java.lang.Boolean]())
    drawn.add(plan)
    sb.append(label(plan)).append("\n")
    renderChildren(contentOf(plan), sb, "", drawn)
    sb.toString()
  }

  /** The lines directly nested under a node: for `Project`/`Aggregate`/
    * `Window`, its input plan followed by its declared output columns
    * (each shown fully on one line rather than expanded into its own
    * subtree); for every other node, its child plans.
    */
  private def contentOf(plan: Plan): List[Either[String, Plan]] = plan match {
    case Project(input, columns) =>
      Right(input) :: columns.map(nc => Left(s"${nc.name} = ${renderExpr(nc.expr)}"))

    case Aggregate(input, groupBy, aggregates) =>
      val groupLine =
        if (groupBy.nonEmpty) List(Left(s"GROUP BY ${groupBy.map(renderExpr).mkString(", ")}")) else Nil
      Right(input) :: groupLine ++ aggregates.map(nc => Left(s"${nc.name} = ${renderExpr(nc.expr)}"))

    case Window(input, windowExprs, _, _) =>
      Right(input) :: windowExprs.map(nc => Left(s"${nc.name} = ${renderExpr(nc.expr)}"))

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

  private def renderExpr(expr: Expr): String = expr match {
    case ColumnReference(ref) => ref.toString
    case Literal(null, _)     => "NULL"
    case Literal(value, _)    => String.valueOf(value)
    case Alias(name, inner)   => s"${renderExpr(inner)} AS $name"
    case Cast(inner, targetType) => s"CAST(${renderExpr(inner)} AS $targetType)"
    case Arithmetic(op, List(single))     => s"$op(${renderExpr(single)})"
    case Arithmetic(op, List(left, right)) => s"(${renderExpr(left)} $op ${renderExpr(right)})"
    case Arithmetic(op, args)              => s"$op(${args.map(renderExpr).mkString(", ")})"
    case Comparison(op, left, right) => s"${renderExpr(left)} $op ${renderExpr(right)}"
    case BooleanExpr(op, List(single)) => s"$op ${renderExpr(single)}"
    case BooleanExpr(op, List(left, right)) => s"${renderExpr(left)} $op ${renderExpr(right)}"
    case BooleanExpr(op, args) => s"$op(${args.map(renderExpr).mkString(", ")})"
    case Conditional(branches, elseValue) =>
      val when = branches.map { case (c, v) => s"WHEN ${renderExpr(c)} THEN ${renderExpr(v)}" }.mkString(" ")
      val otherwise = elseValue.map(e => s" ELSE ${renderExpr(e)}").getOrElse("")
      s"CASE $when$otherwise END"
    case Function(name, args) =>
      s"$name(${args.map(renderExpr).mkString(", ")})"
    case UDF(name, args, _, _) =>
      s"UDF[${name.getOrElse("?")}](${args.map(renderExpr).mkString(", ")})"
    case AggregateCall(function, arg, distinct) =>
      val d = if (distinct) "DISTINCT " else ""
      s"$function($d${renderExpr(arg)})"
    case UnknownExpression(description, _, _) => s"<unknown: $description>"
    case StructField(struct, fieldName) => s"${renderExpr(struct)}.$fieldName"
    case StructConstruct(fields) =>
      s"STRUCT(${fields.map { case (name, value) => s"$name: ${renderExpr(value)}" }.mkString(", ")})"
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
