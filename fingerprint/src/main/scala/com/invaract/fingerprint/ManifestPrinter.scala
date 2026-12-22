// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

import java.util.Locale

/** What each field of a canonical tag is, for a person: `Comparison`'s are an operator, a left side and a right side;
  * `Project`'s an input and then its columns. A change report names where a change is with these (`... › condition ›
  * right side`), and `ManifestPrinter` reads the fields by them.
  *
  * @param fixed the names of the first fields, in order
  * @param repeated the name of each field after them (numbered from 1), if the tag takes any number
  */
final case class TagSchema(fixed: List[String], repeated: Option[String] = None) {
  def role(index: Int): String =
    if (index < fixed.size) fixed(index)
    else repeated.fold(s"field ${index + 1}")(r => s"$r ${index - fixed.size + 1}")
}

object TagSchema {
  private def s(fixed: String*): TagSchema = TagSchema(fixed.toList)
  private def r(repeated: String, fixed: String*): TagSchema = TagSchema(fixed.toList, Some(repeated))

  /** Every tag `Canonicalizer`, `LiteralEncoding` and `TransformationFingerprinter` write. `ManifestPrinterSpec` fails
    * when one is missing, so a new tag cannot reach a report unnamed. Its strings are labels for a person, the one
    * kind of mutant (`StringLiteral`) the parts suppress: with each label a mutant, a table is a constructor too
    * large for the JVM to load, even in parts, and the tag names in it are held by `ManifestPrinterSpec` instead. */
  lazy val All: Map[String, TagSchema] = Plans.All ++ Expressions.All ++ Others.All

  private object Plans {
    @SuppressWarnings(Array("stryker4s.mutation.StringLiteral")) // see `All`
    val All: Map[String, TagSchema] = Map(
    "Read" -> s("dataset", "catalog"),
    "Write" -> s("dataset", "input", "format", "save mode", "catalog"),
    "Project" -> r("column", "input"),
    "Filter" -> s("input", "condition"),
    "Join" -> s("left", "right", "join type", "condition"),
    "Aggregate" -> r("column", "input", "grouping keys"),
    "GroupBy" -> r("key"),
    "Union" -> r("branch"),
    "Sort" -> r("sort key", "input"),
    "Limit" -> s("input", "limit", "offset"),
    "Window" -> r("column", "input", "partition keys", "ordering"),
    "PartitionBy" -> r("key"),
    "OrderBy" -> r("sort key"),
    "Generate" -> s("input", "generator", "columns", "outer"),
    "Outputs" -> r("column"),
    "Expand" -> s("input", "projections", "columns"),
    "Projections" -> r("projection"),
    "Projection" -> r("value"),
    "UnknownPlan" -> r("input", "kind"),
    "CatalogIdentity" -> s("technology", "catalog", "location", "namespace", "table"),
    "Namespace" -> r("part"),
    "Transformation" -> s("plan", "row mutation"),
    "RowMutation" -> s("match condition", "delete", "updated columns"),
    "NotApplicable" -> s(),
    "Unconditional" -> s(),
    "Conditional" -> r("branch"),
    "UpdatedColumns" -> r("column")
    )
  }

  private object Expressions {
    @SuppressWarnings(Array("stryker4s.mutation.StringLiteral")) // see `All`
    val All: Map[String, TagSchema] = Map(
    "NamedExpr" -> s("name", "value"),
    "ColumnReference" -> s("column"),
    "ColumnRef" -> s("name", "dataset"),
    "Alias" -> s("name", "value"),
    "Cast" -> s("value", "type"),
    "Arithmetic" -> r("operand", "operator"),
    "Comparison" -> s("operator", "left side", "right side"),
    "BooleanExpr" -> r("operand", "operator"),
    "Branch" -> s("when", "then"),
    "Else" -> s("value"),
    "Function" -> r("argument", "name"),
    "UDF" -> s("name", "arguments", "code"),
    "Args" -> r("argument"),
    "Code" -> s("identity"),
    "AggregateCall" -> s("function", "distinct", "argument"),
    "UnknownExpression" -> s("kind", "children"),
    "Children" -> r("child"),
    "StructField" -> s("struct", "field"),
    "StructConstruct" -> r("field"),
    "Field" -> s("name", "value"),
    "SortOrder" -> s("value", "ascending", "nulls first"),
    "Option" -> s("value"),
    "NoExpression" -> s()
    )
  }

  private object Others {
    @SuppressWarnings(Array("stryker4s.mutation.StringLiteral")) // see `All`
    val All: Map[String, TagSchema] = Map(
    // literals
    "Literal" -> s("value", "type"),
    "Int" -> s("digits"), "Decimal" -> s("unscaled", "scale"), "Double" -> s("bits"), "Float" -> s("bits"),
    "Boolean" -> s("value"), "String" -> s("text"), "Binary" -> s("bytes"), "Null" -> s(),
    "UnrecognizedLiteralValueType" -> s("text"),
    // lineage and the levels
    "ColumnLineage" -> s("sources", "derivation", "aggregations"),
    "Sources" -> r("source"),
    "Aggregations" -> r("aggregation"),
    "AggregationDetail" -> s("function", "distinct"),
    "Combined" -> s("expression", "lineage"),
    "Configuration" -> r("setting")
    )
  }

  def of(tag: String): TagSchema = All.getOrElse(tag, TagSchema(Nil, Some("field")))

  /** The fields whose order means nothing (canonically sorted by hash): compared as sets, not position by position. */
  val SetLike: Set[String] = Set("GroupBy", "PartitionBy", "Projections", "Sources", "Aggregations", "UpdatedColumns", "Configuration")
}

/** Renders a manifest's subtree as code a person reads: `amount * 0.95`, `status <> 'test'`, `WHERE amount > 10`. A
  * plan node is one line - what it does, never its input - so a report shows the clause that changed, not the whole
  * job. A literal the manifest's policy hides is written by its type (`<string>`). Anything longer than `maxLength`
  * ends in `…`.
  */
final class ManifestPrinter(manifest: FingerprintManifest, maxLength: Int = 160) {

  private def short(location: String): String = location.stripSuffix("/").split('/').lastOption.filter(_.nonEmpty).getOrElse(location)

  /** A column's dataset as it reads in an expression: `orders.amount` for `s3://lake/orders` and `/data/orders.csv`
    * alike (a file's format suffix says nothing about which dataset it is). */
  private def qualifierName(location: String): String = short(location).replaceFirst(ManifestPrinter.FileSuffix, "")

  /** `hash`'s node as a person reads it. Total: a node not laid out as its tag's are (a manifest that was edited, or
    * written by a release that lays a tag out otherwise) reads as its tag, `<Filter>`, rather than failing the report. */
  def render(hash: String): String = {
    val text =
      try go(hash, 0)
      catch {
        case scala.util.control.NonFatal(_) | _: StackOverflowError => manifest.node(hash).flatMap(_.tag).fold("?")(t => s"<$t>")
      }
    if (text.length > maxLength) text.take(maxLength - 1) + "…" else text
  }

  private val MaxDepth = 40

  private def leaf(hash: String): String = manifest.node(hash).flatMap(_.display).getOrElse("?")

  /** Each node rendered once at each depth, and no longer than a report shows: a subtree many columns share, or an
    * expression that uses another twice (`v = v + v`, over and over), would otherwise be rendered as often as it is
    * reached. By depth too, since how deep a node is decides where the depth limit cuts it. */
  private val rendered = scala.collection.mutable.HashMap.empty[(String, Int), String]

  private def go(hash: String, depth: Int): String =
    if (depth > MaxDepth) "…"
    else rendered.get((hash, depth)) match {
      case Some(text) => text
      case None =>
        val full = manifest.node(hash) match {
          case None                                 => "?"
          case Some(ManifestNode(None, _, display)) => display.getOrElse("<hidden>")
          case Some(ManifestNode(Some(tag), children, _)) =>
            // three dispatchers rather than one: a single match over every tag is a method too large for the JVM once
            // mutation testing has instrumented it
            val at = new At(children, depth)
            expression(tag, at).orElse(part(tag, at)).orElse(plan(tag, at)).getOrElse(s"$tag(${at.all(0)})")
        }
        val text = if (full.length > maxLength) full.take(maxLength) + "…" else full
        rendered((hash, depth)) = text
        text
    }

  /** A node's children, rendered one level down. */
  private final class At(val children: List[String], val depth: Int) {
    def child(i: Int): Option[String] = children.lift(i).map(go(_, depth + 1))
    def list(from: Int = 0): List[String] = children.drop(from).map(go(_, depth + 1))
    def c(i: Int): String = child(i).getOrElse("?")
    def all(from: Int, sep: String = ", "): String = list(from).mkString(sep)
    def opt(i: Int): Option[String] = children.lift(i).flatMap(manifest.node).flatMap(o => o.children.headOption.map(go(_, depth + 1)))
    def l(i: Int): String = children.lift(i).map(leaf).getOrElse("?")
    def operand(i: Int): String = grouped(children(i), depth)
  }

  private def expression(tag: String, at: At): Option[String] = {
    import at._
    tag match {
        case "Literal" => Some(literal(children))
        case "ColumnReference" => Some(c(0))
        case "ColumnRef" =>
          val name = l(0)
          Some(opt(1).map(q => manifest.sources.get(q).fold(q)(qualifierName)).fold(name)(q => s"$q.$name"))
        case "Alias" => Some(s"${c(1)} AS ${l(0)}")
        case "Cast" => Some(s"CAST(${c(0)} AS ${l(1)})")
        case "Arithmetic" => Some(children.indices.drop(1).map(operand).mkString(s" ${l(0)} "))
        case "Comparison" => Some(s"${operand(1)} ${l(0)} ${operand(2)}")
        case "BooleanExpr" if l(0) == "NOT" =>
          val inner = c(1)
          Some(if (manifest.node(children(1)).flatMap(_.tag).exists(t => t == "Comparison" || t == "BooleanExpr")) s"NOT ($inner)" else s"NOT $inner")
        case "BooleanExpr" => Some(children.indices.drop(1).map(operand).mkString(s" ${l(0)} "))
        case "Branch" => Some(s"WHEN ${c(0)} THEN ${c(1)}")
        case "Else" => Some(opt(0).fold("")(e => s"ELSE $e"))
        case "Conditional" if children.lastOption.flatMap(manifest.node).exists(_.tag.contains("Else")) =>
          Some(("CASE" :: list().filter(_.nonEmpty) ::: List("END")).mkString(" "))
        case "Conditional" => Some(s"DELETE WHERE ${c(0)}")
        case "Function" => Some(function(l(0), new At(children.drop(1), depth)))
        case "UDF" =>
          val name = opt(0).getOrElse("<anonymous>")
          val code = children.lift(2).flatMap(manifest.node).flatMap(_.children.headOption).map(h => s" [code ${abbreviate(leaf(h))}]").getOrElse("")
          Some(s"$name(${child(1).getOrElse("")})$code")
        // a set's members are stored in hash order; a person reads them in alphabetical order
        case t if TagSchema.SetLike(t) => Some(list().sorted.mkString(", "))
        case "Args" | "Children" | "Projection" | "Namespace" | "Outputs" | "OrderBy" =>
          Some(all(0))
        case "Code" => Some(abbreviate(l(0)))
        case "AggregateCall" => Some(s"${l(0)}(${if (l(1) == "true") "DISTINCT " else ""}${c(2)})")
        case "UnknownExpression" => Some(s"${l(0)}(${c(1)})")
        case "StructField" => Some(s"${c(0)}.${l(1)}")
        case "StructConstruct" => Some(s"STRUCT(${all(0)})")
        case "Field" => Some(s"${l(0)}: ${c(1)}")
        case _ => None
    }
  }

  /** What a column is made of besides its expression: its lineage, an ordering, a named value. */
  private def part(tag: String, at: At): Option[String] = {
    import at._
    tag match {
        case "SortOrder" => Some(s"${c(0)} ${if (l(1) == "true") "ASC" else "DESC"}${if (l(2) == "true") " NULLS FIRST" else ""}")
        case "Option" => Some(child(0).getOrElse("none"))
        case "NamedExpr" => Some(s"${l(0)} = ${c(1)}")
        case "NoExpression" => Some("(no expression)")
        case "Combined" => Some(c(0))
        case "ColumnLineage" =>
          val aggregated = child(2).filter(_.nonEmpty).fold("")(a => s", aggregated by $a")
          Some(s"from ${child(0).filter(_.nonEmpty).getOrElse("nothing")} (${l(1).toLowerCase(Locale.ROOT)}$aggregated)")
        case "AggregationDetail" => Some(s"${l(0)}${if (l(1) == "true") " DISTINCT" else ""}")
        case _ => None
    }
  }

  private def plan(tag: String, at: At): Option[String] = {
    import at._
    tag match {
        case "Read" => Some(s"read ${short(manifest.sources.getOrElse(l(0), l(0)))}")
        case "Write" =>
          val location = l(0)
          Some(List(Some(if (location.isEmpty) "write" else s"write ${short(location)}"), opt(2).map(f => s"as $f"), opt(3).map(m => s"($m)")).flatten.mkString(" "))
        case "Project" => Some(s"SELECT ${names(children.drop(1))}")
        case "Filter" => Some(s"WHERE ${c(1)}")
        case "Join" => Some(s"${l(2).toUpperCase(Locale.ROOT).replace("LEFTOUTER", "LEFT OUTER").replace("RIGHTOUTER", "RIGHT OUTER").replace("FULLOUTER", "FULL OUTER")} JOIN${opt(3).fold("")(cond => s" ON $cond")}")
        case "Aggregate" => Some(s"GROUP BY ${c(1)}")
        case "Union" => Some(s"UNION of ${children.size} inputs")
        case "Sort" => Some(s"ORDER BY ${all(1)}")
        case "Limit" => Some(s"LIMIT ${l(1)}${if (l(2) != "0") s" OFFSET ${l(2)}" else ""}")
        case "Window" => Some(s"WINDOW PARTITION BY ${c(1)} ORDER BY ${c(2)}")
        case "Generate" => Some(s"${if (l(3) == "true") "OUTER " else ""}GENERATE ${c(1)} AS (${c(2)})")
        case "Expand" => Some(s"EXPAND into (${c(2)})")
        case "UnknownPlan" => Some(s"${l(0)} (not translated)")
        case "Transformation" => Some(c(0))
        case "RowMutation" =>
          Some(List(opt(0).map(m => s"MERGE ON $m"), child(1).filter(_.nonEmpty), child(2).filter(_.nonEmpty).map(u => s"UPDATE $u")).flatten.mkString("; "))
        case "NotApplicable" => Some("")
        case "Unconditional" => Some("DELETE every row")
        case "CatalogIdentity" => Some(children.indices.flatMap(opt).mkString("."))
        case _ => None
    }
  }

  /** A sub-expression, in parentheses when it is itself an operator expression. */
  private def grouped(hash: String, depth: Int): String = {
    val text = go(hash, depth + 1)
    manifest.node(hash).flatMap(_.tag) match {
      case Some("Arithmetic") | Some("BooleanExpr") if !text.startsWith("NOT ") => s"($text)"
      case _                                                             => text
    }
  }

  private def names(columns: List[String]): String =
    columns.flatMap(manifest.node).map(n => n.children.headOption.map(leaf).getOrElse("?")).mkString(", ")

  private def abbreviate(identity: String): String = identity.split(':') match {
    case Array(kind, value) if value.length > 12 => s"$kind:${value.take(12)}…"
    case _                                       => identity
  }

  /** A function, or one of the markers the canonical form wraps a column's context in (`Canonicalizer.Markers`). */
  private def function(name: String, args: At): String = {
    import Canonicalizer.Markers
    import args.{c, all, list}
    name match {
      case Markers.GroupedBy   => s"${c(0)} per ${c(1)}"
      // a grouping's and a partitioning's keys are kept in hash order, which means nothing to a reader: alphabetical
      case Markers.GroupBy     => s"(${list().sorted.mkString(", ")})"
      case Markers.Windowed    => s"${c(0)} OVER (PARTITION BY ${c(1)} ORDER BY ${c(2)})"
      case Markers.PartitionBy => list().sorted.mkString(", ")
      case Markers.OrderBy     => all(0)
      case Markers.SortKey     => s"${c(0)} ${if (c(1).equalsIgnoreCase("true")) "ASC" else "DESC"}"
      case Markers.Either      => s"one of (${all(0, " | ")})"
      case other               => s"$other(${all(0)})"
    }
  }

  private def literal(children: List[String]): String = {
    val value = children.headOption.flatMap(manifest.node)
    val literalType = children.lift(1).map(leaf).getOrElse("?")
    def field(i: Int) = value.flatMap(_.children.lift(i)).map(leaf)
    value match {
      case None => "?"
      case Some(v) if v.children.isEmpty && v.tag.exists(t => t != "Null") => s"<$literalType>" // hidden by the literal policy
      case Some(v) => v.tag.getOrElse("?") match {
        case "Null"    => "NULL"
        case "Decimal" => (for (u <- field(0); s <- field(1)) yield scala.util.Try(BigDecimal(BigInt(u), s.toInt).toString).getOrElse(s"$u e-$s")).getOrElse("?")
        case "Double"  => field(0).flatMap(b => scala.util.Try(java.lang.Double.longBitsToDouble(b.toLong).toString).toOption).getOrElse("?")
        case "Float"   => field(0).flatMap(b => scala.util.Try(java.lang.Float.intBitsToFloat(b.toInt).toString).toOption).getOrElse("?")
        case "Boolean" => field(0).map(_.toUpperCase(Locale.ROOT)).getOrElse("?")
        case "String"  => field(0).map(t => "'" + t.replace("'", "''") + "'").getOrElse("?")
        case _         => field(0).getOrElse("?")
      }
    }
  }
}

object ManifestPrinter {

  /** The suffixes of a file's format, left off a dataset's name where a column's is written (`ManifestPrinter`). */
  private[fingerprint] val FileSuffix: String = "\\.(?i)(csv|tsv|txt|json|jsonl|parquet|orc|avro|xml)(\\.(gz|bz2|snappy|zst))?$"
}
