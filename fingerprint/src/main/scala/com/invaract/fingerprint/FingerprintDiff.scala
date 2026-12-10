// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.fingerprint

/** One difference between two runs, where it is and what it was and became, written as code (`ManifestPrinter`).
  * `before` is `None` for something added, `after` for something removed. */
final case class Edit(where: List[String], before: Option[String], after: Option[String]) {
  def place: String = where.mkString(" > ")
}

/** How one output column differs between two runs. */
sealed abstract class ColumnChangeKind(val label: String)
object ColumnChangeKind {
  /** Its values are computed differently (`combined` moved). */
  case object ValueChanged extends ColumnChangeKind("its values are computed differently")
  /** It reads other columns, or reads them another way, with the same expression (`lineage` moved, `expression` not). */
  case object DependenciesChanged extends ColumnChangeKind("it reads other columns")
  /** The code of a function it calls was edited; nothing else about it changed (`code` moved, `combined` not). */
  case object FunctionEdited extends ColumnChangeKind("a function it calls was edited")
  case object Added extends ColumnChangeKind("it is new")
  case object Removed extends ColumnChangeKind("it is gone")
  /** It is computed exactly as a column of the other run that has another name. */
  case object Renamed extends ColumnChangeKind("it was renamed")
}

final case class ColumnChange(column: String, kind: ColumnChangeKind, edits: List[Edit], renamedFrom: Option[String] = None)

/** A function whose code identity differs: `before`/`after` `None` when it was added or removed. */
final case class FunctionChange(function: String, before: Option[String], after: Option[String], usedBy: List[String])

/** The kinds of change, most serious first: a report's `severity` is the most serious it holds, which a CI step can
  * gate on. */
sealed abstract class Severity(val rank: Int, val label: String)
object Severity {
  case object Incomparable extends Severity(0, "incomparable")
  case object ValueChanged extends Severity(1, "column values changed")
  case object RowsChanged extends Severity(2, "rows changed")
  case object FunctionEdited extends Severity(3, "function code edited")
  case object DependenciesChanged extends Severity(4, "column dependencies changed")
  case object ConfigurationChanged extends Severity(5, "configuration changed")
  case object DatasetsChanged extends Severity(6, "datasets changed")
  case object Rewritten extends Severity(7, "rewritten, equivalent")
  case object Unchanged extends Severity(8, "unchanged")
  val Values: List[Severity] = List(Incomparable, ValueChanged, RowsChanged, FunctionEdited, DependenciesChanged, ConfigurationChanged,
    DatasetsChanged, Rewritten, Unchanged)
}

/** What changed between two runs of a job (docs/FINGERPRINT_CHANGE_REPORTS.md), from their fingerprints and, when both
  * carry one, their manifests: without manifests it says which levels and columns changed; with them, also where and
  * what each change is.
  *
  * @param levels each level of the fingerprint (`logic`, `equivalent`, `code`, `configuration`, `overall`) and whether
  *   it changed
  * @param rows changes to which rows there are (a filter, a join, a grouping, a limit, a MERGE's condition), which
  *   apply to every column, and to intermediate columns no output is named after
  * @param rewritten `logic` changed and `equivalent` did not: every change is a rewrite Spark treats as the same
  * @param notes what the report could not compare, and why
  */
final case class ChangeReport(
  beforeVersion: Int,
  afterVersion: Int,
  levels: List[(String, Boolean)],
  columns: List[ColumnChange],
  unchangedColumns: List[String],
  rows: List[Edit],
  rewritten: Boolean,
  functions: List[FunctionChange],
  unidentified: List[String],
  settingsRemoved: List[String],
  settingsAdded: List[String],
  datasets: List[Edit],
  upgrade: List[Edit],
  notes: List[String],
  literals: Option[LiteralPolicy] = None,
  detailed: Boolean = true
) {
  private def levelChanged(level: String): Boolean = levels.exists { case (l, c) => l == level && c }

  /** Whether what it reads and writes changed: from the manifests' writes and the inputs, or, without manifests, from
    * `overall` moving while `logic` did not. */
  def datasetsChanged: Boolean = datasets.nonEmpty || (!detailed && levelChanged("overall") && !levelChanged("logic"))

  def comparable: Boolean = beforeVersion == afterVersion

  def changed: Boolean = levels.exists(_._2) || columns.nonEmpty || !comparable

  /** The most serious kind of change it holds. */
  def severity: Severity =
    if (!comparable && (columns.nonEmpty || rows.nonEmpty || functions.nonEmpty)) Severity.Incomparable
    else if (columns.exists(c => c.kind != ColumnChangeKind.FunctionEdited && c.kind != ColumnChangeKind.DependenciesChanged) && !rewritten) Severity.ValueChanged
    else if (rows.nonEmpty && !rewritten) Severity.RowsChanged
    else if (functions.nonEmpty) Severity.FunctionEdited
    else if (columns.nonEmpty && !rewritten) Severity.DependenciesChanged
    else if (settingsRemoved.nonEmpty || settingsAdded.nonEmpty) Severity.ConfigurationChanged
    else if (datasetsChanged) Severity.DatasetsChanged
    else if (rewritten) Severity.Rewritten
    else Severity.Unchanged

  def toMap: Map[String, Any] = Map(
    "changed" -> changed,
    "severity" -> severity.label,
    "versions" -> Map("before" -> beforeVersion, "after" -> afterVersion),
    "levels" -> levels.map { case (l, c) => l -> c }.toMap,
    "columns" -> columns.map(c => Map("column" -> c.column, "change" -> c.kind.label, "renamedFrom" -> c.renamedFrom.orNull,
      "edits" -> c.edits.map(editMap))),
    "unchangedColumns" -> unchangedColumns,
    "rows" -> rows.map(editMap),
    "rewritten" -> rewritten,
    "functions" -> functions.map(f => Map("function" -> f.function, "before" -> f.before.orNull, "after" -> f.after.orNull, "usedBy" -> f.usedBy)),
    "unidentified" -> unidentified,
    "configuration" -> Map("removed" -> settingsRemoved, "added" -> settingsAdded),
    "datasets" -> datasets.map(editMap),
    "upgrade" -> upgrade.map(editMap),
    "notes" -> notes
  )

  private def editMap(e: Edit): Map[String, Any] = Map("where" -> e.place, "before" -> e.before.orNull, "after" -> e.after.orNull)

  /** The report as a person reads it in a terminal. */
  def render(title: String = "the job"): String = {
    val sb = new StringBuilder
    def line(s: String = ""): Unit = sb.append(s).append('\n')
    def edit(e: Edit, indent: String): Unit = (e.before, e.after) match {
      case (Some(b), Some(a)) if b == a =>
        line(s"$indent$b")
        line(s"${indent}  a value here changed; the manifest does not show it (literal policy: ${literals.fold("numeric")(_.name)}, " +
          "fingerprintManifest=all shows every value)")
      case (Some(b), Some(a)) => line(s"$indent$b"); line(s"$indent  -> $a")
      case (None, Some(a))    => line(s"${indent}added: $a")
      case (Some(b), None)    => line(s"${indent}removed: $b")
      case (None, None)       => ()
    }
    def where(e: Edit, indent: String, column: Option[String] = None): Unit =
      if (e.where.nonEmpty && !column.contains(e.place)) line(s"$indent(in ${e.place.stripPrefix(column.fold("")(_ + " > "))})")
    def plural(n: Int, one: String) = s"$n $one${if (n == 1) "" else "s"}"
    val summary = List(
      if (columns.nonEmpty) Some(plural(columns.size, "column")) else None,
      if (rows.nonEmpty && !rewritten) Some("the rows it keeps") else None,
      if (functions.nonEmpty) Some(plural(functions.size, "function")) else None,
      if (settingsRemoved.nonEmpty || settingsAdded.nonEmpty) Some("configuration") else None,
      if (datasets.nonEmpty) Some("datasets") else None
    ).flatten
    val headline = severity match {
      case Severity.Unchanged    => "UNCHANGED"
      case Severity.Incomparable => "CHANGED (fingerprinted by two versions of Invaract)"
      case Severity.Rewritten    => "REWRITTEN, SAME MEANING"
      case _                     => "CHANGED"
    }
    line(s"$title: $headline${if (summary.nonEmpty && severity != Severity.Rewritten) " - " + summary.mkString(", ") else ""}")
    line(if (comparable) s"  fingerprint version $beforeVersion on both sides"
         else s"  fingerprint version $beforeVersion before, $afterVersion after: Invaract was upgraded between the runs")
    if (rewritten) line("  Every change is a rewrite Spark treats as the same expression (conditions reordered, comparisons flipped).")
    val changes = columns.nonEmpty || rows.nonEmpty || functions.nonEmpty || settingsRemoved.nonEmpty || settingsAdded.nonEmpty || datasets.nonEmpty
    if (changes) { line(); line("What changed") }
    columns.foreach { c =>
      line(s"  - Column ${c.column}: ${c.kind.label}${c.renamedFrom.fold("")(f => s" from $f")}") // only a rename has one
      c.edits.foreach { e => edit(e, "      "); where(e, "      ", Some(s"column ${c.column}")) }
    }
    if (rows.nonEmpty) {
      line(s"  - Rows: ${if (rewritten) "rewritten, keeping the same rows" else "the job keeps different rows (this affects every column)"}")
      rows.foreach { e => edit(e, "      "); where(e, "      ") }
    }
    functions.foreach { f =>
      val what = (f.before, f.after) match {
        case (Some(_), Some(_)) => "its code was edited"
        case (None, Some(_))    => "it is newly called"
        case _                  => "it is no longer called"
      }
      line(s"  - Function ${f.function}: $what")
      (f.before, f.after) match {
        case (Some(b), Some(a)) => line(s"      $b"); line(s"        -> $a")
        case _                  => ()
      }
      if (f.usedBy.nonEmpty) line(s"      used by: ${f.usedBy.mkString(", ")}")
    }
    if (settingsRemoved.nonEmpty || settingsAdded.nonEmpty) {
      line("  - Configuration: a setting the results depend on changed")
      settingsRemoved.foreach(s => line(s"      was: $s"))
      settingsAdded.foreach(s => line(s"      now: $s"))
    }
    if (datasets.nonEmpty) {
      line("  - Datasets: what it reads or writes changed (the code may be the same)")
      datasets.foreach(e => edit(e, "      "))
    }
    if (upgrade.nonEmpty) {
      line()
      line("Changed by the Invaract upgrade, not by the job")
      upgrade.foreach { e => edit(e, "      "); where(e, "      ") }
    }
    val same = List(
      if (unchangedColumns.isEmpty) None
      else if (unchangedColumns.size <= 5) Some(s"${if (unchangedColumns.size == 1) "column" else "columns"} ${ChangeReport.inWords(unchangedColumns)}")
      else Some(plural(unchangedColumns.size, "column")),
      if (rows.isEmpty && !levels.exists { case (l, c) => l == "logic" && c } ) Some("the rows it keeps") else None,
      if (settingsRemoved.isEmpty && settingsAdded.isEmpty) Some("configuration") else None,
      if (!datasetsChanged && (detailed || !levelChanged("overall"))) Some("the datasets read and written") else None
    ).flatten
    if (same.nonEmpty) { line(); line(s"Unchanged: ${same.mkString("; ")}") }
    if (unidentified.nonEmpty) line(s"Not compared (their code is unknown, so an edit inside them would not show): ${unidentified.mkString(", ")}")
    notes.foreach(n => line(s"Note: $n"))
    sb.toString
  }
}

object ChangeReport {

  /** `a`, `a and b`, `a, b and c`: names as a sentence lists them. */
  def inWords(names: List[String]): String = names match {
    case Nil         => ""
    case List(only)  => only
    case _           => names.init.mkString(", ") + " and " + names.last
  }
}

/** Compares two fingerprints of a job (docs/FINGERPRINT_CHANGE_REPORTS.md): which levels and columns changed, and, from
  * their manifests, where and how - descending both Merkle trees together only where their hashes differ, so a job
  * that did not change costs one comparison, and one that did costs the size of the change. */
object FingerprintDiff {

  /** The maximum number of changes reported in one place (a column, the rows); past it, a note says how many more. */
  val MaxEdits = 20

  def diff(before: TransformationFingerprint, after: TransformationFingerprint): ChangeReport = {
    val notes = scala.collection.mutable.ListBuffer.empty[String]
    val manifests = (before.manifest, after.manifest) match {
      case (Some(b), Some(a)) => Some((b, a))
      case _ =>
        notes += "a fingerprint without a manifest (spark.invaract.fingerprintManifest) can say which levels and columns changed, not where or how"
        None
    }
    def differs(b: Option[Fingerprint], a: Option[Fingerprint]): Boolean = b.map(_.value) != a.map(_.value)
    val levels = List(
      "logic" -> differs(before.logic, after.logic),
      "equivalent" -> differs(before.equivalent, after.equivalent),
      "code" -> differs(before.code.map(_.fingerprint), after.code.map(_.fingerprint)),
      "configuration" -> differs(before.configuration.map(_.fingerprint), after.configuration.map(_.fingerprint)),
      "overall" -> (before.overall.value != after.overall.value)
    )
    val rewritten = levels.exists { case (l, c) => l == "logic" && c } && before.equivalent.isDefined && !differs(before.equivalent, after.equivalent)

    // -- columns
    val beforeNames = before.outputs.keySet
    val afterNames = after.outputs.keySet
    val removed = (beforeNames -- afterNames).toList.sorted
    val added = (afterNames -- beforeNames).toList.sorted
    val renames = added.flatMap { a =>
      removed.find(r => before.outputs(r).combined == after.outputs(a).combined).map(r => a -> r)
    }.toMap
    val walker = manifests.map { case (b, a) => new Walker(b, a, outputNames = beforeNames ++ afterNames) }
    def editsOf(root: String, column: String): List[Edit] = walker.map(_.edits(root, root, List(s"column $column"))).getOrElse(Nil)
    val shared = (beforeNames intersect afterNames).toList.sorted
    val changedColumns = shared.flatMap { name =>
      val (b, a) = (before.outputs(name), after.outputs(name))
      if (b.combined != a.combined) {
        val kind = if (b.expression == a.expression && b.lineage != a.lineage) ColumnChangeKind.DependenciesChanged else ColumnChangeKind.ValueChanged
        val root = if (kind == ColumnChangeKind.DependenciesChanged) s"output/$name/lineage" else s"output/$name/expression"
        Some(ColumnChange(name, kind, capped(editsOf(root, name), s"column $name", notes)))
      } else if (b.code.map(_.value) != a.code.map(_.value)) Some(ColumnChange(name, ColumnChangeKind.FunctionEdited, capped(editsOf(s"output/$name/code", name), s"column $name", notes)))
      else None
    }
    val columnChanges = changedColumns ++
      added.map(n => renames.get(n).fold(ColumnChange(n, ColumnChangeKind.Added, Nil))(from => ColumnChange(n, ColumnChangeKind.Renamed, Nil, Some(from)))) ++
      removed.filterNot(renames.values.toSet).map(n => ColumnChange(n, ColumnChangeKind.Removed, Nil))
    val unchanged = shared.filterNot(n => changedColumns.exists(_.column == n))

    // -- rows: what logic changed outside the output columns
    val rows = if (levels.exists { case (l, c) => l == "logic" && c }) capped(walker.map(_.rowEdits).getOrElse(Nil), "the rows", notes) else Nil

    // -- functions
    def functionsOf(fp: TransformationFingerprint): Map[String, String] =
      fp.code.toList.flatMap(_.functions).map { f =>
        val at = f.lastIndexOf(' ')
        (if (at > 0) f.take(at) else f) -> (if (at > 0) f.drop(at + 1) else "")
      }.toMap
    val (bf, af) = (functionsOf(before), functionsOf(after))
    val usedBy: String => List[String] = label => {
      val name = label.takeWhile(_ != ' ')
      columnChanges.filter(c => c.edits.exists(e => (e.before ++ e.after).exists(_.contains(s"$name(")))).map(_.column)
    }
    val functions = (bf.keySet ++ af.keySet).toList.sorted.flatMap { label =>
      (bf.get(label), af.get(label)) match {
        case (Some(x), Some(y)) if x == y => None
        case (b, a)                       => Some(FunctionChange(label, b, a, usedBy(label)))
      }
    }
    val unidentified = (before.code.toList.flatMap(_.unidentified) ++ after.code.toList.flatMap(_.unidentified)).distinct.sorted

    // -- configuration
    val (bs, as) = (before.configuration.map(_.settings).getOrElse(Nil), after.configuration.map(_.settings).getOrElse(Nil))
    if (before.configuration.isEmpty != after.configuration.isEmpty) notes += "only one side reports the configuration its results depend on"

    // -- datasets
    def location(key: String) = key.take(math.max(0, key.lastIndexOf('#')))
    val inputs = (before.inputs.keySet -- after.inputs.keySet).toList.sorted.map(k => Edit(List("read"), Some(location(k)), None)) ++
      (after.inputs.keySet -- before.inputs.keySet).toList.sorted.map(k => Edit(List("read"), None, Some(location(k))))
    val datasets = inputs ++ walker.map(_.writeEdits).getOrElse(Nil)

    // -- an upgrade between the runs
    // An edit a version between the two explains is listed apart, as the upgrade's; a column all of whose edits it
    // explains is not listed as changed.
    val upgraded = (e: Edit) => before.version != after.version && VersionChanges.explains(before.version, after.version, e)
    if (before.version != after.version)
      notes += s"fingerprint versions ${before.version} and ${after.version} fingerprint some things differently; the changes the upgrade explains are listed apart"
    val (upgradeRows, jobRows) = rows.partition(upgraded)
    val upgradeColumns = columnChanges.flatMap(_.edits.filter(upgraded))
    val jobColumns = columnChanges.flatMap { c =>
      val kept = c.edits.filterNot(upgraded)
      if (c.edits.nonEmpty && kept.isEmpty) None else Some(c.copy(edits = kept))
    }
    val unchangedColumns = unchanged ++ columnChanges.filterNot(c => jobColumns.exists(_.column == c.column)).map(_.column)

    ChangeReport(before.version, after.version, levels, jobColumns, unchangedColumns.sorted, jobRows, rewritten, functions, unidentified,
      bs.diff(as), as.diff(bs), datasets, upgradeColumns ++ upgradeRows, notes.toList, after.manifest.map(_.literals), manifests.isDefined)
  }

  private def capped(edits: List[Edit], where: String, notes: scala.collection.mutable.ListBuffer[String]): List[Edit] = {
    if (edits.size > MaxEdits) notes += s"${edits.size - MaxEdits} more changes in $where are not listed"
    edits.take(MaxEdits)
  }

  /** Walks two manifests' trees together. */
  private final class Walker(before: FingerprintManifest, after: FingerprintManifest, outputNames: Set[String]) {
    private val printBefore = new ManifestPrinter(before)
    private val printAfter = new ManifestPrinter(after)

    /** The tags whose difference is shown at the node above them, so a report shows `amount * 0.9 -> amount * 0.95`
      * rather than `0.9 -> 0.95`. */
    private val Small = Set("Literal", "ColumnReference", "ColumnRef", "Option", "Code", "Int", "Decimal", "Double", "Float", "Boolean",
      "String", "Binary", "Null", "UnrecognizedLiteralValueType")
    /** The plan nodes whose fields are what decides which rows there are. */
    private val PlanTags = Set("Read", "Write", "Project", "Filter", "Join", "Aggregate", "Union", "Sort", "Limit", "Window", "Generate",
      "Expand", "UnknownPlan", "Transformation", "RowMutation")
    /** The fields of plan nodes that are columns: each named, matched by name, and left to the column section when an
      * output is named after it. */
    private val ColumnLists = Set("Project", "Aggregate", "Window")
    /** The nodes that are no place of their own: a column's expression-and-lineage pair, a named column's value. */
    private val Transparent = Set("Combined", "NamedExpr")

    private def tagOf(m: FingerprintManifest, h: String): Option[String] = m.node(h).flatMap(_.tag)
    private def small(m: FingerprintManifest, h: String): Boolean = m.node(h).forall(n => n.isLeaf || n.tag.exists(Small))

    /** Every smallest change between the tree under `b` (before) and `a` (after), each with where it is. */
    def edits(b: String, a: String, under: List[String] = Nil, skipOutputColumns: Boolean = false): List[Edit] = {
      val out = scala.collection.mutable.ListBuffer.empty[Edit]
      val work = scala.collection.mutable.Stack[(Option[String], Option[String], List[String])]((before.roots.get(b), after.roots.get(a), under))
      while (work.nonEmpty) {
        val (bh, ah, where) = work.pop()
        (bh, ah) match {
          case (Some(x), Some(y)) if x == y => ()
          case (None, None)                 => ()
          case (Some(x), None)              => out += Edit(where, Some(printBefore.render(x)), None)
          case (None, Some(y))              => out += Edit(where, None, Some(printAfter.render(y)))
          case (Some(x), Some(y)) =>
            (before.node(x), after.node(y)) match {
              case (Some(nb), Some(na)) if nb.tag.isDefined && nb.tag == na.tag =>
                val tag = nb.tag.get
                val schema = TagSchema.of(tag)
                // A plan node starts the place over (`filter > condition`, not the plan's whole spine); a column's
                // expression-and-lineage pair is not a place a person names.
                val here = if (PlanTags(tag)) List(label(tag, x, before)) else if (where.isEmpty) List(label(tag, x, before)) else where
                if (TagSchema.SetLike(tag)) {
                  val removed = nb.children.diff(na.children)
                  val added = na.children.diff(nb.children)
                  if (removed.size == 1 && added.size == 1) work.push((removed.headOption, added.headOption, here :+ schema.role(0).replaceAll(" \\d+$", "")))
                  else {
                    removed.foreach(r => out += Edit(here, Some(printBefore.render(r)), None))
                    added.foreach(r => out += Edit(here, None, Some(printAfter.render(r))))
                  }
                } else if (tag == "Write" && skipOutputColumns) {
                  // which rows: the write's input only; where and how it writes is the datasets' part (`writeEdits`)
                    if (nb.children.lift(1) != na.children.lift(1)) work.push((nb.children.lift(1), na.children.lift(1), here))
                } else if (ColumnLists(tag)) {
                  val fixed = schema.fixed.size
                  nb.children.take(fixed).zip(na.children.take(fixed)).zipWithIndex.foreach { case ((cb, ca), i) =>
                    if (cb != ca) work.push((Some(cb), Some(ca), if (i == 0) here else here :+ schema.role(i)))
                  }
                  def named(m: FingerprintManifest, cs: List[String]) =
                    cs.drop(fixed).flatMap(h => m.node(h).flatMap(_.children.headOption).flatMap(m.node).flatMap(_.display).map(_ -> h))
                  val (bn, an) = (named(before, nb.children), named(after, na.children))
                  val (bm, am) = (bn.toMap, an.toMap)
                  (bn.map(_._1) ++ an.map(_._1).filterNot(bm.contains)).distinct.foreach { name =>
                    if (!(skipOutputColumns && outputNames(name))) (bm.get(name), am.get(name)) match {
                      case (Some(cb), Some(ca)) if cb != ca => work.push((Some(cb), Some(ca), here :+ s"column $name"))
                      case (Some(cb), None)                => out += Edit(here, Some(printBefore.render(cb)), None)
                      case (None, Some(ca))                => out += Edit(here, None, Some(printAfter.render(ca)))
                      case _                               => ()
                    }
                  }
                } else if (nb.children.size == na.children.size) {
                  val differing = nb.children.zip(na.children).zipWithIndex.filter { case ((cb, ca), _) => cb != ca }
                  // An expression shown whole when its change is not one part of it: only small parts changed, or more
                  // than one part did (`a AND b` -> `b AND a` reads as that, not as four edits of its operands)
                  if (!PlanTags(tag) && !Transparent(tag) &&
                      (differing.size > 1 || differing.forall { case ((cb, ca), _) => small(before, cb) && small(after, ca) }))
                    out += Edit(where, Some(printBefore.render(x)), Some(printAfter.render(y)))
                  else differing.reverse.foreach { case ((cb, ca), i) =>
                    work.push((Some(cb), Some(ca), if (Transparent(tag) || tag == "Transformation" && i == 0) here else here :+ schema.role(i)))
                  }
                } else {
                  // A list whose length changed: its longest common run kept, the rest paired in order where both sides have one.
                  val (bs, as) = (nb.children, na.children)
                  val common = lcs(bs, as)
                  var (i, j) = (0, 0)
                  val pending = scala.collection.mutable.ListBuffer.empty[(Option[String], Option[String])]
                  def flush(): Unit = {
                    val (rb, ra) = (pending.flatMap(_._1).toList, pending.flatMap(_._2).toList)
                    rb.zipAll(ra, null, null).foreach {
                      case (p, null) => out += Edit(here, Some(printBefore.render(p)), None)
                      case (null, q) => out += Edit(here, None, Some(printAfter.render(q)))
                      case (p, q)    => work.push((Some(p), Some(q), here))
                    }
                    pending.clear()
                  }
                  common.foreach { c =>
                    while (bs(i) != c) { pending += ((Some(bs(i)), None)); i += 1 }
                    while (as(j) != c) { pending += ((None, Some(as(j)))); j += 1 }
                    flush(); i += 1; j += 1
                  }
                  while (i < bs.size) { pending += ((Some(bs(i)), None)); i += 1 }
                  while (j < as.size) { pending += ((None, Some(as(j)))); j += 1 }
                  flush()
                }
              case _ => out += Edit(where, Some(printBefore.render(x)), Some(printAfter.render(y)))
            }
        }
      }
      out.toList
    }

    /** What changed in `logic` that is not an output column's own definition. */
    def rowEdits: List[Edit] = edits("logic", "logic", Nil, skipOutputColumns = true)

    /** What changed about the write: where, in which format, in which mode. From `overall`, which names the datasets. */
    def writeEdits: List[Edit] = {
      def write(m: FingerprintManifest): Option[ManifestNode] = {
        val root = m.roots.get("overall").flatMap(m.node)
        val plan = root.filter(_.tag.contains("Transformation")).flatMap(_.children.headOption).flatMap(m.node).orElse(root)
        plan.filter(_.tag.contains("Write"))
      }
      (write(before), write(after)) match {
        case (Some(wb), Some(wa)) =>
          List(0 -> "write location", 2 -> "write format", 3 -> "save mode").flatMap { case (i, what) =>
            val (cb, ca) = (wb.children.lift(i), wa.children.lift(i))
            if (cb == ca) None
            else Some(Edit(List(what), cb.map(printBefore.render), ca.map(printAfter.render)))
          }
        case _ => Nil
      }
    }

    private def label(tag: String, hash: String, m: FingerprintManifest): String = tag match {
      case "Filter"    => "filter"
      case "Join"      => "join"
      case "Aggregate" => "grouping"
      case "Project"   => "select"
      case "Window"    => "window"
      case "Write"     => "write"
      case "Read"      => "read"
      case "Transformation" => "job"
      case "RowMutation" => "row mutation"
      case "Combined"  => "column"
      case other       => other.toLowerCase
    }

    /** The longest common subsequence of two lists of hashes (lists are short: the arguments of one node). */
    private def lcs(x: List[String], y: List[String]): List[String] = {
      val (xs, ys) = (x.toVector, y.toVector)
      val table = Array.ofDim[Int](xs.size + 1, ys.size + 1)
      for (i <- xs.indices.reverse; j <- ys.indices.reverse)
        table(i)(j) = if (xs(i) == ys(j)) table(i + 1)(j + 1) + 1 else math.max(table(i + 1)(j), table(i)(j + 1))
      val out = scala.collection.mutable.ListBuffer.empty[String]
      var (i, j) = (0, 0)
      while (i < xs.size && j < ys.size) {
        if (xs(i) == ys(j)) { out += xs(i); i += 1; j += 1 }
        else if (table(i + 1)(j) >= table(i)(j + 1)) i += 1
        else j += 1
      }
      out.toList
    }
  }
}

/** What each fingerprint version changed about how a job is fingerprinted, as the kinds of change it can explain
  * (docs/FINGERPRINT_CHANGE_REPORTS.md, "Comparing across an Invaract upgrade"): a report across two versions lists a
  * change one of the versions between them explains apart from the job's own. Every bump of
  * `FingerprintHasher.CurrentVersion` adds its entry here, and `VersionChangesSpec` fails when the current version has
  * none.
  */
object VersionChanges {

  /** @param description what the version changed, as a person reads it
    * @param explains whether a change found between the versions could be this one */
  final case class Change(description: String, explains: Edit => Boolean)

  private def mentions(e: Edit, pattern: String): Boolean = (e.before ++ e.after).exists(_.matches(s"(?s).*$pattern.*"))

  val All: Map[Int, Change] = Map(
    5 -> Change("what earlier versions did not see: a cast's full type and try_cast, a window's frame, a function's " +
      "parameters, a sample, an aggregate's keys and a window's partitioning in a column's own fingerprint",
      e => mentions(e, "(?i)(CAST|TRY_CAST|SAMPLE|parameter|\\$GROUPED_BY| per |OVER \\()")),
    6 -> Change("the names of aliases Spark's analyzer generates, which no longer carry Spark's expression ids",
      e => mentions(e, "#\\d+"))
  )

  /** Whether a version after `from`, up to `to` (either way round), explains `edit`. */
  def explains(from: Int, to: Int, edit: Edit): Boolean =
    ((math.min(from, to) + 1) to math.max(from, to)).exists(v => All.get(v).exists(_.explains(edit)))
}
