// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, Dataset, Field, FieldConstraintType, InterpretedFieldConstraint, LogicalType}
import com.invaract.ir._

import java.util.Locale

/** Holds each constraint an output field declares (`nullable: false`, and `constraints`) to the job's own logic: whether the job
  * guarantees it for every row, breaks it, or neither. `ir.PropertyAnalysis` works out what must be true of each column's values,
  * trusting what the contract declares of its *inputs*; this compares that with what the contract requires of its outputs. No data is
  * read. docs/STATIC_DATA_QUALITY_VERIFICATION.md is the design.
  *
  * `Guaranteed` means every value the column can have meets the constraint. `Violated` means the code breaks it: it writes a constant
  * the constraint does not allow, or the column can hold no value it does. Knowing only that values *may* fall outside (a filter that
  * keeps `amount >= 0`, where the contract wants 0 to 100) is neither. A null breaks no constraint but `nullable: false`, as with SQL's
  * `CHECK`.
  */
private[invaract] object StaticDataQualityVerifier {

  /** One `DataQualityCheckResult` per constraint of each field, nested ones included, of the output `plan` writes to (matched by location,
    * as `StructuralVerifier` does). `Nil` for a plan that is not a `Write`, or writes to no declared output, which is reported elsewhere.
    */
  def verify(contract: Contract, plan: Plan): List[DataQualityCheckResult] = verify(contract, PlanFacts.of(plan))

  /** The same check over a plan whose shape `ContractEnforcementRule` already gathered (see `PlanFacts`). */
  def verify(contract: Contract, facts: PlanFacts): List[DataQualityCheckResult] =
    judged(contract, facts, buildAxioms(contract, facts).map { case (c, trusted) => c -> trusted.state }).map(_.result)

  /** `verify`, each result with why (`DataQualityCheckResult.reason`) and, when guaranteed, by whom: the job's own code, or what the
    * contract declares of an input. */
  def verifyWithEvidence(contract: Contract, facts: PlanFacts): List[DataQualityCheckResult] = {
    val trusted = buildAxioms(contract, facts).filter(_._2.state != ColumnPropertyState.Unknown)
    val states = trusted.map { case (c, t) => c -> t.state }
    val all = judged(contract, facts, states)
    lazy val byCodeAlone = guaranteedIn(judged(contract, facts, Map.empty))
    lazy val sources = Lineage.trace(facts.plan).map(l => l.output.name.toLowerCase(Locale.ROOT) -> l.sources).toMap
    lazy val classified = classifiedOutputs(contract, facts)

    /** The input columns with a rule that give a result its value (or, for a `fieldRange`, either field): what it may rest on. */
    def candidatesOf(judgement: Judged): Set[ColumnRef] = if (judgement.unique) keys else {
      val fields = judgement.result.field.takeWhile(_ != '.') :: judgement.comparedWith
      fields.flatMap(f => sources.getOrElse(f.toLowerCase(Locale.ROOT), Nil)).toSet.flatMap((s: ColumnRef) => trustedAs.getOrElse((s.qualifier, s.name.toLowerCase(Locale.ROOT)), Nil))
    }
    // a key of any input can be what keeps a join from repeating rows
    lazy val keys = trusted.collect { case (c, t) if t.state.keyWith.nonEmpty => c }.toSet
    lazy val trustedAs = trusted.keys.toList.groupBy(c => (c.qualifier, c.name.toLowerCase(Locale.ROOT)))
    lazy val restOnInputs = all.filter(j => j.result.verdict == DataQualityVerdict.Guaranteed && !byCodeAlone(j.key)).map(j => j.key -> candidatesOf(j)).toMap
    lazy val needed = new Needed(restOnInputs, without => guaranteedIn(judged(contract, facts, states -- without)))

    all.map { j =>
      val withReason = j.result.copy(reason = j.reason(classified(j.result.field.takeWhile(_ != '.'))))
      if (j.result.verdict != DataQualityVerdict.Guaranteed) withReason
      else if (byCodeAlone(j.key)) withReason.copy(guaranteedBy = Some(DataQualityCheckResult.ByJob))
      else withReason.copy(guaranteedBy = Some(DataQualityCheckResult.ByInput), inputs = needed.of(j.key).map(trusted(_).name).distinct.sorted)
    }
  }

  /** The fields, by dotted path, that no row the job writes leaves null: what a schema that allows nulls cannot say. */
  def neverNull(contract: Contract, facts: PlanFacts): Set[String] =
    verify(contract, facts).collect { case r if r.constraint == NotNull && r.verdict == DataQualityVerdict.Guaranteed => r.field }.toSet

  private type Key = (String, String)

  /** Which of its `candidates` each result needs: those without which it is no longer guaranteed, or all of them when any one can be spared.
    *
    * `guaranteedWithout` analyses the whole plan again with nothing trusted of some columns. Columns that no result has two of are taken away
    * together, since each result then still loses at most one: a contract with a rule on each of a thousand columns takes a few analyses,
    * not one for each. After `MostPasses` of them, a result left with an untried candidate names all it has. */
  private[verification] final class Needed(candidates: Map[Key, Set[ColumnRef]], guaranteedWithout: Set[ColumnRef] => Set[Key]) {
    private val contested = candidates.values.filter(_.size > 1).toList
    private val together: Map[ColumnRef, Set[ColumnRef]] =
      contested.filter(_.size <= MostPasses).flatMap(cs => cs.toList.map(_ -> cs)).groupBy(_._1).map { case (c, sets) => c -> (sets.flatMap(_._2).toSet - c) }

    private val passes: Vector[Set[ColumnRef]] = together.keys.toList.sortBy(c => (c.qualifier.getOrElse(""), c.name)).foldLeft(Vector.empty[Set[ColumnRef]]) { (ps, c) =>
      ps.indexWhere(p => (p intersect together(c)).isEmpty) match {
        case -1 if ps.size < MostPasses => ps :+ Set(c)
        case -1                         => ps
        case i                          => ps.updated(i, ps(i) + c)
      }
    }
    private val stillGuaranteed: Map[ColumnRef, Set[Key]] = passes.flatMap { p => val kept = guaranteedWithout(p); p.toList.map(_ -> kept) }.toMap

    def of(key: Key): List[ColumnRef] = {
      val all = candidates.getOrElse(key, Set.empty).toList
      if (all.size > 1 && all.forall(stillGuaranteed.contains)) all.filterNot(stillGuaranteed(_)(key)) match {
        case Nil       => all
        case necessary => necessary
      }
      else all
    }
  }
  private[verification] val MostPasses = 20
  private val NotNull = "NOT NULL"

  private def guaranteedIn(results: List[Judged]): Set[Key] = results.collect { case j if j.result.verdict == DataQualityVerdict.Guaranteed => j.key }.toSet

  /** The declared output `facts`' plan writes, with the write; none for a plan that is no write, or writes to no declared output. */
  private[verification] def writtenOutput(contract: Contract, facts: PlanFacts): Option[(Write, Dataset)] = facts.plan match {
    case write: Write => OutputChecker.matchOutput(contract.outputs, OutputChecker.namesOf(write)).map(write -> _)
    case _            => None
  }

  /** The output columns whose values nothing may show: declared with a `sensitivityTags`, or made from an input column that is. */
  private[verification] def classifiedOutputs(contract: Contract, facts: PlanFacts): Set[String] = {
    val declared = writtenOutput(contract, facts).toList.flatMap(_._2.schema.fields.filter(_.sensitivityTags.nonEmpty).map(_.name))
    val traced =
      if (contract.inputs.forall(_.schema.fields.forall(_.sensitivityTags.isEmpty))) Nil
      else SensitivityLineage.propagate(facts.plan, contract).filter(_.sensitivityTags.nonEmpty).map(_.lineage.output.name)
    (declared ++ traced).toSet
  }

  /** One check, with what it was judged on: `named` are the constants the constraint lists, `bad` those the job writes that it does not
    * allow, and `comparedWith` the other fields a `fieldRange` names. */
  private final case class Judged(result: DataQualityCheckResult, state: ColumnPropertyState, named: Set[Any], bad: Set[Any], comparedWith: List[String], unique: Boolean = false) {
    def key: Key = result.field -> result.constraint
    def reason(classified: Boolean): Option[String] = Evidence.of(result, state, named, bad, comparedWith.nonEmpty, classified, unique)
  }

  private def judged(contract: Contract, facts: PlanFacts, axioms: Map[ColumnRef, ColumnPropertyState]): List[Judged] =
    writtenOutput(contract, facts).toList.flatMap { case (plan, output) =>
      val fields = output.schema.fields
      val states = fields.map(_.name).zip(PropertyAnalysis.analyzeColumns(plan, fields.map(_.name), axioms)).toMap
      val others = new Others(states, plan, axioms)
      fields.flatMap(f => checksForField(f, f.name, states(f.name), PropertyAnalysis.definingExpr(plan, f.name), axioms, Some(others)))
    }

  /** The output's other columns, for a constraint between two (`fieldRange`), or on several together (`unique`). */
  private final class Others(states: Map[String, ColumnPropertyState], plan: Plan, axioms: Map[ColumnRef, ColumnPropertyState]) {
    private lazy val ordering = new PropertyAnalysis.Ordering(plan, axioms)
    def state(name: String): Option[ColumnPropertyState] = states.get(name)

    /** Whether the job keeps `left` at least (`strictly`: above) `right`. */
    def ordered(left: String, right: String, strictly: Boolean): Boolean = ordering.proves(left, right, strictly)

    /** Whether the job writes one row for each value of `fields`. */
    def unique(fields: List[String]): Boolean = PropertyAnalysis.uniqueKey(plan, fields, axioms).isDefined
  }

  /** The checks of `field`, whose values have `state`, then of the fields nested in it. `path` is its dotted path, which names it in a result
    * (`address.zip`).
    *
    * `definingExpr` is the expression that gives `field` its value, with the plan its columns belong to, when there is one: a nested field's
    * value is then what the job built the struct with (`struct(col("zip"), ...)`). There is none for a struct read from an input or made by
    * a join or an aggregation, and its nested fields are `NotStaticallyVerifiable`.
    *
    * `others` is given for a top-level field only: a `fieldRange` on a nested field is never resolved, as its bare name could be that of an
    * unrelated top-level field.
    */
  private def checksForField(
    field: Field,
    path: String,
    state: ColumnPropertyState,
    definingExpr: => Option[(Expr, Plan)],
    axioms: Map[ColumnRef, ColumnPropertyState],
    others: Option[Others]
  ): List[Judged] = {
    // looked for only where there is a nested field: finding it goes through every column of every step
    lazy val defining = definingExpr
    checksFor(field, path, state, others) ++
      field.properties.flatMap { child =>
        val childExpr = defining.map { case (parent, input) => (StructField(parent, child.name): Expr, input) }
        // a filter above the struct may leave none of the rows a constant was written in
        val childState = childExpr.fold(ColumnPropertyState(unsupported = true)) { case (expr, input) => PropertyAnalysis.analyzeExpr(expr, input, axioms).ofSomeRows }
        checksForField(child, s"$path.${child.name}", childState, childExpr, axioms, None)
      }
  }

  /** `Violation`s for every `Violated` entry in `results` — the only
    * verdict that ever blocks a write; see `ViolationType.DataQualityViolation`'s
    * own doc for why `NotGuaranteed`/`NotStaticallyVerifiable` never reach
    * here.
    */
  def violations(results: List[DataQualityCheckResult], location: Option[String] = None): List[Violation] =
    results.filter(_.verdict == DataQualityVerdict.Violated).map(toViolation(_, location))

  private def toViolation(result: DataQualityCheckResult, location: Option[String]): Violation =
    Violations.dataQuality(result.field, result.constraint, location, result.reason)

  /** Each value constraint (`Field.constraints`, nested fields included) of the output written to `location` that `results`
    * neither proves nor disproves, as (field, constraint): every one of them when `results` holds nothing, as for a
    * row-level change whose plan is not a `Write`. `nullable: false` is not listed: the schema check already holds every
    * write to it. Nor is a constraint of a type nothing interprets, which no change to the job could prove.
    */
  def unproven(contract: Contract, location: String, results: List[DataQualityCheckResult]): List[(String, String)] = {
    val decided = results.collect {
      case r if r.verdict == DataQualityVerdict.Guaranteed || r.verdict == DataQualityVerdict.Violated => (r.field, r.constraint)
    }.toSet
    def declared(field: Field, path: String): List[(String, String)] =
      checksFor(field.copy(nullable = true, constraints = field.constraints.filter(c => FieldConstraintType.All(c.constraintType))), path, ColumnPropertyState.Unknown, None).map(c => (c.result.field, c.result.constraint)) ++
        field.properties.flatMap(child => declared(child, s"$path.${child.name}"))
    OutputChecker
      .matchOutput(contract.outputs, List(location))
      .toList
      .flatMap(_.schema.fields.flatMap(f => declared(f, f.name)))
      .filterNot(decided)
  }

  /** What the contract declares of its inputs, trusted, for each read of the plan: keyed by the name the plan's columns give the read (its
    * alias, else its location), not the location the contract declares. Two reads can go by one alias in different parts of a query
    * (`FROM orders t ... UNION ALL ... FROM returns t`); only what is declared of both is then trusted.
    */
  private def buildAxioms(contract: Contract, facts: PlanFacts): Map[ColumnRef, Trusted] = {
    val inputIndex = LocationIndex(contract.inputs.map(i => i.location -> i))
    facts.reads.groupBy(read => read.alias.getOrElse(read.dataset.location)).toList.flatMap { case (scope, reads) =>
      val declared = reads.map { read =>
        inputIndex.firstOf(LocationMatching.namesOf(read.dataset.location, read.catalog)).toList
          .flatMap(d => d.schema.fields.map(f => f.name -> Trusted(fieldAxiomState(f), s"${d.name}.${f.name}"))).toMap
      }.distinct
      declared.map(_.keySet).reduce(_ intersect _).toList.map { name =>
        val each = declared.map(_(name))
        ColumnRef(name, Some(scope)) -> Trusted(ColumnPropertyState.union(each.map(_.state)), each.map(_.name).distinct.mkString(", "))
      }
    }.toMap
  }

  /** What is declared of an input column, `name` being the contract's for it (`orders.amount`). */
  private final case class Trusted(state: ColumnPropertyState, name: String)

  private def fieldAxiomState(field: Field): ColumnPropertyState = {
    val declared = field.constraints.flatMap(_.interpret).collect {
      case InterpretedFieldConstraint.Equals(v, t)            => ColumnPropertyState(equalsConstant = Some(Property.EqualsConstant(v, t)))
      case InterpretedFieldConstraint.OneOf(vs, t)            => ColumnPropertyState(oneOf = Some(Property.OneOf(vs, t)))
      case InterpretedFieldConstraint.Range(gte, gt, lte, lt) => ColumnPropertyState(range = Some(Property.Range(gte, gt, lte, lt)))
      case InterpretedFieldConstraint.Length(exact, min, max) => ColumnPropertyState(length = Some(Property.Length(exact, min, max)))
      case InterpretedFieldConstraint.NoneOf(vs, _)           => ColumnPropertyState(excluded = vs.map(ConstantValues.canonical))
      case r: InterpretedFieldConstraint.DateRange            => ColumnPropertyState(dates = Some(inDays(r)))
      case InterpretedFieldConstraint.Pattern(regex)          => ColumnPropertyState(patterns = Set(regex))
      case InterpretedFieldConstraint.Unique(others)          => ColumnPropertyState(keyWith = Set(others.toSet))
    }
    ColumnPropertyState.merge(ColumnPropertyState(notNull = if (field.nullable) NullabilityFact.Unknown else NullabilityFact.Proven) :: declared)
  }

  private def checksFor(field: Field, path: String, state: ColumnPropertyState, others: Option[Others]): List[Judged] = {
    def check(constraint: String, verdict: DataQualityVerdict, named: Set[Any] = Set.empty, bad: Any => Boolean = _ => false, comparedWith: List[String] = Nil, unique: Boolean = false) =
      Judged(DataQualityCheckResult(path, constraint, verdict), state, named, state.written.filter(bad), comparedWith, unique)
    val notNullCheck = if (!field.nullable) List(check(NotNull, notNullVerdict(state))) else Nil
    // a column that is always null has no value to break a constraint with
    def verdict(judged: => Option[DataQualityVerdict]): DataQualityVerdict =
      if (state.notNull == NullabilityFact.Refuted) DataQualityVerdict.Guaranteed else judged.getOrElse(undecided(state.unsupported))
    val constraintChecks = field.constraints.flatMap(_.interpret).map {
      case InterpretedFieldConstraint.Equals(v, _) =>
        check(s"= $v", verdict(ofSet(state, Set(v))), Set(v), outside(Set(v)))
      case InterpretedFieldConstraint.OneOf(vs, _) =>
        check(s"IN (${vs.mkString(", ")})", verdict(ofSet(state, vs)), vs, outside(vs))
      case InterpretedFieldConstraint.Range(gte, gt, lte, lt) =>
        val required = Property.Range(gte, gt, lte, lt)
        val bad = outside(asHeld(required, isIntegral(field))) _
        check(describeRange(required), verdict(ofRange(state.range, required, isIntegral(field), state.written.exists(bad))), bad = bad)
      case r: InterpretedFieldConstraint.DateRange =>
        val required = inDays(r)
        def bad(value: Any) = value match { case s: String => ConstantValues.dayOf(s).exists(!required.contains(_)); case _ => false }
        check(describeDates(r), verdict(ofRange(state.dates, required, integral = true, state.written.exists(bad))), bad = bad)
      case InterpretedFieldConstraint.NoneOf(vs, _) =>
        val forbidden = vs.map(ConstantValues.canonical)
        check(s"NOT IN (${vs.mkString(", ")})", verdict(ofForbidden(state, forbidden)), vs, forbidden)
      case InterpretedFieldConstraint.Pattern(regex) =>
        def bad(value: Any) = value match { case s: String => !TextPatterns.matches(regex, s); case _ => false }
        check(s"MATCHES '$regex'", verdict(ofPattern(state, regex, bad)), Set(regex), bad)
      case InterpretedFieldConstraint.Unique(withFields) =>
        val byDesign = others.map(o => if (o.unique(field.name :: withFields)) DataQualityVerdict.Guaranteed else undecided(state.unsupported))
        check(describeUnique(withFields), verdict(byDesign.orElse(Some(DataQualityVerdict.NotStaticallyVerifiable))), unique = true)
      case InterpretedFieldConstraint.Length(exact, min, max) =>
        val required = Property.Length(exact, min, max)
        check(describeLength(required), verdict(ofLength(state, required)), bad = outside(required))
      case fr: InterpretedFieldConstraint.FieldRange =>
        check(describeFieldRange(fr), fieldRangeVerdict(field.name, state, fr, others), comparedWith = List(fr.gte, fr.gt, fr.lte, fr.lt).flatten)
    }
    // said rather than left out, so nobody takes it for checked (`ContractValidator` warns of it too)
    val notChecked = field.constraints.filterNot(c => FieldConstraintType.All(c.constraintType)).map(c =>
      check(s"${c.constraintType} $NotAConstraint", DataQualityVerdict.NotStaticallyVerifiable))
    notNullCheck ++ constraintChecks ++ notChecked
  }

  private[verification] def isIntegral(field: Field): Boolean =
    LogicalType.parse(field.fieldType).exists(Set[LogicalType](LogicalType.ByteType, LogicalType.ShortType, LogicalType.IntegerType, LogicalType.LongType))

  /** A range of dates as `ColumnPropertyState.dates` has one. */
  private def inDays(r: InterpretedFieldConstraint.DateRange): Property.Range = {
    def day(d: Option[java.time.LocalDate]) = d.map(v => BigDecimal(v.toEpochDay))
    Property.Range(day(r.gte), day(r.gt), day(r.lte), day(r.lt))
  }

  private def describeDates(r: InterpretedFieldConstraint.DateRange): String =
    List(r.gte.map(v => s">= $v"), r.gt.map(v => s"> $v"), r.lte.map(v => s"<= $v"), r.lt.map(v => s"< $v")).flatten.mkString(" and ")

  private def describeUnique(withFields: List[String]): String = if (withFields.isEmpty) "UNIQUE" else s"UNIQUE WITH (${withFields.mkString(", ")})"

  private def describeRange(r: Property.Range): String =
    List(r.gte.map(v => s">= $v"), r.gt.map(v => s"> $v"), r.lte.map(v => s"<= $v"), r.lt.map(v => s"< $v")).flatten.mkString(" and ")

  private[verification] def describeLength(l: Property.Length): String = l.exact match {
    case Some(n) => s"LENGTH = $n"
    case None    => List(l.min.map(v => s"LENGTH >= $v"), l.max.map(v => s"LENGTH <= $v")).flatten.mkString(" and ")
  }

  private def describeFieldRange(fr: InterpretedFieldConstraint.FieldRange): String =
    List(fr.gte.map(n => s">= $n"), fr.gt.map(n => s"> $n"), fr.lte.map(n => s"<= $n"), fr.lt.map(n => s"< $n")).flatten.mkString(" and ")

  private[verification] val NotAConstraint = "(not a constraint Invaract checks)"

  private def undecided(unsupported: Boolean): DataQualityVerdict =
    if (unsupported) DataQualityVerdict.NotStaticallyVerifiable else DataQualityVerdict.NotGuaranteed

  private def notNullVerdict(state: ColumnPropertyState): DataQualityVerdict = state.notNull match {
    case NullabilityFact.Proven  => DataQualityVerdict.Guaranteed
    case NullabilityFact.Refuted => DataQualityVerdict.Violated
    case NullabilityFact.Unknown => undecided(state.unsupported)
  }

  /** `Guaranteed` when every value the column can have is allowed, `Violated` when none is, or when the code writes one that is not. */
  private def judge(guaranteed: Boolean, noneAllowed: Boolean, writesBad: Boolean): Option[DataQualityVerdict] =
    if (guaranteed) Some(DataQualityVerdict.Guaranteed) else if (noneAllowed || writesBad) Some(DataQualityVerdict.Violated) else None

  // Whether a constant is one a constraint does not allow.
  private def outside(declared: Set[Any])(value: Any): Boolean = {
    val required = declared.map(ConstantValues.canonical)
    // a number and a text are not told apart by value: the contract declares the wrong type, which the validator warns of
    !required(value) && required.exists(_.getClass == value.getClass)
  }
  private def outside(required: Property.Range)(value: Any): Boolean = value match { case n: BigDecimal => !required.contains(n); case _ => false }
  private def outside(required: Property.Length)(value: Any): Boolean = value match { case s: String => !required.contains(ConstantValues.lengthOf(s)); case _ => false }

  private def ofSet(state: ColumnPropertyState, declared: Set[Any]): Option[DataQualityVerdict] = {
    val required = declared.map(ConstantValues.canonical)
    val bad = outside(declared) _
    val possible = state.values
    def outOfRange = state.range.exists(r => required.forall { case n: BigDecimal => !r.contains(n); case _ => false })
    def wrongLength = state.length.exists(l => required.forall { case s: String => !l.contains(ConstantValues.lengthOf(s)); case _ => false })
    judge(
      guaranteed = possible.exists(_.subsetOf(required)),
      noneAllowed = possible.exists(_.forall(bad)) || outOfRange || wrongLength,
      writesBad = state.written.exists(bad)
    )
  }

  private def ofForbidden(state: ColumnPropertyState, forbidden: Set[Any]): Option[DataQualityVerdict] = judge(
    guaranteed = forbidden.forall(state.rulesOut),
    noneAllowed = state.values.exists(vs => vs.nonEmpty && vs.subsetOf(forbidden)),
    writesBad = state.written.exists(forbidden)
  )

  private def ofPattern(state: ColumnPropertyState, regex: String, bad: Any => Boolean): Option[DataQualityVerdict] = judge(
    guaranteed = state.allMatch(regex),
    noneAllowed = state.values.exists(vs => vs.nonEmpty && vs.forall(bad)),
    writesBad = state.written.exists(bad)
  )

  /** In whole numbers where the field holds them, so that `quantity > 0` is `quantity >= 1`. A column that can only meet the constraint by
    * being exactly at its bound counts as breaking it: `-amount`, which is at most 0, where the contract wants at least 0. */
  private def ofRange(known: Option[Property.Range], declared: Property.Range, integral: Boolean, writesBad: Boolean): Option[DataQualityVerdict] = {
    val required = asHeld(declared, integral)
    val proven = known.map(asHeld(_, integral))
    judge(
      guaranteed = proven.exists(p => p.tighten(required) == p),
      noneAllowed = proven.exists { p => val shared = p.tighten(required); shared.isEmpty || (shared.only.isDefined && required.only.isEmpty) },
      writesBad = writesBad
    )
  }

  private def asHeld(r: Property.Range, integral: Boolean): Property.Range = if (integral) r.ofIntegers else r

  private def ofLength(state: ColumnPropertyState, required: Property.Length): Option[DataQualityVerdict] = judge(
    guaranteed = state.length.exists(p => required.shortest.forall(n => p.shortest.exists(_ >= n)) && required.longest.forall(n => p.longest.exists(_ <= n))),
    noneAllowed = state.length.exists(p => p.shortest.exists(n => required.longest.exists(n > _)) || p.longest.exists(n => required.shortest.exists(n < _))),
    writesBad = state.written.exists(outside(required))
  )

  /** Whether one `fieldRange` bound clause (`field >= otherField`, etc.) is
    * provably `Holds`, provably `Violated`, or `Unknown` — see
    * `fieldRangeVerdict`'s own doc for how the (up to) four clauses a
    * single constraint can carry combine into one overall verdict.
    */
  private sealed trait FieldRangeClause
  private object FieldRangeClause {
    case object Holds extends FieldRangeClause
    case object Violated extends FieldRangeClause
    case object Unknown extends FieldRangeClause
  }

  /** `left >= right`, purely from each side's own already-analyzed
    * `Property.Range` — no new fact-propagation machinery needed, since
    * `PropertyAnalysis.analyze` already computes every top-level output
    * field's own `range` in the same pass this module's `analyzed` map
    * comes from. Sound because `left`'s own analyzed lower bound holds for
    * *every* possible `left` value, and `right`'s own analyzed upper bound
    * holds for *every* possible `right` value:
    *   - `Holds`: `left`'s lower bound is already `>=` `right`'s upper
    *     bound — `left >= leftLower >= rightUpper >= right` for every row.
    *   - `Violated`: `left`'s upper bound is strictly `<` `right`'s lower
    *     bound — `left <= leftUpper < rightLower <= right` for every row,
    *     i.e. `left < right` unconditionally, which breaks `left >= right`.
    *     Strict, tie-conservative, the same convention `escapesBelow`/
    *     `escapesAbove` already establish: an exact boundary tie still
    *     leaves `left == right` possible, which satisfies `>=`.
    * `gtClause` (`left > right`, strict) mirrors this with the strictness
    * flipped on each side: the *guarantee* needs a strict
    * `leftLower > rightUpper` (a tie could still let `left == right`,
    * breaking a *strict* `>`), while a *violation* only needs a
    * non-strict `leftUpper <= rightLower` (a tie there still forces
    * `left <= right`, which already breaks a strict `>`). `lte`/`lt`
    * bounds reuse both of these with `left`/`right` swapped
    * (`fieldRangeVerdict` below) rather than two more near-duplicate
    * functions — `field <= other` is exactly `other >= field`.
    */
  private def gteClause(left: ColumnPropertyState, right: ColumnPropertyState): FieldRangeClause = clause(left, right)(_ >= _, _ < _)

  private def gtClause(left: ColumnPropertyState, right: ColumnPropertyState): FieldRangeClause = clause(left, right)(_ > _, _ <= _)

  /** From the ranges of two numbers, or of two dates. */
  private def clause(left: ColumnPropertyState, right: ColumnPropertyState)(above: (BigDecimal, BigDecimal) => Boolean, below: (BigDecimal, BigDecimal) => Boolean): FieldRangeClause = {
    val pairs = (for (l <- left.range; r <- right.range) yield l -> r).toList ++ (for (l <- left.dates; r <- right.dates) yield l -> r)
    if (pairs.exists { case (l, r) => l.least.exists(a => r.greatest.exists(above(a, _))) }) FieldRangeClause.Holds
    else if (pairs.exists { case (l, r) => l.greatest.exists(a => r.least.exists(below(a, _))) }) FieldRangeClause.Violated
    else FieldRangeClause.Unknown
  }

  /** A `fieldRange` has up to four bounds, each naming another field, and each is judged by itself: from the ranges of the two columns, or from
    * a condition of the job's that compares them (`WHERE end_date >= start_date`). `Violated` if any is, `Guaranteed` if all hold,
    * `NotStaticallyVerifiable` if the field or one it names is something not reasoned about (or no column of the output), else
    * `NotGuaranteed`.
    */
  private def fieldRangeVerdict(
    name: String,
    state: ColumnPropertyState,
    fr: InterpretedFieldConstraint.FieldRange,
    others: Option[Others]
  ): DataQualityVerdict = {
    def other(n: String): ColumnPropertyState = others.flatMap(_.state(n)).getOrElse(ColumnPropertyState(unsupported = true))
    def clause(left: String, right: String, strictly: Boolean, byRange: => FieldRangeClause): FieldRangeClause =
      if (others.exists(_.ordered(left, right, strictly))) FieldRangeClause.Holds else byRange

    val clauses: List[FieldRangeClause] = List(
      fr.gte.map(n => clause(name, n, strictly = false, gteClause(state, other(n)))),
      fr.gt.map(n => clause(name, n, strictly = true, gtClause(state, other(n)))),
      fr.lte.map(n => clause(n, name, strictly = false, gteClause(other(n), state))),
      fr.lt.map(n => clause(n, name, strictly = true, gtClause(other(n), state)))
    ).flatten

    if (clauses.contains(FieldRangeClause.Violated)) DataQualityVerdict.Violated
    else if (clauses.nonEmpty && clauses.forall(_ == FieldRangeClause.Holds)) DataQualityVerdict.Guaranteed
    else undecided(state.unsupported || List(fr.gte, fr.gt, fr.lte, fr.lt).flatten.exists(other(_).unsupported))
  }
}
