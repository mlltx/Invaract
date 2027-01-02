// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, Field, FieldConstraint, FieldConstraintType, LocationPattern, Locations}
import com.invaract.ir.{ColumnPropertyState, ConstantValues, NullabilityFact, Plan, Property, PropertyAnalysis, Write}

import scala.collection.JavaConverters._

/** A rule the job's code guarantees of an output field: `rule` as a contract declares it (`{ type: range, gte: 0 }`, `nullable: false`). */
case class GuaranteedRule(field: String, rule: String) {
  def toMap: Map[String, Any] = Map("field" -> field, "rule" -> rule)
}

/** The rules a job's own code guarantees of the columns it writes, whatever its inputs hold: what a contract could declare, and
  * `StaticDataQualityVerifier` would find `Guaranteed` with nothing trusted of an input (docs/STATIC_DATA_QUALITY_VERIFICATION.md).
  *
  * Reported only when asked for (`VerificationOptions.guaranteedRules`): a rule shows the constants the job compares or writes, which a
  * refusal hides (`VerificationPipeline.shownLiteral`), as they can be personal data. */
private[invaract] object GuaranteedRules {

  /** A list of more values than this describes the job's data more than a rule. */
  private val MostValues = 20

  /** What the code guarantees of one field. */
  final case class OfField(neverNull: Boolean, constraints: List[FieldConstraint])

  /** `draft` with the rules `plan` guarantees declared on its outputs' top-level fields, for a dry run. Not one that may hold of this
    * run alone: a job that writes the day it runs for, or reads the last week, has that day in its code's constants, and a contract
    * with it in would refuse the next run. */
  def declaredIn(draft: Contract, plan: Plan): Contract =
    draft.copy(outputs = draft.outputs.map { output =>
      val found = of(plan, output.schema.fields)
      output.copy(schema = output.schema.copy(fields = output.schema.fields.map { f =>
        found.get(f.name).fold(f)(g => f.copy(nullable = f.nullable && !g.neverNull, constraints = g.constraints.filter(lasts)))
      }))
    })

  /** Whether `rule` holds of every run as far as its constants tell: none is a date, a run's id or a time in seconds, and none carries a
    * credential, which a contract is never written with. */
  private[verification] def lasts(rule: FieldConstraint): Boolean = {
    def constants(value: Any): List[Any] = value match {
      case items: java.util.List[_] => items.asScala.toList.flatMap(constants)
      case other                    => List(other)
    }
    rule.constraintType == FieldConstraintType.Unique || rule.properties.values.flatMap(constants).forall { constant =>
      val text = constant.toString
      LocationPattern.generalize(text) == text && Locations.scrub(text) == text
    }
  }

  /** Those `contract` does not declare of the output `facts` writes: of a field it does declare, a rule of a kind it has none of.
    * Nothing is said of the values of a column the contract classifies. */
  def undeclared(contract: Contract, facts: PlanFacts): List[GuaranteedRule] = StaticDataQualityVerifier.writtenOutput(contract, facts).toList.flatMap { case (write, output) =>
    val fields = output.schema.fields
    val classified = StaticDataQualityVerifier.classifiedOutputs(contract, facts)
    val found = of(write, fields)
    for {
      field <- fields
      rules <- found.get(field.name).toList
      rule  <- (if (field.nullable && rules.neverNull) List("nullable: false") else Nil) ++
                 rules.constraints.filterNot(c => alreadyRuled(field, c) || (c.constraintType != FieldConstraintType.Unique && classified(field.name))).map(asYaml)
    } yield GuaranteedRule(field.name, rule)
  }

  /** A declared set of values rules a column's range and length too. */
  private def alreadyRuled(field: Field, found: FieldConstraint): Boolean = {
    val declared = field.constraints.map(_.constraintType).toSet
    if (found.constraintType == FieldConstraintType.Unique) declared(FieldConstraintType.Unique)
    else declared(FieldConstraintType.Equals) || declared(FieldConstraintType.OneOf) || declared(found.constraintType)
  }

  def of(plan: Plan, fields: List[Field]): Map[String, OfField] = plan match {
    case write: Write =>
      val names = fields.map(_.name)
      val analysis = new PropertyAnalysis.Analysis(write, Map.empty)
      val key = uniqueKey(analysis, names)
      names.zip(analysis.columns(names)).zip(fields).map { case ((name, state), field) =>
        name -> OfField(state.notNull == NullabilityFact.Proven, constraintsOf(state, field) ++ key.filter(_.head == name).map(uniqueOf))
      }.toMap
    case _ => Map.empty
  }

  /** The fields that by design tell the rows written apart, in the output's order; not more of them than make a key. */
  private def uniqueKey(analysis: PropertyAnalysis.Analysis, names: List[String]): Option[List[String]] =
    analysis.uniqueKey(names).map(key => names.filter(key)).filter(k => k.nonEmpty && k.size <= MostKeyFields)
  private val MostKeyFields = 5

  private def uniqueOf(key: List[String]): FieldConstraint =
    FieldConstraint(FieldConstraintType.Unique, if (key.size == 1) Map.empty else Map("with" -> key.tail.asJava))

  /** The one constraint that says the most (the values, else the range, else the pattern, else the length), and the values kept out that it
    * does not rule out itself. None for a column that is always null, or that no row can reach. */
  private def constraintsOf(state: ColumnPropertyState, field: Field): List[FieldConstraint] =
    if (state.notNull == NullabilityFact.Refuted || state.values.exists(_.isEmpty)) Nil
    else within(state, field).toList ++ keptOut(state)

  private def keptOut(state: ColumnPropertyState): Option[FieldConstraint] = {
    val otherwise = state.copy(excluded = Set.empty)
    val left = if (state.values.isDefined) Set.empty[Any] else state.excluded.filterNot(otherwise.rulesOut)
    if (left.isEmpty || left.size > MostValues || left.exists(plain(_).isEmpty)) None
    else Some(FieldConstraint(FieldConstraintType.NoneOf, Map("values" -> left.toList.sortBy(sortKey).flatMap(plain).asJava)))
  }

  private def within(state: ColumnPropertyState, field: Field): Option[FieldConstraint] =
    state.values match {
      case Some(values) if values == Set[Any](true, false) => None
      case Some(values) if values.size <= MostValues && values.forall(plain(_).isDefined) =>
        val spelt = values.toList.sortBy(sortKey).flatMap(plain)
        Some(if (spelt.size == 1) FieldConstraint(FieldConstraintType.Equals, Map("value" -> spelt.head)) else FieldConstraint(FieldConstraintType.OneOf, Map("values" -> spelt.asJava)))
      case _                                              => ranged(state, field).orElse(dated(state, field)).orElse(matched(state)).orElse(measured(state))
    }

  private def ranged(state: ColumnPropertyState, field: Field): Option[FieldConstraint] =
    state.range.flatMap(r => rangeOf(if (StaticDataQualityVerifier.isIntegral(field)) r.ofIntegers else r)(plain))

  private def dated(state: ColumnPropertyState, field: Field): Option[FieldConstraint] =
    state.dates.filter(_ => field.fieldType.equalsIgnoreCase("date")).flatMap(rangeOf(_)(day => Some(ConstantValues.dateOf(day))))

  private def rangeOf(r: Property.Range)(spelt: BigDecimal => Option[Any]): Option[FieldConstraint] = {
    val bounds = Bounds.of(r).flatMap { case (name, bound) => spelt(bound).map(name -> _) }
    if (r.isEmpty || bounds.isEmpty) None else Some(FieldConstraint(FieldConstraintType.Range, bounds.toMap))
  }

  private def matched(state: ColumnPropertyState): Option[FieldConstraint] =
    state.patterns.toList.sorted.headOption.map(p => FieldConstraint(FieldConstraintType.Pattern, Map("regex" -> p)))

  private def measured(state: ColumnPropertyState): Option[FieldConstraint] = state.length.flatMap { l =>
    val bounds = List("exact" -> l.exact, "min" -> l.min.filter(_ > 0), "max" -> l.max).collect { case (name, Some(n)) => name -> (n: Any) }
    val possible = l.min.forall(min => l.max.forall(min <= _))
    if (bounds.isEmpty || !possible) None else Some(FieldConstraint(FieldConstraintType.Length, bounds.toMap))
  }

  /** A constant as a contract's parser gives it back, in the boxed types it uses; `None` for a number no `double` spells. */
  private def plain(value: Any): Option[Any] = value match {
    case n: BigDecimal if n.isValidLong     => Some(Long.box(n.toLongExact))
    case n: BigDecimal if n.isDecimalDouble => Some(Double.box(n.toDouble))
    case _: BigDecimal                      => None
    case other                              => Some(other)
  }

  private def sortKey(value: Any): (BigDecimal, String) = value match {
    case n: BigDecimal => (n, "")
    case other         => (BigDecimal(0), other.toString)
  }

  private val Order = List("value", "values", "exact", "min", "max", "gte", "gt", "lte", "lt", "regex", "with")

  /** `constraint` on one line, to paste into a contract. */
  def asYaml(constraint: FieldConstraint): String =
    (s"type: ${constraint.constraintType}" :: Order.flatMap(k => constraint.properties.get(k).map(v => s"$k: ${scalar(v)}"))).mkString("{ ", ", ", " }")

  private val Bare = "[A-Za-z_][A-Za-z0-9_-]*".r.pattern
  /** What YAML would read as something other than the text it is. */
  private val Words = Set("true", "false", "yes", "no", "on", "off", "null", "y", "n")

  private def scalar(value: Any): String = value match {
    case items: java.util.List[_]                                                                                  => items.asScala.map(scalar(_)).mkString("[", ", ", "]")
    case s: String if !Bare.matcher(s).matches || Words(s.toLowerCase(java.util.Locale.ROOT)) => quoted(s)
    case other                                                                                           => other.toString
  }

  /** Double-quoted, the one YAML style that can hold a line break or a control character on one line. */
  private def quoted(s: String): String = s.map {
    case '"'                                    => "\\\""
    case '\\'                                   => "\\\\"
    case c if Character.isISOControl(c) || c == '\u2028' || c == '\u2029' => f"\\u${c.toInt}%04x"
    case c                                      => c.toString
  }.mkString("\"", "", "\"")
}
