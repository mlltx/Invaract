// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, Field, FieldConstraint, FieldConstraintType}
import com.invaract.ir.{ColumnPropertyState, ColumnRef, NullabilityFact, Plan, Property, PropertyAnalysis, Write}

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

  /** `draft` with the rules `plan` guarantees declared on its outputs' top-level fields, for a dry run. */
  def declaredIn(draft: Contract, plan: Plan): Contract =
    draft.copy(outputs = draft.outputs.map { output =>
      val found = of(plan, output.schema.fields)
      output.copy(schema = output.schema.copy(fields = output.schema.fields.map { f =>
        found.get(f.name).fold(f)(g => f.copy(nullable = f.nullable && !g.neverNull, constraints = g.constraints))
      }))
    })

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
                 (if (classified(field.name)) Nil else rules.constraints.filterNot(c => alreadyRuled(field, c)).map(asYaml))
    } yield GuaranteedRule(field.name, rule)
  }

  /** A declared set of values rules a column's range and length too. */
  private def alreadyRuled(field: Field, found: FieldConstraint): Boolean = {
    val declared = field.constraints.map(_.constraintType).toSet
    declared(FieldConstraintType.Equals) || declared(FieldConstraintType.OneOf) || declared(found.constraintType)
  }

  def of(plan: Plan, fields: List[Field]): Map[String, OfField] = plan match {
    case write: Write =>
      val names = fields.map(_.name)
      names.zip(PropertyAnalysis.analyzeColumns(write, names, Map.empty[ColumnRef, ColumnPropertyState])).zip(fields).map { case ((name, state), field) =>
        name -> OfField(state.notNull == NullabilityFact.Proven, constraintsOf(state, field).toList)
      }.toMap
    case _ => Map.empty
  }

  /** The one constraint that says the most: the values, else the range, else the length. None for a column that is always null, or that no
    * row can reach. */
  private def constraintsOf(state: ColumnPropertyState, field: Field): Option[FieldConstraint] =
    if (state.notNull == NullabilityFact.Refuted) None
    else state.values match {
      case Some(values) if values.isEmpty                 => None
      case Some(values) if values == Set[Any](true, false) => None
      case Some(values) if values.size <= MostValues && values.forall(plain(_).isDefined) =>
        val spelt = values.toList.sortBy(sortKey).flatMap(plain)
        Some(if (spelt.size == 1) FieldConstraint(FieldConstraintType.Equals, Map("value" -> spelt.head)) else FieldConstraint(FieldConstraintType.OneOf, Map("values" -> spelt.asJava)))
      case _                                              => ranged(state, field).orElse(measured(state))
    }

  private def ranged(state: ColumnPropertyState, field: Field): Option[FieldConstraint] =
    state.range.map(r => if (StaticDataQualityVerifier.isIntegral(field)) r.ofIntegers else r).filterNot(_.isEmpty).flatMap { r =>
      val bounds = List("gte" -> r.gte, "gt" -> r.gt, "lte" -> r.lte, "lt" -> r.lt).collect { case (name, Some(v)) => name -> plain(v) }
        .collect { case (name, Some(v)) => name -> v }
      if (bounds.isEmpty) None else Some(FieldConstraint(FieldConstraintType.Range, bounds.toMap))
    }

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

  private val Order = List("value", "values", "exact", "min", "max", "gte", "gt", "lte", "lt")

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
