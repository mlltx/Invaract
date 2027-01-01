// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.InterpretedFieldConstraint
import com.invaract.contract.InterpretedFieldConstraint._
import com.invaract.ir.{ColumnPropertyState, ConstantValues, NullabilityFact, Property}

/** Why a static data-quality verdict is what it is, in words: what the job's code lets a column hold (`DataQualityCheckResult.reason`).
  *
  * It shows a constant of the job's as a refusal does (`VerificationPipeline.shownLiteral`): a number or true/false as written, a text only
  * when the contract's own rule names it, and nothing of a column the contract classifies. */
private[verification] object Evidence {

  /** @param rule what the contract declares; none for `NOT NULL`, and for a constraint that is not checked, of which nothing is said
    * @param bad  the constants the job writes that it does not allow */
  def of(result: DataQualityCheckResult, state: ColumnPropertyState, rule: Option[InterpretedFieldConstraint], bad: Set[Any], classified: Boolean): Option[String] = {
    val public = rule.fold(Set.empty[Any])(named).map(ConstantValues.canonical)
    def shown(value: Any): String = value match {
      case _ if classified                    => "a hidden value"
      case n: BigDecimal                      => number(n)
      case b: Boolean                         => b.toString
      case other if public(other)             => other.toString
      case s: String                          => s"a hidden text of ${ConstantValues.lengthOf(s)} characters"
      case _                                  => "a hidden value"
    }
    def listed(values: Set[Any]): String = values.toList.map(shown).distinct.sorted.mkString(", ")

    import DataQualityVerdict._
    (rule, result.verdict) match {
      case (None, _) if result.constraint != StaticDataQualityVerifier.NotNull => None
      case (None, Guaranteed)    => Some("no row the job writes leaves it null")
      case (None, Violated)      => Some("it is null in every row")
      case (None, NotGuaranteed) => Some("it can be null")
      case (Some(r), _) if state.notNull == NullabilityFact.Refuted && !r.isInstanceOf[FieldRange] => Some("it is null in every row, and a null breaks no rule")
      case (_, NotStaticallyVerifiable)             => Some("it comes from something Invaract does not look inside, such as a UDF")
      case (Some(_: Unique), Guaranteed)            => Some("the job writes one row for each")
      case (Some(_: Unique), _)                     => Some("the job can write more than one row with the same value")
      case (Some(_: FieldRange), Guaranteed)        => Some("the job compares the two fields, works one out from the other, or keeps their ranges apart")
      case (Some(_: FieldRange), Violated)          => Some("the ranges of the two fields rule it out")
      case (Some(_: FieldRange), _)                 => Some("nothing in the job relates the two fields")
      case (_, Violated) if bad.nonEmpty            => Some(s"the job writes ${listed(bad)}")
      case (Some(_: NoneOf), Guaranteed) if state.values.isEmpty => Some(s"the job keeps out ${listed(public)}")
      case _                                        => Some(holds(state, listed, public, classified).fold("nothing in the job limits its values")(h => s"the job lets it hold only $h"))
    }
  }

  /** The constants a rule lists, which the contract already shows. */
  private def named(rule: InterpretedFieldConstraint): Set[Any] = rule match {
    case Equals(value, _)  => Set(value)
    case OneOf(values, _)  => values
    case NoneOf(values, _) => values
    case Pattern(regex)    => Set(regex)
    case _                 => Set.empty
  }

  /** A number as people write it: `0`, not the `0.00` a decimal column's filter compares with. */
  private def number(n: BigDecimal): String = n.bigDecimal.stripTrailingZeros.toPlainString

  /** What a column's values are within: the values themselves, else a range, else a length. */
  private def holds(state: ColumnPropertyState, listed: Set[Any] => String, public: Set[Any], classified: Boolean): Option[String] =
    state.values.filter(_.nonEmpty) match {
      case Some(values) => Some(if (values.size > 1) s"one of: ${listed(values)}" else listed(values))
      case None         =>
        val range = state.range.filter(_ != Property.Range()).map(r => if (classified) "a hidden range" else s"values ${Bounds.describe(Bounds.of(r), number)}")
        val length = state.length.filter(_ != Property.Length()).map(l => s"texts of ${StaticDataQualityVerifier.describeLength(l)}")
        val dates = state.dates.filter(_ != Property.Range()).map(r => if (classified) "a hidden range of dates" else s"dates ${Bounds.describe(Bounds.of(r), ConstantValues.dateOf)}")
        // the expression is the job's own, and shown only where the rule names it
        val pattern = if (state.patterns.isEmpty) None else Some(if (!classified && state.patterns.exists(public)) "texts that match the pattern" else "texts that match a pattern of its own")
        range.orElse(dates).orElse(pattern).orElse(length)
    }
}
