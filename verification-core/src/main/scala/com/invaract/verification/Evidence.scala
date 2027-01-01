// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.ir.{ColumnPropertyState, ConstantValues, NullabilityFact, Property}

/** Why a static data-quality verdict is what it is, in words: what the job's code lets a column hold (`DataQualityCheckResult.reason`).
  *
  * It shows a constant of the job's as a refusal does (`VerificationPipeline.shownLiteral`): a number or true/false as written, a text only
  * when the contract's own rule names it, and nothing of a column the contract classifies. */
private[verification] object Evidence {

  def of(result: DataQualityCheckResult, state: ColumnPropertyState, named: Set[Any], bad: Set[Any], compared: Boolean, classified: Boolean): Option[String] = {
    val public = named.map(ConstantValues.canonical)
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
    if (result.constraint.endsWith(StaticDataQualityVerifier.NotAConstraint)) None
    else if (result.constraint == "NOT NULL") Some(result.verdict match {
      case Guaranteed              => "no row the job writes leaves it null"
      case Violated                => "it is null in every row"
      case NotGuaranteed           => "it can be null"
      case NotStaticallyVerifiable => Opaque
    })
    else if (state.notNull == NullabilityFact.Refuted && !compared) Some("it is null in every row, and a null breaks no rule")
    else Some(result.verdict match {
      case NotStaticallyVerifiable => Opaque
      case _ if compared           => if (result.verdict == Guaranteed) "the job compares the two fields, or their ranges cannot cross" else
        if (result.verdict == Violated) "the ranges of the two fields rule it out" else "nothing in the job relates the two fields"
      case Violated if bad.nonEmpty => s"the job writes ${listed(bad)}"
      case _ => holds(state, listed, classified).fold("nothing in the job limits its values")(h => s"the job lets it hold only $h")
    })
  }

  /** A number as people write it: `0`, not the `0.00` a decimal column's filter compares with. */
  private def number(n: BigDecimal): String = n.bigDecimal.stripTrailingZeros.toPlainString

  private def bounds(r: Property.Range): String =
    List(">=" -> r.gte, ">" -> r.gt, "<=" -> r.lte, "<" -> r.lt).collect { case (op, Some(v)) => s"$op ${number(v)}" }.mkString(" and ")

  private val Opaque = "it comes from something Invaract does not look inside, such as a UDF"

  /** What a column's values are within: the values themselves, else a range, else a length. */
  private def holds(state: ColumnPropertyState, listed: Set[Any] => String, classified: Boolean): Option[String] =
    state.values.filter(_.nonEmpty) match {
      case Some(values) => Some(if (values.size > 1) s"one of: ${listed(values)}" else listed(values))
      case None         =>
        val range = state.range.filter(_ != Property.Range()).map(r => if (classified) "a hidden range" else s"values ${bounds(r)}")
        val length = state.length.filter(_ != Property.Length()).map(l => s"texts of ${StaticDataQualityVerifier.describeLength(l)}")
        range.orElse(length)
    }
}
