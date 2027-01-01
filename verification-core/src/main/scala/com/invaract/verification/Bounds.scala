// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.InterpretedFieldConstraint.{DateRange, FieldRange, Range}
import com.invaract.ir.Property

/** The bounds a range has, whatever it is of: each with the name a contract gives it (`gte`). */
private[verification] object Bounds {
  private def those[A](gte: Option[A], gt: Option[A], lte: Option[A], lt: Option[A]): List[(String, A)] =
    List("gte" -> gte, "gt" -> gt, "lte" -> lte, "lt" -> lt).collect { case (name, Some(bound)) => name -> bound }

  def of(r: Property.Range): List[(String, BigDecimal)] = those(r.gte, r.gt, r.lte, r.lt)
  def of(r: Range): List[(String, BigDecimal)] = those(r.gte, r.gt, r.lte, r.lt)
  def of(r: DateRange): List[(String, java.time.LocalDate)] = those(r.gte, r.gt, r.lte, r.lt)
  def of(r: FieldRange): List[(String, String)] = those(r.gte, r.gt, r.lte, r.lt)

  private val Signs = Map("gte" -> ">=", "gt" -> ">", "lte" -> "<=", "lt" -> "<")

  /** `>= 0 and < 100` */
  def describe[A](bounds: List[(String, A)], show: A => String = (a: A) => a.toString): String =
    bounds.map { case (name, bound) => s"${Signs(name)} ${show(bound)}" }.mkString(" and ")
}
