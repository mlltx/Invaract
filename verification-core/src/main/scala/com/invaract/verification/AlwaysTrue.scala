// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.ir.{BooleanExpr, Cast, ColumnReference, Comparison, Expr, Literal}

import scala.util.Try

/** Whether a condition holds for every row whatever the data, so that `WHERE 1 = 1` filters nothing: decided from its constants
  * and how `AND`, `OR` and `NOT` combine them.
  *
  * Only ever says so when it is certain. A condition it cannot decide (a function call, arithmetic, a comparison with a column)
  * is not always true as far as it knows; nor is `id = id`, which leaves the rows whose `id` is null. */
private[invaract] object AlwaysTrue {

  def holds(condition: Expr): Boolean = truth(condition).contains(true)

  /** `Some(true)` or `Some(false)` when `expr` is that on every row, `None` when it depends on the row (or is null, or is not
    * something this decides). */
  private def truth(expr: Expr): Option[Boolean] = expr match {
    case Literal(value: Boolean, _)        => Some(value)
    case BooleanExpr("AND", operands)      => combine(operands, decisive = false)
    case BooleanExpr("OR", operands)       => combine(operands, decisive = true)
    case BooleanExpr("NOT", List(operand)) => truth(operand).map(!_)
    // null-safe: a column is the same as itself even where it is null
    case Comparison("<=>", ColumnReference(left), ColumnReference(right)) if left == right => Some(true)
    case Comparison(operator, left, right) => compare(operator, left, right)
    case _                                 => None
  }

  /** `AND` is false once one operand is, and `OR` true once one is (`decisive`), whatever the others; otherwise every operand
    * has to be known. */
  private def combine(operands: List[Expr], decisive: Boolean): Option[Boolean] = {
    val known = operands.map(truth)
    if (known.contains(Some(decisive))) Some(decisive) else if (known.forall(_.isDefined)) Some(!decisive) else None
  }

  private def compare(operator: String, left: Expr, right: Expr): Option[Boolean] =
    (number(left), number(right)) match {
      case (Some(l), Some(r)) => ordered(operator, l.compare(r))
      case _                  =>
        // text is only tested for equality: how two different texts order depends on the engine's collation
        (left, right) match {
          case (Literal(l: String, "string"), Literal(r: String, "string")) =>
            operator match {
              case "=" | "<=>" => Some(l == r)
              case "!="        => Some(l != r)
              case _           => None
            }
          case _ => None
        }
    }

  private def ordered(operator: String, order: Int): Option[Boolean] = operator match {
    case "=" | "<=>" => Some(order == 0)
    case "!="        => Some(order != 0)
    case "<"         => Some(order < 0)
    case "<="        => Some(order <= 0)
    case ">"         => Some(order > 0)
    case ">="        => Some(order >= 0)
    case _           => None
  }

  /** A numeric constant's value, through the casts an engine adds to compare two numeric types (`1 = 1.0`), where the type cast
    * to holds that value exactly. */
  private def number(expr: Expr): Option[BigDecimal] = expr match {
    // read as text, since an engine has number classes of its own (Spark's Decimal); NaN and the infinities are not a BigDecimal
    case Literal(value, literalType) if NumericTypes.contains(literalType) => Try(BigDecimal(String.valueOf(value))).toOption
    case Cast(inner, target) => number(inner).filter(holds(target, _))
    case _                   => None
  }

  private val NumericTypes = Set("byte", "short", "integer", "long", "float", "double", "decimal")

  private val DecimalType = """decimal\((\d+),\s*(\d+)\)""".r

  private def holds(targetType: String, value: BigDecimal): Boolean = targetType match {
    case "int" | "double" => value.isValidInt
    case "bigint"         => value.isValidLong
    case DecimalType(precision, scale) =>
      val plain = value.bigDecimal.stripTrailingZeros
      plain.scale <= scale.toInt && plain.precision - plain.scale <= precision.toInt - scale.toInt
    case _ => false
  }
}
