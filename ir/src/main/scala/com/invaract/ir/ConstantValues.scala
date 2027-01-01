// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import java.time.{Instant, LocalDate, ZoneOffset}
import java.util.Locale
import scala.math.BigDecimal.RoundingMode
import scala.util.Try

/** A column's type as far as numbers go: what `ValueCasts` needs to know of one. */
private[ir] sealed trait NumericType {

  /** Whether every value of this type is one of `other`'s too, unchanged. */
  def fitsIn(other: NumericType): Boolean = (this, other) match {
    case (NumericType.Integral(a), NumericType.Integral(b))           => a <= b
    case (NumericType.Integral(a), NumericType.Floating(b))           => a <= b
    case (NumericType.Integral(a), NumericType.Decimal(p, s))         => a <= p - s
    case (NumericType.Decimal(p, s), NumericType.Decimal(p2, s2))     => s <= s2 && p - s <= p2 - s2
    // a double tells any two decimals of 15 digits apart, and orders them as they are
    case (NumericType.Decimal(p, _), NumericType.Floating(b))         => p <= b
    case (NumericType.Floating(a), NumericType.Floating(b))           => a == b
    case _                                                            => false
  }
}
private[ir] object NumericType {

  /** @param digits how many decimal digits its largest value has */
  final case class Integral(digits: Int) extends NumericType {
    def largest: BigDecimal = digits match {
      case 3  => BigDecimal(Byte.MaxValue.toInt)
      case 5  => BigDecimal(Short.MaxValue.toInt)
      case 10 => BigDecimal(Int.MaxValue)
      case _  => BigDecimal(Long.MaxValue)
    }
  }

  /** @param digits how many decimal digits any number may have and still be told from its neighbours */
  final case class Floating(digits: Int) extends NumericType
  final case class Decimal(precision: Int, scale: Int) extends NumericType

  private val DecimalOf = """decimal\((\d+),\s*(-?\d+)\)""".r

  def parse(name: String): Option[NumericType] = name.toLowerCase(Locale.ROOT) match {
    case "tinyint" | "byte"  => Some(Integral(3))
    case "smallint" | "short" => Some(Integral(5))
    case "int" | "integer"   => Some(Integral(10))
    case "bigint" | "long"   => Some(Integral(19))
    case "float"             => Some(Floating(6))
    case "double"            => Some(Floating(15))
    case DecimalOf(p, s)     => Some(Decimal(p.toInt, s.toInt))
    case _                   => None
  }
}

/** Constants as the analysis of values compares them. */
private[invaract] object ConstantValues {

  /** `value` spelled one way: every number a `BigDecimal` (5, 5L and 5.00 are one value), a date its ISO form. A contract's
    * constants and a job's come from different parsers, so nothing else makes them comparable. */
  def canonical(value: Any): Any = value match {
    case n: BigDecimal      => n
    case n: Number          => NumericLiterals.toBigDecimal(n).getOrElse(n)
    // YAML reads an unquoted 2024-01-31 as a date
    case d: java.util.Date  => Instant.ofEpochMilli(d.getTime).atZone(ZoneOffset.UTC).toLocalDate.toString
    case other              => other
  }

  /** A literal's value in that spelling; `None` for a type whose values are not compared (a timestamp depends on a time zone, a
    * binary or nested value has no such form). */
  def ofLiteral(value: Any, literalType: String): Option[Any] = literalType.toLowerCase(Locale.ROOT) match {
    case t if NumericLiterals.isNumeric(t) => NumericLiterals.toBigDecimal(value)
    case "string"                          => Some(value).collect { case s: String => s }
    case "boolean"                         => Some(value).collect { case b: Boolean => b }
    case "date"                            => value match {
      case days: Int => Try(LocalDate.ofEpochDay(days.toLong).toString).toOption
      case _         => None
    }
    case _ => None
  }

  /** The day an ISO date is, counted from 1970-01-01, as `ColumnPropertyState.dates` has it; `None` for any other text. */
  def dayOf(text: String): Option[BigDecimal] =
    if (IsoDate.matcher(text).matches()) Try(dayNumber(LocalDate.parse(text))).toOption else None

  def dayNumber(date: LocalDate): BigDecimal = BigDecimal(date.toEpochDay)

  /** The date that is day `number`, as a contract writes it. */
  def dateOf(number: BigDecimal): String = LocalDate.ofEpochDay(number.toLong).toString

  private val IsoDate = """\d{4}-\d{2}-\d{2}""".r.pattern
  private val MicrosInADay = 86400000000L

  /** The day `expr` is on every row, where it is a date rather than a text that looks like one. */
  private[ir] def dayIn(expr: Expr): Option[BigDecimal] = expr match {
    case Alias(_, inner)                                          => dayIn(inner)
    case Literal(_, t) if t.equalsIgnoreCase("date")              => of(expr).collect { case s: String => s }.flatMap(dayOf)
    case Cast(_, target, _) if target.equalsIgnoreCase("date")    => of(expr).collect { case s: String => s }.flatMap(dayOf)
    case _                                                        => None
  }

  /** How many characters `text` has, as SQL counts them. */
  def lengthOf(text: String): Int = text.codePointCount(0, text.length)

  /** The value `expr` has on every row: a literal, through the casts an engine puts on one to compare it with a column of another
    * type. */
  def of(expr: Expr): Option[Any] = expr match {
    case Literal(v, t)                 => if (v == null) None else ofLiteral(v, t)
    case Alias(_, inner)               => of(inner)
    case Arithmetic("NEGATE", List(e)) => of(e).collect { case n: BigDecimal => -n }
    case Cast(inner, target, _)        => of(inner).flatMap(ValueCasts.convert(_, target))
    // the days of `INTERVAL '30' DAY`, which is held in microseconds
    case Function("EXTRACTANSIINTERVALDAYS", List(Literal(micros: Long, _))) => Some(BigDecimal(micros / MicrosInADay))
    case _                             => None
  }
}

/** Regular expressions, as an engine's `RLIKE` reads them: a value has a match when any part of it does. */
private[invaract] object TextPatterns {
  private val compiled = new java.util.concurrent.ConcurrentHashMap[String, Option[java.util.regex.Pattern]]
  private val MostKept = 1000

  private def of(pattern: String): Option[java.util.regex.Pattern] = {
    if (compiled.size > MostKept) compiled.clear()
    compiled.computeIfAbsent(pattern, p => Try(java.util.regex.Pattern.compile(p)).toOption)
  }

  /** Whether `text` has a match; never for what is no regular expression. */
  def matches(pattern: String, text: String): Boolean =
    of(pattern).exists(p => try p.matcher(text).find() catch { case _: StackOverflowError => false })
}

/** What a cast does to a value, and to what is known of a column's values. */
private[ir] object ValueCasts {
  private val Number = """[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?""".r.pattern

  /** `value` cast to `targetType`, if this knows what that gives and it is not null. */
  def convert(value: Any, targetType: String): Option[Any] = (value, NumericType.parse(targetType)) match {
    case (n: BigDecimal, Some(t))                                 => number(n, t)
    case (s: String, Some(t)) if Number.matcher(s.trim).matches() => Try(BigDecimal(s.trim)).toOption.flatMap(number(_, t))
    case (s: String, None) => targetType.toLowerCase(Locale.ROOT) match {
      case "string"                                         => Some(s)
      case "date" if ConstantValues.dayOf(s).isDefined => Some(s)
      case _                                                => None
    }
    case (b: Boolean, None) if targetType.equalsIgnoreCase("boolean") => Some(b)
    case _                                                            => None
  }

  private def number(n: BigDecimal, target: NumericType): Option[BigDecimal] = target match {
    case t: NumericType.Integral =>
      val whole = n.setScale(0, RoundingMode.DOWN)
      if (whole.abs <= t.largest) Some(whole) else None
    case NumericType.Decimal(precision, scale) =>
      val rounded = n.setScale(scale, RoundingMode.HALF_UP)
      if (rounded.abs < BigDecimal(10).pow(precision - scale)) Some(rounded) else None
    case NumericType.Floating(6) => Try(BigDecimal(n.toFloat.toString)).toOption
    case _: NumericType.Floating => Try(BigDecimal(n.toDouble.toString)).toOption
  }

  /** Whether a cast keeps every value as it is, and in the same order: a condition on the cast column is then one on the column. */
  def keepsValues(source: Option[String], target: String): Boolean =
    source.exists(s => s.equalsIgnoreCase(target) || (for (a <- NumericType.parse(s); b <- NumericType.parse(target)) yield a.fitsIn(b)).contains(true))

  /** Whether a cast of a value that is not null is never null, in any of an engine's modes: not one that parses text, nor one into a
    * decimal too small. */
  private def neverNull(source: Option[String], target: String): Boolean =
    target.equalsIgnoreCase("string") || keepsValues(source, target) || source.exists { s =>
      (NumericType.parse(s), NumericType.parse(target)) match {
        case (Some(_), Some(_: NumericType.Decimal)) => false
        case (Some(_), Some(_))                      => true
        case _                                       => Set("date", "timestamp").subsetOf(Set(s, target).map(_.toLowerCase(Locale.ROOT)))
      }
    }

  /** What is known of a column once it is cast. */
  def cast(state: ColumnPropertyState, source: Option[String], target: String): ColumnPropertyState = {
    val keeps = keepsValues(source, target)
    // a cast can only make a constant null by failing on it, which `convert` says
    val constants = state.values.filter(_.nonEmpty).map(vs => vs.toList.map(convert(_, target)))
    val values = constants.filter(_.forall(_.isDefined)).map(_.flatten.toSet)
    val base = ColumnPropertyState(
      notNull = if (state.notNull != NullabilityFact.Proven || values.isDefined || neverNull(source, target)) state.notNull else NullabilityFact.Unknown,
      oneOf = values.map(Property.OneOf(_, target)),
      range = if (keeps) state.range else rangeOf(state.range, source.flatMap(NumericType.parse), NumericType.parse(target)),
      unsupported = state.unsupported,
      length = if (keeps) state.length else None,
      dates = if (keeps) state.dates else None,
      patterns = if (keeps) state.patterns else Set.empty,
      written = state.written.flatMap(convert(_, target)),
      excluded = if (keeps) state.excluded else Set.empty
    )
    base.withBoundsOfValues
  }

  /** The largest whole number each floating type has every smaller one of. */
  private def exactUpTo(t: NumericType.Floating): BigDecimal = if (t.digits == 6) BigDecimal(1L << 24) else BigDecimal(1L << 53)

  /** The range of a number cast to a type that may round it, which keeps the order of values: a bound stays one where the type has
    * that very number. One cast to an integer type too small for it wraps round, so there both bounds must fit it. */
  private def rangeOf(range: Option[Property.Range], source: Option[NumericType], target: Option[NumericType]): Option[Property.Range] =
    (range, source, target) match {
      case (Some(r), Some(_), Some(NumericType.Decimal(_, scale))) =>
        kept(r)(b => b.setScale(scale, RoundingMode.HALF_UP) == b)
      case (Some(r), Some(_), Some(t: NumericType.Floating)) =>
        kept(r)(b => b.isWhole && b.abs <= exactUpTo(t))
      case (Some(r), Some(_), Some(t: NumericType.Integral)) =>
        val bounds = List(r.least, r.greatest)
        if (bounds.forall(_.exists(_.abs <= t.largest))) Some(Property.Range(gte = r.least.map(whole), lte = r.greatest.map(whole))) else None
      case _ => None
    }

  private def whole(b: BigDecimal): BigDecimal = b.setScale(0, RoundingMode.DOWN)

  private def kept(r: Property.Range)(representable: BigDecimal => Boolean): Option[Property.Range] = {
    val rounded = Property.Range(gte = r.least.filter(representable), lte = r.greatest.filter(representable))
    if (rounded == Property.Range()) None else Some(rounded)
  }
}
