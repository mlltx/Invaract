// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import java.util.Locale
import scala.math.BigDecimal.RoundingMode

/** What `PropertyAnalysis` knows of the values a function gives, from what it knows of its arguments. A function that is not here gives no
  * fact, `notNull` included: many return null for arguments that are not (`to_date('x')`, `element_at`, `nullif`). */
private[ir] object FunctionStates {
  private type State = ColumnPropertyState

  /** Null only when an argument is. */
  def strict(args: List[State]): State = ColumnPropertyState(
    notNull = if (args.forall(_.notNull == NullabilityFact.Proven)) NullabilityFact.Proven else NullabilityFact.Unknown,
    unsupported = args.exists(_.unsupported)
  )

  /** Functions that give null only for a null argument, and of whose values nothing else is said here. */
  private val Strict: Set[String] = Set("CONCAT", "REPLACE", "REVERSE", "INITCAP", "TRANSLATE", "LIKE", "RLIKE", "CONTAINS", "STARTSWITH", "ENDSWITH", "IN",
    "YEAR", "QUARTER", "MONTH", "DAY", "DAYOFMONTH", "DAYOFWEEK", "DAYOFYEAR", "HOUR", "MINUTE", "SECOND", "DATE_ADD", "DATE_SUB", "DATEDIFF", "LAST_DAY",
    "HASH", "XXHASH64", "BASE64", "HEX")

  /** Functions that are never null. */
  private val NeverNull: Set[String] = Set("ISNULL", "ISNOTNULL", FunctionCatalog.CurrentDate.name, FunctionCatalog.CurrentTimestamp.name,
    FunctionCatalog.Uuid.name, FunctionCatalog.RowId.name, FunctionCatalog.Rand.name, FunctionCatalog.Randn.name, FunctionCatalog.PartitionId.name)

  /** Functions an engine writes as others: called with its replacement as its one argument (Spark's `nvl(a, b)` is `NVL(COALESCE(a, b))`). */
  private val Replaced: Set[String] = Set("NVL", "IFNULL", "NVL2", "NULLIF", "LEFT", "RIGHT")

  /** Window functions whose value is another row's, or missing at a window's edge. */
  private val OtherRows: Set[String] = Set("LAG", "LEAD", "NTH_VALUE")

  /** One call: what is known of each argument, and what a function that is null only for a null argument then has. */
  private final class Call(val args: List[Expr], val states: List[State]) {
    val base: State = strict(states)
    def number(i: Int): Option[BigDecimal] = args.lift(i).flatMap(ConstantValues.of).collect { case n: BigDecimal => n }
    def range(r: Option[Property.Range]): State = base.copy(range = r)
    def length(l: Option[Property.Length]): State = base.copy(length = l)
    def exactly(n: Int): State = length(Some(Property.Length(exact = Some(n))))
    def atMost(n: Int): State = length(Some(Property.Length(max = Some(n))))
  }

  def of(name: String, args: List[Expr], states: List[State]): State = {
    val call = new Call(args, states)
    ofNumbers(name, call).orElse(ofText(name, call)).orElse(ofHash(name, call)).getOrElse(other(name, call))
  }

  private def ofNumbers(name: String, call: Call): Option[State] = (name, call.states) match {
    case ("GREATEST", _ :: _)          => Some(extreme(call.states, call.base)(identity))
    case ("LEAST", _ :: _)             => Some(extreme(call.states, call.base)(_.negate))
    case ("ABS", List(x))              => Some(call.range(Some(x.range.fold(Property.Range(gte = Some(0)))(absolute))))
    case ("CEIL" | "CEILING", List(x)) => Some(call.range(x.range.flatMap(rounded(_, RoundingMode.CEILING))))
    case ("FLOOR", List(x))            => Some(call.range(x.range.flatMap(rounded(_, RoundingMode.FLOOR))))
    case ("ROUND" | "BROUND", x :: _)  =>
      // rounding to tens can go below a bound; to decimals, not below one with no more of them
      val places = if (call.args.size == 1) Some(BigDecimal(0)) else call.number(1)
      Some(call.range(for (r <- x.range; p <- places if p >= 0; k <- keptAt(r, p.toInt)) yield k))
    case ("LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH", List(x)) =>
      Some(call.range(x.length.map(l => Property.Range(gte = l.shortest.map(BigDecimal(_)), lte = l.longest.map(BigDecimal(_))))))
    case _ => None
  }

  private def ofText(name: String, call: Call): Option[State] = (name, call.states) match {
    case ("UPPER", List(x))                   => Some(mapped(x, _.toUpperCase(Locale.ROOT)).getOrElse(call.length(grown(x))))
    case ("LOWER", List(x))                   => Some(mapped(x, _.toLowerCase(Locale.ROOT)).getOrElse(call.length(grown(x))))
    case ("TRIM", List(x))                    => Some(mapped(x, _.replaceAll("^ +| +$", "")).getOrElse(call.length(shrunk(x))))
    case ("TRIM" | "LTRIM" | "RTRIM", x :: _) => Some(call.length(shrunk(x)))
    case ("SUBSTRING", x :: _)                =>
      // substring(x, from, count)
      val count = if (call.args.size == 3) call.number(2).map(_.max(0).toInt) else None
      val most = (count.toList ++ x.length.flatMap(_.longest)).reduceOption(_ min _)
      Some(most.fold(call.base)(call.atMost))
    case ("LPAD" | "RPAD", _) => call.number(1).map(_.max(0).toInt).map { size =>
      // with nothing to pad with, a short text stays short
      if (call.args.size == 2 || call.args.lift(2).flatMap(ConstantValues.of).exists(_ != "")) call.exactly(size) else call.atMost(size)
    }
    case ("CONCAT", _ :: _) => Some(call.length(call.states.map(_.length).reduce((a, b) => for (x <- a; y <- b) yield x.plus(y))))
    case _                  => None
  }

  /** How long a hash is, in hexadecimal. */
  private def ofHash(name: String, call: Call): Option[State] = name match {
    case "MD5"          => Some(call.exactly(32))
    case "SHA" | "SHA1" => Some(call.exactly(40))
    // null for a size there is none of
    case "SHA2"         => Some(call.number(1).map(_.toInt).flatMap(Sha2Lengths.get).fold(call.base.orNull)(call.exactly))
    case _              => None
  }

  private val Sha2Lengths = Map(0 -> 64, 224 -> 56, 256 -> 64, 384 -> 96, 512 -> 128)
  private val RowNumbers = Set("ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE")

  private def other(name: String, call: Call): State = call.states match {
    case List(replacement) if Replaced(name) => replacement
    case states if name == "COALESCE"        => coalesced(states)
    // null where a cast would fail; what it does not fail on, it casts
    case List(x) if name == "TRY_CAST"       =>
      if (call.args.exists { case Cast(_, target, source) => ValueCasts.keepsValues(source, target); case _ => false }) x else x.orNull
    case _ if RowNumbers(name)               => ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(1))))
    case _ if OtherRows(name)                => ColumnPropertyState.Unsupported
    case _ if NeverNull(name)                => call.base.copy(notNull = NullabilityFact.Proven)
    case _ if Strict(name)                   => call.base
    case _                                   => ColumnPropertyState(unsupported = call.base.unsupported)
  }

  /** The first argument that is not null: what is true of all of them up to the first that never is. */
  private def coalesced(states: List[State]): State = {
    val (before, from) = states.span(_.notNull != NullabilityFact.Proven)
    val state = ColumnPropertyState.union(before ++ from.take(1))
    if (from.isEmpty) state else state.copy(notNull = NullabilityFact.Proven)
  }

  /** `greatest(...)`, and `least(...)` as the greatest of the negated. Both leave out nulls: null only when every argument is. */
  private def extreme(states: List[State], base: State)(oriented: Property.Range => Property.Range): State = {
    val ranges = states.map(_.range.map(oriented))
    // at least any argument that is never left out, and at least the smallest of the others' bounds
    val sure = states.zip(ranges).collect { case (s, Some(r)) if s.notNull == NullabilityFact.Proven => r.least }.flatten
    val all = ranges.map(_.flatMap(_.least))
    val least = if (sure.nonEmpty) Some(sure.max) else if (all.forall(_.isDefined)) Some(all.flatten.min) else None
    val tops = ranges.map(_.flatMap(_.greatest))
    val greatest = if (tops.forall(_.isDefined)) Some(tops.flatten.max) else None
    base.copy(
      notNull = if (states.exists(_.notNull == NullabilityFact.Proven)) NullabilityFact.Proven else NullabilityFact.Unknown,
      range = if (least.isEmpty && greatest.isEmpty) None else Some(oriented(Property.Range(gte = least, lte = greatest)))
    )
  }

  private def absolute(r: Property.Range): Property.Range =
    if (r.least.exists(_ >= 0)) r
    else if (r.greatest.exists(_ <= 0)) r.negate
    else Property.Range(gte = Some(0), lte = for (a <- r.least; b <- r.greatest) yield a.abs max b.abs)

  private def rounded(r: Property.Range, mode: RoundingMode.Value): Option[Property.Range] =
    nonEmpty(Property.Range(gte = r.least.map(_.setScale(0, mode)), lte = r.greatest.map(_.setScale(0, mode))))

  private def keptAt(r: Property.Range, places: Int): Option[Property.Range] = {
    def kept(b: BigDecimal) = b.setScale(places, RoundingMode.HALF_UP) == b
    nonEmpty(Property.Range(gte = r.least.filter(kept), lte = r.greatest.filter(kept)))
  }

  private def nonEmpty(r: Property.Range): Option[Property.Range] = if (r == Property.Range()) None else Some(r)

  /** Known texts through `f`, where every one is plain ASCII: beyond it, an engine's case rules are its own. */
  private def mapped(x: State, f: String => String): Option[State] = {
    def ascii(v: Any) = v match { case s: String => s.forall(_ < 128); case _ => false }
    x.values.filter(vs => vs.nonEmpty && vs.forall(ascii) && x.written.forall(ascii)).map { vs =>
      def through(texts: Set[Any]): Set[Any] = texts.collect { case s: String => f(s) }
      ColumnPropertyState(notNull = x.notNull, oneOf = Some(Property.OneOf(through(vs), "string")), unsupported = x.unsupported, written = through(x.written))
        .withBoundsOfValues
    }
  }

  /** Changing case can lengthen a text, and never shortens one: upper-case ß is SS. */
  private def grown(x: State): Option[Property.Length] = x.length.flatMap(_.shortest).map(n => Property.Length(min = Some(n)))
  private def shrunk(x: State): Option[Property.Length] = x.length.flatMap(_.longest).map(n => Property.Length(max = Some(n)))

  /** An aggregate of `arg`. `grouped`: over a group, which has at least one row; the whole of an empty input has none, and gives null. */
  def aggregate(function: String, arg: State, grouped: Boolean): State = {
    val some = if (grouped) arg.ofSomeRows else arg.ofSomeRows.orNull
    // a parameter follows its name: FIRST[ignoreNulls=true]
    function.takeWhile(_ != '[') match {
      case "COUNT" =>
        val least = if (grouped && arg.notNull == NullabilityFact.Proven) 1 else 0
        ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(least))))
      case "COUNT_IF" | "APPROX_COUNT_DISTINCT" => ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0))))
      case "MIN" | "MAX" | "FIRST" | "LAST" | "ANY_VALUE" | "FIRST_VALUE" | "LAST_VALUE" | "MODE" => some
      case "AVG" | "MEAN" => ColumnPropertyState(notNull = some.notNull, range = arg.range.map(_.inclusive), unsupported = arg.unsupported)
      case "SUM" =>
        // more of what is not negative is at least any one of them, and there is one unless the sum is null
        val range = arg.range.flatMap(r => nonEmpty(Property.Range(
          gte = r.gte.filter(_ >= 0), gt = r.gt.filter(_ >= 0), lte = r.lte.filter(_ <= 0), lt = r.lt.filter(_ <= 0))))
        ColumnPropertyState(notNull = some.notNull, range = range, unsupported = arg.unsupported)
      case _ => ColumnPropertyState.Unsupported
    }
  }
}
