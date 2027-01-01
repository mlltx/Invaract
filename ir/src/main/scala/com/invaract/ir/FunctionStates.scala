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

  /** Functions that are null when an argument is, and only then: `Strict` and `PredicateFacts.NullStrict` are each one half of that, and more. */
  private[ir] val NullAsItsArguments: Set[String] = Set("CONCAT", "REPLACE", "REVERSE", "INITCAP", "TRANSLATE", "REGEXP_REPLACE", "REGEXP_EXTRACT", "DATE_FORMAT",
    "LIKE", "RLIKE", "CONTAINS", "STARTSWITH", "ENDSWITH", "YEAR", "QUARTER", "MONTH", "DAY", "DAYOFWEEK", "DAYOFYEAR", "HOUR", "MINUTE", "SECOND",
    "DATE_ADD", "DATE_SUB", "DATEDIFF", "LAST_DAY", "BASE64", "HEX")

  /** Functions that give null only for a null argument, and of whose values nothing else is said here. */
  private val Strict: Set[String] = NullAsItsArguments ++ Set("IN", "HASH", "XXHASH64")

  /** Functions that are never null. */
  private val NeverNull: Set[String] = Set("ISNULL", "ISNOTNULL", FunctionCatalog.CurrentDate.name, FunctionCatalog.CurrentTimestamp.name,
    FunctionCatalog.Uuid.name, FunctionCatalog.RowId.name, FunctionCatalog.Rand.name, FunctionCatalog.Randn.name, FunctionCatalog.PartitionId.name)

  /** Functions an engine writes as others: called with its replacement as its one argument (Spark's `nvl(a, b)` is `NVL(COALESCE(a, b))`). */
  private val Replaced: Set[String] = Set("NVL", "NVL2", "NULLIF", "LEFT", "RIGHT", "DECODE", "EXTRACT", "DATE_PART")

  /** What a function of a date, or a sign, can be, whatever its argument. */
  private val Within: Map[String, (Int, Int)] = Map("QUARTER" -> (1 -> 4), "MONTH" -> (1 -> 12), "WEEKOFYEAR" -> (1 -> 53), "DAY" -> (1 -> 31),
    "DAYOFWEEK" -> (1 -> 7), "WEEKDAY" -> (0 -> 6), "DAYOFYEAR" -> (1 -> 366), "HOUR" -> (0 -> 23), "MINUTE" -> (0 -> 59), "SECOND" -> (0 -> 59), "SIGN" -> (-1 -> 1))

  /** Where a row stands in its window, as a share of it. */
  private val Shares: Set[String] = Set("PERCENT_RANK", "CUME_DIST")

  private val AtLeastZero = Some(Property.Range(gte = Some(0)))
  private val Null = ColumnPropertyState(notNull = NullabilityFact.Refuted)

  /** One call: what is known of each argument, and what a function that is null only for a null argument then has. */
  private final class Call(val args: List[Expr], val states: List[State]) {
    val base: State = strict(states)
    def number(i: Int): Option[BigDecimal] = args.lift(i).flatMap(ConstantValues.of).collect { case n: BigDecimal => n }
    def range(r: Option[Property.Range]): State = base.copy(range = r)
    def dates(r: Option[Property.Range]): State = base.copy(dates = r)
    def length(l: Option[Property.Length]): State = base.copy(length = l)
    def exactly(n: Int): State = length(Some(Property.Length(exact = Some(n))))
    def atMost(n: Int): State = length(Some(Property.Length(max = Some(n))))
  }

  def of(function: String, args: List[Expr], states: List[State]): State = {
    val name = KnownCall.nameOf(function)
    val call = new Call(args, states)
    ofNumbers(name, call).orElse(ofDates(name, call)).orElse(ofText(name, call)).orElse(ofHash(name, call)).getOrElse(other(name, call))
  }

  private def ofNumbers(name: String, call: Call): Option[State] = (name, call.states) match {
    case ("GREATEST" | "LEAST", _ :: _) => Some(extremes(name, call))
    case ("ABS", List(x))              => Some(call.range(Some(x.range.fold(Property.Range(gte = Some(0)))(absolute))))
    case ("CEIL", List(x)) => Some(call.range(x.range.flatMap(rounded(_, RoundingMode.CEILING))))
    case ("FLOOR", List(x))            => Some(call.range(x.range.flatMap(rounded(_, RoundingMode.FLOOR))))
    case ("ROUND" | "BROUND", x :: _)  =>
      // rounding to tens can go below a bound; to decimals, not below one with no more of them
      val places = if (call.args.size == 1) Some(BigDecimal(0)) else call.number(1)
      Some(call.range(for (r <- x.range; p <- places if p >= 0; k <- keptAt(r, p.toInt)) yield k))
    case ("LENGTH", List(x)) =>
      Some(call.range(Some(x.length.fold(Property.Range(gte = Some(0)))(l => Property.Range(gte = Some(BigDecimal(l.shortest.getOrElse(0))), lte = l.longest.map(BigDecimal(_)))))))
    // the root of a negative number is NaN, which is above every number
    case ("SQRT", List(x))             => Some(call.range(x.range.filter(_.least.exists(_ >= 0)).flatMap(_ => AtLeastZero)))
    case ("EXP", List(_))              => Some(call.range(AtLeastZero))
    case ("POWER", List(x, _))         =>
      val even = call.number(1).exists(n => n.isWhole && n % 2 == 0)
      Some(call.range(if (even || x.range.exists(_.least.exists(_ >= 0))) AtLeastZero else None))
    // an array's; what the size of a null is depends on the engine's settings
    case ("SIZE", List(x))             => Some(ColumnPropertyState(notNull = x.notNull, range = Some(Property.Range(gte = Some(if (x.notNull == NullabilityFact.Proven) 0 else -1)))))
    case _ if Within.contains(name)    => Some(call.range(Some(Property.Range(gte = Some(Within(name)._1), lte = Some(Within(name)._2)))))
    case _ => None
  }

  private def ofDates(name: String, call: Call): Option[State] = (name, call.states) match {
    case ("DATE_ADD", x :: _ :: Nil)     => Some(call.dates(for (r <- x.dates; n <- call.number(1) if n.isValidInt) yield r.shift(n)))
    case ("DATE_SUB", x :: _ :: Nil)     => Some(call.dates(for (r <- x.dates; n <- call.number(1) if n.isValidInt) yield r.shift(-n)))
    case ("LAST_DAY", List(x))           => Some(call.dates(x.dates.map(r => Property.Range(gte = r.least, lte = r.greatest.map(_ + 30)))))
    case ("DATEDIFF", List(end, start))  => Some(call.range(for (e <- end.dates; s <- start.dates; days <- nonEmpty(e.plus(s.negate))) yield days))
    case ("YEAR", List(x))               =>
      def year(day: BigDecimal) = BigDecimal(java.time.LocalDate.ofEpochDay(day.toLong).getYear)
      Some(call.range(x.dates.map(_.ofIntegers).flatMap(r => nonEmpty(Property.Range(gte = r.gte.map(year), lte = r.lte.map(year))))))
    case _                               => None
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
    case ("LEFT" | "RIGHT", x :: _) if call.args.size == 2 =>
      Some((call.number(1).map(_.max(0).toInt).toList ++ x.length.flatMap(_.longest)).reduceOption(_ min _).fold(call.base)(call.atMost))
    case ("REVERSE", List(x))   => Some(call.length(x.length))
    case ("TRANSLATE", x :: _)  => Some(call.length(shrunk(x)))
    case (FunctionCatalog.Uuid.name, _) => Some(call.exactly(36).copy(notNull = NullabilityFact.Proven))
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
    case "SHA" => Some(call.exactly(40))
    // null for a size there is none of
    case "SHA2"         => Some(call.number(1).map(_.toInt).flatMap(Sha2Lengths.get).fold(call.base.orNull)(call.exactly))
    case _              => None
  }

  private val Sha2Lengths = Map(0 -> 64, 224 -> 56, 256 -> 64, 384 -> 96, 512 -> 128)
  private val Tried = Set("TRY_ADD", "TRY_SUBTRACT", "TRY_MULTIPLY", "TRY_DIVIDE")
  private val RowNumbers = Set("ROW_NUMBER", "RANK", "DENSE_RANK")

  private def other(name: String, call: Call): State = call.states match {
    case List(replacement) if Replaced(name) => replacement
    case states if name == "COALESCE"        => coalesced(states)
    // null where a cast would fail; what it does not fail on, it casts
    case List(x) if name == "TRY_CAST"       =>
      if (call.args.exists { case Cast(_, target, source) => ValueCasts.keepsValues(source, target); case _ => false }) x else x.orNull
    // null where the sum, and so on, would fail
    case List(x) if Tried(name)              => x.orNull
    case _ if RowNumbers(name)               => ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(1))))
    case _ if name == "NTILE"                => ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(1), lte = call.number(0))))
    case _ if Shares(name)                   => ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0), lte = Some(1))))
    case _ if name == FunctionCatalog.Rand.name => ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0), lt = Some(1))))
    // another row's value, or, where there is none, the default: null unless the job names one
    case (value :: _) if name == "LAG" || name == "LEAD" => value.ofSomeRows.unionWith(call.states.lift(2).getOrElse(Null))
    case (value :: _) if name == "NTH_VALUE" => value.ofSomeRows.orNull
    case _ if name == "TYPEDNULLLITERAL"     => Null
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

  private def extremes(name: String, call: Call): State = {
    val oriented: Property.Range => Property.Range = if (name == "GREATEST") identity else _.negate
    val numbers = extreme(call.states, call.base)(oriented)
    numbers.copy(dates = extreme(call.states.map(s => s.copy(range = s.dates)), call.base)(oriented).range)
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
    ColumnOrder.named(function) match {
      case "COUNT" =>
        val least = if (grouped && arg.notNull == NullabilityFact.Proven) 1 else 0
        ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(least))))
      case "COUNT_IF" | "APPROX_COUNT_DISTINCT" => ColumnPropertyState(notNull = NullabilityFact.Proven, range = Some(Property.Range(gte = Some(0))))
      case "COLLECT_LIST" | "COLLECT_SET" => ColumnPropertyState(notNull = NullabilityFact.Proven, unsupported = arg.unsupported)
      case "MIN" | "MAX" | "FIRST" | "LAST" | "ANY_VALUE" | "MODE" => some
      // the value beside the greatest (or least) of another column, which may be null in every row
      case "MAX_BY" | "MIN_BY" => some.orNull
      case "STDDEV" | "STDDEV_POP" | "VARIANCE" | "VAR_POP" => ColumnPropertyState(range = AtLeastZero, unsupported = arg.unsupported)
      case "AVG" | "MEDIAN" | "PERCENTILE" | "PERCENTILE_APPROX" => ColumnPropertyState(notNull = some.notNull, range = arg.range.map(_.inclusive), unsupported = arg.unsupported)
      case "SUM" =>
        // more of what is not negative is at least any one of them, and there is one unless the sum is null
        val range = arg.range.flatMap(r => nonEmpty(Property.Range(
          gte = r.gte.filter(_ >= 0), gt = r.gt.filter(_ >= 0), lte = r.lte.filter(_ <= 0), lt = r.lt.filter(_ <= 0))))
        ColumnPropertyState(notNull = some.notNull, range = range, unsupported = arg.unsupported)
      case "TRY_SUM" => aggregate("SUM", arg, grouped).orNull
      case "TRY_AVG" => aggregate("AVG", arg, grouped).orNull
      case _ => ColumnPropertyState.Unsupported
    }
  }
}
