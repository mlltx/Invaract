// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import java.util.Locale

/** A single statically-provable value-domain fact about a column — the
  * closed vocabulary `PropertyAnalysis` reasons about. See
  * docs/STATIC_DATA_QUALITY_VERIFICATION.md §2.2 for the full design
  * rationale; this is deliberately small and closed, not a general
  * constraint language a caller can extend.
  */
sealed trait Property
object Property {

  /** `EqualsConstant` is not modeled as a one-element `OneOf` so that
    * "equals a constant" — a common, simply-stated rule — has its own
    * direct, unambiguous representation.
    */
  case class EqualsConstant(value: Any, literalType: String) extends Property

  case class OneOf(values: Set[Any], literalType: String) extends Property

  /** A string-valued column's length: either an `exact` value, or an
    * inclusive `min`/`max` envelope — mirrors `Range`'s shape but
    * simpler, since a length is always a non-negative integer with no
    * exclusive-bound variant to carry. At most one of `exact` or
    * `min`/`max` is ever populated on one `Length` — normalized at
    * construction, the same discipline `Range` follows for `gte`/`gt`
    * and `lte`/`lt`. Unlike the contract-facing
    * `InterpretedFieldConstraint.Length` (which does reject `min > max`
    * as a malformed, human-authored constraint), this type deliberately
    * does *not* require `min <= max`: combining two real, simultaneously-
    * true facts via `tighten` can legitimately produce a self-
    * contradictory (empty) envelope — the same "a filter that can never
    * pass" case `Range.tighten` already tolerates rather than crashing
    * on, per its own doc. See docs/STATIC_DATA_QUALITY_VERIFICATION.md
    * §3.9.
    */
  case class Length(exact: Option[Int] = None, min: Option[Int] = None, max: Option[Int] = None) {
    require(exact.isEmpty || (min.isEmpty && max.isEmpty), "Length: exact may not be combined with min/max")

    private def bounds: (Option[Int], Option[Int]) = if (exact.isDefined) (exact, exact) else (min, max)

    /** The shortest and the longest length allowed. */
    def shortest: Option[Int] = bounds._1
    def longest: Option[Int] = bounds._2

    /** Whether a text of `length` characters is allowed. */
    def contains(length: Int): Boolean = shortest.forall(length >= _) && longest.forall(length <= _)

    /** The same lengths, `exact` when only one is allowed. */
    private[ir] def normalized: Length = Length.fromBounds(shortest, longest)

    /** The length of two texts one after the other. */
    private[ir] def plus(other: Length): Length =
      Length.fromBounds(for (a <- shortest; b <- other.shortest) yield a + b, for (a <- longest; b <- other.longest) yield a + b)

    /** The tightest length envelope consistent with both `this` and
      * `other` holding simultaneously — the same "AND of two
      * simultaneously-true facts" role `Range.tighten` plays.
      */
    def tighten(other: Length): Length = {
      val (lo1, hi1) = bounds
      val (lo2, hi2) = other.bounds
      val lo = List(lo1, lo2).flatten.reduceOption(_ max _)
      val hi = List(hi1, hi2).flatten.reduceOption(_ min _)
      Length.fromBounds(lo, hi)
    }

    /** The loosest length envelope that still covers both `this` and
      * `other` — the same "either branch could be where the real value
      * came from" role `Range.widen` plays. `None` on either side of
      * either operand wins, matching `Range.widen`'s "we no longer know
      * a bound holds when even one branch doesn't guarantee it."
      */
    def widen(other: Length): Length = {
      val (lo1, hi1) = bounds
      val (lo2, hi2) = other.bounds
      val lo = for { a <- lo1; b <- lo2 } yield a min b
      val hi = for { a <- hi1; b <- hi2 } yield a max b
      Length.fromBounds(lo, hi)
    }
  }
  object Length {
    private def fromBounds(lo: Option[Int], hi: Option[Int]): Length =
      if (lo.isDefined && lo == hi) Length(exact = lo) else Length(min = lo, max = hi)
  }

  /** A numeric bound. At most one of `gte`/`gt`, and at most one of
    * `lte`/`lt`, is ever populated on one `Range` — normalized at
    * construction, not left to callers to keep consistent.
    */
  case class Range(
    gte: Option[BigDecimal] = None,
    gt: Option[BigDecimal] = None,
    lte: Option[BigDecimal] = None,
    lt: Option[BigDecimal] = None
  ) {
    require(gte.isEmpty || gt.isEmpty, "Range: at most one of gte/gt may be set")
    require(lte.isEmpty || lt.isEmpty, "Range: at most one of lte/lt may be set")

    /** The range a negated value (`-x`) satisfies, given `x` satisfies
      * this range — swaps which side each bound constrains and negates
      * its value: `x >= a` becomes `-x <= -a`, `x <= b` becomes
      * `-x >= -b`, and so on for the exclusive variants.
      */
    def negate: Range = Range(gte = lte.map(-_), gt = lt.map(-_), lte = gte.map(-_), lt = gt.map(-_))

    /** The range `x + c` satisfies, given `x` satisfies this range. */
    def shift(c: BigDecimal): Range = Range(gte.map(_ + c), gt.map(_ + c), lte.map(_ + c), lt.map(_ + c))

    /** The range `x * k` satisfies, given `x` satisfies this range and
      * `k >= 0` (a negative `k` is handled by composing `negate` with a
      * scale by the positive magnitude instead — scaling by a negative
      * factor also flips which side each bound constrains, which this
      * method does not attempt on its own).
      */
    def scale(k: BigDecimal): Range = {
      require(k >= 0, "Range.scale: k must be non-negative; compose with negate for a negative factor")
      Range(gte.map(_ * k), gt.map(_ * k), lte.map(_ * k), lt.map(_ * k))
    }

    private def lower: Option[(BigDecimal, Boolean)] = gte.map((_, false)).orElse(gt.map((_, true)))
    private def upper: Option[(BigDecimal, Boolean)] = lte.map((_, false)).orElse(lt.map((_, true)))

    /** The smallest and the largest value the bounds name, whether or not they are allowed themselves. */
    def least: Option[BigDecimal] = lower.map(_._1)
    def greatest: Option[BigDecimal] = upper.map(_._1)

    /** Whether `value` is within the range. */
    def contains(value: BigDecimal): Boolean =
      gte.forall(value >= _) && gt.forall(value > _) && lte.forall(value <= _) && lt.forall(value < _)

    /** Whether no value is within the range (`> 5` and `< 3`; `>= 5` and `< 5`). */
    def isEmpty: Boolean = (lower, upper) match {
      case (Some((lo, loOpen)), Some((hi, hiOpen))) => lo > hi || (lo == hi && (loOpen || hiOpen))
      case _                                        => false
    }

    /** The one value within the range, if there is only one. */
    def only: Option[BigDecimal] = gte.filter(lte.contains)

    /** The range with each bound allowed: what is left of it once values have been rounded. */
    def inclusive: Range = Range(gte = least, lte = greatest)

    /** The range as whole numbers have it: `> 0` is `>= 1`, and `<= 4.5` is `<= 4`. */
    def ofIntegers: Range = {
      def up(v: BigDecimal) = v.setScale(0, BigDecimal.RoundingMode.CEILING)
      def down(v: BigDecimal) = v.setScale(0, BigDecimal.RoundingMode.FLOOR)
      Range(gte = gte.map(up).orElse(gt.map(down(_) + 1)), lte = lte.map(down).orElse(lt.map(up(_) - 1)))
    }

    /** The range `x + y` satisfies, given `x` satisfies this range and `y` the other. */
    def plus(other: Range): Range = {
      def sum(a: Option[(BigDecimal, Boolean)], b: Option[(BigDecimal, Boolean)]) =
        for ((x, xOpen) <- a; (y, yOpen) <- b) yield (x + y, xOpen || yOpen)
      rangeWithin(sum(lower, other.lower), sum(upper, other.upper))
    }

    /** The range `x * y` satisfies, given `x` satisfies this range and `y` the other: from the corners when all four bounds are
      * known, and otherwise only from the signs (two ranges on the same side of zero, or on opposite sides). */
    def times(other: Range): Range = (least, greatest, other.least, other.greatest) match {
      case (Some(a), Some(b), Some(c), Some(d)) =>
        val corners = List(a * c, a * d, b * c, b * d)
        Range(gte = Some(corners.min), lte = Some(corners.max))
      case (Some(a), _, Some(c), _) if a >= 0 && c >= 0 => Range(gte = Some(a * c))
      case (_, Some(b), _, Some(d)) if b <= 0 && d <= 0 => Range(gte = Some(b * d))
      case (Some(a), _, _, Some(d)) if a >= 0 && d <= 0 => Range(lte = Some(a * d))
      case (_, Some(b), Some(c), _) if b <= 0 && c >= 0 => Range(lte = Some(b * c))
      case _                                            => Range()
    }

    /** The tightest range consistent with both `this` and `other` holding
      * simultaneously — used when a `Filter`/`CASE` branch condition adds
      * a new bound on top of whatever was already known. Each side
      * independently keeps the tighter (larger lower / smaller upper)
      * bound, preferring the exclusive variant on a tie (`> 0` is
      * tighter than `>= 0`).
      */
    def tighten(other: Range): Range = {
      def tighterLower(a: Option[(BigDecimal, Boolean)], b: Option[(BigDecimal, Boolean)]): Option[(BigDecimal, Boolean)] =
        (a, b) match {
          case (None, x)          => x
          case (x, None)          => x
          case (Some(x), Some(y)) =>
            if (x._1 > y._1) Some(x)
            else if (y._1 > x._1) Some(y)
            else Some((x._1, x._2 || y._2)) // equal value: exclusive wins on a tie
        }
      def tighterUpper(a: Option[(BigDecimal, Boolean)], b: Option[(BigDecimal, Boolean)]): Option[(BigDecimal, Boolean)] =
        (a, b) match {
          case (None, x)          => x
          case (x, None)          => x
          case (Some(x), Some(y)) =>
            if (x._1 < y._1) Some(x)
            else if (y._1 < x._1) Some(y)
            else Some((x._1, x._2 || y._2))
        }
      rangeWithin(tighterLower(lower, other.lower), tighterUpper(upper, other.upper))
    }

    /** The loosest range that still covers both `this` and `other` — used
      * to combine `Union`/`CASE` branches, where the real value could come
      * from either. `None` (no bound) on either side wins, matching "we no
      * longer know a bound holds when even one branch doesn't guarantee
      * it."
      */
    def widen(other: Range): Range = {
      def looserLower(a: Option[(BigDecimal, Boolean)], b: Option[(BigDecimal, Boolean)]): Option[(BigDecimal, Boolean)] =
        (a, b) match {
          case (None, _) | (_, None) => None
          case (Some(x), Some(y))    =>
            if (x._1 < y._1) Some(x) else if (y._1 < x._1) Some(y) else Some((x._1, x._2 && y._2))
        }
      def looserUpper(a: Option[(BigDecimal, Boolean)], b: Option[(BigDecimal, Boolean)]): Option[(BigDecimal, Boolean)] =
        (a, b) match {
          case (None, _) | (_, None) => None
          case (Some(x), Some(y))    =>
            if (x._1 > y._1) Some(x) else if (y._1 > x._1) Some(y) else Some((x._1, x._2 && y._2))
        }
      rangeWithin(looserLower(lower, other.lower), looserUpper(upper, other.upper))
    }
  }

  /** The range with these bounds, each with whether it leaves its own value out. */
  private def rangeWithin(lower: Option[(BigDecimal, Boolean)], upper: Option[(BigDecimal, Boolean)]): Range =
    Range(
      gte = lower.filterNot(_._2).map(_._1),
      gt = lower.filter(_._2).map(_._1),
      lte = upper.filterNot(_._2).map(_._1),
      lt = upper.filter(_._2).map(_._1)
    )
}

/** Whether a column has been proven non-null, proven to always be null, or
  * neither — the same tri-state, metadata-only classification idiom
  * `com.invaract.fingerprint.NonDeterminism` already uses for a different
  * per-expression fact, generalized from `Option[Boolean]` to a named enum
  * here since "unknown" and "refuted" both matter for reporting, not just
  * for a single yes/no branch.
  */
sealed trait NullabilityFact
object NullabilityFact {
  case object Proven extends NullabilityFact
  case object Refuted extends NullabilityFact
  case object Unknown extends NullabilityFact
}

/** What is known of one column's values — the `PropertyAnalysis` counterpart to `Lineage`'s `Provenance`.
  *
  * Every fact but `notNull` is about the values that are not null, as a SQL `CHECK` is: a null breaks none of them. So a column
  * proven always null (`notNull` is `Refuted`) meets all of them, and a join that fills in nulls takes away `notNull` and nothing
  * else. `None` (or an empty set) means nothing is known, never that the fact is false.
  *
  * `equalsConstant`, `oneOf` and `range` are what a value must be within; what the column really holds may be less. `written` is the
  * opposite: constants the job's own code writes into the column, for some row. One of those breaking a contract's constraint is what
  * proves the constraint broken, where a wide `range` proves nothing either way.
  *
  * `unsupported` records whether resolution touched something with no trusted meaning (a `UDF`, an `UnknownExpression`, an aggregate
  * or window function not reasoned about) on the path to this column: what tells `NotStaticallyVerifiable` from `NotGuaranteed`.
  *
  * @param excluded values the column is known not to hold (`status <> 'DELETED'`).
  * @param dates    a date's bounds, in days since 1970-01-01.
  * @param patterns regular expressions every value has a match of.
  * @param keyWith  only of a column read, as its contract declares it: the other columns, each set of them, that with it tell the input's rows
  *                 apart (an empty set: it does by itself). `UniqueKeys` reads it; it says nothing of the column's values, and no step keeps it.
  */
case class ColumnPropertyState(
  notNull: NullabilityFact = NullabilityFact.Unknown,
  equalsConstant: Option[Property.EqualsConstant] = None,
  oneOf: Option[Property.OneOf] = None,
  range: Option[Property.Range] = None,
  unsupported: Boolean = false,
  // the parameters below were added later, each at the end (CLAUDE.md, "API Compatibility Requirement")
  length: Option[Property.Length] = None,
  written: Set[Any] = Set.empty,
  excluded: Set[Any] = Set.empty,
  dates: Option[Property.Range] = None,
  patterns: Set[String] = Set.empty,
  keyWith: Set[Set[String]] = Set.empty
) {

  /** The only values the column can hold, as `ConstantValues.canonical` spells them, when they are known. */
  def values: Option[Set[Any]] = {
    val declared = List(equalsConstant.map(e => Set(e.value)), oneOf.map(_.values)).flatten.map(_.map(ConstantValues.canonical))
    val known = if (declared.isEmpty) range.flatMap(_.only).map(v => Set[Any](v)) else Some(declared.reduce(_ intersect _))
    known.map(_.filterNot(excluded).filter(allowed))
  }

  private def allowed(value: Any): Boolean = value match {
    case n: BigDecimal => range.forall(_.contains(n))
    case s: String     => length.forall(_.contains(ConstantValues.lengthOf(s))) && dates.forall(d => ConstantValues.dayOf(s).forall(d.contains)) &&
                            patterns.forall(TextPatterns.matches(_, s))
    case _             => true
  }

  /** The same state with the range and the length its known values have. */
  private[ir] def withBoundsOfValues: ColumnPropertyState = values.filter(_.nonEmpty) match {
    case Some(vs) =>
      val numbers = vs.collect { case n: BigDecimal => n }
      val texts = vs.collect { case s: String => ConstantValues.lengthOf(s) }
      if (numbers.size == vs.size) copy(range = Some(Property.Range(gte = Some(numbers.min), lte = Some(numbers.max))))
      else if (vs.forall(_.isInstanceOf[String])) {
        val days = vs.collect { case s: String => ConstantValues.dayOf(s) }
        copy(
          length = Some(Property.Length(min = Some(texts.min), max = Some(texts.max)).normalized),
          dates = if (days.forall(_.isDefined)) Some(Property.Range(gte = Some(days.flatten.min), lte = Some(days.flatten.max))) else dates
        )
      }
      else this
    case None => this
  }

  /** Whether no row can have this state: a value is needed and none is allowed. */
  private[ir] def isImpossible: Boolean =
    notNull == NullabilityFact.Proven && (values.exists(_.isEmpty) || range.exists(_.isEmpty) || dates.exists(_.isEmpty))

  /** The state once nulls may have been put in, by a join with no matching row. */
  private[ir] def orNull: ColumnPropertyState = if (notNull == NullabilityFact.Proven) copy(notNull = NullabilityFact.Unknown) else this

  /** The state once rows may have been dropped: a constant the code writes may be in none of those left. */
  private[invaract] def ofSomeRows: ColumnPropertyState = if (written.isEmpty) this else copy(written = Set.empty)

  /** Combines `this` with a *newly established* fact, where both are
    * known to hold simultaneously (an `AND` of predicate conjuncts, or a
    * `Filter`'s condition layered on top of its input's already-known
    * state) — the narrowing direction: a bound only ever gets tighter, a
    * `NotNull` fact only ever gets more certain, never less. Two
    * genuinely contradictory facts (e.g. `Proven` meeting `Refuted`) are
    * a real, if rare, sign of dead code (a filter that can never pass);
    * `Refuted` wins in that case, the same "prefer the fact that would
    * change enforcement behavior" bias `Violated` gets elsewhere in this
    * design (see docs/STATIC_DATA_QUALITY_VERIFICATION.md §3.6).
    */
  def tightenWith(other: ColumnPropertyState): ColumnPropertyState = ColumnPropertyState(
    notNull = (notNull, other.notNull) match {
      case (NullabilityFact.Refuted, _) | (_, NullabilityFact.Refuted) => NullabilityFact.Refuted
      case (NullabilityFact.Proven, _) | (_, NullabilityFact.Proven)   => NullabilityFact.Proven
      case _                                                            => NullabilityFact.Unknown
    },
    equalsConstant = equalsConstant.orElse(other.equalsConstant),
    oneOf = (oneOf, other.oneOf) match {
      case (Some(a), Some(b)) =>
        val inB = b.values.map(ConstantValues.canonical)
        Some(Property.OneOf(a.values.filter(v => inB(ConstantValues.canonical(v))), a.literalType))
      case (a, b) => a.orElse(b)
    },
    range = (range, other.range) match {
      case (Some(a), Some(b)) => Some(a.tighten(b))
      case (a, b)              => a.orElse(b)
    },
    unsupported = unsupported || other.unsupported,
    length = (length, other.length) match {
      case (Some(a), Some(b)) => Some(a.tighten(b))
      case (a, b)              => a.orElse(b)
    },
    written = written ++ other.written,
    excluded = excluded ++ other.excluded,
    dates = (dates, other.dates) match {
      case (Some(a), Some(b)) => Some(a.tighten(b))
      case (a, b)              => a.orElse(b)
    },
    patterns = patterns ++ other.patterns,
    keyWith = keyWith ++ other.keyWith
  ).withBoundsOfValues

  /** Combines `this` with an *alternative* state — a different `Union`/
    * `CASE` branch that could equally be where the real value came from.
    * Unlike `tightenWith`, a fact only survives here if *both* sides
    * agree on it — the widening direction (see `Property.Range.widen`'s
    * own doc for the numeric case). A side that is always null has no
    * value to disagree with, so the other's facts stand.
    */
  def unionWith(other: ColumnPropertyState): ColumnPropertyState = (notNull, other.notNull) match {
    case (NullabilityFact.Refuted, NullabilityFact.Refuted) => copy(unsupported = unsupported || other.unsupported)
    case (NullabilityFact.Refuted, _)                       => other.orNull.copy(unsupported = unsupported || other.unsupported)
    case (_, NullabilityFact.Refuted)                       => orNull.copy(unsupported = unsupported || other.unsupported)
    case _                                                  =>
      def typeOf(s: ColumnPropertyState) = s.equalsConstant.map(_.literalType).orElse(s.oneOf.map(_.literalType)).getOrElse("decimal")
      ColumnPropertyState(
        notNull = if (notNull == NullabilityFact.Proven && other.notNull == NullabilityFact.Proven) NullabilityFact.Proven else NullabilityFact.Unknown,
        equalsConstant = equalsConstant.filter(a => other.equalsConstant.exists(b => ConstantValues.canonical(a.value) == ConstantValues.canonical(b.value))),
        oneOf = for (a <- values; b <- other.values) yield Property.OneOf(a ++ b, typeOf(this)),
        range = for (a <- range; b <- other.range) yield a.widen(b),
        unsupported = unsupported || other.unsupported,
        length = for (a <- length; b <- other.length) yield a.widen(b),
        written = written ++ other.written,
        excluded = excluded.filter(other.rulesOut) ++ other.excluded.filter(rulesOut),
        dates = for (a <- dates; b <- other.dates) yield a.widen(b),
        patterns = patterns.filter(other.allMatch) ++ other.patterns.filter(allMatch),
        keyWith = keyWith intersect other.keyWith
      )
  }

  /** Whether no value of the column is `value`, spelled as `ConstantValues.canonical` does. */
  private[invaract] def rulesOut(value: Any): Boolean = excluded(value) || values.exists(!_(value)) || !allowed(value)

  /** Whether every value of the column has a match of `pattern`. */
  private[invaract] def allMatch(pattern: String): Boolean =
    patterns(pattern) || values.exists(vs => vs.nonEmpty && vs.forall { case s: String => TextPatterns.matches(pattern, s); case _ => false })
}

object ColumnPropertyState {
  val Unknown: ColumnPropertyState = ColumnPropertyState()

  /** Nothing known, because of something this analysis has no rule for. */
  private[ir] val Unsupported: ColumnPropertyState = ColumnPropertyState(unsupported = true)

  def merge(states: Iterable[ColumnPropertyState]): ColumnPropertyState =
    states.foldLeft(ColumnPropertyState.Unknown)(_.tightenWith(_))

  def union(states: Iterable[ColumnPropertyState]): ColumnPropertyState = states.toList match {
    case Nil          => ColumnPropertyState.Unknown
    case head :: tail => tail.foldLeft(head)(_.unionWith(_))
  }
}

/** The `ir.Literal.literalType` names `PredicateFacts`/`PropertyAnalysis`
  * both treat as numeric, and the shared conversion to `BigDecimal` for
  * range arithmetic — kept in one place so the two modules can't drift
  * into disagreeing about which types are numeric (verification-core's
  * refusal messages show these values too).
  */
private[invaract] object NumericLiterals {
  val Types: Set[String] = Set("integer", "long", "short", "byte", "double", "float", "decimal")

  def isNumeric(literalType: String): Boolean = Types.contains(literalType.toLowerCase(Locale.ROOT))

  def toBigDecimal(value: Any): Option[BigDecimal] = value match {
    case null => None
    case _    => scala.util.Try(BigDecimal(value.toString)).toOption
  }
}
