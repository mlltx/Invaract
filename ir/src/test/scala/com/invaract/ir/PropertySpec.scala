// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

/** Direct, low-level coverage of `Property.Range`'s arithmetic
  * (`negate`/`shift`/`scale`/`tighten`/`widen`) and `ColumnPropertyState`'s
  * combinators — exercised through `PropertyAnalysis` end-to-end in
  * `PropertyAnalysisSpec`, but the tie-breaking branches inside `tighten`/
  * `widen` specifically (two *competing* bounds on the same side, equal
  * values with differing inclusivity) need bounds picked so each branch's
  * outcome is actually distinguishable, which a whole-plan test tends not
  * to naturally exercise.
  */
class PropertySpec extends AnyFunSuite {

  // --- negate ------------------------------------------------------------------

  test("negate: gte becomes lte, sign flipped") {
    assert(Property.Range(gte = Some(5)).negate == Property.Range(lte = Some(-5)))
  }
  test("negate: gt becomes lt, sign flipped") {
    assert(Property.Range(gt = Some(5)).negate == Property.Range(lt = Some(-5)))
  }
  test("negate: lte becomes gte, sign flipped") {
    assert(Property.Range(lte = Some(5)).negate == Property.Range(gte = Some(-5)))
  }
  test("negate: lt becomes gt, sign flipped") {
    assert(Property.Range(lt = Some(5)).negate == Property.Range(gt = Some(-5)))
  }
  test("negate: both sides at once, and an absent bound stays absent") {
    assert(Property.Range(gte = Some(0), lte = Some(10)).negate == Property.Range(gte = Some(-10), lte = Some(0)))
    assert(Property.Range().negate == Property.Range())
  }

  // --- shift -------------------------------------------------------------------

  test("shift: a positive constant moves both bounds up") {
    assert(Property.Range(gte = Some(0), lte = Some(10)).shift(5) == Property.Range(gte = Some(5), lte = Some(15)))
  }
  test("shift: a negative constant moves both bounds down") {
    assert(Property.Range(gte = Some(0)).shift(-5) == Property.Range(gte = Some(-5)))
  }

  // --- scale -------------------------------------------------------------------

  test("scale: a positive factor scales both bounds") {
    assert(Property.Range(gte = Some(2), lte = Some(10)).scale(3) == Property.Range(gte = Some(6), lte = Some(30)))
  }
  test("scale: rejects a negative factor") {
    assertThrows[IllegalArgumentException](Property.Range(gte = Some(2)).scale(-1))
  }

  // --- tighten (AND: narrows toward the more restrictive side) -----------------

  test("tighten: one side has no lower bound, the other's is kept") {
    assert(Property.Range().tighten(Property.Range(gte = Some(5))) == Property.Range(gte = Some(5)))
    assert(Property.Range(gte = Some(5)).tighten(Property.Range()) == Property.Range(gte = Some(5)))
  }
  test("tighten: the larger (more restrictive) lower bound wins, on either side") {
    assert(Property.Range(gte = Some(0)).tighten(Property.Range(gte = Some(5))) == Property.Range(gte = Some(5)))
    assert(Property.Range(gte = Some(5)).tighten(Property.Range(gte = Some(0))) == Property.Range(gte = Some(5)))
  }
  test("tighten: the smaller (more restrictive) upper bound wins, on either side") {
    assert(Property.Range(lte = Some(10)).tighten(Property.Range(lte = Some(3))) == Property.Range(lte = Some(3)))
    assert(Property.Range(lte = Some(3)).tighten(Property.Range(lte = Some(10))) == Property.Range(lte = Some(3)))
  }
  test("tighten: an equal lower bound prefers the exclusive (>) variant") {
    assert(Property.Range(gte = Some(5)).tighten(Property.Range(gt = Some(5))) == Property.Range(gt = Some(5)))
    assert(Property.Range(gt = Some(5)).tighten(Property.Range(gte = Some(5))) == Property.Range(gt = Some(5)))
  }
  test("tighten: an equal upper bound prefers the exclusive (<) variant") {
    assert(Property.Range(lte = Some(5)).tighten(Property.Range(lt = Some(5))) == Property.Range(lt = Some(5)))
    assert(Property.Range(lt = Some(5)).tighten(Property.Range(lte = Some(5))) == Property.Range(lt = Some(5)))
  }
  test("tighten: equal, both-inclusive bounds stay inclusive") {
    assert(Property.Range(gte = Some(5)).tighten(Property.Range(gte = Some(5))) == Property.Range(gte = Some(5)))
    assert(Property.Range(lte = Some(5)).tighten(Property.Range(lte = Some(5))) == Property.Range(lte = Some(5)))
  }
  test("tighten: combines a lower bound from one side with an upper bound from the other") {
    assert(Property.Range(gte = Some(0)).tighten(Property.Range(lte = Some(100))) == Property.Range(gte = Some(0), lte = Some(100)))
  }

  // --- widen (union: loosens to cover both) -------------------------------------

  test("widen: either side missing a lower bound makes the result unbounded below") {
    assert(Property.Range(gte = Some(5)).widen(Property.Range()) == Property.Range())
    assert(Property.Range().widen(Property.Range(gte = Some(5))) == Property.Range())
  }
  test("widen: either side missing an upper bound makes the result unbounded above") {
    assert(Property.Range(lte = Some(5)).widen(Property.Range()) == Property.Range())
    assert(Property.Range().widen(Property.Range(lte = Some(5))) == Property.Range())
  }
  test("widen: the smaller (looser) lower bound wins, on either side") {
    assert(Property.Range(gte = Some(0)).widen(Property.Range(gte = Some(5))) == Property.Range(gte = Some(0)))
    assert(Property.Range(gte = Some(5)).widen(Property.Range(gte = Some(0))) == Property.Range(gte = Some(0)))
  }
  test("widen: the larger (looser) upper bound wins, on either side") {
    assert(Property.Range(lte = Some(3)).widen(Property.Range(lte = Some(10))) == Property.Range(lte = Some(10)))
    assert(Property.Range(lte = Some(10)).widen(Property.Range(lte = Some(3))) == Property.Range(lte = Some(10)))
  }
  test("widen: an equal lower bound with differing inclusivity prefers the inclusive (looser) variant") {
    assert(Property.Range(gte = Some(5)).widen(Property.Range(gt = Some(5))) == Property.Range(gte = Some(5)))
    assert(Property.Range(gt = Some(5)).widen(Property.Range(gte = Some(5))) == Property.Range(gte = Some(5)))
  }
  test("widen: an equal upper bound with differing inclusivity prefers the inclusive (looser) variant") {
    assert(Property.Range(lte = Some(5)).widen(Property.Range(lt = Some(5))) == Property.Range(lte = Some(5)))
    assert(Property.Range(lt = Some(5)).widen(Property.Range(lte = Some(5))) == Property.Range(lte = Some(5)))
  }
  test("widen: equal, both-exclusive bounds stay exclusive") {
    assert(Property.Range(gt = Some(5)).widen(Property.Range(gt = Some(5))) == Property.Range(gt = Some(5)))
    assert(Property.Range(lt = Some(5)).widen(Property.Range(lt = Some(5))) == Property.Range(lt = Some(5)))
  }

  // --- Range's own well-formedness guard ----------------------------------------

  test("Range construction rejects both gte and gt set at once") {
    assertThrows[IllegalArgumentException](Property.Range(gte = Some(1), gt = Some(2)))
  }
  test("Range construction rejects both lte and lt set at once") {
    assertThrows[IllegalArgumentException](Property.Range(lte = Some(1), lt = Some(2)))
  }

  // --- ColumnPropertyState.tightenWith / unionWith ------------------------------

  test("tightenWith: Refuted wins over Proven (a genuine contradiction)") {
    val a = ColumnPropertyState(notNull = NullabilityFact.Proven)
    val b = ColumnPropertyState(notNull = NullabilityFact.Refuted)
    assert(a.tightenWith(b).notNull == NullabilityFact.Refuted)
    assert(b.tightenWith(a).notNull == NullabilityFact.Refuted)
  }
  test("tightenWith: OneOf intersects, not unions") {
    val a = ColumnPropertyState(oneOf = Some(Property.OneOf(Set("A", "B", "C"), "string")))
    val b = ColumnPropertyState(oneOf = Some(Property.OneOf(Set("B", "C", "D"), "string")))
    assert(a.tightenWith(b).oneOf.contains(Property.OneOf(Set("B", "C"), "string")))
  }
  test("unionWith: NotNull is Proven only when both sides are Proven") {
    val proven = ColumnPropertyState(notNull = NullabilityFact.Proven)
    val unknown = ColumnPropertyState(notNull = NullabilityFact.Unknown)
    assert(proven.unionWith(unknown).notNull == NullabilityFact.Unknown)
    assert(proven.unionWith(proven).notNull == NullabilityFact.Proven)
  }
  test("unionWith: NotNull is Refuted only when both sides are Refuted") {
    val refuted = ColumnPropertyState(notNull = NullabilityFact.Refuted)
    val proven = ColumnPropertyState(notNull = NullabilityFact.Proven)
    assert(refuted.unionWith(proven).notNull == NullabilityFact.Unknown)
    assert(refuted.unionWith(refuted).notNull == NullabilityFact.Refuted)
  }
  test("unionWith: OneOf unions, including promoting a bare EqualsConstant into the union") {
    val a = ColumnPropertyState(equalsConstant = Some(Property.EqualsConstant("A", "string")))
    val b = ColumnPropertyState(oneOf = Some(Property.OneOf(Set("B"), "string")))
    assert(a.unionWith(b).oneOf.contains(Property.OneOf(Set("A", "B"), "string")))
  }
  test("tightenWith: unsupported propagates if either side has it") {
    val a = ColumnPropertyState(unsupported = true)
    val b = ColumnPropertyState()
    assert(a.tightenWith(b).unsupported)
    assert(b.tightenWith(a).unsupported)
  }

  test("unionWith: unsupported propagates if either side has it") {
    val a = ColumnPropertyState(unsupported = true)
    val b = ColumnPropertyState()
    assert(a.unionWith(b).unsupported)
    assert(b.unionWith(a).unsupported)
  }

  // --- Property.Length: tighten/widen -----------------------------------------

  test("Length.tighten: one side has no lower bound, the other's is kept") {
    assert(Property.Length().tighten(Property.Length(min = Some(5))) == Property.Length(min = Some(5)))
    assert(Property.Length(min = Some(5)).tighten(Property.Length()) == Property.Length(min = Some(5)))
  }
  test("Length.tighten: the larger (more restrictive) min wins, on either side") {
    assert(Property.Length(min = Some(0)).tighten(Property.Length(min = Some(5))) == Property.Length(min = Some(5)))
    assert(Property.Length(min = Some(5)).tighten(Property.Length(min = Some(0))) == Property.Length(min = Some(5)))
  }
  test("Length.tighten: the smaller (more restrictive) max wins, on either side") {
    assert(Property.Length(max = Some(10)).tighten(Property.Length(max = Some(3))) == Property.Length(max = Some(3)))
    assert(Property.Length(max = Some(3)).tighten(Property.Length(max = Some(10))) == Property.Length(max = Some(3)))
  }
  test("Length.tighten: combines a min from one side with a max from the other") {
    assert(Property.Length(min = Some(0)).tighten(Property.Length(max = Some(100))) == Property.Length(min = Some(0), max = Some(100)))
  }
  test("Length.tighten: an exact value tightens a wider min/max envelope into itself") {
    assert(Property.Length(exact = Some(10)).tighten(Property.Length(min = Some(0), max = Some(100))) == Property.Length(exact = Some(10)))
    assert(Property.Length(min = Some(0), max = Some(100)).tighten(Property.Length(exact = Some(10))) == Property.Length(exact = Some(10)))
  }
  test("Length.tighten: two equal exact values collapse to that same exact value, not a min/max pair") {
    assert(Property.Length(exact = Some(10)).tighten(Property.Length(exact = Some(10))) == Property.Length(exact = Some(10)))
  }
  test("Length.tighten: two DIFFERENT exact values produce a self-contradictory (empty, min > max) envelope, not a crash") {
    val result = Property.Length(exact = Some(5)).tighten(Property.Length(exact = Some(10)))
    assert(result == Property.Length(min = Some(10), max = Some(5)), s"expected the mechanically-combined, self-contradictory envelope, got $result")
  }
  test("Length.widen: either side missing a min makes the result unbounded below") {
    assert(Property.Length(min = Some(5)).widen(Property.Length()) == Property.Length())
    assert(Property.Length().widen(Property.Length(min = Some(5))) == Property.Length())
  }
  test("Length.widen: either side missing a max makes the result unbounded above") {
    assert(Property.Length(max = Some(5)).widen(Property.Length()) == Property.Length())
    assert(Property.Length().widen(Property.Length(max = Some(5))) == Property.Length())
  }
  test("Length.widen: the smaller of two mins wins (loosens toward covering both)") {
    assert(Property.Length(min = Some(5)).widen(Property.Length(min = Some(2))) == Property.Length(min = Some(2)))
    assert(Property.Length(min = Some(2)).widen(Property.Length(min = Some(5))) == Property.Length(min = Some(2)))
  }
  test("Length.widen: the larger of two maxes wins (loosens toward covering both)") {
    assert(Property.Length(max = Some(5)).widen(Property.Length(max = Some(20))) == Property.Length(max = Some(20)))
    assert(Property.Length(max = Some(20)).widen(Property.Length(max = Some(5))) == Property.Length(max = Some(20)))
  }
  test("Length.widen: two equal exact values collapse to that same exact value") {
    assert(Property.Length(exact = Some(10)).widen(Property.Length(exact = Some(10))) == Property.Length(exact = Some(10)))
  }
  test("Length.widen: two different exact values widen to the enclosing min/max range") {
    assert(Property.Length(exact = Some(5)).widen(Property.Length(exact = Some(10))) == Property.Length(min = Some(5), max = Some(10)))
    assert(Property.Length(exact = Some(10)).widen(Property.Length(exact = Some(5))) == Property.Length(min = Some(5), max = Some(10)))
  }
  test("Length: exact combined with min/max is rejected at construction") {
    assertThrows[IllegalArgumentException](Property.Length(exact = Some(10), min = Some(1)))
    assertThrows[IllegalArgumentException](Property.Length(exact = Some(10), max = Some(20)))
  }

  // --- ColumnPropertyState: length combining -----------------------------------

  test("tightenWith: length combines via Length.tighten, not left untouched") {
    val a = ColumnPropertyState(length = Some(Property.Length(min = Some(0))))
    val b = ColumnPropertyState(length = Some(Property.Length(max = Some(100))))
    assert(a.tightenWith(b).length.contains(Property.Length(min = Some(0), max = Some(100))))
  }
  test("tightenWith: length falls back to whichever side has it when only one does") {
    val a = ColumnPropertyState(length = Some(Property.Length(exact = Some(10))))
    val b = ColumnPropertyState()
    assert(a.tightenWith(b).length.contains(Property.Length(exact = Some(10))))
    assert(b.tightenWith(a).length.contains(Property.Length(exact = Some(10))))
  }
  test("unionWith: length combines via Length.widen, collapsing to None if only one side has it") {
    val a = ColumnPropertyState(length = Some(Property.Length(exact = Some(5))))
    val b = ColumnPropertyState(length = Some(Property.Length(exact = Some(10))))
    assert(a.unionWith(b).length.contains(Property.Length(min = Some(5), max = Some(10))))
    val c = ColumnPropertyState()
    assert(a.unionWith(c).length.isEmpty, "a length known on only one Union branch must not survive as a false guarantee")
  }

  private def r(gte: Any = null, gt: Any = null, lte: Any = null, lt: Any = null) = {
    def b(v: Any) = Option(v).map(x => BigDecimal(x.toString))
    Property.Range(b(gte), b(gt), b(lte), b(lt))
  }

  test("Range: what it contains, each bound with its own value or without") {
    assert(r(gte = 1, lte = 3).contains(1) && r(gte = 1, lte = 3).contains(3) && !r(gte = 1, lte = 3).contains(0) && !r(gte = 1, lte = 3).contains(4))
    assert(!r(gt = 1, lt = 3).contains(1) && r(gt = 1, lt = 3).contains(2) && !r(gt = 1, lt = 3).contains(3) && r().contains(0))
  }

  test("Range: empty, a single value, and neither") {
    assert(r(gte = 5, lte = 3).isEmpty && r(gte = 5, lt = 5).isEmpty && r(gt = 5, lte = 5).isEmpty && !r(gte = 5, lte = 5).isEmpty && !r(gt = 5).isEmpty && !r().isEmpty)
    assert(r(gte = 5, lte = 5).only.contains(BigDecimal(5)) && r(gte = 5, lte = 6).only.isEmpty && r(gte = 5, lt = 5).only.isEmpty && r(gte = 5).only.isEmpty)
  }

  test("Range: as whole numbers hold it") {
    assert(r(gt = 0, lt = 5).ofIntegers == r(gte = 1, lte = 4) && r(gte = "0.5", lte = "4.5").ofIntegers == r(gte = 1, lte = 4))
    assert(r(gt = "0.5", lt = "4.5").ofIntegers == r(gte = 1, lte = 4) && r(gte = 0, lte = 5).ofIntegers == r(gte = 0, lte = 5) && r().ofIntegers == r())
    assert(r(gt = 0, lt = 5).inclusive == r(gte = 0, lte = 5))
  }

  test("Range: of a sum, and of a product by corners or by signs") {
    assert(r(gte = 1, lt = 2).plus(r(gt = 10, lte = 20)) == r(gt = 11, lt = 22) && r(gte = 1).plus(r(lte = 5)) == r() && r(gte = 1).plus(r(gte = 5)) == r(gte = 6))
    assert(r(gte = -2, lte = 3).times(r(gte = -5, lte = 4)) == r(gte = -15, lte = 12))
    assert(r(gte = 2).times(r(gte = 3)) == r(gte = 6) && r(lte = -2).times(r(lte = -3)) == r(gte = 6))
    assert(r(gte = 2).times(r(lte = -3)) == r(lte = -6) && r(lte = -2).times(r(gte = 3)) == r(lte = -6))
    assert(r(gte = 0).times(r(gte = 0)) == r(gte = 0) && r(gte = 0).times(r(lte = 0)) == r(lte = 0) && r(lte = 0).times(r(lte = 0)) == r(gte = 0) && r(lte = 0).times(r(gte = 0)) == r(lte = 0))
    assert(r(gte = -1).times(r(gte = 3)) == r() && r(gte = 1).times(r(gte = -3)) == r() && r().times(r(gte = 3)) == r())
  }

  test("Length: what it contains, and two texts together") {
    assert(Property.Length(min = Some(2), max = Some(3)).contains(2) && Property.Length(min = Some(2), max = Some(3)).contains(3))
    assert(!Property.Length(min = Some(2)).contains(1) && !Property.Length(max = Some(3)).contains(4) && !Property.Length(exact = Some(3)).contains(2))
    assert(Property.Length(min = Some(3), max = Some(3)).normalized == Property.Length(exact = Some(3)))
    assert(Property.Length(exact = Some(3)).plus(Property.Length(min = Some(1))) == Property.Length(min = Some(4)))
  }

  private def oneOf(vs: Any*) = ColumnPropertyState(oneOf = Some(Property.OneOf(vs.toSet, "x")))
  private val always = ColumnPropertyState(notNull = NullabilityFact.Refuted)

  test("State: the values left by a set, a constant, a range, a length and what is ruled out") {
    val constant = ColumnPropertyState(equalsConstant = Some(Property.EqualsConstant("A", "string")))
    assert(oneOf("A", "B").tightenWith(constant).values.contains(Set("A")) && constant.tightenWith(oneOf("A", "B")).values.contains(Set("A")))
    assert(oneOf("A", "B").tightenWith(ColumnPropertyState(excluded = Set("B"))).values.contains(Set("A")))
    assert(oneOf(1, 2, 3).tightenWith(ColumnPropertyState(range = Some(r(gt = 1)))).values.contains(Set(BigDecimal(2), BigDecimal(3))))
    assert(oneOf("a", "bb").tightenWith(ColumnPropertyState(length = Some(Property.Length(min = Some(2))))).values.contains(Set("bb")))
    assert(oneOf(1, 2L).tightenWith(oneOf(2.0, 3)).values.contains(Set(BigDecimal(2))), "one number, however written")
    assert(ColumnPropertyState(range = Some(r(gte = 5, lte = 5))).values.contains(Set(BigDecimal(5))) && ColumnPropertyState.Unknown.values.isEmpty)
  }

  test("State: known values give a range or a length, and a mix gives neither") {
    assert(ColumnPropertyState.merge(List(oneOf(3, 1, 2))).range.contains(r(gte = 1, lte = 3)) && ColumnPropertyState.merge(List(oneOf(3, 1))).length.isEmpty)
    assert(ColumnPropertyState.merge(List(oneOf("a", "bbb"))).length.contains(Property.Length(min = Some(1), max = Some(3))))
    val mixed = ColumnPropertyState.merge(List(oneOf(1, "a")))
    assert(mixed.range.isEmpty && mixed.length.isEmpty)
  }

  test("State: impossible only when a value is needed and there is none") {
    val proven = ColumnPropertyState(notNull = NullabilityFact.Proven)
    assert(proven.copy(range = Some(r(gt = 1, lt = 1))).isImpossible && proven.tightenWith(oneOf("A")).tightenWith(oneOf("B")).isImpossible)
    assert(!oneOf("A").tightenWith(oneOf("B")).isImpossible && !proven.isImpossible && !proven.copy(range = Some(r(gte = 1))).isImpossible)
  }

  test("State: a side that is always null has nothing to disagree with") {
    val known = oneOf("A").copy(notNull = NullabilityFact.Proven, written = Set("A"))
    assert(always.unionWith(known) == known.orNull && known.unionWith(always) == known.orNull && known.orNull.notNull == NullabilityFact.Unknown)
    assert(always.unionWith(always) == always && always.unionWith(always.copy(unsupported = true)).unsupported && always.orNull == always)
    assert(always.unionWith(ColumnPropertyState.Unsupported).unsupported && ColumnPropertyState.Unsupported.unionWith(always).unsupported)
  }

  test("State: a union rules out what both sides do, by saying so or by their values") {
    val not = ColumnPropertyState(excluded = Set("X"))
    assert(not.unionWith(oneOf("A")).excluded == Set("X") && oneOf("A").unionWith(not).excluded == Set("X") && not.unionWith(oneOf("X")).excluded.isEmpty)
    assert(not.unionWith(ColumnPropertyState.Unknown).excluded.isEmpty && not.unionWith(not).excluded == Set("X"))
    assert(oneOf("A").copy(written = Set("A")).unionWith(oneOf("B").copy(written = Set("B"))).written == Set("A", "B"))
    assert(ColumnPropertyState(written = Set("A")).ofSomeRows == ColumnPropertyState.Unknown)
  }

  test("Range: a product whose signs are not both known has no bound") {
    val (positive, negative, any) = (r(gte = 1), r(lte = -1), r(gte = -5))
    assert(positive.times(any) == r() && any.times(positive) == r() && negative.times(r(lte = 5)) == r() && r(lte = 5).times(negative) == r())
    assert(positive.times(r(lte = 5)) == r() && r(gte = -5).times(negative) == r() && negative.times(any) == r() && r(lte = 5).times(positive) == r())
  }

  test("Length: a text within one bound and outside the other is not contained") {
    val between = Property.Length(min = Some(2), max = Some(3))
    assert(!between.contains(1) && !between.contains(4) && Property.Length(max = Some(3)).contains(0) && Property.Length(min = Some(2)).contains(9))
  }

  test("State: one constant with an unknown other is no constant") {
    val five = ColumnPropertyState(equalsConstant = Some(Property.EqualsConstant(5, "integer")))
    assert(five.unionWith(ColumnPropertyState.Unknown).equalsConstant.isEmpty && ColumnPropertyState.Unknown.unionWith(five).equalsConstant.isEmpty)
    assert(five.unionWith(ColumnPropertyState(equalsConstant = Some(Property.EqualsConstant(5L, "long")))).equalsConstant.isDefined)
  }

  private def dated(from: Int, to: Int) = Some(Property.Range(gte = Some(from), lte = Some(to)))

  test("dates and patterns: both of two that hold, and only what is true of either of two that may") {
    val (x, y) = (ColumnPropertyState(dates = dated(1, 9), patterns = Set("a", "b")), ColumnPropertyState(dates = dated(5, 20), patterns = Set("b", "c")))
    assert(x.tightenWith(y).dates == dated(5, 9) && x.tightenWith(y).patterns == Set("a", "b", "c") && x.tightenWith(ColumnPropertyState.Unknown) == x)
    assert(x.unionWith(y).dates == dated(1, 20) && x.unionWith(y).patterns == Set("b"))
    assert(x.unionWith(ColumnPropertyState.Unknown) == ColumnPropertyState.Unknown)
    val values = ColumnPropertyState(oneOf = Some(Property.OneOf(Set("ab", "b"), "string")))
    assert(x.unionWith(values).patterns == Set("b") && values.unionWith(x).patterns == Set("b"), "known texts that match")
  }

  test("keyWith: every set either names, and only one both do") {
    val (x, y) = (ColumnPropertyState(keyWith = Set(Set.empty, Set("a"))), ColumnPropertyState(keyWith = Set(Set("a"), Set("b"))))
    assert(x.tightenWith(y).keyWith == Set(Set.empty, Set("a"), Set("b")) && x.unionWith(y).keyWith == Set(Set("a")))
  }

  test("values: a text outside the dates, or without the pattern, is none of them; and days as texts bound the dates") {
    def of(vs: String*) = ColumnPropertyState(oneOf = Some(Property.OneOf(vs.toSet, "string")))
    val year = Some(Property.Range(gte = ConstantValues.dayOf("2024-01-01")))
    assert(of("2023-12-31", "2024-01-01", "x").copy(dates = year).values.contains(Set("2024-01-01", "x")) && of("ab", "b").copy(patterns = Set("^a")).values.contains(Set("ab")))
    assert(of("2024-01-01", "2024-01-03").withBoundsOfValues.dates == Some(Property.Range(gte = ConstantValues.dayOf("2024-01-01"), lte = ConstantValues.dayOf("2024-01-03"))))
    assert(of("2024-01-01", "x").withBoundsOfValues.dates.isEmpty && of("2024-01-01", "x").withBoundsOfValues.length.isDefined)
    assert(ColumnPropertyState(NullabilityFact.Proven, dates = dated(9, 1)).isImpossible && !ColumnPropertyState(dates = dated(9, 1)).isImpossible)
  }

  test("rulesOut and allMatch: what no value is, and what every value has") {
    val state = ColumnPropertyState(range = Some(Property.Range(gte = Some(0))), excluded = Set("x"), length = Some(Property.Length(max = Some(2))), patterns = Set("^a"))
    List[Any](BigDecimal(-1), "x", "abc", "b").foreach(v => assert(state.rulesOut(v), v))
    List[Any](BigDecimal(0), "a", "ab", true).foreach(v => assert(!state.rulesOut(v), v))
    val values = ColumnPropertyState(oneOf = Some(Property.OneOf(Set("ab", "ac"), "string")))
    assert(values.rulesOut("x") && !values.rulesOut("ab") && values.allMatch("^a") && !values.allMatch("b") && state.allMatch("^a") && !state.allMatch("a"))
    assert(!ColumnPropertyState(oneOf = Some(Property.OneOf(Set(BigDecimal(1)), "decimal"))).allMatch("1") && !ColumnPropertyState(oneOf = Some(Property.OneOf(Set.empty, "string"))).allMatch("a"))
  }
}
