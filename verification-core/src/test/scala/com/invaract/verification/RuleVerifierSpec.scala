// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{ContractRule, InterpretedRule, RuleType}
import com.invaract.ir.{BooleanExpr, ColumnReference, ColumnRef, Comparison, Conditional, DeleteScope, Literal, RowMutation}

import org.scalatest.funsuite.AnyFunSuite

/** Pure-Scala coverage of `RuleVerifier`'s inapplicable-rule cases and
  * violation shapes — no Spark session needed, since `RowMutation` and
  * `ContractRule` are both plain data. Real end-to-end PASS/FAIL coverage
  * against a live Delta session lives in `ContractEnforcementRuleSpec`.
  */
class RuleVerifierSpec extends AnyFunSuite {

  private def equalityOn(leftCol: String, rightCol: String) =
    Comparison(
      "=",
      ColumnReference(ColumnRef(leftCol, Some("t"))),
      ColumnReference(ColumnRef(rightCol, Some("s")))
    )

  // `!=` never actually arrives from Spark as a `Comparison("!=", ...)` —
  // Catalyst always represents it as `Not(EqualTo(...))` (see
  // SparkPlanAdapter.translateExpr) — but RuleVerifier still understands
  // it directly, both because the IR is meant to be engine-independent
  // and to keep these tests reading the way the source SQL would.
  private def inequalityOn(leftCol: String, rightCol: String) =
    Comparison(
      "!=",
      ColumnReference(ColumnRef(leftCol, Some("t"))),
      ColumnReference(ColumnRef(rightCol, Some("s")))
    )

  private def not(expr: com.invaract.ir.Expr) = BooleanExpr("NOT", List(expr))

  test("verify returns no violations when no rule is declared") {
    val mutation = RowMutation(updatedColumns = List("id"), delete = DeleteScope.Unconditional)
    assert(RuleVerifier.verify(Nil, mutation).isEmpty)
  }

  test("merge_condition is inapplicable to a mutation with no match condition") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    assert(RuleVerifier.verify(rules, RowMutation()).isEmpty)
  }

  test("merge_condition passes when every declared column is equality-paired in the match condition") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val mutation = RowMutation(matchCondition = Some(equalityOn("id", "id")))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition passes via null-safe equality (<=>), not just plain =") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val nullSafeEq = Comparison("<=>", ColumnReference(ColumnRef("id", Some("t"))), ColumnReference(ColumnRef("id", Some("s"))))
    val mutation = RowMutation(matchCondition = Some(nullSafeEq))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition fails when a declared column has no equality pairing at all") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id", "region"))))
    val mutation = RowMutation(matchCondition = Some(equalityOn("id", "id")))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.violationType == ViolationType.RuleMergeConditionViolation)
    assert(violations.head.message.contains("region"))
    assert(violations.head.actual.contains("id"), "'id' was genuinely paired and should be reported as such")
  }

  test("merge_condition tolerates an extra, non-equality conjunct beyond the declared columns") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val extraConjunct = Comparison(">", ColumnReference(ColumnRef("created_date", Some("t"))), Literal("2024-01-01", "string"))
    val condition = BooleanExpr("AND", List(equalityOn("id", "id"), extraConjunct))
    val mutation = RowMutation(matchCondition = Some(condition))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition allows a declared column to be paired with a differently-named source column") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("customer_id"))))
    val mutation = RowMutation(matchCondition = Some(equalityOn("customer_id", "cust_id")))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition also accepts the source-side name from a cross-named pairing") {
    // The pairing above (customer_id = cust_id) establishes both names -
    // a contract could equally have been authored against the source's
    // own naming.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("cust_id"))))
    val mutation = RowMutation(matchCondition = Some(equalityOn("customer_id", "cust_id")))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition fails when a declared column is only checked by a range comparison, not an equality") {
    // Real gap the old "referenced anywhere" check missed: customer_id
    // appears in the condition, but nothing actually matches target
    // against source on it.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("customer_id", "id"))))
    val rangeCheck = Comparison(">", ColumnReference(ColumnRef("customer_id", Some("t"))), Literal(0, "integer"))
    val condition = BooleanExpr("AND", List(rangeCheck, equalityOn("id", "id")))
    val mutation = RowMutation(matchCondition = Some(condition))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("customer_id"))
  }

  test("merge_condition fails when a declared column is only compared to a literal, not another column") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("customer_id"))))
    val literalEquality = Comparison("=", ColumnReference(ColumnRef("customer_id", Some("t"))), Literal("ACME", "string"))
    val mutation = RowMutation(matchCondition = Some(literalEquality))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("customer_id"))
  }

  test("merge_condition fails when the only equality is inside an OR branch, not a required conjunct") {
    // Only one of the two needs to hold - a strictly weaker guarantee
    // than declaring both columns intends.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id", "region"))))
    val condition = BooleanExpr("OR", List(equalityOn("id", "id"), equalityOn("region", "region")))
    val mutation = RowMutation(matchCondition = Some(condition))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("id"))
    assert(violations.head.message.contains("region"))
  }

  test("merge_condition handles a nested (three-way) AND conjunction") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("a", "b", "c"))))
    val nested = BooleanExpr("AND", List(BooleanExpr("AND", List(equalityOn("a", "a"), equalityOn("b", "b"))), equalityOn("c", "c")))
    val mutation = RowMutation(matchCondition = Some(nested))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition passes via NOT(!=), the double-negation form of an equality") {
    // NOT (t.id != s.id) is logically identical to t.id = s.id - and since
    // Spark itself always represents `!=` as Not(EqualTo(...)), this is
    // literally what Spark's own translated IR looks like for source SQL
    // written as `ON NOT (t.id != s.id)`.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val mutation = RowMutation(matchCondition = Some(not(inequalityOn("id", "id"))))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition passes via NOT(OR(!=, !=)), the De Morgan form of an AND of equalities") {
    // NOT (t.id != s.id OR t.region != s.region) is De Morgan-equivalent
    // to t.id = s.id AND t.region = s.region - a genuine double match.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id", "region"))))
    val condition = not(BooleanExpr("OR", List(inequalityOn("id", "id"), inequalityOn("region", "region"))))
    val mutation = RowMutation(matchCondition = Some(condition))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition fails via NOT(AND(!=, !=)) - De Morgan only guarantees one side, not both") {
    // NOT (t.id != s.id AND t.region != s.region) is De Morgan-equivalent
    // to t.id = s.id OR t.region = s.region - only one side is guaranteed,
    // the same weaker-guarantee problem a bare OR already fails on.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id", "region"))))
    val condition = not(BooleanExpr("AND", List(inequalityOn("id", "id"), inequalityOn("region", "region"))))
    val mutation = RowMutation(matchCondition = Some(condition))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("id"))
    assert(violations.head.message.contains("region"))
  }

  test("merge_condition fails when the equality itself is negated (NOT of an equality is not a match)") {
    // NOT (t.id = s.id) genuinely means the columns must differ - the
    // opposite of what merge_condition requires.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val mutation = RowMutation(matchCondition = Some(not(equalityOn("id", "id"))))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("id"))
  }

  test("merge_condition handles a triple-negated equality (NOT(NOT(NOT(=))) is still NOT(=))") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val mutation = RowMutation(matchCondition = Some(not(not(not(equalityOn("id", "id"))))))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1, "an odd number of NOTs must not be mistaken for a match")
  }

  test("merge_condition fails when the only equality is inside a CASE WHEN - never an unconditional match") {
    // t.id = s.id only holds when s.is_active is true - a strictly weaker
    // guarantee than an unconditional equality, the same problem OR
    // guards against. Confirms the Set.empty fallback for Conditional
    // stays that way as this method grows more cases around it.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val caseWhen = Conditional(
      branches = List((ColumnReference(ColumnRef("is_active", Some("s"))), equalityOn("id", "id"))),
      elseValue = None
    )
    val mutation = RowMutation(matchCondition = Some(caseWhen))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("id"))
  }

  test("merge_condition combines a De Morgan pairing with an ordinary AND-ed equality") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id", "region"))))
    val condition = BooleanExpr("AND", List(not(inequalityOn("id", "id")), equalityOn("region", "region")))
    val mutation = RowMutation(matchCondition = Some(condition))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition fails when the condition is a bare, un-negated inequality (!=)") {
    // A plain t.id != s.id, asserted true with no surrounding NOT, is the
    // opposite of a match - it guarantees the columns DIFFER. Every other
    // `!=` case in this suite reaches Comparison("!=", ...) already under
    // an odd number of NOTs (negated = true); this is the one case that
    // exercises it un-negated, at the top level.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val mutation = RowMutation(matchCondition = Some(inequalityOn("id", "id")))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("id"))
  }

  // --- Target-vs-source qualifier distinction: a genuine cross-side
  // match requires the two operands' qualifiers to actually differ, not
  // merely that a comparison mentions the declared column name. ---

  test("merge_condition fails on a same-side comparison: ON t.customer_id = t.customer_id") {
    // A real, severe copy-paste bug: this condition is a tautology (always
    // true, matching every row against itself) rather than a genuine
    // target-to-source match. The old name-only check wrongly accepted
    // this as satisfying merge_condition: [customer_id].
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("customer_id"))))
    val sameSide = Comparison(
      "=",
      ColumnReference(ColumnRef("customer_id", Some("t"))),
      ColumnReference(ColumnRef("customer_id", Some("t")))
    )
    val mutation = RowMutation(matchCondition = Some(sameSide))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("customer_id"))
  }

  test("merge_condition fails on a same-side comparison between two DIFFERENTLY-named target columns") {
    // t.customer_id = t.region: both declared columns are "referenced",
    // but neither is genuinely matched against source - both sit on the
    // target side of a same-side comparison.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("customer_id", "region"))))
    val sameSide = Comparison(
      "=",
      ColumnReference(ColumnRef("customer_id", Some("t"))),
      ColumnReference(ColumnRef("region", Some("t")))
    )
    val mutation = RowMutation(matchCondition = Some(sameSide))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("customer_id"))
    assert(violations.head.message.contains("region"))
  }

  test("merge_condition fails on a same-side comparison even when NOT/De Morgan-wrapped") {
    // NOT (t.id != t.id) is a tautology under De Morgan too - the same-side
    // check must apply after polarity resolution, not bypass it.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val sameSideInequality = Comparison(
      "!=",
      ColumnReference(ColumnRef("id", Some("t"))),
      ColumnReference(ColumnRef("id", Some("t")))
    )
    val mutation = RowMutation(matchCondition = Some(not(sameSideInequality)))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.message.contains("id"))
  }

  test("merge_condition still passes on a genuine cross-side match with the SAME alias-derived qualifier names") {
    // Sanity check that the fix doesn't overcorrect: t.id = s.id (distinct
    // qualifiers "t"/"s") must still pass, exactly as before.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val mutation = RowMutation(matchCondition = Some(equalityOn("id", "id")))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("merge_condition remains lenient when a comparison operand's qualifier is unknown") {
    // An unqualified column reference (qualifier = None) can't be proven
    // same-side or cross-side - stays permissive rather than introduce a
    // new false negative for a condition this module can't be sure about.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val unqualifiedOnOneSide = Comparison(
      "=",
      ColumnReference(ColumnRef("id", None)),
      ColumnReference(ColumnRef("id", Some("s")))
    )
    val mutation = RowMutation(matchCondition = Some(unqualifiedOnOneSide))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("forbid_unconditional_delete is inapplicable to a mutation with no delete") {
    val rules = List(ContractRule("forbid_unconditional_delete", Map.empty))
    assert(RuleVerifier.verify(rules, RowMutation(delete = DeleteScope.NotApplicable)).isEmpty)
  }

  test("forbid_unconditional_delete passes for a conditional delete") {
    val rules = List(ContractRule("forbid_unconditional_delete", Map.empty))
    val mutation = RowMutation(delete = DeleteScope.Conditional(ColumnReference(ColumnRef("is_archived"))))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("forbid_unconditional_delete fails for an unconditional delete") {
    val rules = List(ContractRule("forbid_unconditional_delete", Map.empty))
    val violations = RuleVerifier.verify(rules, RowMutation(delete = DeleteScope.Unconditional))
    assert(violations.size == 1)
    assert(violations.head.violationType == ViolationType.RuleUnconditionalDelete)
  }

  test("forbid_unconditional_delete fails for a delete whose predicate is true for every row, saying so without repeating it") {
    val rules = List(ContractRule("forbid_unconditional_delete", Map.empty))
    val secret = Comparison("=", ColumnReference(ColumnRef("ssn")), Literal("123-45", "string"))
    val everyRow = BooleanExpr("OR", List(secret, Comparison("=", Literal(1, "integer"), Literal(1, "integer"))))
    val List(violation) = RuleVerifier.verify(rules, RowMutation(delete = DeleteScope.Conditional(everyRow)))
    assert(violation.violationType == ViolationType.RuleUnconditionalDelete && violation.rule.contains("forbid_unconditional_delete"))
    assert(violation.message.contains("true for every row") && !violation.toString.contains("123-45"))
    assert(RuleVerifier.verify(rules, RowMutation(delete = DeleteScope.Conditional(secret))).isEmpty)
  }

  test("a DML rule finding names the rule and, when the caller knows it, the write") {
    val rules = List(ContractRule("forbid_unconditional_delete", Map.empty))
    val mutation = RowMutation(delete = DeleteScope.Unconditional)
    val unlocated = RuleVerifier.verify(rules, mutation).head
    assert(unlocated.rule.contains("forbid_unconditional_delete"))
    assert(unlocated.location.isEmpty)
    val located = RuleVerifier.verify(rules, mutation, location = Some("gold/out")).head
    assert(located.location.contains("gold/out"))
    assert(located.rule.contains("forbid_unconditional_delete"))
  }

  test("allowed_update_columns is inapplicable to a mutation that updates no columns") {
    val rules = List(ContractRule("allowed_update_columns", Map("columns" -> java.util.Arrays.asList("status"))))
    assert(RuleVerifier.verify(rules, RowMutation(updatedColumns = Nil)).isEmpty)
  }

  test("allowed_update_columns passes when every updated column is allowed") {
    val rules = List(ContractRule("allowed_update_columns", Map("columns" -> java.util.Arrays.asList("status", "updated_at"))))
    val mutation = RowMutation(updatedColumns = List("status"))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("allowed_update_columns fails when an updated column isn't allowed") {
    val rules = List(ContractRule("allowed_update_columns", Map("columns" -> java.util.Arrays.asList("status"))))
    val mutation = RowMutation(updatedColumns = List("status", "id"))
    val violations = RuleVerifier.verify(rules, mutation)
    assert(violations.size == 1)
    assert(violations.head.violationType == ViolationType.RuleDisallowedUpdateColumn)
    assert(violations.head.message.contains("id"))
  }

  test("an unrecognized or malformed rule contributes no violations") {
    val rules = List(
      ContractRule("compatibility", Map("mode" -> "backward")),
      ContractRule("merge_condition", Map.empty) // malformed: no 'columns'
    )
    val mutation = RowMutation(matchCondition = Some(equalityOn("id", "id")), updatedColumns = List("anything"))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  // --- appliesTo: decides whether an Unverifiable(kind) classification
  // is actually a problem for a given contract (RULE_UNVERIFIABLE_DML),
  // or an operation kind the contract simply declares no rule for. ---

  test("appliesTo: merge_condition applies only to Kind.Merge") {
    val rule = InterpretedRule.MergeCondition(List("id"))
    assert(RuleVerifier.appliesTo(rule, MutationKind.Merge))
    assert(!RuleVerifier.appliesTo(rule, MutationKind.Update))
    assert(!RuleVerifier.appliesTo(rule, MutationKind.Delete))
  }

  test("appliesTo: forbid_unconditional_delete applies only to Kind.Delete") {
    val rule = InterpretedRule.ForbidUnconditionalDelete
    assert(RuleVerifier.appliesTo(rule, MutationKind.Delete))
    assert(!RuleVerifier.appliesTo(rule, MutationKind.Merge))
    assert(!RuleVerifier.appliesTo(rule, MutationKind.Update))
  }

  test("appliesTo: allowed_update_columns applies only to Kind.Update") {
    val rule = InterpretedRule.AllowedUpdateColumns(List("status"))
    assert(RuleVerifier.appliesTo(rule, MutationKind.Update))
    assert(!RuleVerifier.appliesTo(rule, MutationKind.Merge))
    assert(!RuleVerifier.appliesTo(rule, MutationKind.Delete))
  }

  // --- customRuleTypes: a ruleType Invaract's own RuleType.All doesn't
  // cover, resolved reflectively to a CustomRuleVerifier - mirrors
  // OrgPolicyEvaluatorTest's identically-shaped custom-dispatch coverage
  // for CustomPolicyEvaluator/customPolicyTypes. ---

  private val forbidPasswordClassName = classOf[ForbidPasswordColumnUpdateVerifier].getName

  test("a ruleType not in RuleType.All, with a customRuleTypes entry, dispatches to the named verifier") {
    val rules = List(ContractRule("forbid_password_update", Map.empty))
    val mutation = RowMutation(updatedColumns = List("password"))
    val violations = RuleVerifier.verify(rules, mutation, Map("forbid_password_update" -> forbidPasswordClassName))
    assert(violations.size == 1)
    assert(violations.head.message.contains("password"))
  }

  test("a custom verifier producing no violations is reflected as no violations") {
    val rules = List(ContractRule("forbid_password_update", Map.empty))
    val mutation = RowMutation(updatedColumns = List("status")) // no 'password' column touched
    val violations = RuleVerifier.verify(rules, mutation, Map("forbid_password_update" -> forbidPasswordClassName))
    assert(violations.isEmpty)
  }

  test("a ruleType with no customRuleTypes entry and no built-in match produces no violation (not a crash)") {
    val rules = List(ContractRule("totally_unrecognized_type", Map.empty))
    val mutation = RowMutation(updatedColumns = List("password"))
    assert(RuleVerifier.verify(rules, mutation).isEmpty)
  }

  test("a customRuleTypes entry naming an unresolvable class produces no violation, not a thrown exception") {
    val rules = List(ContractRule("totally_unrecognized_type", Map.empty))
    val mutation = RowMutation(updatedColumns = List("password"))
    val violations =
      RuleVerifier.verify(rules, mutation, Map("totally_unrecognized_type" -> "com.invaract.verification.NoSuchClassAtAll"))
    assert(violations.isEmpty)
  }

  test("a customRuleTypes entry duplicating a built-in ruleType is inert - the built-in interpretation wins") {
    // Maps 'merge_condition' to a verifier that ALWAYS violates - but since
    // resolveVerifier checks builtinVerifiers first, a well-formed
    // merge_condition rule must still be checked (and pass) via the real
    // MergeConditionVerifier, never reaching the custom one at all.
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    val mutation = RowMutation(matchCondition = Some(equalityOn("id", "id")))
    val violations =
      RuleVerifier.verify(rules, mutation, Map(RuleType.MergeCondition -> classOf[AlwaysViolatesRuleVerifier].getName))
    assert(violations.isEmpty, "the built-in merge_condition check must run, not the always-violating custom verifier")
  }

  test("an exception thrown by a custom verifier's own verify() propagates, rather than being swallowed") {
    val rules = List(ContractRule("throwing_type", Map.empty))
    val mutation = RowMutation(updatedColumns = List("anything"))
    val e = intercept[RuntimeException] {
      RuleVerifier.verify(rules, mutation, Map("throwing_type" -> classOf[ThrowingCustomRuleVerifier].getName))
    }
    assert(e.getMessage == "boom")
  }

  // --- anyRuleAppliesTo: the fail-closed decision RuleVerifier.appliesTo
  // makes for a built-in InterpretedRule, generalized across both built-in
  // and custom rule types - the check ContractEnforcementRule uses when a
  // plan is recognized DML but this module couldn't extract the facts a
  // rule needs (RowMutationSupport.Classification.Unverifiable). ---

  test("anyRuleAppliesTo: a custom rule type applies only to the MutationKind its verifier declares") {
    val rules = List(ContractRule("forbid_password_update", Map.empty))
    val customTypes = Map("forbid_password_update" -> forbidPasswordClassName)
    assert(RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Update, customTypes))
    assert(!RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Merge, customTypes))
    assert(!RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Delete, customTypes))
  }

  test("anyRuleAppliesTo: an unresolvable customRuleTypes entry never applies (not a thrown exception)") {
    val rules = List(ContractRule("totally_unrecognized_type", Map.empty))
    val customTypes = Map("totally_unrecognized_type" -> "com.invaract.verification.NoSuchClassAtAll")
    assert(!RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Update, customTypes))
  }

  test("anyRuleAppliesTo: a built-in ruleType with no matching customRuleTypes entry still applies via its own appliesTo") {
    val rules = List(ContractRule("merge_condition", Map("columns" -> java.util.Arrays.asList("id"))))
    assert(RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Merge))
    assert(!RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Update))
  }

  test("anyRuleAppliesTo: a malformed built-in rule (bad shape) still fails closed by ruleType alone") {
    // resolveVerifier's built-in lookup succeeds by ruleType string alone,
    // independent of whether ContractRule.interpret can actually parse the
    // rule's params - a genuinely malformed merge_condition rule (missing
    // 'columns') must still be recognized as Merge-relevant here, so an
    // Unverifiable Merge plan still fails closed rather than silently
    // passing because interpret() happened to fail.
    val rules = List(ContractRule("merge_condition", Map.empty)) // malformed: no 'columns'
    assert(RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Merge))
  }

  test("anyRuleAppliesTo: an unrecognized ruleType with no customRuleTypes entry never applies") {
    val rules = List(ContractRule("compatibility", Map("mode" -> "backward")))
    assert(!RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Merge))
    assert(!RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Update))
    assert(!RuleVerifier.anyRuleAppliesTo(rules, MutationKind.Delete))
  }
}
