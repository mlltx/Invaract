// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.expressions.{Add, Alias, AttributeReference, Expression, Literal, ScalarSubquery, Upper}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.types.{LongType, StringType}
import org.scalatest.funsuite.AnyFunSuite

/** `GeneratedAliasNames.of`: which aliases are the analyzer's own (named by their expression's `toString`,
  * Spark's expression ids in it), and the name each is given instead. Built from Catalyst nodes directly, so each name
  * is exactly the one under test. */
class GeneratedAliasNamesSpec extends AnyFunSuite {
  private val status = AttributeReference("status", StringType)()
  private val amount = AttributeReference("amount", LongType)()
  private val relation = LocalRelation(status, amount)

  /** An alias as the analyzer adds one: named by its expression's `toString`. */
  private def analyzers(e: Expression): Alias = Alias(e, e.toString)()
  private def names(aliases: Alias*): Map[Long, String] = GeneratedAliasNames.of(Project(aliases, relation))

  test("an analyzer's alias is named as its expression reads, without Spark's expression id") {
    val a = analyzers(Upper(status))
    assert(a.name == s"upper(status#${status.exprId.id})", "the name under test is Spark's own")
    assert(names(a) == Map(a.exprId.id -> "upper(status)"))
  }

  test("a long column's id, written with an L after it, is left out with its L") {
    val a = analyzers(Add(amount, Literal(1L)))
    assert(a.name.contains(s"amount#${amount.exprId.id}L"), "the name under test is Spark's own")
    assert(names(a) == Map(a.exprId.id -> "(amount + 1)"))
  }

  test("an event-time column's id, written with its delay after it, is left out with the delay") {
    val a = Alias(Upper(status), s"max(status#${status.exprId.id}-T60000ms)")()
    assert(names(a) == Map(a.exprId.id -> "max(status)"))
  }

  test("a name the job chose is kept: none with no id in it, nor one whose number is not a column the alias reads") {
    assert(names(Alias(Upper(status), "upper_status")()).isEmpty)
    assert(names(Alias(Upper(status), s"total#${status.exprId.id + 1000000}")()).isEmpty)
    // the id of a column of the plan, but not one this alias reads
    assert(names(Alias(Upper(status), s"upper(amount#${amount.exprId.id}L)")()).isEmpty)
  }

  test("a name with one id the alias reads and one it does not is kept: every id must be a column it reads") {
    assert(names(Alias(Upper(status), s"upper(status#${status.exprId.id}) x#${status.exprId.id + 1000000}")()).isEmpty)
  }

  test("the analyzer's name of an expression whose columns it has since given new ids is its own still; another expression's is not") {
    val before = AttributeReference("status", StringType)()
    val stale = Alias(Upper(status), Upper(before).toString)()
    assert(before.exprId != status.exprId && stale.name == s"upper(status#${before.exprId.id})")
    assert(names(stale) == Map(stale.exprId.id -> "upper(status)"))
    assert(names(Alias(Upper(status), s"lower(status#${before.exprId.id})")()).isEmpty)
  }

  test("an alias with two ids, both columns it reads, is the analyzer's") {
    val a = analyzers(Add(amount, Add(amount, Literal(1L))))
    assert(names(a) == Map(a.exprId.id -> "(amount + (amount + 1))"))
  }

  test("two aliases that would have one name are told apart by their order in the plan; another keeps its plain name") {
    val other = AttributeReference("status", StringType)()
    val (first, second, third) = (analyzers(Upper(status)), analyzers(Upper(other)), analyzers(Add(amount, Literal(1L))))
    val plan: LogicalPlan = Project(Seq(first, second, third), LocalRelation(status, other, amount))
    assert(GeneratedAliasNames.of(plan) == Map(
      first.exprId.id -> "upper(status)#0", second.exprId.id -> "upper(status)#1", third.exprId.id -> "(amount + 1)"))
  }

  test("an analyzer's alias inside a subquery is named too") {
    val inner = analyzers(Upper(status))
    val plan = Project(Seq(Alias(ScalarSubquery(Project(Seq(inner), LocalRelation(status))), "top")()), relation)
    assert(GeneratedAliasNames.of(plan) == Map(inner.exprId.id -> "upper(status)"))
  }

  test("a plan with no alias names nothing") {
    assert(GeneratedAliasNames.of(relation).isEmpty)
    assert(GeneratedAliasNames.of(Project(Seq(status), relation)).isEmpty)
  }
}
