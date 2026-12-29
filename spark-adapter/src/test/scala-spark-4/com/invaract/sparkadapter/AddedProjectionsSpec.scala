package com.invaract.sparkadapter

import org.apache.spark.sql.catalyst.expressions.{Add, Alias, AttributeReference, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.scalatest.funsuite.AnyFunSuite

/** What Spark 4 adds to a write's query is recognised by its exact shape, and nothing a job wrote is taken for it. */
class AddedProjectionsSpec extends AnyFunSuite {
  import AddedProjections._

  private val id = AttributeReference("id", IntegerType)()
  private val name = AttributeReference("name", StringType)()
  private val rows = LocalRelation(id, name)
  private def kept(plan: LogicalPlan): Unit = assert(removedFromInsert(plan) eq plan)

  test("the projection that copies every column under its own name is removed, once") {
    val copy = Project(Seq(Alias(id, "id")(), Alias(name, "name")()), rows)
    assert(removedFromInsert(copy) eq rows)
    val onOwn = Project(copy.output.map(a => Alias(a, a.name)()), copy)
    assert(removedFromInsert(onOwn) eq copy, "one the job wrote below it stays")
  }

  test("one that renames, reorders, drops, computes or only passes columns on stays") {
    kept(Project(Seq(Alias(id, "id")(), Alias(name, "label")()), rows))
    kept(Project(Seq(Alias(name, "name")(), Alias(id, "id")()), rows))
    kept(Project(Seq(Alias(id, "id")()), rows))
    kept(Project(Seq(Alias(Add(id, Literal(1)), "id")(), Alias(name, "name")()), rows))
    kept(Project(Seq(id, name), rows))
    kept(rows)
    kept(Project(Nil, LocalRelation()))
  }

  test("below a static partition's columns it is removed too, and what is above reads the columns it copied") {
    val copy = Project(Seq(Alias(id, "id")(), Alias(name, "name")()), rows)
    val day = Alias(Literal("2026-01-01"), "day")()
    assert(removedFromInsert(Project(copy.output :+ day, copy)) == Project(Seq(id, name, day), rows))
    val reordered = Project(copy.output.reverse :+ day, copy)
    kept(reordered)
    val fewer = Project(Seq(copy.output.head, day), copy)
    kept(fewer)
  }

  test("a row-level write's operation column is removed, with the projection it is in when that does nothing else") {
    val operation = Alias(Literal(6), "__row_operation")()
    val assigned = Alias(Add(id, Literal(1)), "id")()
    assert(removedFromRowLevelWrite(Project(Seq(operation, assigned, name), rows)) == Project(Seq(assigned, name), rows))
    assert(removedFromRowLevelWrite(Project(Seq(operation, name, id), rows)) == Project(Seq(name, id), rows))
    assert(removedFromRowLevelWrite(Project(Seq(operation, id, name), rows)) eq rows)
    val without = Project(Seq(id, name), rows)
    assert(removedFromRowLevelWrite(without) eq without)
    assert(removedFromRowLevelWrite(rows) eq rows)
  }
}
