// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.verification

import com.invaract.contract.{Contract, ContractVersion, Dataset, Field, Schema}
import com.invaract.ir._

import org.scalatest.funsuite.AnyFunSuite

class SensitivityLineageSpec extends AnyFunSuite {

  private def contractWith(inputs: List[Dataset]): Contract =
    Contract(
      id = "test_contract",
      version = ContractVersion(1, 0, 0),
      status = "active",
      inputs = inputs,
      outputs = List(
        Dataset("out", "gold.out", Some("parquet"), Schema(List(Field("out", "string"))))
      ),
      rules = Nil,
      extensions = Map.empty
    )

  private def dataset(name: String, location: String, fields: Field*): Dataset =
    Dataset(name, location, Some("csv"), Schema(fields.toList))

  test("propagate leaves an output's sensitivityTags empty when no source is tagged") {
    val contract = contractWith(List(dataset("orders", "raw.orders", Field("id", "integer"), Field("amount", "integer"))))
    val plan = Write(
      DatasetRef("gold.out"),
      Project(Read(DatasetRef("raw.orders")), List(NamedExpr("amount", ColumnReference(ColumnRef("amount", Some("raw.orders"))))))
    )

    val result = SensitivityLineage.propagate(Lineage.trace(plan), contract)
    assert(result.size == 1)
    assert(result.head.sensitivityTags.isEmpty)
  }

  test("propagate carries a directly-tagged source column's tags to a Direct-derivation output") {
    val contract = contractWith(
      List(dataset("customers", "raw.customers", Field("ssn", "string", sensitivityTags = Set("pii"))))
    )
    val plan = Write(
      DatasetRef("gold.out"),
      Project(Read(DatasetRef("raw.customers")), List(NamedExpr("ssn", ColumnReference(ColumnRef("ssn", Some("raw.customers"))))))
    )

    val result = SensitivityLineage.propagate(Lineage.trace(plan), contract)
    assert(result.head.sensitivityTags == Set("pii"))
    assert(result.head.lineage.derivation == DerivationKind.Direct)
  }

  test("propagate carries tags transitively through Arithmetic, Cast, and Conditional derivations") {
    val contract = contractWith(
      List(dataset("orders", "raw.orders", Field("amount", "integer", sensitivityTags = Set("financial"))))
    )
    val amount = ColumnReference(ColumnRef("amount", Some("raw.orders")))

    def outputsOf(expr: Expr): Set[String] = {
      val plan = Write(DatasetRef("gold.out"), Project(Read(DatasetRef("raw.orders")), List(NamedExpr("out", expr))))
      SensitivityLineage.propagate(Lineage.trace(plan), contract).head.sensitivityTags
    }

    assert(outputsOf(Arithmetic("*", List(amount, Literal(2, "integer")))) == Set("financial"))
    assert(outputsOf(Cast(amount, "double")) == Set("financial"))
    assert(
      outputsOf(Conditional(List((Comparison(">", amount, Literal(1000, "integer")), Literal("high", "string"))), Some(Literal("low", "string")))) ==
        Set("financial"),
      "a CASE WHEN derived from a tagged column still carries the tag forward, even though the branch values themselves are literals"
    )
  }

  test("propagate unions tags from two differently-tagged sources feeding one output") {
    val contract = contractWith(
      List(
        dataset(
          "orders",
          "raw.orders",
          Field("amount", "integer", sensitivityTags = Set("financial")),
          Field("email", "string", sensitivityTags = Set("pii"))
        )
      )
    )
    val plan = Write(
      DatasetRef("gold.out"),
      Project(
        Read(DatasetRef("raw.orders")),
        List(
          NamedExpr(
            "combined",
            Arithmetic(
              "+",
              List(
                ColumnReference(ColumnRef("amount", Some("raw.orders"))),
                Cast(ColumnReference(ColumnRef("email", Some("raw.orders"))), "integer")
              )
            )
          )
        )
      )
    )

    val result = SensitivityLineage.propagate(Lineage.trace(plan), contract)
    assert(result.head.sensitivityTags == Set("financial", "pii"))
  }

  test("propagate does not cross-attribute a tag from one dataset's field to a same-named field on another, untagged dataset") {
    val contract = contractWith(
      List(
        dataset("orders", "raw.orders", Field("id", "integer")),
        dataset("customers", "raw.customers", Field("id", "integer", sensitivityTags = Set("pii")))
      )
    )
    // order_id derives only from raw.orders.id, which is NOT tagged -
    // asserting only "no PII tag anywhere" wouldn't distinguish correct
    // matching from a bug that matched by bare name and tagged everything
    // named "id" regardless of which dataset it actually came from.
    val plan = Write(
      DatasetRef("gold.out"),
      Project(Read(DatasetRef("raw.orders")), List(NamedExpr("order_id", ColumnReference(ColumnRef("id", Some("raw.orders"))))))
    )

    val result = SensitivityLineage.propagate(Lineage.trace(plan), contract)
    assert(result.head.sensitivityTags.isEmpty)
  }

  test("propagate matches a tagged input's contract-declared (relative) location against the plan's actual (absolute file:) location") {
    val contract = contractWith(List(dataset("orders", "demo/input/sample.csv", Field("value", "integer", sensitivityTags = Set("internal")))))
    val plan = Write(
      DatasetRef("gold.out"),
      Project(
        Read(DatasetRef("file:/home/user/Invaract/demo/input/sample.csv")),
        List(NamedExpr("value", ColumnReference(ColumnRef("value", Some("file:/home/user/Invaract/demo/input/sample.csv")))))
      )
    )

    val result = SensitivityLineage.propagate(Lineage.trace(plan), contract)
    assert(result.head.sensitivityTags == Set("internal"))
  }

  test("propagate contributes no tags for a source whose qualifier matches no contract input (e.g. a self-join alias)") {
    val contract = contractWith(List(dataset("orders", "raw.orders", Field("id", "integer", sensitivityTags = Set("pii")))))
    val plan = Write(
      DatasetRef("gold.out"),
      Project(Read(DatasetRef("raw.orders"), alias = Some("cur")), List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("cur"))))))
    )

    val result = SensitivityLineage.propagate(Lineage.trace(plan), contract)
    assert(result.head.sensitivityTags.isEmpty)
  }

  test("propagate is 1:1 and order-preserving with the input lineage list") {
    val contract = contractWith(List(dataset("orders", "raw.orders", Field("a", "integer"), Field("b", "integer"))))
    val plan = Write(
      DatasetRef("gold.out"),
      Project(
        Read(DatasetRef("raw.orders")),
        List(
          NamedExpr("a", ColumnReference(ColumnRef("a", Some("raw.orders")))),
          NamedExpr("b", ColumnReference(ColumnRef("b", Some("raw.orders"))))
        )
      )
    )

    val lineage = Lineage.trace(plan)
    val result = SensitivityLineage.propagate(lineage, contract)
    assert(result.map(_.lineage.output.name) == lineage.map(_.output.name))
  }

  // --- plan-aware overload: qualifiers resolved to locations through the plan's own Reads ---

  test("propagate(plan, contract) tags a column read through an alias, which the plan-less overload cannot resolve") {
    val contract = contractWith(List(dataset("orders", "raw.orders", Field("id", "integer", sensitivityTags = Set("pii")))))
    val plan = Write(
      DatasetRef("gold.out"),
      Project(Read(DatasetRef("raw.orders"), alias = Some("cur")), List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("cur"))))))
    )

    assert(SensitivityLineage.propagate(plan, contract).map(_.sensitivityTags) == List(Set("pii")))
    assert(SensitivityLineage.propagate(Lineage.trace(plan), contract).map(_.sensitivityTags) == List(Set.empty[String]))
  }

  test("propagate(plan, contract) tags each side of a self-join (location#n occurrences) and matches the plan-less overload where that already worked") {
    val contract = contractWith(List(dataset("orders", "raw.orders", Field("id", "integer", sensitivityTags = Set("pii")))))
    val join = Join(
      Read(DatasetRef("raw.orders"), alias = Some("raw.orders#0")),
      Read(DatasetRef("raw.orders"), alias = Some("raw.orders#1")),
      JoinType.Inner,
      None
    )
    val plan = Write(DatasetRef("gold.out"), Project(join, List(NamedExpr("theirs", ColumnReference(ColumnRef("id", Some("raw.orders#1")))))))
    assert(SensitivityLineage.propagate(plan, contract).map(_.sensitivityTags) == List(Set("pii")))

    val plain = Write(DatasetRef("gold.out"), Project(Read(DatasetRef("raw.orders")), List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("raw.orders")))))))
    assert(SensitivityLineage.propagate(plain, contract) == SensitivityLineage.propagate(Lineage.trace(plain), contract))
  }

  test("propagate(plan, contract) leaves a column untagged when its alias is shared by reads of different locations") {
    val contract = contractWith(List(dataset("orders", "raw.orders", Field("id", "integer", sensitivityTags = Set("pii")))))
    val union = Union(List(Read(DatasetRef("raw.orders"), alias = Some("t")), Read(DatasetRef("raw.other"), alias = Some("t"))))
    val plan = Write(DatasetRef("gold.out"), Project(union, List(NamedExpr("id", ColumnReference(ColumnRef("id", Some("t")))))))

    assert(SensitivityLineage.propagate(plan, contract).map(_.sensitivityTags) == List(Set.empty[String]))
  }

  // --- sensitiveColumns: what a fingerprint's manifest hides the literals of ---------------------

  test("sensitiveColumns: a contract that tags nothing classifies nothing") {
    val contract = contractWith(List(dataset("orders", "raw.orders", Field("id", "integer"))))
    assert(SensitivityLineage.sensitiveColumns(Read(DatasetRef("raw.orders")), contract) eq com.invaract.fingerprint.SensitiveColumns.None)
  }

  test("sensitiveColumns: a reference reads a tagged field by its name, without regard to case, and by the dataset it was read from") {
    val contract = contractWith(List(
      dataset("customers", "raw.customers", Field("ssn", "string", sensitivityTags = Set("pii")), Field("name", "string")),
      dataset("orders", "raw.orders", Field("ssn", "string"))))
    val plan = Join(Read(DatasetRef("raw.customers"), Some("c")), Read(DatasetRef("raw.orders")), JoinType.Inner)
    val s = SensitivityLineage.sensitiveColumns(plan, contract)
    assert(s.column(ColumnRef("ssn", Some("raw.customers"))))
    assert(s.column(ColumnRef("SSN", Some("c"))), "an alias resolves to the read's location")
    assert(!s.column(ColumnRef("ssn", Some("raw.orders"))), "the same name in a dataset where it is not tagged")
    assert(!s.column(ColumnRef("ssn", None)), "a reference with no qualifier is not guessed at")
    assert(!s.column(ColumnRef("name", Some("raw.customers"))))
    assert(s.column(ColumnRef("ssn", Some("raw.customers"))), "asked again, the qualifier's resolution remembered")
    assert(s.outputs.isEmpty)
  }

  test("sensitiveColumns: the output fields a contract tags, by name, even when no input is tagged") {
    val contract = Contract("c", ContractVersion(1, 0, 0), "active", List(dataset("orders", "raw.orders", Field("id", "integer"))),
      List(Dataset("out", "gold.out", Some("parquet"), Schema(List(Field("email", "string", sensitivityTags = Set("pii")), Field("n", "integer"))))),
      Nil, Map.empty)
    val s = SensitivityLineage.sensitiveColumns(Read(DatasetRef("raw.orders")), contract)
    assert(s.outputs == Set("email"))
    assert(!s.column(ColumnRef("id", Some("raw.orders"))))
  }
}

