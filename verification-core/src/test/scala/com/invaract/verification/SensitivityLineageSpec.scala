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

  // --- classify: the tags, and whether they are all there are -----------------------------------------------------

  private val pii = Set("pii")
  private def select(input: Plan, columns: (String, Expr)*): Plan = Write(DatasetRef("gold.out"), Project(input, columns.toList.map { case (n, e) => NamedExpr(n, e) }))
  private def col(name: String, q: String = "raw.customers") = ColumnReference(ColumnRef(name, Some(q)))
  private val customers = Read(DatasetRef("raw.customers"))
  private val who = Field("who", "struct", properties = List(
    Field("city", "string"), Field("pay", "struct", properties = List(Field("salary", "double", sensitivityTags = pii))), Field("note", "struct", sensitivityTags = Set("internal"))))
  private val tagged = contractWith(List(
    dataset("customers", "raw.customers", Field("salary", "double", sensitivityTags = pii), Field("region", "string"), who, Field("free", "struct", sensitivityTags = Set("text"))),
    dataset("orders", "raw.orders", Field("id", "long"))))
  private def one(e: Expr, input: Plan = customers, contract: Contract = tagged): ColumnSensitivity = SensitivityLineage.classify(select(input, "x" -> e), contract).head
  private def tagsOf(e: Expr, input: Plan = customers): Set[String] = one(e, input).tags

  test("classify: a declared column has its tags, and nothing unknown, whether it is tagged or not") {
    assert(one(col("salary")) == ColumnSensitivity("x", pii, Nil))
    assert(one(col("region")) == ColumnSensitivity("x", Set.empty, Nil))
    assert(one(Literal(1, "int")).established)
    assert(!one(col("other")).established)
  }

  test("a column's tags do not depend on the case its name is written in, in the code or in the contract") {
    assert(one(col("SALARY")) == ColumnSensitivity("x", pii, Nil))
    val upper = contractWith(List(dataset("customers", "raw.customers", Field("Salary", "double", sensitivityTags = pii), Field("SALARY", "double", sensitivityTags = Set("old")))))
    assert(one(col("salary"), contract = upper).tags == Set("pii", "old"), "fields that differ only in case: both")
    val plan = select(customers, "x" -> col("SALARY"))
    assert(SensitivityLineage.propagate(plan, tagged).map(_.sensitivityTags) == List(pii))
    assert(SensitivityLineage.propagate(Lineage.trace(plan), tagged).map(_.sensitivityTags) == List(pii))
  }

  test("a tag on a field inside a struct reaches what reads that field or the whole struct, and not what reads another") {
    val pay = StructField(col("who"), "pay")
    assert(one(StructField(pay, "Salary")) == ColumnSensitivity("x", pii, Nil))
    assert(one(pay) == ColumnSensitivity("x", pii, Nil))
    assert(one(col("WHO")) == ColumnSensitivity("x", Set("pii", "internal"), Nil))
    assert(one(StructField(col("who"), "city")) == ColumnSensitivity("x", Set.empty, Nil))
    assert(one(StructField(StructField(col("who"), "note"), "text")) == ColumnSensitivity("x", Set("internal"), Nil), "a field inside a tagged struct")
    assert(one(StructField(col("free"), "text")) == ColumnSensitivity("x", Set("text"), Nil))
    assert(tagsOf(StructField(Function("parse", List(col("who"))), "city")) == Set("pii", "internal"), "which field is read is not known")
    val plan = select(customers, "x" -> StructField(col("who"), "city"))
    assert(SensitivityLineage.propagate(plan, tagged).map(_.sensitivityTags) == List(Set.empty))
    assert(SensitivityLineage.propagate(Lineage.trace(plan), tagged).map(_.sensitivityTags) == List(Set("pii", "internal")), "a lineage alone names only the struct")
  }

  test("a field the contract does not declare is unknown, with what it is inside still counted") {
    assert(one(col("bonus")) == ColumnSensitivity("x", Set.empty, List("the contract does not declare 'bonus' of customers")))
    assert(one(StructField(col("who"), "age")) == ColumnSensitivity("x", Set.empty, List("the contract does not declare 'who.age' of customers")))
    assert(one(StructField(StructField(col("who"), "pay"), "bonus")).unknown.nonEmpty)
    assert(!one(col("whose")).established, "a name that only starts like a struct's")
    val twice = tagged.copy(inputs = tagged.inputs :+ dataset("again", "raw.customers", Field("bonus", "double", sensitivityTags = Set("pay"))))
    assert(one(col("bonus"), contract = twice) == ColumnSensitivity("x", Set("pay"), Nil), "declared by one of two inputs at the location")
  }

  test("a column read from a dataset the contract does not name, or from one of several, is unknown") {
    assert(one(col("a", "raw.other"), Read(DatasetRef("raw.other"))).unknown == List("'a' is read from raw.other, which the contract does not name as an input"))
    val shared = Union(List(Read(DatasetRef("raw.customers"), alias = Some("t")), Read(DatasetRef("raw.orders"), alias = Some("t"))))
    assert(one(col("salary", "t"), shared) == ColumnSensitivity("x", Set.empty, List("'salary' comes from one of several datasets, and the plan does not say which")))
  }

  test("a column from a step Invaract cannot see into carries the tags of everything read beneath it, and may carry more") {
    val step = UnknownPlan("an RDD", "RDDRelation", List(customers))
    val x = ColumnReference(ColumnRef("x"))
    val why = "it comes through RDDRelation, which Invaract cannot see into"
    assert(one(x, step) == ColumnSensitivity("x", Set("pii", "internal", "text"), List(why)))
    assert(one(x, step.copy(children = List(Read(DatasetRef("raw.orders"))))) == ColumnSensitivity("x", Set.empty, List(why)))
    assert(one(x, step.copy(children = Nil)) == ColumnSensitivity("x", Set.empty, List(why)))
    assert(SensitivityLineage.propagate(select(step, "x" -> x), tagged).map(_.sensitivityTags) == List(Set("pii", "internal", "text")))
    assert(one(ColumnReference(ColumnRef("x", Some("nowhere")))).unknown == List("the plan does not say where it comes from"))
  }

  test("classify gives every column in order, each reason once, and nothing for a plan that lists no columns") {
    val step = UnknownPlan("an RDD", "RDDRelation")
    val plan = select(Join(customers, step, JoinType.Inner), "b" -> Arithmetic("+", List(col("bonus"), col("bonus"), ColumnReference(ColumnRef("y")))), "a" -> col("salary"))
    val List(b, a) = SensitivityLineage.classify(plan, tagged)
    assert(b.output == "b" && b.unknown == List("it comes through RDDRelation, which Invaract cannot see into",
      "the contract does not declare 'bonus' of customers", "the contract does not declare 'y' of customers"))
    assert(a == ColumnSensitivity("a", pii, Nil))
    assert(SensitivityLineage.classify(Write(DatasetRef("gold.out"), step), tagged).isEmpty)
  }

  test("classify told the columns each read has does not look for a computed column in a read that lacks it") {
    val left = Project(customers, List(NamedExpr("band", col("salary")), NamedExpr("region", col("region"))))
    val plan = select(Join(left, Read(DatasetRef("raw.orders")), JoinType.Inner), "x" -> ColumnReference(ColumnRef("band")))
    assert(SensitivityLineage.classify(plan, tagged) == List(ColumnSensitivity("x", pii, List("the contract does not declare 'band' of orders"))))
    assert(SensitivityLineage.classify(plan, tagged, _ => Some(Set("id", "salary", "region"))) == List(ColumnSensitivity("x", pii, Nil)))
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

  test("sensitiveColumns: a column no read gives is classified when a step nothing can see into has classified data beneath it") {
    val orders = Read(DatasetRef("raw.orders"))
    def over(beneath: Plan*) = SensitivityLineage.sensitiveColumns(Filter(UnknownPlan("an RDD", "RDD", beneath.toList), Literal(true, "boolean")), tagged)
    assert(over(orders, Filter(customers, Literal(true, "boolean"))).column(ColumnRef("x")))
    assert(over(customers).column(ColumnRef("x", Some("r"))), "a qualifier that is no read's")
    assert(SensitivityLineage.sensitiveColumns(orders, tagged).column(ColumnRef("salary", Some("raw.customers"))), "named for the input it is classified in, read or not")
    assert(!over(customers).column(ColumnRef("region", Some("raw.customers"))), "a read's own column is what the contract says of it")
    assert(!over(orders).column(ColumnRef("x")), "nothing classified beneath it")
    assert(!over().column(ColumnRef("x")))
    val beside = Join(customers, UnknownPlan("an RDD", "RDD", List(orders)), JoinType.Inner)
    assert(!SensitivityLineage.sensitiveColumns(beside, tagged).column(ColumnRef("x")), "classified data beside the step, not beneath it")
  }

  test("sensitiveColumns: the output fields a contract tags, by name, even when no input is tagged") {
    val contract = Contract("c", ContractVersion(1, 0, 0), "active", List(dataset("orders", "raw.orders", Field("id", "integer"))),
      List(Dataset("out", "gold.out", Some("parquet"), Schema(List(Field("email", "string", sensitivityTags = Set("pii")), Field("n", "integer"))))),
      Nil, Map.empty)
    val s = SensitivityLineage.sensitiveColumns(Read(DatasetRef("raw.orders")), contract)
    assert(s.outputs == Set("email"))
    assert(!s.column(ColumnRef("id", Some("raw.orders"))))
  }

  test("sensitiveColumns: a tag on a field inside a struct classifies the struct, of an input and of the output") {
    val contract = tagged.copy(outputs = List(Dataset("out", "gold.out", Some("parquet"), Schema(List(who.copy(name = "person"), Field("n", "integer"))))))
    val twoPeople = contract.copy(inputs = contract.inputs :+ dataset("staff", "raw.staff", who))
    assert(SensitivityLineage.sensitiveColumns(customers, twoPeople).column(ColumnRef("who", Some("raw.customers"))), "one of two inputs with such a column")
    val s = SensitivityLineage.sensitiveColumns(customers, contract)
    assert(s.column(ColumnRef("who", Some("raw.customers"))))
    assert(!s.column(ColumnRef("region", Some("raw.customers"))))
    assert(s.outputs == Set("person"))
  }
}
