// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.ir

import org.scalatest.funsuite.AnyFunSuite

class PlanPrinterSpec extends AnyFunSuite {

  test("render shows the worked example's structure and output derivations") {
    val orders = Read(DatasetRef("raw.orders"))
    val plan = Write(
      DatasetRef("gold.customer_orders"),
      Project(
        orders,
        List(
          NamedExpr("customer_id", ColumnReference(ColumnRef("customer_id", Some("raw.orders")))),
          NamedExpr("lifetime_value", AggregateCall("SUM", ColumnReference(ColumnRef("amount", Some("raw.orders")))))
        )
      )
    )

    val rendered = PlanPrinter.render(plan)

    assert(rendered.contains("Write(gold.customer_orders)"))
    assert(rendered.contains("Project"))
    assert(rendered.contains("Read(raw.orders)"))
    assert(rendered.contains("customer_id = raw.orders.customer_id"))
    assert(rendered.contains("lifetime_value = SUM(raw.orders.amount)"))
  }

  test("render shows join type and renders the condition infix") {
    val orders = Read(DatasetRef("raw.orders"))
    val customers = Read(DatasetRef("raw.customers"))
    val join = Join(
      orders,
      customers,
      JoinType.Inner,
      Some(Comparison(
        "=",
        ColumnReference(ColumnRef("customer_id", Some("raw.orders"))),
        ColumnReference(ColumnRef("id", Some("raw.customers")))
      ))
    )

    val rendered = PlanPrinter.render(join)
    assert(rendered.contains("Join(Inner"))
    assert(rendered.contains("raw.orders.customer_id = raw.customers.id"))
    assert(rendered.contains("Read(raw.orders)"))
    assert(rendered.contains("Read(raw.customers)"))
  }

  test("render lists every branch of a Union") {
    val a = Read(DatasetRef("raw.a"))
    val b = Read(DatasetRef("raw.b"))
    val rendered = PlanPrinter.render(Union(List(a, b)))

    assert(rendered.contains("Union"))
    assert(rendered.contains("Read(raw.a)"))
    assert(rendered.contains("Read(raw.b)"))
  }

  test("render shows GROUP BY and each aggregate on its own line") {
    val orders = Read(DatasetRef("raw.orders"))
    val plan = Aggregate(
      orders,
      groupBy = List(ColumnReference(ColumnRef("customer_id", Some("raw.orders")))),
      aggregates = List(
        NamedExpr("customer_id", ColumnReference(ColumnRef("customer_id", Some("raw.orders")))),
        NamedExpr("order_count", AggregateCall("COUNT", ColumnReference(ColumnRef("order_id", Some("raw.orders")))))
      )
    )

    val rendered = PlanPrinter.render(plan)
    assert(rendered.contains("GROUP BY raw.orders.customer_id"))
    assert(rendered.contains("order_count = COUNT(raw.orders.order_id)"))
  }

  test("render shows an aliased self-join Read distinctly per side") {
    val current = Read(DatasetRef("raw.orders"), alias = Some("cur"))
    val archived = Read(DatasetRef("raw.orders"), alias = Some("arch"))
    val rendered = PlanPrinter.render(Union(List(current, archived)))

    assert(rendered.contains("Read(raw.orders AS cur)"))
    assert(rendered.contains("Read(raw.orders AS arch)"))
  }

  test("render shows an UnknownPlan node's description and any resolvable children") {
    val known = Read(DatasetRef("raw.orders"))
    val rendered = PlanPrinter.render(UnknownPlan("Generate(explode)", sourceType = "Generate", children = List(known)))

    assert(rendered.contains("UnknownPlan(Generate(explode))"))
    assert(rendered.contains("Read(raw.orders)"))
  }

  test("render shows an UnknownExpression inline within a Project column") {
    val orders = Read(DatasetRef("raw.orders"))
    val plan = Project(orders, List(NamedExpr("mystery", UnknownExpression("ScalaUDF(myFunc)", sourceType = "ScalaUDF"))))

    val rendered = PlanPrinter.render(plan)
    assert(rendered.contains("mystery = <unknown: ScalaUDF(myFunc)>"))
  }

  test("render shows Cast, Arithmetic, BooleanExpr, Conditional, UDF, and Alias in their natural forms") {
    val orders = Read(DatasetRef("raw.orders"))
    val amount = ColumnReference(ColumnRef("amount"))
    val status = ColumnReference(ColumnRef("status"))
    val plan = Project(
      orders,
      List(
        NamedExpr("amount_d", Cast(amount, "double")),
        NamedExpr("value", Arithmetic("*", List(amount, Literal(1.2, "double")))),
        NamedExpr("negated", Arithmetic("NEGATE", List(amount))),
        NamedExpr(
          "flag",
          BooleanExpr("AND", List(Comparison("=", status, Literal("ACTIVE", "string")), Comparison(">", amount, Literal(0, "integer"))))
        ),
        NamedExpr(
          "tier",
          Conditional(List((Comparison("=", status, Literal("ACTIVE", "string")), Literal("gold", "string"))), Some(Literal("none", "string")))
        ),
        NamedExpr("risk", UDF(Some("calculateRisk"), List(amount))),
        NamedExpr("struct_field", Alias("renamed_amount", amount))
      )
    )

    val rendered = PlanPrinter.render(plan)
    assert(rendered.contains("amount_d = CAST(amount AS double)"))
    assert(rendered.contains("value = (amount * 1.2)"))
    assert(rendered.contains("negated = NEGATE(amount)"))
    assert(rendered.contains("flag = status = ACTIVE AND amount > 0"))
    assert(rendered.contains("tier = CASE WHEN status = ACTIVE THEN gold ELSE none END"))
    assert(rendered.contains("risk = UDF[calculateRisk](amount)"))
    assert(rendered.contains("struct_field = amount AS renamed_amount"))
  }

  test("render shows a unary BooleanExpr(NOT, ...) and a 3+ operand Arithmetic/BooleanExpr in their prefix forms") {
    val orders = Read(DatasetRef("raw.orders"))
    val a = ColumnReference(ColumnRef("a"))
    val b = ColumnReference(ColumnRef("b"))
    val c = ColumnReference(ColumnRef("c"))
    val plan = Project(
      orders,
      List(
        NamedExpr("not_active", BooleanExpr("NOT", List(ColumnReference(ColumnRef("active"))))),
        NamedExpr("all_three", BooleanExpr("AND", List(a, b, c))),
        NamedExpr("sum_three", Arithmetic("+", List(a, b, c)))
      )
    )

    val rendered = PlanPrinter.render(plan)
    assert(rendered.contains("not_active = NOT active"))
    assert(rendered.contains("all_three = AND(a, b, c)"))
    assert(rendered.contains("sum_three = +(a, b, c)"))
  }

  test("render shows Limit with and without a nonzero offset") {
    val orders = Read(DatasetRef("raw.orders"))
    assert(PlanPrinter.render(Limit(orders, 10)).contains("Limit(10)"))
    assert(PlanPrinter.render(Limit(orders, 10, offset = 5)).contains("Limit(10, offset=5)"))
  }

  // The tests above only ever assert `.contains(...)` on a node's own
  // content, never on which branch/continuation character precedes it —
  // so a bug that swapped which child is treated as "last" (mutating
  // renderChildren's `isLast`) would still leave every asserted substring
  // present somewhere in the output, just under the wrong prefix. Only a
  // full-string comparison against a real multi-level tree pins that down.
  test("render distinguishes branch and continuation prefixes exactly, at nested depth") {
    val plan = Join(
      Union(List(Read(DatasetRef("raw.a")), Read(DatasetRef("raw.b")))),
      Union(List(Read(DatasetRef("raw.c")), Read(DatasetRef("raw.d")))),
      JoinType.Inner
    )

    val rendered = PlanPrinter.render(plan)
    // Built from explicit "\n"-joined lines, not a multi-line
    // stripMargin literal: a stripMargin string's embedded newlines are
    // real bytes in this source file, which a Windows checkout with
    // core.autocrlf can convert to CRLF - silently breaking equality
    // against PlanPrinter's own hardcoded "\n" (an escape sequence, not a
    // literal newline byte, so it survives any line-ending conversion
    // unchanged). Confirmed by a real CI failure on windows-latest.
    val expected = List(
      "Join(Inner)",
      "├─ Union",
      "│  ├─ Read(raw.a)",
      "│  └─ Read(raw.b)",
      "└─ Union",
      "   ├─ Read(raw.c)",
      "   └─ Read(raw.d)",
      ""
    ).mkString("\n")

    assert(rendered == expected)
  }

  test("render shows DISTINCT for an AggregateCall marked distinct, and omits it otherwise") {
    val orders = Read(DatasetRef("raw.orders"))
    val plan = Project(
      orders,
      List(
        NamedExpr("unique_customers", AggregateCall("COUNT", ColumnReference(ColumnRef("customer_id")), distinct = true)),
        NamedExpr("total_orders", AggregateCall("COUNT", ColumnReference(ColumnRef("order_id")), distinct = false))
      )
    )

    val rendered = PlanPrinter.render(plan)
    assert(rendered.contains("unique_customers = COUNT(DISTINCT customer_id)"))
    assert(rendered.contains("total_orders = COUNT(order_id)"))
  }

  test("render omits GROUP BY when an Aggregate has no grouping keys") {
    val orders = Read(DatasetRef("raw.orders"))
    val plan = Aggregate(
      orders,
      groupBy = Nil,
      aggregates = List(NamedExpr("total", AggregateCall("COUNT", ColumnReference(ColumnRef("id")))))
    )

    val rendered = PlanPrinter.render(plan)
    assert(!rendered.contains("GROUP BY"))
    assert(rendered.contains("total = COUNT(id)"))
  }

  test("render shows Sort's direction for ascending and descending keys") {
    val orders = Read(DatasetRef("raw.orders"))
    val plan = Sort(
      orders,
      List(
        SortOrder(ColumnReference(ColumnRef("id")), ascending = true),
        SortOrder(ColumnReference(ColumnRef("value")), ascending = false)
      )
    )

    val rendered = PlanPrinter.render(plan)
    assert(rendered.contains("Sort(id ASC, value DESC)"))
  }

  test("render shows Window's PARTITION BY and ORDER BY, and omits both when absent") {
    val orders = Read(DatasetRef("raw.orders"))
    val windowExprs = List(NamedExpr("rn", Function("ROW_NUMBER", Nil)))

    val withSpec = Window(
      orders,
      windowExprs,
      partitionBy = List(ColumnReference(ColumnRef("customer_id"))),
      orderBy = List(SortOrder(ColumnReference(ColumnRef("order_date")), ascending = true))
    )
    assert(PlanPrinter.render(withSpec).contains("Window(PARTITION BY customer_id ORDER BY order_date)"))

    val withoutSpec = Window(orders, windowExprs)
    assert(PlanPrinter.render(withoutSpec).contains("Window()"))
  }

  test("render shows StructField as dotted-field access, and StructConstruct as a named STRUCT(...) literal") {
    val orders = Read(DatasetRef("raw.orders"))
    val built = StructConstruct(List("zip" -> Literal("94107", "string"), "city" -> ColumnReference(ColumnRef("city", Some("raw.orders")))))
    val plan = Project(orders, List(NamedExpr("z", StructField(built, "zip"))))

    val rendered = PlanPrinter.render(plan)
    assert(rendered.contains("z = STRUCT(zip: 94107, city: raw.orders.city).zip"))
  }

  test("a node two parents share is drawn in full once, then as one line marked (shown above)") {
    val shared = Filter(Read(DatasetRef("raw.orders")), Comparison(">", ColumnReference(ColumnRef("amount")), Literal(0, "int")))
    val plan = Write(DatasetRef("out"), Union(List(Project(shared, List(NamedExpr("a", ColumnReference(ColumnRef("amount"))))), Aggregate(shared, Nil, Nil))))
    assert(
      PlanPrinter.render(plan) ==
        """Write(out)
          |└─ Union
          |   ├─ Project
          |   │  ├─ Filter(amount > 0)
          |   │  │  └─ Read(raw.orders)
          |   │  └─ a = amount
          |   └─ Aggregate
          |      └─ Filter(amount > 0) (shown above)
          |""".stripMargin
    )
  }

  test("a shared node with nothing under it is the same line each time, unmarked") {
    val a = Read(DatasetRef("a"))
    assert(PlanPrinter.render(Join(a, a, JoinType.Inner)) == "Join(Inner)\n├─ Read(a)\n└─ Read(a)\n")
  }

  test("two equal nodes that are not the same object are both drawn in full") {
    def branch = Filter(Read(DatasetRef("a")), Comparison(">", ColumnReference(ColumnRef("x")), Literal(0, "int")))
    val rendered = PlanPrinter.render(Union(List(branch, branch)))
    assert(!rendered.contains(PlanPrinter.ShownAbove))
    assert(rendered.split("\n").count(_.contains("Read(a)")) == 2)
  }

  test("branches that rejoin many times in a row render in lines proportional to the nodes, not the paths") {
    // each step: a node feeding two branches that rejoin - 3 nodes, but twice the paths of the step below;
    // 24 steps are 48 levels, all of them drawn
    val plan = (1 to 24).foldLeft[Plan](Read(DatasetRef("a"))) { (below, i) =>
      Union(List(Filter(below, Literal(true, "boolean")), Project(below, Nil)))
    }
    val lines = PlanPrinter.render(plan).split("\n")
    assert(lines.count(_.endsWith(PlanPrinter.ShownAbove)) == 23)
    // per step: the Union, the Filter, the Project and the line under the Project; then the read under the lowest Filter
    assert(lines.length == 24 * 4 + 1)
  }

  test("render shows a generator, OUTER when it is one, and an expansion's projection count and columns") {
    val orders = Read(DatasetRef("orders"))
    val tags = ColumnReference(ColumnRef("tags"))
    assert(PlanPrinter.render(Generate(orders, Function("explode", List(tags)), List("tag"))).contains("Generate(explode(tags) AS tag)"))
    assert(PlanPrinter.render(Generate(orders, Function("posexplode", List(tags)), List("pos", "col"), outer = true))
      .contains("Generate(OUTER posexplode(tags) AS pos, col)"))
    val e = Expand(orders, List(List(tags, Literal(0, "int")), List(Literal(null, "null"), Literal(1, "int"))), List("tags", "gid"))
    assert(PlanPrinter.render(e).contains("Expand(2 projections AS tags, gid)"))
    assert(PlanPrinter.render(e).contains("Read(orders)"), "the input is drawn beneath")
  }

  test("render with a literal function: each literal is shown as it says, given the whole expression it sits in") {
    val a = ColumnReference(ColumnRef("a"))
    def lit(v: Any) = Literal(v, "string")
    val filter = Comparison("=", a, lit("f"))
    val join = Comparison("=", a, lit("j"))
    val projected = Function("concat", List(a, lit("p")))
    val group = Arithmetic("+", List(a, lit("g")))
    val aggregated = AggregateCall("MAX", Conditional(List((Comparison(">", a, lit("w")), lit("t"))), Some(lit("e"))))
    val partition = Function("lower", List(lit("wp")))
    val order = Function("upper", List(lit("wo")))
    val windowed = Function("rank", List(lit("wc")))
    val sorted = Function("abs", List(lit("s")))
    val generator = Function("explode", List(lit("x")))
    val plan = Write(
      DatasetRef("out"),
      Generate(
        Sort(
          Window(
            Aggregate(
              Project(Join(Filter(Read(DatasetRef("in")), filter), Read(DatasetRef("other")), JoinType.Inner, Some(join)), List(NamedExpr("pc", projected))),
              List(group),
              List(NamedExpr("ac", aggregated))
            ),
            List(NamedExpr("wc", windowed)),
            List(partition),
            List(SortOrder(order))
          ),
          List(SortOrder(sorted))
        ),
        generator,
        List("item")
      )
    )
    val seen = scala.collection.mutable.ListBuffer.empty[(Any, Expr)]
    val rendered = PlanPrinter.render(plan, (l: Literal, whole: Expr) => { seen += (l.value -> whole); s"<${l.value}>" })
    assert(
      seen.toMap == Map(
        "f" -> filter,
        "j" -> join,
        "p" -> Alias("pc", projected),
        "g" -> group,
        "w" -> Alias("ac", aggregated),
        "t" -> Alias("ac", aggregated),
        "e" -> Alias("ac", aggregated),
        "wc" -> Alias("wc", windowed),
        "wp" -> partition,
        "wo" -> order,
        "s" -> sorted,
        "x" -> generator
      )
    )
    assert(rendered.contains("Filter(a = <f>)"))
    assert(rendered.contains("pc = concat(a, <p>)"), "an output column is still drawn as its name and its expression")
    assert(rendered.contains("ac = MAX(CASE WHEN a > <w> THEN <t> ELSE <e> END)"))
    assert(!rendered.contains(" AS pc"), "the alias given as context is not drawn")
  }

  test("render as written: a literal's value, and NULL for a typed null") {
    val plan = Filter(Read(DatasetRef("in")), BooleanExpr("AND", List(Comparison("=", ColumnReference(ColumnRef("a")), Literal("x", "string")), Comparison("=", ColumnReference(ColumnRef("b")), Literal(null, "integer")))))
    assert(PlanPrinter.render(plan) == PlanPrinter.render(plan, PlanPrinter.AsWritten))
    assert(PlanPrinter.render(plan).contains("Filter(a = x AND b = NULL)"))
    assert(PlanPrinter.AsWritten(Literal(1, "integer"), Literal(1, "integer")) == "1")
  }

  /** `steps` steps in a row over `source`, the last of them the plan. */
  private def inARow(steps: Int, source: Plan): Plan = (steps to 1 by -1).foldLeft(source)((p, i) => UnknownPlan(s"step $i", children = List(p)))

  test("a plan as deep as the limit is drawn to its last level") {
    // the root, 49 steps, and the read at level 50
    val lines = PlanPrinter.render(inARow(50, Read(DatasetRef("in")))).linesIterator.toList
    assert(PlanPrinter.MaxDepth == 50)
    assert(lines.size == 51)
    assert(lines.last == "   " * 49 + "└─ Read(in)")
  }

  test("what is under the last level drawn is one line: how many steps, and what they read") {
    val lines = PlanPrinter.render(inARow(51, Read(DatasetRef("in")))).linesIterator.toList
    assert(lines.takeRight(2) == List("   " * 49 + "└─ UnknownPlan(step 51)", "   " * 50 + "└─ ... 1 more step, reading in"))
    val deeper = PlanPrinter.render(inARow(60, Read(DatasetRef("in")))).linesIterator.toList
    assert(deeper.size == 52 && deeper.last == "   " * 50 + "└─ ... 10 more steps, reading in")
    val noRead = PlanPrinter.render(inARow(60, UnknownPlan("made by the job"))).linesIterator.toList
    assert(noRead.last == "   " * 50 + "└─ ... 10 more steps")
  }

  test("a step under the last level drawn is counted once however many it feeds, and five of the datasets read are named") {
    val shared = Limit(Read(DatasetRef("e")), 1)
    def under(reads: String*) =
      PlanPrinter.render(inARow(51, Union(shared :: Limit(shared, 2) :: reads.toList.map(r => Read(DatasetRef(r)))))).linesIterator.toList.last.trim
    // the union, the two limits and the read they share, and the reads given
    assert(under("b", "a", "c", "d") == "└─ ... 8 more steps, reading a, b, c, d, e")
    assert(under("b", "a", "c", "d", "f", "b") == "└─ ... 10 more steps, reading a, b, c, d, e and 1 more")
  }

  test("a plan of tens of thousands of steps is drawn without overflowing the stack") {
    val rendered = PlanPrinter.render(inARow(50000, Read(DatasetRef("in"))))
    assert(rendered.endsWith("└─ ... 49950 more steps, reading in\n") && rendered.length < 10000)
  }
}
