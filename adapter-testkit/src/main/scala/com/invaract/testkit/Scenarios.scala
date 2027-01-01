// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.testkit

import com.invaract.contract.{Contract, ContractParser, LogicalField, LogicalSchema, LogicalType}
import com.invaract.verification.{Capability, VerificationOptions, ViolationType}

/** The conformance scenarios: each is one behaviour every adapter must show, written in no engine's
  * terms. They are small on purpose - one contract, one job, one expected verdict - so a failure
  * names exactly what an adapter does differently, and so a new adapter can pass them one by one.
  *
  * What they cover is deliberate and listed: a capability that is the `focus` of some scenario is
  * *verified* when an adapter claims it; one in `notCovered` is an honest gap in the kit (with the
  * reason), never a silent one - `Conformance.evaluate` reports an adapter's claims on those as
  * unverified, and the kit's own tests fail if a capability is in neither place.
  */
object Scenarios {
  import ColumnSource._

  private val Long = LogicalType.LongType
  private val Str = LogicalType.StringType

  private val orders = ScenarioInput(
    "in/orders",
    LogicalSchema(List(LogicalField("id", Long, nullable = true), LogicalField("amount", Long, nullable = true), LogicalField("label", Str, nullable = true)))
  )

  /** `(name, type, required)` -> the contract's field list, indented to sit under `fields:`. */
  private def fields(indent: Int, fs: (String, String, Boolean)*): String =
    fs.map { case (n, t, req) =>
      val pad = " " * indent
      s"$pad- name: $n\n$pad  type: $t" + (if (req) s"\n$pad  required: true" else "")
    }.mkString("\n")

  private val ordersContractFields = fields(8, ("id", "long", false), ("amount", "long", false), ("label", "string", false))
  private val defaultOutputFields = fields(8, ("id", "long", false), ("total", "long", true))

  /** The columns of a table changed in place: nothing is promised about nullability, because a table format
    * decides that for itself (Delta records every column as nullable). */
  private val dmlOutputFields = fields(8, ("id", "long", false), ("total", "long", false))

  private def contract(
      outputFields: String = defaultOutputFields,
      outputExtras: String = "",
      rules: String = "",
      inputs: String = s"""  - name: orders
                          |    location: in/orders
                          |    schema:
                          |      fields:
                          |$ordersContractFields""".stripMargin,
      outputLocation: String = "out/report",
      otherOutputs: String = ""
  ): Contract = ContractParser.parse(
    s"""id: conformance
       |version: "1.0.0"
       |${if (inputs.isEmpty) "" else "inputs:\n" + inputs}
       |outputs:
       |  - name: report
       |    location: $outputLocation
       |${if (outputExtras.isEmpty) "" else outputExtras + "\n"}    schema:
       |      fields:
       |$outputFields
       |${if (otherOutputs.isEmpty) "" else otherOutputs + "\n"}${if (rules.isEmpty) "" else "rules:\n" + rules + "\n"}""".stripMargin
  )

  /** The orders input, declaring the format `format`. */
  private def ordersIn(format: String): String =
    s"""  - name: orders
       |    location: in/orders
       |    format: $format
       |    schema:
       |      fields:
       |$ordersContractFields""".stripMargin

  private val passThrough = List(OutColumn("id", FromInput(0, "id")), OutColumn("total", NonNullLong(1)))

  private def job(
      columns: List[OutColumn] = passThrough,
      output: ScenarioOutput = ScenarioOutput("out/report"),
      inputs: List[ScenarioInput] = List(orders),
      join: Option[JoinOn] = None,
      filterColumn: Option[String] = None,
      rowChange: Option[RowChange] = None,
      opaqueStep: Boolean = false,
      crossJoin: Boolean = false,
      groupBy: Option[List[String]] = None,
      extraWrites: List[ExtraWrite] = Nil,
      rejoins: Int = 0
  ) = ScenarioJob(
    inputs, columns, output, join, filterColumn, rowChange = rowChange, opaqueStep = opaqueStep, crossJoin = crossJoin, groupBy = groupBy,
    extraWrites = extraWrites, rejoins = rejoins
  )

  /** How many times the rejoining scenarios split their data in two and merge it again: see `ScenarioJob.rejoins`. */
  private val Rejoins = 6

  private val defaults = VerificationOptions()

  /** Orders aggregated by `keyedBy`, writing `id` (that key, under the output's name for it) and the rows per group. */
  private def groupedJob(keyedBy: String) =
    job(columns = List(OutColumn("id", FromInput(0, keyedBy)), OutColumn("total", ColumnSource.RowCount)), groupBy = Some(List(keyedBy)))

  private val tagsType = LogicalType.ArrayType(Str)
  private val tagged = ScenarioInput(
    "in/tagged",
    LogicalSchema(List(LogicalField("id", Long, nullable = true), LogicalField("tags", tagsType, nullable = true)))
  )
  private def taggedContract(declaredTagsType: String) = contract(
    outputFields = fields(8, ("id", "long", false), ("tags", declaredTagsType, false)),
    inputs = s"""  - name: tagged
                |    location: in/tagged
                |    schema:
                |      fields:
                |${fields(8, ("id", "long", false), ("tags", "array<string>", false))}""".stripMargin
  )
  private val taggedJob = job(
    columns = List(OutColumn("id", FromInput(0, "id")), OutColumn("tags", FromInput(0, "tags"))),
    inputs = List(tagged)
  )

  private val customers = ScenarioInput("in/customers", LogicalSchema(List(LogicalField("id", Long, nullable = true))))


  private val profiles = ScenarioInput("in/profiles", LogicalSchema(List(LogicalField("id", Long, nullable = true), LogicalField("segment", Str, nullable = true))))

  /** An output whose fields carry static data-quality properties: `total` is required, `id` is not. */
  private def dqOutputFields(idConstraint: String, totalConstraint: String, totalRequired: Boolean): String =
    s"""        - name: id
       |          type: long$idConstraint
       |        - name: total
       |          type: long${if (totalRequired) "\n          required: true" else ""}$totalConstraint""".stripMargin
  private def rangeGte(bound: Int): String = s"\n          constraints:\n            - type: range\n              gte: $bound"
  private val staticDq = defaults.copy(staticDataQuality = true)

  /** Orders holding these amounts (ids 1, 2, ...), written as `id` and `total`, with `total` declared at least 0: the runtime
    * data-quality scenarios, whose check is about the values the job writes. */
  private def amounts(values: java.lang.Long*): ScenarioInput =
    orders.copy(rows = values.toList.zipWithIndex.map { case (v, i) => Map[String, Any]("id" -> (i + 1).toLong, "amount" -> v, "label" -> s"o${i + 1}") })
  private val runtimeDqContract = contract(outputFields = dqOutputFields("", rangeGte(0), totalRequired = false))
  private def runtimeDqJob(input: ScenarioInput) =
    job(columns = List(OutColumn("id", FromInput(0, "id")), OutColumn("total", FromInput(0, "amount"))), inputs = List(input))
  private val runtimeDq = defaults.copy(runtimeDataQuality = true)

  /** An output partitioned by `label`: the partitioning scenarios. */
  private val partitionedFields =
    """        - name: id
      |          type: long
      |        - name: label
      |          type: string
      |          partitioned: true
      |        - name: total
      |          type: long
      |          required: true""".stripMargin
  /** The orders read as a CSV file and the report written as one, each with the CSV options `inputCsv` and `outputCsv`
    * declare (a YAML mapping): the CSV option scenarios. */
  private def csvContract(inputCsv: String, outputCsv: String): Contract =
    contract(
      inputs = s"""  - name: orders
                  |    location: in/orders
                  |    format: csv
                  |    csv: $inputCsv
                  |    schema:
                  |      fields:
                  |$ordersContractFields""".stripMargin,
      outputExtras = s"    format: csv\n    csv: $outputCsv"
    )

  /** The CSV option scenarios' job: it reads the orders with the options `read` and writes the report with `written`. */
  private def csvJob(read: Map[String, String], written: Map[String, String]): ScenarioJob =
    job(inputs = List(orders.copy(csvOptions = read)), output = ScenarioOutput("out/report", format = "csv", csvOptions = written))

  private val semicolonsWithHeader = Map("delimiter" -> ";", "header" -> "true")

  private def labelled(output: ScenarioOutput) =
    job(columns = List(OutColumn("id", FromInput(0, "id")), OutColumn("label", FromInput(0, "label")), OutColumn("total", NonNullLong(1))), output = output)

  /** The orders input declared with a role (`type:`), for the role-consistency scenarios. */
  private def roleInputs(role: String) =
    s"""  - name: orders
       |    location: in/orders
       |    type: $role
       |    schema:
       |      fields:
       |$ordersContractFields""".stripMargin
  private val roleCheck = defaults.copy(roleConsistency = true)

  /** The orders input with `amount` and `label` tagged sensitive, for the sensitivity scenario. */
  private val sensitiveInputs =
    s"""  - name: orders
       |    location: in/orders
       |    schema:
       |      fields:
       |        - name: id
       |          type: long
       |        - name: amount
       |          type: long
       |          sensitivityTags: [financial]
       |        - name: label
       |          type: string
       |          sensitivityTags: [pii]""".stripMargin

  /** A contract governing two writes: `orders` and `customers` are both declared inputs, `report` is built from the one
    * named and `audit` (`out/audit`) from `customers`, so each output says which inputs it is built from
    * (`Dataset.derivedFrom`). A job under it writes both (`writesAudit`): the report as the scenario says, the audit as a
    * copy of the customers. */
  private val customersInput =
    s"""  - name: customers
       |    location: in/customers
       |    schema:
       |      fields:
       |${fields(8, ("id", "long", false))}""".stripMargin
  private val ordersInput =
    s"""  - name: orders
       |    location: in/orders
       |    schema:
       |      fields:
       |$ordersContractFields""".stripMargin
  private val customersAudit =
    s"""  - name: audit
       |    location: out/audit
       |    derivedFrom: [customers]
       |    schema:
       |      fields:
       |${fields(8, ("id", "long", false))}""".stripMargin
  private def twoOutputContract(reportDerivedFrom: String) = contract(
    outputExtras = s"    derivedFrom: [$reportDerivedFrom]",
    inputs = ordersInput + "\n" + customersInput,
    otherOutputs = customersAudit
  )
  private val writesAudit = List(ExtraWrite(customers, ScenarioOutput("out/audit")))

  /** A second declared output, `audit`, that no scenario job writes. */
  private val auditOutput =
    s"""  - name: audit
       |    location: out/audit
       |    schema:
       |      fields:
       |$defaultOutputFields""".stripMargin

  private val twoInputs =
    s"""  - name: orders
       |    location: in/orders
       |    schema:
       |      fields:
       |$ordersContractFields
       |  - name: profiles
       |    location: in/profiles
       |    schema:
       |      fields:
       |${fields(8, ("id", "long", false), ("segment", "string", false))}""".stripMargin

  private val castAmount = List(OutColumn("id", FromInput(0, "id")), OutColumn("amount_text", CastInput(0, "amount", Str)), OutColumn("total", NonNullLong(1)))
  private val castAmountFields = fields(8, ("id", "long", false), ("amount_text", "string", false), ("total", "long", true))

  /** The default contract, its input and output named by `ref://` ids that resolve to where the job reads and writes. */
  private val referencedContract = contract(
    inputs = s"""  - name: orders
                |    location: ref://orders_in
                |    schema:
                |      fields:
                |$ordersContractFields""".stripMargin,
    outputLocation = "ref://report_out"
  )

  /** Where the `ref://` ids of `referencedContract` are, as the platform's location map or service holds them. */
  private val referencedLocations = Map("orders_in" -> "in/orders", "report_out" -> "out/report")

  val all: List[Scenario] = List(
    Scenario(
      "conforming-write",
      "a write that matches its contract is allowed, and a PASSED validation is published",
      "A team's job reads the declared input and writes the declared output with the declared columns. Invaract lets it run and records that the check passed.",
      Set(Capability.CheckInputExistence, Capability.CheckLocation, Capability.CheckSchema, Capability.ReportingNotifications),
      contract(), job(), defaults, Expectation.Pass
    ),
    Scenario(
      "wrong-output-location",
      "a write to a location other than the contract's is blocked, and a FAILED validation is published",
      "A job writes its report to a different folder than the contract promises, say a test folder in production. Invaract stops it before anything is written.",
      Set(Capability.CheckLocation, Capability.ReportingNotifications),
      contract(), job(output = ScenarioOutput("out/elsewhere")), defaults, Expectation.Reject(Set(ViolationType.OutputLocationMismatch))
    ),
    Scenario(
      "missing-output-field",
      "a declared output field the job does not produce is blocked",
      "The contract promises a customer_name column but the job's output no longer has it, which would break whoever reads the data. Invaract stops the write.",
      Set(Capability.CheckSchema),
      contract(outputFields = fields(8, ("id", "long", false), ("total", "long", true), ("customer_name", "string", true))),
      job(), defaults, Expectation.Reject(Set(ViolationType.MissingOutputField))
    ),
    Scenario(
      "output-type-mismatch",
      "an output column of a different type than declared is blocked",
      "The contract says id is a number but the job turns it into text, which would break whoever reads the report. Invaract stops the write.",
      Set(Capability.CheckSchema),
      contract(), job(columns = List(OutColumn("id", CastInput(0, "id", Str)), OutColumn("total", NonNullLong(1)))),
      defaults, Expectation.Reject(Set(ViolationType.OutputFieldTypeMismatch))
    ),
    Scenario(
      "extended-type-not-produced",
      "a declared interval, json, geography or time column is not satisfied by a column of another type - a type an engine lacks is a mismatch, never a pass",
      "The contract promises a special type (time, JSON, interval or geography) but the job produces something else, perhaps because its engine has no such type. Invaract treats that as a mismatch and never waves it through.",
      Set(Capability.CheckSchema),
      contract(outputFields = fields(8, ("id", "long", false), ("total", "interval", true))),
      job(), defaults, Expectation.Reject(Set(ViolationType.OutputFieldTypeMismatch))
    ),
    Scenario(
      "row-level-delete-checked-as-write",
      "a row-level DELETE is recognized as a write to its table: aimed at a table the contract does not declare, it is blocked",
      "A job deletes rows from a table the contract does not mention. Invaract treats the delete as a write to that table and stops it.",
      Set(Capability.WriteRowLevelDml, Capability.CheckLocation),
      contract(outputFields = dmlOutputFields, inputs = "", outputLocation = "out/declared"),
      job(output = ScenarioOutput("out/elsewhere", format = "delta"), rowChange = Some(RowChange.FilteredDelete)),
      defaults, Expectation.Reject(Set(ViolationType.OutputLocationMismatch)),
      operations = Set(Capability.WriteRowLevelDml)
    ),
    Scenario(
      "row-level-delete-own-table-is-not-an-input",
      "with rejectUndeclaredInputs, a row-level DELETE is not blocked for reading the table it changes",
      "A job deletes rows from its own output table. Invaract does not complain that the table counts as an unapproved input, because a delete has to look at the rows it changes.",
      Set(Capability.WriteRowLevelDml),
      contract(outputFields = dmlOutputFields, inputs = ""),
      job(output = ScenarioOutput("out/report", format = "delta"), rowChange = Some(RowChange.FilteredDelete)),
      VerificationOptions(rejectUndeclaredInputs = true), Expectation.Pass,
      operations = Set(Capability.WriteRowLevelDml)
    ),
    Scenario(
      "unconditional-delete-forbidden",
      "a DELETE with no predicate is blocked when the contract carries forbid_unconditional_delete",
      "The contract forbids deleting every row at once, and a job runs a delete with no condition. Invaract stops it.",
      Set(Capability.RulesDml, Capability.WriteRowLevelDml),
      contract(outputFields = dmlOutputFields, inputs = "", rules = "  - type: forbid_unconditional_delete"),
      job(output = ScenarioOutput("out/report", format = "delta"), rowChange = Some(RowChange.UnconditionalDelete)),
      defaults, Expectation.Reject(Set(ViolationType.RuleUnconditionalDelete)),
      operations = Set(Capability.WriteRowLevelDml)
    ),
    Scenario(
      "always-true-delete-forbidden",
      "a DELETE whose predicate is true of every row (WHERE 1 = 1) is blocked like one with no predicate",
      "The contract forbids deleting every row at once, and a job's delete has a condition that is always true, so it still deletes everything. Invaract stops it.",
      Set(Capability.RulesDml, Capability.WriteRowLevelDml),
      contract(outputFields = dmlOutputFields, inputs = "", rules = "  - type: forbid_unconditional_delete"),
      job(output = ScenarioOutput("out/report", format = "delta"), rowChange = Some(RowChange.AlwaysTrueDelete)),
      defaults, Expectation.Reject(Set(ViolationType.RuleUnconditionalDelete)),
      operations = Set(Capability.WriteRowLevelDml)
    ),
    Scenario(
      "filtered-delete-allowed",
      "a DELETE with a predicate passes a contract that carries forbid_unconditional_delete",
      "Same contract, but the job deletes only the rows matching a condition. Invaract lets it through.",
      Set(Capability.RulesDml, Capability.WriteRowLevelDml),
      contract(outputFields = dmlOutputFields, inputs = "", rules = "  - type: forbid_unconditional_delete"),
      job(output = ScenarioOutput("out/report", format = "delta"), rowChange = Some(RowChange.FilteredDelete)),
      defaults, Expectation.Pass,
      operations = Set(Capability.WriteRowLevelDml)
    ),
    Scenario(
      "catalog-required-output-unregistered",
      "an output the contract requires to be registered in a catalog is blocked when it is written to a bare path",
      "The contract says the output must be a registered table other teams can find, but the job writes to a bare folder. Invaract stops it.",
      Set(Capability.CheckCatalogRegistration),
      contract(outputExtras = "    catalog:\n      required: true"), job(), defaults,
      Expectation.Reject(Set(ViolationType.MissingOutputCatalogRegistration))
    ),
    Scenario(
      "catalog-required-output-registered",
      "an output the contract requires to be registered in a catalog is allowed when it is written as a catalog table",
      "The job writes to the registered table the contract requires. Invaract lets it through.",
      Set(Capability.CheckCatalogRegistration),
      contract(outputExtras = "    catalog:\n      required: true"),
      job(output = ScenarioOutput("out/report", saveMode = "append", registeredAs = Some("conformance_report"))), defaults, Expectation.Pass
    ),
    Scenario(
      "output-nullability-mismatch",
      "a column declared required that the job can leave null is blocked",
      "The contract says a column must always have a value, but the job can produce empty values there. Invaract stops it.",
      Set(Capability.CheckSchema),
      contract(outputFields = fields(8, ("id", "long", true), ("total", "long", true))),
      job(), defaults, Expectation.Reject(Set(ViolationType.OutputFieldNullabilityMismatch))
    ),
    Scenario(
      "undeclared-output-column-allowed-by-default",
      "with rejectUndeclaredFields off, an output column the contract does not declare is allowed",
      "A job adds an extra column the contract does not list. With the no-extra-columns option off, Invaract allows it, because most teams add columns over time.",
      Set(Capability.CheckSchema),
      contract(), job(columns = passThrough :+ OutColumn("extra", FromInput(0, "label"))), defaults, Expectation.Pass
    ),
    Scenario(
      "undeclared-output-column-rejected",
      "with rejectUndeclaredFields, an output column the contract does not declare is blocked",
      "A strict team turns on the no-extra-columns option. A job that adds an unlisted column, perhaps by accident or perhaps personal data, is stopped.",
      Set(Capability.CheckSchema),
      contract(), job(columns = passThrough :+ OutColumn("extra", FromInput(0, "label"))),
      defaults.copy(rejectUndeclaredFields = true), Expectation.Reject(Set(ViolationType.UndeclaredOutputColumn))
    ),
    Scenario(
      "declared-input-not-read",
      "a declared input the job never reads is blocked",
      "The contract says the job is built from the orders data, but the job never reads it. Invaract reports that the job is not using what the contract says it uses.",
      Set(Capability.CheckInputExistence),
      contract(inputs =
        s"""  - name: orders
           |    location: in/orders
           |    schema:
           |      fields:
           |$ordersContractFields
           |  - name: customers
           |    location: in/customers
           |    schema:
           |      fields:
           |${fields(8, ("id", "long", false))}""".stripMargin
      ),
      job(), defaults, Expectation.Reject(Set(ViolationType.MissingInput))
    ),
    Scenario(
      "undeclared-input-rejected",
      "with rejectUndeclaredInputs, reading a dataset the contract does not declare is blocked",
      "With the strict option on, a job reads a dataset the contract never mentions. Invaract stops it, so nobody quietly pulls in an unapproved source.",
      Set(Capability.CheckInputExistence),
      contract(), job(inputs = List(orders, customers), join = Some(JoinOn("id", "id"))),
      defaults.copy(rejectUndeclaredInputs = true), Expectation.Reject(Set(ViolationType.UndeclaredInput))
    ),
    Scenario(
      "derived-from-excuses-an-input-the-output-is-not-built-from",
      "an input that feeds only another of the contract's outputs is not required of a write to this one",
      "A contract has two outputs built from different inputs. The job writes both; the write of the first does not read the second one's input, and that is fine: Invaract does not demand it of that write.",
      Set(Capability.CheckInputExistence),
      twoOutputContract("orders"), job(extraWrites = writesAudit), defaults, Expectation.Pass
    ),
    Scenario(
      "derived-from-requires-every-source-of-the-output",
      "reading an input that is not a source of the output does not stand in for the one that is",
      "The job's write of one output skips the input that output is built from and reads the other output's source instead. Invaract still reports the missing input.",
      Set(Capability.CheckInputExistence),
      twoOutputContract("customers"), job(extraWrites = writesAudit), defaults, Expectation.Reject(Set(ViolationType.MissingInput))
    ),
    Scenario(
      "derived-from-rejects-a-read-of-another-outputs-source",
      "with rejectUndeclaredInputs, reading a declared input that is not a source of this output is blocked",
      "With the strict option on, a job's write of one output reads an input that belongs to the other output. Invaract stops it as an unapproved source for this output.",
      Set(Capability.CheckInputExistence),
      twoOutputContract("orders"), job(inputs = List(orders, customers), join = Some(JoinOn("id", "id")), extraWrites = writesAudit),
      defaults.copy(rejectUndeclaredInputs = true), Expectation.Reject(Set(ViolationType.UndeclaredInput))
    ),
    Scenario(
      "an-undeclared-second-write-is-blocked",
      "a job that writes every declared output and also writes somewhere the contract does not mention is blocked at that write",
      "A job writes its report and its audit as the contract says, then also copies the customers somewhere else. Invaract allows the declared writes and stops the extra one: a job writes only where its contract says.",
      Set(Capability.CheckLocation),
      twoOutputContract("orders"),
      job(extraWrites = writesAudit :+ ExtraWrite(customers, ScenarioOutput("out/stray"))),
      // a write that lands on no declared output is held to every declared input, so the copy of the customers is also
      // reported for not reading the orders
      defaults, Expectation.Reject(Set(ViolationType.OutputLocationMismatch, ViolationType.MissingInput))
    ),
    Scenario(
      "declared-output-never-written",
      "a job that never writes one of its contract's declared outputs is refused before anything runs",
      "A contract promises two outputs, a report and an audit. The job writes the report, correctly, but never the audit. Invaract refuses the job: an output the contract says the job writes, it must write.",
      Set(Capability.CheckOutputsWritten),
      contract(otherOutputs = auditOutput), job(), defaults, Expectation.Reject(Set(ViolationType.MissingOutput))
    ),
    Scenario(
      "unrecognized-step-keeps-the-reads-beneath-it-visible",
      "a step the adapter cannot represent does not hide the input that is read beneath it",
      "A job passes its data through a step Invaract cannot interpret (a custom or unusual operation). The data still came from the declared input, and Invaract still sees that.",
      Set(Capability.CheckInputExistence),
      contract(), job(opaqueStep = true), defaults, Expectation.Pass
    ),
    Scenario(
      "unrecognized-step-does-not-hide-an-undeclared-read",
      "with rejectUndeclaredInputs, a dataset read beneath a step the adapter cannot represent is still blocked",
      "A job hides an unapproved source behind a step Invaract cannot interpret, hoping it will not be noticed. Invaract still finds it and stops the write.",
      Set(Capability.CheckInputExistence),
      contract(), job(inputs = List(orders, customers), join = Some(JoinOn("id", "id")), opaqueStep = true),
      defaults.copy(rejectUndeclaredInputs = true), Expectation.Reject(Set(ViolationType.UndeclaredInput))
    ),
    Scenario(
      "rejoining-branches-keep-the-read-beneath-them-visible",
      "a job whose data is split into branches that are merged again, several times over, still reads its declared input",
      "A job sends its data down two paths and merges them back together, over and over, before writing it. The data still came from the declared input, and Invaract still sees that, however many times the paths split and rejoin.",
      Set(Capability.CheckInputExistence),
      contract(), job(rejoins = Rejoins), defaults, Expectation.Pass
    ),
    Scenario(
      "rejoining-branches-do-not-hide-an-undeclared-read",
      "with rejectUndeclaredInputs, a dataset read beneath branches that are merged again is still blocked",
      "A job joins in an unapproved source and then sends the data down paths that split and rejoin, over and over. Invaract still finds the unapproved source beneath them and stops the write.",
      Set(Capability.CheckInputExistence),
      contract(), job(inputs = List(orders, customers), join = Some(JoinOn("id", "id")), rejoins = Rejoins),
      defaults.copy(rejectUndeclaredInputs = true), Expectation.Reject(Set(ViolationType.UndeclaredInput))
    ),
    Scenario(
      "output-format-matches",
      "an output whose format is what the contract declares is allowed",
      "The contract says the output is Parquet and the job writes Parquet. Invaract lets it through.",
      Set(Capability.CheckFormat),
      contract(outputExtras = "    format: parquet"), job(), defaults, Expectation.Pass
    ),
    Scenario(
      "output-format-mismatch",
      "an output written in a different format than the contract declares is blocked",
      "The contract says Parquet but the job writes CSV, which readers cannot parse the same way. Invaract stops it.",
      Set(Capability.CheckFormat),
      contract(outputExtras = "    format: parquet"), job(output = ScenarioOutput("out/report", format = "csv")),
      defaults, Expectation.Reject(Set(ViolationType.OutputFormatMismatch))
    ),
    Scenario(
      "output-save-mode-matches",
      "an output written with the save mode the contract declares is allowed",
      "The contract says the job must add to the table (append) and it does. Invaract lets it through.",
      Set(Capability.CheckSaveMode),
      contract(outputExtras = "    saveMode: overwrite"), job(), defaults, Expectation.Pass
    ),
    Scenario(
      "output-save-mode-mismatch",
      "an output written with a different save mode than the contract declares is blocked",
      "The contract says append, but the job overwrites the table and wipes its history. Invaract stops it.",
      Set(Capability.CheckSaveMode),
      contract(outputExtras = "    saveMode: append"), job(), defaults, Expectation.Reject(Set(ViolationType.OutputSaveModeMismatch))
    ),
    Scenario(
      "partitioned-output-matches",
      "an output written partitioned by the keys the contract declares is allowed",
      "The contract says the report is split into one folder per label, and the job writes it that way. Invaract lets it through.",
      Set(Capability.CheckPartitioning),
      contract(outputFields = partitionedFields), labelled(ScenarioOutput("out/report", partitionBy = List("label"))), defaults, Expectation.Pass
    ),
    Scenario(
      "partitioned-output-written-unpartitioned",
      "an output the contract declares partitioned, written without partitions, is blocked",
      "The contract says the report is split into one folder per label, which the teams reading it rely on, but the job writes it as one flat folder. Invaract stops it.",
      Set(Capability.CheckPartitioning),
      contract(outputFields = partitionedFields), labelled(ScenarioOutput("out/report")), defaults, Expectation.Reject(Set(ViolationType.OutputPartitioningMismatch))
    ),
    Scenario(
      "partition-overwrite-mode-mismatch",
      "an overwrite that replaces every partition, where the contract says only the partitions written are replaced, is blocked",
      "The contract says a rerun replaces only the labels it writes, but the job's overwrite would wipe every other label too. Invaract stops it before anything is lost.",
      Set(Capability.CheckPartitioning),
      contract(outputFields = partitionedFields, outputExtras = "    partitionOverwriteMode: dynamic"),
      labelled(ScenarioOutput("out/report", partitionBy = List("label"))), defaults, Expectation.Reject(Set(ViolationType.OutputPartitioningMismatch))
    ),
    Scenario(
      "csv-options-match",
      "CSV files read and written with the options the contract declares are allowed",
      "The contract says the orders file is separated by semicolons with a header line, and the report by pipes; the job reads and writes them that way. Invaract lets it through.",
      Set(Capability.CheckCsvOptions),
      csvContract("{ delimiter: \";\", header: true }", "{ delimiter: \"|\" }"), csvJob(semicolonsWithHeader, Map("delimiter" -> "|")), defaults,
      Expectation.Pass
    ),
    Scenario(
      "csv-output-options-mismatch",
      "a CSV output written with another delimiter than the contract declares is blocked",
      "The contract says the report is separated by semicolons, which the teams loading it rely on, but the job writes commas. Invaract stops it.",
      Set(Capability.CheckCsvOptions),
      csvContract("{ delimiter: \";\" }", "{ delimiter: \";\" }"), csvJob(Map("delimiter" -> ";"), Map("delimiter" -> ",")), defaults,
      Expectation.Reject(Set(ViolationType.OutputCsvOptionsMismatch))
    ),
    Scenario(
      "csv-input-options-mismatch",
      "a CSV input read as if its first line named the columns, when the contract says it does not, is blocked",
      "The contract says the orders file has no header line, but the job reads its first line as column names and silently drops the first order. Invaract stops it.",
      Set(Capability.CheckCsvOptions),
      csvContract("{ delimiter: \";\", header: false }", "{ delimiter: \"|\" }"), csvJob(semicolonsWithHeader, Map("delimiter" -> "|")), defaults,
      Expectation.Reject(Set(ViolationType.InputCsvOptionsMismatch))
    ),
    Scenario(
      "nested-type-matches",
      "a nested output column of the declared structure is allowed",
      "A column holding a list or a record (a list of tags, say) has the structure the contract describes. Invaract lets it through.",
      Set(Capability.CheckNestedTypes),
      taggedContract("array<string>"), taggedJob, defaults, Expectation.Pass
    ),
    Scenario(
      "nested-type-mismatch",
      "a nested output column whose element type differs from the declared one is blocked",
      "The list of tags the job produces holds numbers where the contract says text. Invaract looks inside the structure, not just at the word list, and stops it.",
      Set(Capability.CheckNestedTypes),
      taggedContract("array<int>"), taggedJob, defaults, Expectation.Reject(Set(ViolationType.OutputFieldTypeMismatch))
    ),
    Scenario(
      "required-filter-column-present",
      "a required_filter_columns rule is satisfied when the job filters on that column",
      "The contract requires every job to filter on a date column so nobody scans the whole history. The job filters on it. Invaract lets it through.",
      Set(Capability.RulesPlanShape),
      contract(rules = "  - type: required_filter_columns\n    columns: [amount]"), job(filterColumn = Some("amount")),
      defaults, Expectation.Pass
    ),
    Scenario(
      "required-filter-column-missing",
      "a required_filter_columns rule is violated when the job never filters on that column",
      "Same rule, but the job never filters on the date column. Invaract stops it.",
      Set(Capability.RulesPlanShape),
      contract(rules = "  - type: required_filter_columns\n    columns: [amount]"), job(),
      defaults, Expectation.Reject(Set(ViolationType.RuleRequiredFilterColumnsViolation))
    ),
    Scenario(
      "forbid-cross-join-allows-a-keyed-join",
      "a forbid_cross_join rule is satisfied when the inputs are joined on a column",
      "The contract bans accidental all-pairs joins, which can explode a table. The job joins on a matching column. Invaract lets it through.",
      Set(Capability.RulesPlanShape),
      contract(inputs = twoInputs, rules = "  - type: forbid_cross_join"),
      job(inputs = List(orders, profiles), join = Some(JoinOn("id", "id"))), defaults, Expectation.Pass
    ),
    Scenario(
      "forbid-cross-join-blocks-a-cartesian-product",
      "a forbid_cross_join rule is violated when two inputs are joined with no condition",
      "The job joins two tables with no condition, pairing every row with every row. Invaract stops it.",
      Set(Capability.RulesPlanShape),
      contract(inputs = twoInputs, rules = "  - type: forbid_cross_join"),
      job(inputs = List(orders, profiles), crossJoin = true), defaults, Expectation.Reject(Set(ViolationType.RuleCrossJoinViolation))
    ),
    Scenario(
      "required-join-columns-present",
      "a required_join_columns rule is satisfied when the inputs are joined by equality on that column",
      "The contract requires joins to use customer_id. The job joins on it. Invaract lets it through.",
      Set(Capability.RulesPlanShape),
      contract(inputs = twoInputs, rules = "  - type: required_join_columns\n    columns: [id]"),
      job(inputs = List(orders, profiles), join = Some(JoinOn("id", "id"))), defaults, Expectation.Pass
    ),
    Scenario(
      "required-join-columns-missing",
      "a required_join_columns rule is violated when the join is not on that column",
      "The job joins on some other column, so the result could mix up customers. Invaract stops it.",
      Set(Capability.RulesPlanShape),
      contract(inputs = twoInputs, rules = "  - type: required_join_columns\n    columns: [amount]"),
      job(inputs = List(orders, profiles), join = Some(JoinOn("id", "id"))), defaults,
      Expectation.Reject(Set(ViolationType.RuleRequiredJoinColumnsViolation))
    ),
    Scenario(
      "required-group-by-present",
      "a required_group_by rule is satisfied when the job aggregates by that column",
      "The contract requires totals per customer. The job groups by customer. Invaract lets it through.",
      Set(Capability.RulesPlanShape),
      contract(rules = "  - type: required_group_by\n    columns: [id]"), groupedJob(keyedBy = "id"), defaults, Expectation.Pass
    ),
    Scenario(
      "required-group-by-wrong-keys",
      "a required_group_by rule is violated when the job aggregates by a different column, even one the output renames to the required name",
      "The job groups by region, then renames the column to customer so the output looks right. Invaract notices the real grouping and stops it.",
      Set(Capability.RulesPlanShape),
      contract(rules = "  - type: required_group_by\n    columns: [id]"), groupedJob(keyedBy = "amount"), defaults,
      Expectation.Reject(Set(ViolationType.RuleRequiredGroupByViolation))
    ),
    Scenario(
      "fingerprint-flags-nothing-for-a-deterministic-job",
      "with computeFingerprint, a job built only from deterministic columns reports no non-deterministic output",
      "With fingerprinting on, a job that gives the same answer on every run is reported as repeatable.",
      Set(Capability.AnalysisFingerprint, Capability.AnalysisFunctionCatalog),
      contract(), job(), defaults.copy(computeFingerprint = true), Expectation.Pass, expectNonDeterministic = Some(Set.empty)
    ),
    Scenario(
      "fingerprint-flags-a-generated-id",
      "a column the engine generates afresh per row is reported non-deterministic, whatever the engine calls the function",
      "A job adds a random unique id to every row. Invaract reports that column as different on every run, so teams know a re-run will not match.",
      Set(Capability.AnalysisFingerprint, Capability.AnalysisFunctionCatalog),
      contract(outputFields = fields(8, ("id", "long", false), ("total", "long", true), ("token", "string", true))),
      job(columns = passThrough :+ OutColumn("token", UniqueId)), defaults.copy(computeFingerprint = true), Expectation.Pass,
      expectNonDeterministic = Some(Set("token"))
    ),
    Scenario(
      "static-data-quality-proves-a-constant",
      "with staticDataQuality, a required column built from a constant is proven to satisfy its declared range, and the proof is reported",
      "The contract says total must be between 0 and 100 and the job sets it to a fixed 1. Invaract can prove that from the job alone, and says so.",
      Set(Capability.AnalysisStaticDataQuality),
      contract(outputFields = dqOutputFields("", rangeGte(0), totalRequired = true)), job(), staticDq, Expectation.Pass,
      analysis = Analysis(dataQuality = Some(Set("total" -> "Guaranteed")))
    ),
    Scenario(
      "a-filter-that-rules-nulls-out-meets-a-required-column",
      "a required column copied from an input that allows nulls is let through when the job's own filter leaves none, and the proof is reported",
      "The contract says total must always have a value, and it is copied from a column that can be empty. The job keeps only the rows where it is above 0, so none is empty, and Invaract lets the job through.",
      Set(Capability.AnalysisStaticDataQuality, Capability.CheckSchema),
      contract(outputFields = dqOutputFields("", "", totalRequired = true)),
      job(columns = List(OutColumn("id", FromInput(0, "id")), OutColumn("total", FromInput(0, "amount"))), filterColumn = Some("amount")), staticDq, Expectation.Pass,
      analysis = Analysis(dataQuality = Some(Set("total" -> "Guaranteed")))
    ),
    Scenario(
      "static-data-quality-cannot-prove-a-passthrough",
      "with requireProvenConstraints off, a range declared on a column copied from an unconstrained input is reported not guaranteed, and does not block",
      "A team writes values Invaract cannot vouch for and turns the proof requirement off. The range on a copied column is reported as not guaranteed, and does not block.",
      Set(Capability.AnalysisStaticDataQuality),
      contract(outputFields = dqOutputFields(rangeGte(0), "", totalRequired = true)), job(), staticDq.copy(requireProvenConstraints = false),
      Expectation.Pass, analysis = Analysis(dataQuality = Some(Set("id" -> "NotGuaranteed", "total" -> "Guaranteed")))
    ),
    Scenario(
      "an-unproven-constraint-is-blocked-by-default",
      "by default, a range declared on a column copied from an unconstrained input refuses the write: nothing shows it holds",
      "The contract gives a range for a column that is simply copied from an input. Nothing shows the values are in range, so Invaract stops the write rather than let the contract look enforced.",
      Set(Capability.AnalysisStaticDataQuality),
      contract(outputFields = dqOutputFields(rangeGte(0), "", totalRequired = true)), job(), defaults,
      Expectation.Reject(Set(ViolationType.DataQualityUnproven))
    ),
    Scenario(
      "static-data-quality-proves-a-key-from-the-grouping",
      "with staticDataQuality, a column the job groups by is proven to be unique in what it writes, and the proof is reported",
      "The contract says no two rows have the same id, and the job writes one row for each id by grouping on it. Invaract can prove that from the job alone, and says so.",
      Set(Capability.AnalysisStaticDataQuality),
      contract(outputFields = dqOutputFields("\n          constraints:\n            - type: unique", "", totalRequired = false)), groupedJob(keyedBy = "id"), staticDq, Expectation.Pass,
      analysis = Analysis(dataQuality = Some(Set("id" -> "Guaranteed")))
    ),
    Scenario(
      "static-data-quality-violation-blocks",
      "with staticDataQuality, a constant the declared range provably excludes blocks the write",
      "The job sets a column to a fixed value the contract's range rules out, such as -5 where 0 to 100 is allowed. Invaract proves it can never be valid and stops it.",
      Set(Capability.AnalysisStaticDataQuality),
      contract(outputFields = dqOutputFields("", rangeGte(5), totalRequired = false)), job(), staticDq,
      Expectation.Reject(Set(ViolationType.DataQualityViolation)),
      analysis = Analysis(dataQuality = Some(Set("total" -> "Violated")))
    ),
    Scenario(
      "runtime-data-quality-passes",
      "with runtimeDataQuality, rows whose values all meet the output's declared range are written; a value at the bound and an empty value meet it",
      "The contract says total must be 0 or more, and the job writes totals of 5, 0 and one left empty. Every row is checked as it is written, and all of them meet it.",
      Set(Capability.CheckRuntimeDataQuality),
      runtimeDqContract, runtimeDqJob(amounts(5L, 0L, null)), runtimeDq, Expectation.Pass
    ),
    Scenario(
      "runtime-data-quality-violation-blocks",
      "with runtimeDataQuality, a row whose value breaks the output's declared range blocks the write",
      "The contract says total must be 0 or more, and one of the rows the job writes has a total of -3. Invaract finds that row as it is written and stops the output from being published.",
      Set(Capability.CheckRuntimeDataQuality),
      runtimeDqContract, runtimeDqJob(amounts(7L, -3L)), runtimeDq, Expectation.Reject(Set(ViolationType.RuntimeDataQualityViolation))
    ),
    Scenario(
      "runtime-data-quality-repeated-key-blocks",
      "with runtimeDataQuality, a value that two rows share in a column declared unique blocks the write: the check is of the whole write, not of each row",
      "The contract says no two rows have the same total, and two of the rows the job writes do. Neither is wrong alone. Invaract compares the rows of the whole write and stops the output from being published.",
      Set(Capability.CheckRuntimeDataQuality),
      contract(outputFields = dqOutputFields("", "\n          constraints:\n            - type: unique", totalRequired = false)), runtimeDqJob(amounts(7L, 5L, null, 7L, null)), runtimeDq,
      Expectation.Reject(Set(ViolationType.RuntimeDataQualityViolation))
    ),
    Scenario(
      "role-source-contributing-conforms",
      "with roleConsistency, a SOURCE input whose data reaches the output is consistent with its declared role",
      "A dataset the contract calls a source feeds the output, as expected. Invaract finds that consistent.",
      Set(Capability.AnalysisRoleConsistency),
      contract(inputs = roleInputs("SOURCE")), job(), roleCheck, Expectation.Pass,
      analysis = Analysis(roles = Some(Map("orders" -> "Conforms")))
    ),
    Scenario(
      "role-control-contributing-contradicts",
      "with roleConsistency, a CONTROL input whose data reaches the output contradicts its declared role and blocks the write",
      "A dataset the contract calls a control (a lookup or switch that should not supply data) ends up in the output. Invaract stops it.",
      Set(Capability.AnalysisRoleConsistency),
      contract(inputs = roleInputs("CONTROL")), job(), roleCheck, Expectation.Reject(Set(ViolationType.RoleConsistencyViolation)),
      analysis = Analysis(roles = Some(Map("orders" -> "Contradicts")))
    ),
    Scenario(
      "lineage-passthrough-cast-and-constant",
      "each output column traces to the input column it is copied or cast from, and a constant traces to none",
      "For each output column Invaract can say where it came from: copied from this input column, converted from that one, or a fixed value that came from nowhere.",
      Set(Capability.LineageColumnLevel),
      contract(outputFields = castAmountFields), job(columns = castAmount), defaults, Expectation.Pass,
      analysis = Analysis(lineage = Some(Map("id" -> Set(0 -> "id"), "amount_text" -> Set(0 -> "amount"), "total" -> Set.empty)))
    ),
    Scenario(
      "lineage-through-join-and-filter",
      "a column read from the second input of a join traces to that input, and the join and filter do not add sources",
      "A column that came through a join still traces back to the right input, and filtering rows does not add false sources.",
      Set(Capability.LineageColumnLevel),
      contract(outputFields = fields(8, ("id", "long", false), ("segment", "string", false), ("total", "long", true)), inputs = twoInputs),
      job(
        columns = List(OutColumn("id", FromInput(0, "id")), OutColumn("segment", FromInput(1, "segment")), OutColumn("total", NonNullLong(1))),
        inputs = List(orders, profiles), join = Some(JoinOn("id", "id")), filterColumn = Some("amount")
      ),
      defaults, Expectation.Pass,
      analysis = Analysis(lineage = Some(Map("id" -> Set(0 -> "id"), "segment" -> Set(1 -> "segment"), "total" -> Set.empty)))
    ),
    Scenario(
      "sensitivity-follows-a-cast",
      "tags declared on input fields reach the output columns derived from them, through a cast, and only those",
      "An input column is tagged sensitive, say personal data. Output columns built from it, even converted to another type, carry the tag; unrelated ones do not.",
      Set(Capability.AnalysisSensitivityPropagation),
      contract(
        outputFields = fields(8, ("id", "long", false), ("amount_text", "string", false), ("label", "string", false), ("total", "long", true)),
        inputs = sensitiveInputs
      ),
      job(columns = castAmount.dropRight(1) ++ List(OutColumn("label", FromInput(0, "label")), OutColumn("total", NonNullLong(1)))),
      defaults, Expectation.Pass,
      analysis = Analysis(
        sensitivity = Some(Map("id" -> Set.empty, "amount_text" -> Set("financial"), "label" -> Set("pii"), "total" -> Set.empty))
      )
    ),
    Scenario(
      "boundary-filter-is-seen-through",
      "a filter made before a checkpoint or cache still satisfies a required_filter_columns rule, and no declared input is reported hidden",
      "A job saves intermediate results midway (a checkpoint or cache). A filter applied before that point still counts for the rules.",
      Set(Capability.LineageBoundaryResolution),
      contract(rules = "  - type: required_filter_columns\n    columns: [amount]"), job(filterColumn = Some("amount")).copy(boundary = true),
      defaults, Expectation.Pass,
      analysis = Analysis(unverifiableInputs = Some(Set.empty))
    ),
    Scenario(
      "boundary-does-not-excuse-a-missing-input",
      "a declared input that is genuinely never read is still reported missing when the job passes through a checkpoint or cache",
      "Saving intermediate results midway does not let a job get away with never reading a declared input.",
      Set(Capability.LineageBoundaryResolution),
      contract(inputs = twoInputs), job().copy(boundary = true), defaults, Expectation.Reject(Set(ViolationType.MissingInput)),
      analysis = Analysis(unverifiableInputs = Some(Set.empty))
    ),
    Scenario(
      "streaming-write-is-checked-like-a-batch-write",
      "a streaming job whose source is the declared input and whose sink is the declared output is allowed",
      "A continuously running job (a stream) is checked like a one-off job: its source is the declared input and its destination the declared output.",
      Set(Capability.ReadStreaming, Capability.WriteStreaming),
      contract(), job().copy(streaming = true), defaults, Expectation.Pass,
      operations = Set(Capability.ReadStreaming, Capability.WriteStreaming)
    ),
    Scenario(
      "streaming-write-to-the-wrong-location",
      "a streaming job whose sink is not the declared output is blocked",
      "A streaming job writes to the wrong destination. Invaract stops it before it starts.",
      Set(Capability.WriteStreaming),
      contract(), job(output = ScenarioOutput("out/elsewhere")).copy(streaming = true), defaults,
      Expectation.Reject(Set(ViolationType.OutputLocationMismatch)),
      operations = Set(Capability.ReadStreaming, Capability.WriteStreaming)
    ),
    Scenario(
      "untranslatable-write-fails-closed",
      "an operation that changes data but that the adapter cannot translate is blocked as unverifiable, never passed unchecked",
      "A job does something that changes data but that Invaract cannot understand. Invaract assumes the worst and stops it, rather than letting an unchecked change through.",
      Set(Capability.FailClosedUnverifiableWrites),
      contract(), ScenarioJob(List(orders), passThrough, ScenarioOutput("out/report"), untranslatableWrite = true), defaults,
      Expectation.Reject(Set(ViolationType.UnverifiableWrite)),
      operations = Set(Capability.WriteBatch)
    ),
    Scenario(
      "invalid-contract",
      "a contract that is itself unsound is rejected before the job is looked at",
      "The contract itself is broken, for example it contradicts itself. Invaract rejects it up front rather than checking jobs against nonsense.",
      Set.empty,
      ContractParser.parse("id: broken\nversion: \"1.0.0\"\n"), job(), defaults, Expectation.Reject(Set(ViolationType.InvalidContract))
    ),
    // appended, so the scenarios before them keep the numbers adapter documents cite them by
    Scenario(
      "input-format-matches",
      "an input read in the format the contract declares is allowed",
      "The contract says the orders are Parquet files and the job reads them as Parquet. Invaract lets it through.",
      Set(Capability.CheckInputFormat),
      contract(inputs = ordersIn("parquet")), job(), defaults, Expectation.Pass
    ),
    Scenario(
      "input-format-mismatch",
      "an input read in a different format than the contract declares is blocked",
      "The contract says the orders arrive as CSV files, the format their producer publishes, but the job reads the folder as Parquet: it would be reading something other than the orders the contract describes. Invaract stops it.",
      Set(Capability.CheckInputFormat),
      contract(inputs = ordersIn("csv")), job(), defaults, Expectation.Reject(Set(ViolationType.InputFormatMismatch))
    )
  ) ++ attachedThroughConfiguration

  /** The scenarios whose job is attached to Invaract through the engine's own configuration alone (`Attachment`): the
    * contract fetched from a contract registry, OpenLineage published to an endpoint, and `ref://` locations resolved through a location map or a location service,
    * each run on the services the kit stands up, with nothing handed to the adapter in code. */
  private def attachedThroughConfiguration: List[Scenario] = List(
    Scenario(
      "contract-from-registry",
      "a contract named registry://<id>@<version> in the job's configuration is fetched from the registry it names, and a conforming write is allowed",
      "A platform team keeps its contracts in a contract registry and points a job at one by name and version, without touching the job's code. " +
        "Invaract fetches that contract when the job starts and the job, which follows it, runs.",
      Set(Capability.ConfigContractRegistry),
      contract(), job(), defaults, Expectation.Pass, attach = Some(Attachment.Registry())
    ),
    Scenario(
      "contract-from-registry-enforced",
      "the contract fetched from the registry is enforced: a write to a location other than its own is blocked",
      "The contract the platform's registry holds says where the report goes, and the job writes it somewhere else. Invaract enforces the " +
        "contract it fetched, and stops the write.",
      Set(Capability.ConfigContractRegistry),
      contract(), job(output = ScenarioOutput("out/elsewhere")), defaults, Expectation.Reject(Set(ViolationType.OutputLocationMismatch)),
      attach = Some(Attachment.Registry())
    ),
    Scenario(
      "contract-not-in-registry",
      "a contract the registry does not hold stops the job before it runs, with the registry's own message naming the contract and version",
      "The platform points a job at a contract version nobody registered, a typo or a version not yet published. Invaract stops the job " +
        "before it touches any data, and says which contract and version the registry does not have.",
      Set(Capability.ConfigContractRegistry),
      contract(), job(), defaults, Expectation.Stopped(Set("conformance", "1.0.0")), attach = Some(Attachment.Registry(held = false))
    ),
    Scenario(
      "locations-from-map",
      "ref://<id> locations resolve through the location map the job's configuration names, and a conforming write is allowed",
      "A contract names its datasets by id instead of by path, so it runs unchanged in every environment, and the platform gives each " +
        "environment a file saying where each id is. Invaract resolves the ids when the job starts, and the job runs.",
      Set(Capability.ConfigLocationRefs),
      referencedContract, job(), defaults, Expectation.Pass, attach = Some(Attachment.LocationMap(referencedLocations))
    ),
    Scenario(
      "locations-from-map-enforced",
      "a location resolved through the location map is enforced: a write elsewhere is blocked",
      "The platform's file says the report goes to one folder, and the job writes it to another. Invaract checks the write against the " +
        "location it resolved, and stops it.",
      Set(Capability.ConfigLocationRefs),
      referencedContract, job(output = ScenarioOutput("out/elsewhere")), defaults, Expectation.Reject(Set(ViolationType.OutputLocationMismatch)),
      attach = Some(Attachment.LocationMap(referencedLocations))
    ),
    Scenario(
      "locations-from-service",
      "ref://<id> locations resolve by asking the location service the job's configuration names, and a conforming write is allowed",
      "The platform already knows where every dataset lives, in a catalog or a small internal service. Invaract asks it where each id the " +
        "contract names is when the job starts, and the job runs.",
      Set(Capability.ConfigLocationRefs),
      referencedContract, job(), defaults, Expectation.Pass, attach = Some(Attachment.LocationService(referencedLocations))
    ),
    Scenario(
      "location-not-in-service",
      "an id the location service does not hold stops the job before it runs, naming the reference",
      "The contract names a dataset the platform's location service has never heard of. Invaract stops the job before it touches any " +
        "data, and names the dataset it could not find.",
      Set(Capability.ConfigLocationRefs),
      referencedContract, job(), defaults, Expectation.Stopped(Set("ref://report_out")),
      attach = Some(Attachment.LocationService(referencedLocations - "report_out"))
    ),
    Scenario(
      "openlineage-run",
      "with openLineageUrl set, the job is one OpenLineage run: START, then its datasets with their schemas and the contract's verdict, then COMPLETE",
      "The platform runs a lineage service (Marquez, DataHub, a data catalog) and points the job at it in its configuration. " +
        "Every run of the job appears there: what it read, what it wrote and the columns it wrote, and that the write kept to its contract.",
      Set(Capability.ReportingOpenLineage),
      contract(), job(), defaults, Expectation.Pass, attach = Some(Attachment.OpenLineage())
    ),
    Scenario(
      "openlineage-refused",
      "a refused write is published too: the output's contract verdict is FAILED, with the violation, and the run ends FAIL with the reason",
      "The job writes its report to the wrong place, so Invaract stops the write. The lineage service still shows the run, marked failed, " +
        "with the reason, so whoever looks at the graph sees the broken run and why, not a gap.",
      Set(Capability.ReportingOpenLineage),
      contract(), job(output = ScenarioOutput("out/elsewhere")), defaults, Expectation.Reject(Set(ViolationType.OutputLocationMismatch)),
      attach = Some(Attachment.OpenLineage())
    ),
    Scenario(
      "openlineage-unreachable",
      "a lineage endpoint nobody answers costs the job nothing: the job runs and is checked as usual",
      "The lineage service is down during the run. The job still runs and its contract is still checked: lineage is a report, " +
        "and it never stops a job that keeps to its contract.",
      Set(Capability.ReportingOpenLineage),
      contract(), job(), defaults, Expectation.Pass, attach = Some(Attachment.OpenLineage(reachable = false))
    )
  )

  /** Capabilities a job cannot be evidence for, by their nature: how an adapter attaches to a job, what it
    * applies before any job exists, what a mode of installing does. An adapter's claim on one of these is
    * attested by the adapter's own tests, never by this kit, and the report says so. */
  val attested: Map[Capability, String] = Map(
    Capability.PolicyOrganizational -> "applied to the contract at session start, not part of a job",
    Capability.PolicyDataLocation -> "where a job runs is decided before the job does anything, from a description of the platform that no job gives",
    Capability.ConfigZeroCodeInstall -> "how an adapter attaches to a job is engine-specific, not a job",
    Capability.ReportingDryRun -> "dry-run mode is a mode of installing, not a job",
    Capability.WriteStateChange -> "a state change is not a read-transform-write job; each engine has its own",
    Capability.RulesCustom -> "a custom rule type is a class resolved by the engine's own classpath; no neutral way to supply one"
  )

  /** Capabilities a job *could* be evidence for, but the kit cannot check yet - honest gaps in the kit, each with
    * why. An adapter's claim on one of these is reported as an unchecked gap, not as passing. */
  val gaps: Map[Capability, String] = Map.empty

  /** What an adapter that declares a capability `partial` is excused from in a scenario's expected violations, by scenario
    * id; one that declares it `supported` is held to the whole set (`Conformance.expectationFor`). */
  val partialExcuses: Map[String, PartialExcuse] = Map(
    // An adapter that cannot tell which reads fed which write (the Python I/O adapter: every read before a write counts as
    // feeding it, so it never reports a missing input for a valid job) cannot report one that only a single write's own reads
    // would show (docs/PYTHON_ADAPTER_SURVEY.md, D4).
    "an-undeclared-second-write-is-blocked" -> PartialExcuse(
      Capability.CheckInputExistence,
      Set(ViolationType.MissingInput),
      "the stray copy of the customers is reported for not reading the orders, which the job did read before an earlier write"
    )
  )

  /** The scenarios an adapter that declares a capability `partial` may refuse as unverifiable instead (`PartialRefusal`), by id. */
  val partialRefusals: Map[String, PartialRefusal] = Map(
    // A Beam file write states no save mode, so nothing says what an overwrite of it replaces: an adapter that cannot tell
    // refuses a contract that declares it rather than pass the write unchecked.
    "partition-overwrite-mode-mismatch" -> PartialRefusal(
      Capability.CheckPartitioning,
      "a write that states no save mode (a Beam file write) does not say what an overwrite of it replaces, so a declared partitionOverwriteMode cannot be checked"
    )
  )

  /** The scenarios a partial `check.inputExistence` is excused a `MISSING_INPUT` in, with why: the shape the excuse had before it
    * named its capability (it shipped on main with the Python I/O adapter's milestone 0). Kept so code compiled against that
    * keeps linking; read `partialExcuses`. */
  @deprecated("read partialExcuses, which names the capability and the excused violations", "0.4.0")
  val perWriteReadAttribution: Map[String, String] = partialExcuses.collect {
    case (id, e) if e.capability == Capability.CheckInputExistence && e.violationTypes.contains(ViolationType.MissingInput) => id -> e.why
  }

  /** Everything the kit does not verify with a job: `attested` plus `gaps`. */
  val notCovered: Map[Capability, String] = attested ++ gaps

  /** Capabilities some scenario is the evidence for: a scenario's focus, and the operations every job needs. */
  val covered: Set[Capability] = all.flatMap(s => s.focus ++ s.operations).toSet
}
