// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.sparkadapter


import com.invaract.verification.{ContractViolationException, VerificationOptions, ViolationType}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, LogicalPlan, OverwritePartitionsDynamic}
import org.apache.spark.sql.functions._

import java.nio.file.{Files, Path}

/** Iceberg-specific coverage, separate from `ContractEnforcementRuleSpec`
  * (which is Delta-configured - a session's `spark.sql.extensions`/
  * `spark.sql.catalog.*` config can't mix both). Covers exactly the write
  * shapes/fail-closed behaviors this connector's investigation found:
  * `CreateTableAsSelect`, `OverwritePartitionsDynamic`, and
  * `ReplaceData`/`WriteDelta` row-level DML are new, connector-agnostic
  * `WriteCommandSupport` cases (see that file); `AppendData`/
  * `OverwriteByExpression`/`ReplaceTableAsSelect`/`WriteToStream` were
  * already generic and are confirmed here to cover Iceberg "for free",
  * not just assumed from the Delta precedent. See
  * docs/connectors/iceberg.md for the full investigation.
  */
class IcebergConnectorSpec extends ConnectorSpecBase {
  private var scratchDir: Path = _

  override def beforeAll(): Unit = {
    scratchDir = Files.createTempDirectory("invaract-iceberg-test")

    spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("IcebergConnectorSpec")
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.local.type", "hadoop")
      .config("spark.sql.catalog.local.warehouse", scratchDir.resolve("warehouse").toString)
      // A catalog that decides where a new table is stored (as Iceberg's REST, Hive and Glue catalogs do), unlike the
      // Hadoop catalog above, whose layout Invaract can compute: Iceberg's in-memory catalog.
      .config("spark.sql.catalog.mem", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.mem.catalog-impl", "org.apache.iceberg.inmemory.InMemoryCatalog")
      .config("spark.sql.catalog.mem.warehouse", scratchDir.resolve("mem_warehouse").toString)
      // add_files/migrate/snapshot need a *default* catalog that can
      // resolve both plain native (non-Iceberg) tables AND Iceberg CALL
      // procedures against the same identifier space - SparkSessionCatalog,
      // not "local" above (a plain Hadoop-type catalog, which only ever
      // holds Iceberg tables). Confirmed via a real probe (since deleted)
      // that a Hadoop-type destination catalog specifically rejects
      // migrate (it refuses any table with a pre-existing "custom"
      // location, which every native Spark table has) - JdbcCatalog
      // doesn't have that restriction. H2 is already on this module's test
      // classpath (a transitive dependency, not something added for this),
      // so this needs no new dependency.
      .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
      .config("spark.sql.catalog.spark_catalog.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
      .config("spark.sql.catalog.spark_catalog.uri", s"jdbc:h2:${scratchDir.resolve("catalog_db")}")
      .config("spark.sql.catalog.spark_catalog.warehouse", scratchDir.resolve("default_warehouse").toString)
      // Spark 4 asks the catalog about views, which this one has only from V1 on
      .config("spark.sql.catalog.spark_catalog.jdbc.schema-version", if (SparkTestClasses.onSpark4) "V1" else "V0")
      .config("spark.sql.warehouse.dir", scratchDir.resolve("default_warehouse").toString)
      // See ContractEnforcementRuleSpec's beforeAll for why - same
      // reasoning, and this suite's MERGE/UPDATE/DELETE tests shuffle too.
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .withExtensions(injectContractCheck)
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  // --- Read: batch DataSourceV2Relation (SparkPlanAdapter's new case) ---

  test("translates a batch Iceberg catalog read (DataSourceV2Relation) with a precise location, no fallback needed") {
    val tableName = "local.db.read_test_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    // A bare .load(...) (unlike spark.table(...), confirmed empirically -
    // see the Phase 2 probe, since deleted) analyzes directly to a
    // DataSourceV2Relation with no SubqueryAlias wrapper.
    val df = spark.read.format("iceberg").load(tableName)
    val translated = SparkPlanAdapter.translate(df.queryExecution.analyzed)
    translated.plan match {
      case r: com.invaract.ir.Read =>
        assert(r.dataset.location.nonEmpty)
        assert(!r.dataset.location.contains("DataSourceV2Relation"), "must be a real location, not a toString fallback")
      case other => fail(s"expected ir.Read, got $other")
    }
    assert(translated.diagnostics.isEmpty, "a resolved catalog table read should need no fallback diagnostic")
  }

  test("an Iceberg MERGE, UPDATE and DELETE are traced through the plans Spark rewrites them to, and stored where the table is") {
    val tableName = "local.db.row_level_lineage_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, amount BIGINT, status STRING) USING iceberg")
    spark.range(3).select(col("id"), (col("id") * 10).as("amount"), lit("paid").as("status")).writeTo(tableName).append()
    val sourcePath = scratchDir.resolve("row_level_source").toString.replace('\\', '/')
    spark.range(5).select(col("id"), (col("id") * 100).as("amount")).write.mode("overwrite").parquet(sourcePath)
    spark.read.parquet(sourcePath).createOrReplaceTempView("row_level_source")
    def analyzed(sql: String) = {
      val parsed = spark.sessionState.sqlParser.parsePlan(sql)
      spark.sessionState.analyzer.executeAndCheck(parsed, new org.apache.spark.sql.catalyst.QueryPlanningTracker)
    }
    def traced(sql: String) = {
      val plan = analyzed(sql)
      val info = WriteCommandSupport.combined.lift(plan).getOrElse(fail(s"not a write: ${plan.getClass.getSimpleName}"))
      val lineage = com.invaract.ir.Lineage.traceDetailed(SparkPlanAdapter.translate(plan).plan)
      def side(r: com.invaract.ir.ColumnRef) = s"${if (r.qualifier.exists(_.contains("row_level_source"))) "s" else "t"}.${r.name}"
      (info, lineage.columns.map(c => c.lineage.output.name -> c).toMap, side _, lineage.indirect)
    }
    val location = spark.sql(s"DESCRIBE TABLE EXTENDED $tableName").collect().collectFirst { case r if r.getString(0) == "Location" => r.getString(1) }.get

    val (merged, mergedColumns, side, mergedRows) = traced(s"MERGE INTO $tableName t USING row_level_source s ON t.id = s.id " +
      "WHEN MATCHED AND s.amount > 100 THEN UPDATE SET t.amount = t.amount + s.amount WHEN MATCHED THEN DELETE " +
      "WHEN NOT MATCHED THEN INSERT (id, amount, status) VALUES (s.id, s.amount, 'new')")
    assert(mergedColumns("amount").values.map(side) == Set("t.amount", "s.amount"), "an UPDATE adds the source to the table's; an INSERT copies the source's")
    assert(mergedColumns("id").values.map(side) == Set("t.id", "s.id"))
    assert(mergedRows.map(i => s"${i.kind}:${side(i.source)}").toSet.contains("Filter:s.amount"), "a clause's condition decides which rows it writes")
    assert(merged.createdAt.exists(at => at.stripPrefix("file:").stripSuffix("/") == location.stripPrefix("file:").stripSuffix("/")),
      s"the table's storage, for lineage: ${merged.createdAt} vs $location")

    val (_, updatedColumns, _, _) = traced(s"UPDATE $tableName SET amount = amount * 2 WHERE status = 'paid'")
    assert(updatedColumns("id").lineage.derivation == com.invaract.ir.DerivationKind.Direct && updatedColumns("id").indirect.isEmpty,
      "a column the UPDATE leaves is copied, not computed under its condition")
    assert(updatedColumns("amount").indirect.map(_.source.name) == Set("status"), "an assigned column depends on the condition")

    val (deleted, _, _, deletedRows) = traced(s"DELETE FROM $tableName WHERE status = 'open'")
    assert(deletedRows.map(_.source.name).toSet.contains("status"))
    assert(deleted.createdAt == merged.createdAt)
  }

  test("an Iceberg table is read as iceberg (check.inputFormat), by the table's provider, as a write to it is named") {
    val tableName = "local.db.read_format_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    def formats(df: org.apache.spark.sql.DataFrame) = df.queryExecution.analyzed.collect(Function.unlift(SparkPlanAdapter.readFormatOf)).toList
    assert(formats(spark.table(tableName)) == List("iceberg"))
    assert(formats(spark.read.format("iceberg").load(tableName)) == List("iceberg"))
  }

  // --- Write: AppendData/OverwriteByExpression/ReplaceTableAsSelect - confirmed generic, not Iceberg-specific ---

  test("PASS: appending to an existing Iceberg table satisfying its contract executes normally") {
    val tableName = "local.db.append_pass_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve("db").resolve("append_pass_tbl").toString
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    format: iceberg
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: doubled
         |          type: long
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      spark.range(5, 6).withColumn("doubled", col("id") * 2).writeTo(tableName).append() // must not throw
    }

    assert(spark.table(tableName).count() == 6)
  }

  test("FAIL: appending to an Iceberg table violating its contract is aborted before anything is written") {
    val tableName = "local.db.append_fail_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve("db").resolve("append_fail_tbl").toString
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.range(5, 6).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    assert(spark.table(tableName).collect().toSet == beforeRows, "the append must be aborted before touching the table")
  }

  // --- Write: CreateTableAsSelect (new case, previously fell through unrecognized+unsafe -> failed closed) ---

  test("PASS: .writeTo(...).create() (explicit V2 CTAS) satisfying its contract executes normally") {
    val tableName = "local.db.ctas_pass_tbl"
    // The table doesn't exist until this write runs, so - same reasoning
    // as ReplaceTableAsSelect's own new-table PASS test - the qualified
    // catalog identifier is the location, not a physical path.
    val expectedLocation = tableName

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: doubled
         |          type: long
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).create() // must not throw
    }

    assert(spark.catalog.tableExists(tableName.stripPrefix("local.")) || spark.table(tableName).count() == 5)
  }

  test("PASS: a contract naming the table as db/<table> governs its creation (reported by its identifier) and an append (by its files)") {
    val tableName = "local.db.ctas_named_tbl"
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: db/ctas_named_tbl
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |""".stripMargin

    withContract(yaml) {
      spark.range(3).writeTo(tableName).create() // must not throw
      spark.range(3, 5).writeTo(tableName).append() // must not throw
    }
    assert(spark.table(tableName).count() == 5)
  }

  test("FAIL: .writeTo(...).create() violating its contract is aborted before any table is created") {
    val tableName = "local.db.ctas_fail_tbl"
    val expectedLocation = tableName

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).create()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    assert(scala.util.Try(spark.table(tableName)).isFailure, "the new table must never be created, not merely reported as failed")
  }

  // Direct-inspection companion, same pattern as the path-based-DML test
  // elsewhere in this codebase: CreateTableAsSelect.ignoreIfExists picks
  // between "error" (a bare CREATE TABLE ... AS SELECT, fails if the
  // table exists) and "ignore" (CREATE TABLE IF NOT EXISTS ... AS SELECT,
  // silently skips) - proving createTableAsSelect actually distinguishes
  // the two, not just that a write happens either way.
  test("CreateTableAsSelect's saveMode reflects ignoreIfExists: 'error' for a bare CTAS, 'ignore' for IF NOT EXISTS") {
    capturedPlans.clear()
    spark.range(3).withColumn("doubled", col("id") * 2).writeTo("local.db.ctas_savemode_error_tbl").create()
    val errorCtas = capturedPlans.collectFirst {
      case p: org.apache.spark.sql.catalyst.plans.logical.CreateTableAsSelect => p
    }.getOrElse(fail("no CreateTableAsSelect plan observed for the bare CTAS"))
    assert(WriteCommandSupport.combined.lift(errorCtas).flatMap(_.saveMode).contains("error"))

    capturedPlans.clear()
    spark.sql(
      "CREATE TABLE IF NOT EXISTS local.db.ctas_savemode_ignore_tbl USING iceberg AS SELECT 1L AS id, 2L AS doubled")
    val ignoreCtas = capturedPlans.collectFirst {
      case p: org.apache.spark.sql.catalyst.plans.logical.CreateTableAsSelect => p
    }.getOrElse(fail("no CreateTableAsSelect plan observed for CREATE TABLE IF NOT EXISTS"))
    assert(WriteCommandSupport.combined.lift(ignoreCtas).flatMap(_.saveMode).contains("ignore"))
  }

  // A table its own write creates has only its catalog name as the write's location; lineage names it where it will be
  // stored (WriteCommandSupport.createdTableLocation), as openlineage-spark does - the lineage cross-check found it named
  // apart. Each prediction is held to where Iceberg then put the table, compared as OpenLineage names them.
  // A catalog that decides where a new table is stored (Iceberg's REST, Hive and Glue catalogs; here its in-memory one):
  // the CREATE TABLE AS SELECT cannot say where before it runs, but the append Spark fills the table with, staged, can.
  // That append names the output in lineage (the create publishes none), and the write report looks the table up once it
  // exists: one table, one dataset, where it is stored (docs/LINEAGE_PRODUCTION_PLAN.md, item 6).
  test("a table a catalog places: lineage names it where the catalog put it, through the append that fills it") {
    import com.invaract.verification.notification.{ContractValidationEvent, TestNotificationSink}
    import com.invaract.verification.openlineage.OpenLineageNaming
    spark.sql("CREATE NAMESPACE IF NOT EXISTS mem.db")
    capturedPlans.clear()
    spark.sql("CREATE TABLE mem.db.placed_tbl USING iceberg AS SELECT 1L AS id")
    val plugin = spark.sessionState.catalogManager.catalog("mem").asInstanceOf[org.apache.spark.sql.connector.catalog.TableCatalog]
    val stored = plugin.loadTable(org.apache.spark.sql.connector.catalog.Identifier.of(Array("db"), "placed_tbl")).properties.get("location")
    val ctas = capturedPlans.collectFirst { case p: org.apache.spark.sql.catalyst.plans.logical.CreateTableAsSelect => p }.get
    val append = capturedPlans.collectFirst { case p: AppendData => p }.get
    assert(WriteCommandSupport.combined.lift(ctas).get.createdAt.isEmpty, "the create cannot say where before it runs")
    assert(WriteCommandSupport.combined.lift(append).get.createdAt.contains(stored), "the append it is filled with can")
    assert(WriteCommandSupport.namedByInnerWrite(ctas) && !WriteCommandSupport.namedByInnerWrite(append))
    assert(WriteCommandSupport.createdTableLocationAfterCommit(ctas).contains(stored), "once it exists, its catalog says")
    assert(WriteCommandSupport.createdTableLocationAfterCommit(append).isEmpty, "not a create")

    val sink = new TestNotificationSink
    val contract = com.invaract.contract.ContractParser.parse(
      """id: placed
        |version: "1.0.0"
        |outputs:
        |  - { name: out, location: mem/db/placed_tbl }
        |""".stripMargin)
    val rule = ContractEnforcementRule.forContract(contract, com.invaract.verification.VerificationOptions(), sink)(spark)
    rule(ctas); rule(append)
    val events = sink.events.collect { case e: ContractValidationEvent => e }
    assert(events.map(_.status) == List("PASSED", "PASSED"), "both are checked")
    assert(events.head.lineage.isEmpty, "the create publishes no lineage of its own")
    val output = events(1).lineage.getOrElse(fail("the append publishes the lineage")).output
    assert(OpenLineageNaming.dataset(output.location, output.catalog, "/") == OpenLineageNaming.dataset(stored), s"$output vs $stored")

    capturedPlans.clear()
    spark.range(2).writeTo("local.db.placed_by_layout_tbl").create()
    val computed = capturedPlans.collectFirst { case p: org.apache.spark.sql.catalyst.plans.logical.CreateTableAsSelect => p }.get
    assert(!WriteCommandSupport.namedByInnerWrite(computed), "a catalog whose layout Invaract computes: the create names it")
  }

  test("a table its own write creates: where it will be stored, as Iceberg then stores it (Hadoop and JDBC catalogs, LOCATION)") {
    import com.invaract.verification.openlineage.OpenLineageNaming
    def stored(catalog: String, namespace: String, table: String): String = {
      val plugin = spark.sessionState.catalogManager.catalog(catalog).asInstanceOf[org.apache.spark.sql.connector.catalog.TableCatalog]
      plugin.loadTable(org.apache.spark.sql.connector.catalog.Identifier.of(Array(namespace), table)).properties.get("location")
    }
    def createdAt(create: => Unit): (Option[String], Option[String]) = {
      capturedPlans.clear()
      create
      val ctas = capturedPlans.collectFirst { case p: org.apache.spark.sql.catalyst.plans.logical.CreateTableAsSelect => p }
        .getOrElse(fail("no CreateTableAsSelect observed"))
      val staged = capturedPlans.collectFirst { case p: AppendData => p }
      (WriteCommandSupport.combined.lift(ctas).flatMap(_.createdAt), staged.flatMap(WriteCommandSupport.combined.lift).flatMap(_.createdAt))
    }
    def sameDataset(a: Option[String], b: String) = a.map(OpenLineageNaming.dataset).contains(OpenLineageNaming.dataset(b))

    val (hadoop, hadoopStaged) = createdAt(spark.range(3).writeTo("local.db.created_here_tbl").create())
    assert(sameDataset(hadoop, stored("local", "db", "created_here_tbl")), s"$hadoop vs ${stored("local", "db", "created_here_tbl")}")
    assert(hadoopStaged.forall(s => sameDataset(Some(s), stored("local", "db", "created_here_tbl"))), "its staged append: the same")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS spark_catalog.created_ns")
    val (jdbc, _) = createdAt(spark.sql("CREATE TABLE spark_catalog.created_ns.created_jdbc_tbl USING iceberg AS SELECT 1L AS id"))
    assert(sameDataset(jdbc, stored("spark_catalog", "created_ns", "created_jdbc_tbl")), s"$jdbc vs ${stored("spark_catalog", "created_ns", "created_jdbc_tbl")}")

    val explicit = scratchDir.resolve("explicit_location_tbl").toString.replace('\\', '/')
    val (located, _) = createdAt(spark.sql(s"CREATE TABLE spark_catalog.created_ns.located_tbl USING iceberg LOCATION '$explicit' AS SELECT 1L AS id"))
    assert(located.contains(explicit) && sameDataset(located, stored("spark_catalog", "created_ns", "located_tbl")))

    val unresolved = org.apache.spark.sql.catalyst.analysis.UnresolvedIdentifier(Seq("x", "y"))
    assert(WriteCommandSupport.createdTableLocation(unresolved, None, Map.empty).isEmpty, "a name not resolved: not known")
    assert(WriteCommandSupport.createdTableLocation(unresolved, None, Map("path" -> "/p")).contains("/p"), "a path option")
    assert(WriteCommandSupport.createdTableLocation(unresolved, Some("/l"), Map("path" -> "/p")).contains("/l"), "LOCATION first")
  }

  // --- Write: OverwritePartitionsDynamic (new case) ---

  test("PASS: .writeTo(...).overwritePartitions() satisfying its contract executes normally") {
    val tableName = "local.db.dynpart_pass_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve("db").resolve("dynpart_pass_tbl").toString
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg PARTITIONED BY (id)")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: doubled
         |          type: long
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      spark.range(0, 1).withColumn("doubled", lit(0L)).writeTo(tableName).overwritePartitions() // must not throw
    }

    assert(spark.table(tableName).count() == 5, "id=0's partition was overwritten in place, not appended")
  }

  // --- Feature surface: WriteCommandInfo.partitionColumns for DSv2 catalog
  // writes - sourced from `Table.partitioning()`, rendered via each
  // transform's own `.describe()` (confirmed empirically for an identity
  // transform - a real throwaway probe against a live Delta-catalog
  // session, since deleted - to render as the bare column name, not
  // `"identity(part)"`). Covers AppendData/OverwritePartitionsDynamic via
  // the same shared `partitionColumnsOf` helper CreateTableAsSelect's own
  // direct `partitioning` field doesn't need. ---

  test("feature surface: AppendData/OverwritePartitionsDynamic against a partitioned Iceberg table report partitionColumns") {
    val tableName = "local.db.dynpart_part_columns_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg PARTITIONED BY (id)")
    capturedPlans.clear()
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val appendData = capturedPlans.collectFirst { case p: AppendData => p }
      .getOrElse(fail("no AppendData plan observed"))
    assert(WriteCommandSupport.combined.lift(appendData).map(_.partitionColumns).contains(List("id")))

    capturedPlans.clear()
    spark.range(0, 1).withColumn("doubled", lit(0L)).writeTo(tableName).overwritePartitions()
    val overwritePartitions = capturedPlans.collectFirst { case p: OverwritePartitionsDynamic => p }
      .getOrElse(fail("no OverwritePartitionsDynamic plan observed"))
    assert(WriteCommandSupport.combined.lift(overwritePartitions).map(_.partitionColumns).contains(List("id")))
  }

  test("feature surface: an unpartitioned Iceberg table's AppendData reports partitionColumns as Nil") {
    val tableName = "local.db.no_part_columns_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    capturedPlans.clear()
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val appendData = capturedPlans.collectFirst { case p: AppendData => p }
      .getOrElse(fail("no AppendData plan observed"))
    assert(WriteCommandSupport.combined.lift(appendData).map(_.partitionColumns).contains(Nil))
  }

  test("feature surface: a new partitioned Iceberg table via CreateTableAsSelect reports partitionColumns via its own partitioning field") {
    capturedPlans.clear()
    spark.sql(
      "CREATE TABLE local.db.ctas_part_columns_tbl USING iceberg PARTITIONED BY (id) " +
        "AS SELECT 1L AS id, 2L AS doubled")
    val ctas = capturedPlans.collectFirst {
      case p: org.apache.spark.sql.catalyst.plans.logical.CreateTableAsSelect => p
    }.getOrElse(fail("no CreateTableAsSelect plan observed"))
    assert(WriteCommandSupport.combined.lift(ctas).map(_.partitionColumns).contains(List("id")))
  }

  // --- Write: row-level DML via ReplaceData/WriteDelta (new, connector-agnostic case) ---
  //
  // Confirmed empirically (not assumed): unlike AppendData's `table`
  // above, `RowLevelWrite.table`'s resolved `Table` handle doesn't carry
  // a `"location"` property here - `namedRelationLocationAndFormat` falls
  // through to the qualified catalog identifier, the same fallback tier
  // `ReplaceTableAsSelect`'s new-table case uses (with the same
  // `V2Write` diagnostic explaining why). So these tests' contracts
  // declare the table's qualified name as the location, not a physical
  // path.

  test("PASS: a MERGE INTO an Iceberg table satisfying its contract's declared output executes normally") {
    val tableName = "local.db.merge_pass_tbl"
    val expectedLocation = tableName
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(
        s"""MERGE INTO $tableName t
           |USING (SELECT 99L as id, 198L as doubled) s
           |ON t.id = s.id
           |WHEN MATCHED THEN UPDATE SET *
           |WHEN NOT MATCHED THEN INSERT *
           |""".stripMargin).collect() // must not throw
    }

    assert(spark.table(tableName).count() == 6, "the MERGE must actually have run: 5 original rows + 1 inserted")
  }

  test("a MERGE's read of the table it changes is no undeclared input, one that only inserts included; an INSERT's read of its own table is") {
    val table = "local.db.merge_strict_tbl"
    spark.sql(s"CREATE TABLE $table (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(table).append()
    spark.range(10).createOrReplaceTempView("merge_strict_source") // a range is no dataset
    val yaml =
      """id: enforcement_demo
        |version: "1.0.0"
        |outputs:
        |  - {name: out, location: db/merge_strict_tbl, schema: {fields: [{name: id, type: long}, {name: doubled, type: long}]}}
        |""".stripMargin
    val strict = VerificationOptions(rejectUndeclaredInputs = true)
    def merge(clauses: String) = s"MERGE INTO $table t USING (SELECT id, id * 3 AS doubled FROM merge_strict_source) s ON t.id = s.id $clauses"
    def ids = spark.table(table).collect().map(_.getLong(0)).toList.sorted
    withContract(yaml, strict) {
      spark.sql(merge("WHEN NOT MATCHED AND s.id < 7 THEN INSERT (id, doubled) VALUES (s.id, s.doubled)"))
      assert(ids == (0L to 6L).toList)
      spark.sql(merge("WHEN NOT MATCHED AND s.id = 7 THEN INSERT (id, doubled) VALUES (s.id, 0) WHEN NOT MATCHED AND s.id = 8 THEN INSERT (id, doubled) VALUES (s.id, 1)"))
      assert(ids == (0L to 8L).toList)
      spark.sql(merge("WHEN MATCHED THEN UPDATE SET doubled = s.doubled WHEN NOT MATCHED THEN INSERT (id, doubled) VALUES (s.id, s.doubled)"))
      assert(ids == (0L to 9L).toList)
      val refused = intercept[ContractViolationException](spark.sql(s"INSERT INTO $table SELECT id + 100, doubled FROM $table"))
      assert(refused.result.violations.map(_.violationType) == List(ViolationType.UndeclaredInput))
      assert(ids == (0L to 9L).toList)
    }
  }

  test("FAIL: a MERGE INTO an Iceberg table whose target violates its contract's declared output schema is aborted before touching the table") {
    val tableName = "local.db.merge_fail_tbl"
    val expectedLocation = tableName
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled) s
             |ON t.id = s.id
             |WHEN MATCHED THEN UPDATE SET *
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    assert(spark.table(tableName).collect().toSet == beforeRows, "the MERGE must be aborted before touching the table")
  }

  test("PASS: an UPDATE against an Iceberg table satisfying its contract executes normally") {
    val tableName = "local.db.update_pass_tbl"
    val expectedLocation = tableName
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).where("id = 3").collect().head.getLong(1) == 7)
  }

  test("PASS: a DELETE against an Iceberg table satisfying its contract executes normally") {
    val tableName = "local.db.delete_pass_tbl"
    val expectedLocation = tableName
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"DELETE FROM $tableName WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 3, "the DELETE must actually have run, leaving only id <= 2")
  }

  // --- DML rule verification (RuleVerifier/RowMutationSupport), against
  // real Iceberg MERGE/UPDATE/DELETE - see docs/SPARK_ADAPTER.md's "DML
  // rule verification" section. merge_condition/forbid_unconditional_delete
  // work identically to Delta's (RowLevelWrite.condition/operation.command()
  // are stable public fields, confirmed empirically via a real probe, since
  // deleted - see RowMutationSupport's class doc); allowed_update_columns
  // is confirmed for copy-on-write (this table's default write mode) but
  // deliberately not attempted for merge-on-read - see the "unverifiable"
  // tests below.

  test("PASS: a MERGE INTO an Iceberg table satisfying its contract's merge_condition rule executes normally") {
    val tableName = "local.db.rule_merge_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id]
         |""".stripMargin

    withContract(yaml) {
      spark.sql(
        s"""MERGE INTO $tableName t
           |USING (SELECT 99L as id, 198L as doubled) s
           |ON t.id = s.id
           |WHEN MATCHED THEN UPDATE SET *
           |WHEN NOT MATCHED THEN INSERT *
           |""".stripMargin).collect() // must not throw
    }

    assert(spark.table(tableName).count() == 6, "the MERGE must actually have run: 5 original rows + 1 inserted")
  }

  test("FAIL: a MERGE INTO an Iceberg table whose ON condition doesn't match its contract's merge_condition rule is aborted before touching the table") {
    val tableName = "local.db.rule_merge_fail_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: merge_condition
         |    columns: [id, region]
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(
          s"""MERGE INTO $tableName t
             |USING (SELECT 99L as id, 198L as doubled) s
             |ON t.id = s.id
             |WHEN MATCHED THEN UPDATE SET *
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin).collect()
      }
    }

    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.RuleMergeConditionViolation && v.message.contains("region")),
      s"expected a RULE_MERGE_CONDITION_VIOLATION naming 'region', got ${ex.result.violations}"
    )
    assert(spark.table(tableName).collect().toSet == beforeRows, "the MERGE must be aborted before touching the table")
  }

  test("PASS: a DELETE with a filtering predicate satisfies its contract's forbid_unconditional_delete rule (Iceberg)") {
    val tableName = "local.db.rule_delete_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: forbid_unconditional_delete
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"DELETE FROM $tableName WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 3, "the DELETE must actually have run, leaving only id <= 2")
  }

  test("FAIL: an unconditional DELETE against an Iceberg table violates its contract's forbid_unconditional_delete rule and is aborted before touching the table") {
    val tableName = "local.db.rule_delete_fail_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: forbid_unconditional_delete
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"DELETE FROM $tableName").collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.RuleUnconditionalDelete))
    val alwaysTrue = withContract(yaml)(intercept[ContractViolationException](spark.sql(s"DELETE FROM $tableName WHERE 1 = 1").collect()))
    assert(alwaysTrue.result.violations.map(_.violationType) == List(ViolationType.RuleUnconditionalDelete))
    assert(spark.table(tableName).collect().toSet == beforeRows, "the DELETE must be aborted before touching the table")
  }

  test("PASS: an UPDATE against a copy-on-write Iceberg table assigning only allowed columns satisfies its contract's allowed_update_columns rule") {
    val tableName = "local.db.rule_update_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: allowed_update_columns
         |    columns: [doubled]
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).where("id = 3").collect().head.getLong(1) == 7)
  }

  test("FAIL: an UPDATE against a copy-on-write Iceberg table assigning a disallowed column violates its contract's allowed_update_columns rule and is aborted before touching the table") {
    val tableName = "local.db.rule_update_fail_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: allowed_update_columns
         |    columns: [doubled]
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"UPDATE $tableName SET id = id + 100 WHERE id > 2").collect()
      }
    }

    assert(
      ex.result.violations.exists(v => v.violationType == ViolationType.RuleDisallowedUpdateColumn && v.message.contains("id")),
      s"expected a RULE_DISALLOWED_UPDATE_COLUMN naming 'id', got ${ex.result.violations}"
    )
    assert(spark.table(tableName).collect().toSet == beforeRows, "the UPDATE must be aborted before touching the table")
  }

  // --- Unverifiable DML: loud, not silent ---
  //
  // Merge-on-read's WriteDelta rewrites an UPDATE to a structurally
  // different plan than copy-on-write's ReplaceData (an Expand-based delta
  // of insert/delete rows, confirmed via a real probe, since deleted - see
  // RowMutationSupport.updatedColumnsOfReplaceData's own doc), with no
  // per-column before/after pairing this module can compare. Before this
  // fail-closed check existed, a contract's allowed_update_columns rule
  // would have silently never been checked against such an UPDATE - the
  // write executes, no violation reported, no protection. Now it's a real,
  // loud rejection instead.

  test("FAIL: an UPDATE against a merge-on-read Iceberg table is unverifiable against an allowed_update_columns rule, not silently passed") {
    val tableName = "local.db.rule_update_mor_unverifiable_tbl"
    spark.sql(
      s"""CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg
         |TBLPROPERTIES ('write.update.mode' = 'merge-on-read', 'format-version' = '2')
         |""".stripMargin)
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |rules:
         |  - type: allowed_update_columns
         |    columns: [doubled]
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id > 2").collect()
      }
    }

    assert(
      ex.result.violations.exists(_.violationType == ViolationType.RuleUnverifiableDml),
      s"expected a RULE_UNVERIFIABLE_DML violation, got ${ex.result.violations}"
    )
    assert(spark.table(tableName).collect().toSet == beforeRows, "the UPDATE must be aborted before touching the table")
  }

  test("PASS: an UPDATE against a merge-on-read Iceberg table executes normally when no allowed_update_columns rule is declared") {
    val tableName = "local.db.rule_update_mor_no_rule_tbl"
    spark.sql(
      s"""CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg
         |TBLPROPERTIES ('write.update.mode' = 'merge-on-read', 'format-version' = '2')
         |""".stripMargin)
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"UPDATE $tableName SET doubled = doubled + 1 WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).where("id = 3").collect().head.getLong(1) == 7)
  }

  // --- Feature surface: deletion vectors (format-version=3 merge-on-read deletes) ---
  //
  // Confirmed empirically (throwaway probe, since deleted) that a real
  // format-version=3 table (Iceberg's deletion-vector spec, the successor
  // to position-delete files for merge-on-read deletes) still produces a
  // plain ReplaceData node for a DELETE - the same class the existing
  // dsv2RowLevelWrite case already matches via the shared RowLevelWrite
  // trait. No new code was needed: the storage mechanism behind a
  // merge-on-read delete (position-delete file vs. deletion vector) isn't
  // visible at the LogicalPlan level Invaract operates on at all.

  test("PASS: a DELETE against a format-version=3 (deletion vector) Iceberg table satisfying its contract executes normally") {
    val tableName = "local.db.dv_delete_pass_tbl"
    val expectedLocation = tableName
    spark.sql(
      s"""CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg
         |TBLPROPERTIES ('format-version' = '3')
         |""".stripMargin)
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"DELETE FROM $tableName WHERE id > 2").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 3, "the DELETE must actually have run, leaving only id <= 2")
  }

  // --- Write: target-only fields (outputSchemaWithTargetOnlyFields) ---
  //
  // A real bug, found while investigating Iceberg's own schema-evolution
  // mechanism (throwaway probes, since deleted, not assumed): with
  // 'write.spark.accept-any-schema' = 'true', Iceberg accepts a narrower
  // append - a write whose DataFrame is missing a column the target
  // already has - silently NULL-filling the omitted column. Confirmed
  // empirically that Spark's own analyzer only allows this when the
  // property is set (a plain narrower append against a table without it
  // is rejected with AnalysisException before ever reaching a check
  // rule) - so by the time a resolved AppendData/OverwritePartitionsDynamic/
  // OverwriteByExpression reaches WriteCommandSupport at all, the
  // target's own connector has already endorsed the field's absence as
  // valid. Previously, outputSchema (from query.schema alone) omitted
  // that field entirely, so a contract requiring it would be wrongly
  // MISSING_OUTPUT_FIELD-rejected for a write that actually satisfies it.
  // Fixed by generalizing what was previously a Delta-specific
  // "generated columns" fix (outputSchemaWithGeneratedColumns, reflecting
  // into DeltaTableV2/Snapshot metadata) into a connector-agnostic one
  // (outputSchemaWithTargetOnlyFields, plain cmd.table.schema() - no
  // reflection at all) once this investigation confirmed the field NAME
  // was already present there all along, just not its Delta-specific
  // generation metadata - see docs/connectors/iceberg.md.
  test("PASS: an append narrower than an Iceberg table's schema, under accept-any-schema, satisfies a contract requiring the omitted column") {
    val tableName = "local.db.narrow_evo_pass_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve("db").resolve("narrow_evo_pass_tbl").toString
    spark.sql(
      s"""CREATE TABLE $tableName (id BIGINT, doubled BIGINT, extra_col STRING) USING iceberg
         |TBLPROPERTIES ('write.spark.accept-any-schema' = 'true')
         |""".stripMargin)
    spark.range(5).withColumn("doubled", col("id") * 2).withColumn("extra_col", lit("x")).writeTo(tableName).append()

    // required: false throughout - Iceberg reports every column nullable
    // on read-back (the same quirk already documented for Delta), and
    // extra_col specifically must be nullable for Iceberg to NULL-fill it.
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |        - name: extra_col
         |          type: string
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      // No extra_col supplied - Iceberg NULL-fills it, but the contract
      // requires it - must not throw, since it's still genuinely committed.
      spark.range(5, 6).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    }

    val written = spark.table(tableName).where("id = 5").collect()
    assert(written.length == 1)
    assert(written.head.isNullAt(2), "extra_col must actually have been NULL-filled by Iceberg, not supplied")
  }

  test("FAIL: a narrower append without accept-any-schema is rejected: by Spark 3 itself, by the contract on Spark 4, which fills the column with nulls") {
    val tableName = "local.db.narrow_no_evo_fail_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT, extra_col STRING) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).withColumn("extra_col", lit("x")).writeTo(tableName).append()

    // No active contract - this must fail on Spark's own analysis, not
    // Invaract's enforcement, proving outputSchemaWithTargetOnlyFields's
    // safety argument: a genuinely-missing field is still caught upstream.
    def narrower(): Unit = spark.range(5, 6).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    if (!SparkTestClasses.onSpark4) intercept[org.apache.spark.sql.AnalysisException](narrower())
    else {
      narrower()
      assert(spark.table(tableName).where("id = 5 AND extra_col IS NULL").count() == 1, "filled with null")
      val ex = withContract(
        s"""id: narrow
           |version: "1.0.0"
           |outputs:
           |  - name: out
           |    location: ${scratchDir.resolve("warehouse").resolve("db").resolve("narrow_no_evo_fail_tbl")}
           |    schema: {fields: [{name: id, type: long, required: true}, {name: extra_col, type: string, required: true, nullable: false}]}
           |""".stripMargin)(intercept[ContractViolationException](narrower()))
      assert(ex.result.violations.map(_.violationType) == List(ViolationType.OutputFieldNullabilityMismatch), ex.getMessage)
      assert(spark.table(tableName).where("id = 5").count() == 1, "refused before anything was written")
    }
  }

  // --- Feature surface: identity/generated columns ---
  //
  // Confirmed empirically (throwaway probes, since deleted): unlike
  // Delta, this Iceberg catalog integration rejects both Spark's
  // GENERATED ALWAYS AS syntax and column DEFAULT values outright -
  // UNSUPPORTED_FEATURE.TABLE_OPERATION, thrown by Spark's own analyzer
  // before a plan is ever produced, regardless of 'write.spark.accept-
  // any-schema'. So there's no Iceberg analog to Delta's generated
  // columns reachable through Spark SQL with this connector: nothing for
  // Invaract to translate or verify, and no gap the outputSchemaWith-
  // TargetOnlyFields mechanism needs to cover for this case.

  test("GENERATED ALWAYS AS is rejected outright by this Iceberg catalog integration, before any plan is produced") {
    val tableName = "local.db.gen_col_unsupported_tbl"
    intercept[org.apache.spark.sql.AnalysisException] {
      spark.sql(
        s"""CREATE TABLE $tableName (id BIGINT, doubled BIGINT GENERATED ALWAYS AS (id * 2)) USING iceberg
           |""".stripMargin)
    }
  }

  test("a column DEFAULT value is rejected outright by this Iceberg catalog integration, even under accept-any-schema") {
    val tableName = "local.db.default_col_unsupported_tbl"
    intercept[org.apache.spark.sql.AnalysisException] {
      spark.sql(
        s"""CREATE TABLE $tableName (id BIGINT, doubled BIGINT, status STRING DEFAULT 'active') USING iceberg
           |TBLPROPERTIES ('format-version' = '3', 'write.spark.accept-any-schema' = 'true')
           |""".stripMargin)
    }
  }

  // --- StateChangingCallSupport: six procedures genuinely verified (not
  // just fail-closed) - see that file's own doc for the reflection
  // mechanism, the per-procedure argument-shape findings, and why this is
  // a separate registry from WriteCommandSupport.

  // Corrected design (see StateChangingCallSupport's own doc for the full
  // finding): none of the six can revert current-schema-id (confirmed
  // empirically per procedure, and for rollback_to_snapshot specifically
  // independently corroborated by apache/iceberg#15165) - so what's
  // checked is the table's CURRENT schema (unaffected by any of them)
  // plus location, not any snapshot's own historical schema.

  test("PASS: rollback_to_snapshot on a table whose current schema satisfies the contract executes normally") {
    val tableName = "local.db.rollback_pass_tbl"
    val expectedLocation = tableName
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val firstSnapshotId =
      spark.sql(s"SELECT snapshot_id FROM $tableName.snapshots ORDER BY committed_at").collect().head.getLong(0)
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"CALL local.system.rollback_to_snapshot('db.rollback_pass_tbl', $firstSnapshotId)").collect() // must not throw
    }

    // A CALL-driven rollback doesn't go through Spark's normal write path,
    // which is what usually auto-invalidates the session's cached table
    // metadata - refresh explicitly rather than assume spark.table(...)
    // reflects the post-rollback state.
    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 5, "the rollback must actually have taken effect (data reverted)")
  }

  test("FAIL: rollback_to_snapshot on a table whose current schema violates the contract is aborted before touching the table") {
    val tableName = "local.db.rollback_fail_tbl"
    val expectedLocation = tableName
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val firstSnapshotId =
      spark.sql(s"SELECT snapshot_id FROM $tableName.snapshots ORDER BY committed_at").collect().head.getLong(0)
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    // Contract requires 'missing_col', which the table's CURRENT schema
    // doesn't have (and never will, regardless of which snapshot the
    // rollback targets) - the operation must be rejected.
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: missing_col
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"CALL local.system.rollback_to_snapshot('db.rollback_fail_tbl', $firstSnapshotId)").collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    assert(spark.table(tableName).collect().toSet == beforeRows, "the rollback must be aborted before touching the table")
  }

  test("PASS: rollback_to_snapshot on a table the active contract doesn't govern is allowed, not swept up by an unrelated contract") {
    val governedTable = "local.db.rollback_unrelated_governed_tbl"
    val unrelatedTable = "local.db.rollback_unrelated_target_tbl"
    val expectedLocation = governedTable
    spark.sql(s"CREATE TABLE $governedTable (id BIGINT) USING iceberg")
    spark.range(3).writeTo(governedTable).append()

    spark.sql(s"CREATE TABLE $unrelatedTable (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(unrelatedTable).append()
    val firstSnapshotId =
      spark.sql(s"SELECT snapshot_id FROM $unrelatedTable.snapshots ORDER BY committed_at").collect().head.getLong(0)
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(unrelatedTable).append()

    // A contract that would genuinely reject unrelatedTable's current
    // schema if it applied there (requires 'missing_col', which
    // unrelatedTable doesn't have) - proving location-scoping actually
    // skips the schema check, not just that a lenient contract happens to
    // pass either way (a real mutation-testing survivor caught this test
    // not actually distinguishing the two - see StructuralVerifier.
    // verifyStateChange's own doc).
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: missing_col
         |          type: string
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      // Targets unrelatedTable, not governedTable - must not throw, since
      // this contract doesn't govern unrelatedTable at all.
      spark.sql(s"CALL local.system.rollback_to_snapshot('db.rollback_unrelated_target_tbl', $firstSnapshotId)").collect()
    }

    spark.catalog.refreshTable(unrelatedTable)
    assert(spark.table(unrelatedTable).count() == 5, "the rollback on the unrelated table must actually have taken effect")
  }

  // --- StateChangingCallSupport's other five procedures. Each pairs with
  // a genuinely different way of moving what's current (see that file's
  // own doc, "The six procedures"), confirmed via a real probe (since
  // deleted) before being relied on here - one PASS test per procedure is
  // enough to kill a mutant swapping its entry in
  // currentStateChangingProcedureClasses, since verifyStateChange's own
  // PASS/FAIL logic is already exhaustively covered by rollback_to_snapshot's
  // tests above and doesn't change per procedure.

  test("PASS: rollback_to_timestamp on a table whose current schema satisfies the contract executes normally") {
    val tableName = "local.db.rollback_ts_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    Thread.sleep(50)
    val ts = new java.sql.Timestamp(System.currentTimeMillis())
    Thread.sleep(50)
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"CALL local.system.rollback_to_timestamp('db.rollback_ts_pass_tbl', TIMESTAMP '$ts')").collect() // must not throw
    }

    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 5, "the rollback must actually have taken effect (data reverted)")
  }

  test("FAIL: rollback_to_timestamp on a table whose current schema violates the contract is aborted before touching the table") {
    val tableName = "local.db.rollback_ts_fail_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    Thread.sleep(50)
    val ts = new java.sql.Timestamp(System.currentTimeMillis())
    Thread.sleep(50)
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val beforeRows = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: missing_col
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"CALL local.system.rollback_to_timestamp('db.rollback_ts_fail_tbl', TIMESTAMP '$ts')").collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    assert(spark.table(tableName).collect().toSet == beforeRows, "the rollback must be aborted before touching the table")
  }

  test("PASS: cherrypick_snapshot on a table whose current schema satisfies the contract executes normally") {
    val tableName = "local.db.cherrypick_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT) USING iceberg")
    spark.range(3).writeTo(tableName).append()
    spark.sql(s"ALTER TABLE $tableName CREATE BRANCH audit")
    spark.range(3, 5).writeTo(s"$tableName.branch_audit").append()
    val branchSnapshotId =
      spark.sql(s"SELECT snapshot_id FROM $tableName.snapshots ORDER BY committed_at DESC LIMIT 1").collect().head.getLong(0)

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"CALL local.system.cherrypick_snapshot('db.cherrypick_pass_tbl', $branchSnapshotId)").collect() // must not throw
    }

    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 5, "the cherry-pick must actually have taken effect on main")
  }

  test("PASS: publish_changes on a table whose current schema satisfies the contract executes normally") {
    val tableName = "local.db.publish_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT) USING iceberg TBLPROPERTIES ('write.wap.enabled'='true')")
    spark.range(3).writeTo(tableName).append()
    spark.conf.set("spark.wap.id", "wap-invaract-pass")
    spark.range(3, 5).writeTo(tableName).append() // staged under the WAP id, invisible on main until published
    spark.conf.unset("spark.wap.id")
    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 3, "a staged WAP write must not be visible on main before publishing")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"CALL local.system.publish_changes('db.publish_pass_tbl', 'wap-invaract-pass')").collect() // must not throw
    }

    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 5, "the publish must actually have taken effect on main")
  }

  test("PASS: set_current_snapshot (by snapshot_id) on a table whose current schema satisfies the contract executes normally") {
    val tableName = "local.db.set_current_id_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT) USING iceberg")
    spark.range(3).writeTo(tableName).append()
    val firstSnapshotId =
      spark.sql(s"SELECT snapshot_id FROM $tableName.snapshots ORDER BY committed_at").collect().head.getLong(0)
    spark.range(3, 5).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      // Named args, table + snapshot_id only - the args array is still
      // 3-wide (ref bound to null), confirmed via probe.
      spark.sql(s"CALL local.system.set_current_snapshot(table => 'db.set_current_id_pass_tbl', snapshot_id => $firstSnapshotId)")
        .collect() // must not throw
    }

    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 3, "the set-current must actually have taken effect")
  }

  test("PASS: set_current_snapshot (by ref) on a table whose current schema satisfies the contract executes normally") {
    val tableName = "local.db.set_current_ref_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT) USING iceberg")
    spark.range(3).writeTo(tableName).append()
    spark.sql(s"ALTER TABLE $tableName CREATE TAG snap1")
    spark.range(3, 5).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      // Named args, table + ref this time - a different pair of the 3
      // declared parameters bound than the snapshot_id test above,
      // confirmed via probe to resolve to the same args(0)-is-the-table
      // shape the extraction relies on.
      spark.sql(s"CALL local.system.set_current_snapshot(table => 'db.set_current_ref_pass_tbl', ref => 'snap1')").collect() // must not throw
    }

    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 3, "the set-current must actually have taken effect")
  }

  test("PASS: fast_forward('main', ...) on a table whose current schema satisfies the contract executes normally") {
    val tableName = "local.db.fast_forward_main_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT) USING iceberg")
    spark.range(3).writeTo(tableName).append()
    spark.sql(s"ALTER TABLE $tableName CREATE BRANCH feature")
    spark.range(3, 5).writeTo(s"$tableName.branch_feature").append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"CALL local.system.fast_forward('db.fast_forward_main_pass_tbl', 'main', 'feature')").collect() // must not throw
    }

    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 5, "fast-forwarding main must actually have taken effect on the default read")
  }

  // The one genuinely different behavior among the six (see
  // StateChangingCallSupport's own doc): fast-forwarding a *non*-"main"
  // branch doesn't touch the table's default read at all. The check
  // still applies uniformly regardless - proving that concretely, not
  // just asserting it in a comment: a fast_forward on branch "b1" is
  // still rejected when the table's CURRENT (main) schema violates the
  // contract, even though this specific call's own effect is scoped to
  // "b1" and would never touch main either way.
  test("FAIL: fast_forward on a non-'main' branch is still checked against the table's current schema, and rejected") {
    val tableName = "local.db.fast_forward_branch_fail_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT) USING iceberg")
    spark.range(3).writeTo(tableName).append()
    spark.sql(s"ALTER TABLE $tableName CREATE BRANCH b1")
    spark.sql(s"ALTER TABLE $tableName CREATE BRANCH b2")
    spark.range(3, 5).writeTo(s"$tableName.branch_b2").append()
    val mainRowsBefore = spark.table(tableName).collect().toSet

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: missing_col
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql(s"CALL local.system.fast_forward('db.fast_forward_branch_fail_tbl', 'b1', 'b2')").collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    assert(spark.table(tableName).collect().toSet == mainRowsBefore, "main must be untouched (it always was) and b1 must never have moved")
  }

  // --- StateChangingCallSupport's remaining three procedures: add_files
  // and migrate reuse the exact same mechanism as the nine above (target's
  // current schema, unaffected either way - confirmed via probe, see that
  // file's own doc); snapshot is genuinely different (schema comes from a
  // *different* identifier - the source - than the one a contract governs
  // - the destination - and both can be qualified with a catalog other
  // than the one the CALL itself was invoked against).
  //
  // With these three, all 20 of Iceberg's system CALL procedures now have
  // a real, evidenced disposition: 11 safe no-ops (10 original +
  // rewrite_table_path, confirmed via probe to touch no catalog-governed
  // state at all - see FailClosedCommands) and 9 genuinely verified. A
  // "still-unmodeled CALL fails closed" demonstration - this suite's old
  // role for add_files, and cherrypick_snapshot before it - has no real
  // procedure left to demonstrate with; the underlying fail-closed wiring
  // for an unrecognized Command remains covered by FailClosedCommandsSpec's
  // direct unit test of the reflection-fallback path and this module's
  // other (non-CALL) UnverifiableWrite tests.

  test("PASS: add_files importing a native table's files into an Iceberg table satisfying its contract executes normally") {
    val tableName = "local.db.add_files_pass_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.sql("CREATE TABLE add_files_pass_source (id BIGINT, doubled BIGINT) USING parquet")
    spark.sql("INSERT INTO add_files_pass_source VALUES (1, 2), (2, 4)")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"CALL local.system.add_files('db.add_files_pass_tbl', 'default.add_files_pass_source')").collect() // must not throw
    }

    spark.catalog.refreshTable(tableName)
    assert(spark.table(tableName).count() == 2, "the import must actually have taken effect")
  }

  test("PASS: migrate converting a native table into Iceberg in place, satisfying its contract, executes normally") {
    spark.sql("CREATE DATABASE IF NOT EXISTS mig")
    spark.sql("CREATE TABLE mig.migrate_pass_tbl (id BIGINT, doubled BIGINT) USING parquet")
    spark.sql("INSERT INTO mig.migrate_pass_tbl VALUES (1, 2), (2, 4)")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: spark_catalog.mig.migrate_pass_tbl
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql("CALL system.migrate('mig.migrate_pass_tbl')").collect() // must not throw
    }

    spark.catalog.refreshTable("mig.migrate_pass_tbl")
    assert(spark.table("mig.migrate_pass_tbl").count() == 2, "the migration must actually have taken effect (still Iceberg-readable, same rows)")
  }

  // snapshot's schema/location pairing is the opposite of every other
  // procedure above: the contract governs the *destination* (args(1)),
  // but the schema being checked comes from the *source* (args.head) -
  // and both are deliberately cross-catalog here (source under the
  // default spark_catalog, destination under "local") to prove the new
  // per-argument catalog resolution actually works, not just the
  // single-catalog case every other procedure's tests exercise.
  test("PASS: snapshot creating a new Iceberg table from a native source satisfying its contract executes normally") {
    spark.sql("CREATE TABLE snapshot_pass_source (id BIGINT, doubled BIGINT) USING parquet")
    spark.sql("INSERT INTO snapshot_pass_source VALUES (1, 2), (2, 4)")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: local.db.snapshot_pass_dst
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql("CALL local.system.snapshot('snapshot_pass_source', 'local.db.snapshot_pass_dst')").collect() // must not throw
    }

    spark.catalog.refreshTable("local.db.snapshot_pass_dst")
    assert(spark.table("local.db.snapshot_pass_dst").count() == 2, "the new table must actually reference the source's data")
  }

  // Proves resolveIdentifier's catalog-vs-namespace boundary for real: a
  // destination with an explicit multi-part identifier ("db.<table>") but
  // NO catalog prefix at all must resolve under the session's current/
  // default catalog (spark_catalog here), not be mistaken for a
  // catalog-qualified name just because it has more than one segment.
  test("PASS: snapshot with a destination that has a namespace but no catalog prefix resolves under the session's default catalog") {
    spark.sql("CREATE TABLE snapshot_pass_source2 (id BIGINT) USING parquet")
    spark.sql("INSERT INTO snapshot_pass_source2 VALUES (1), (2)")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: spark_catalog.db.snapshot_dst_bare
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql("CALL local.system.snapshot('snapshot_pass_source2', 'db.snapshot_dst_bare')").collect() // must not throw
    }

    spark.catalog.refreshTable("db.snapshot_dst_bare")
    assert(spark.table("db.snapshot_dst_bare").count() == 2, "the new table must actually reference the source's data")
  }

  test("FAIL: snapshot is aborted, and no new table created, when the SOURCE's schema violates the contract governing the destination") {
    spark.sql("CREATE TABLE snapshot_fail_source (id BIGINT) USING parquet")
    spark.sql("INSERT INTO snapshot_fail_source VALUES (1), (2)")

    // Contract governs the DESTINATION location and requires a field the
    // SOURCE (and therefore the about-to-be-created table) doesn't have.
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: local.db.snapshot_fail_dst
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: missing_col
         |          type: string
         |          required: true
         |""".stripMargin

    val ex = withContract(yaml) {
      intercept[ContractViolationException] {
        spark.sql("CALL local.system.snapshot('snapshot_fail_source', 'local.db.snapshot_fail_dst')").collect()
      }
    }

    assert(ex.result.violations.exists(_.violationType == ViolationType.MissingOutputField))
    assert(!spark.catalog.tableExists("local.db.snapshot_fail_dst"), "the new table must never be created, not merely reported as failed")
  }

  // --- Regression: Iceberg system procedures classified safe aren't blocked ---
  //
  // A representative sample, not all 10 (same precedent as the pre-existing
  // metadata-safe-commands test below, which samples 4 of its 13) - one per
  // reasoning category in FailClosedCommands' safeIcebergProcedureClasses
  // comment: storage/metadata compaction, GC of unreferenced
  // files/snapshots, and read-only introspection.

  test("Iceberg system procedures classified safe (compaction, GC, introspection) are not blocked under an active, unrelated-checking contract") {
    val tableName = "local.db.call_safe_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve("db").resolve("call_safe_tbl").toString
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    // A real, checking contract (not a trivial always-pass one) - proves
    // these calls actually reach FailClosedCommands' safe-list check
    // rather than merely not encountering any contract at all.
    // required: false throughout - Iceberg reports every column nullable
    // on read-back (the same quirk documented elsewhere in this file).
    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"CALL local.system.rewrite_data_files(table => 'db.call_safe_tbl')").collect() // must not throw
      spark.sql(s"CALL local.system.rewrite_manifests(table => 'db.call_safe_tbl')").collect() // must not throw
      spark.sql(s"CALL local.system.expire_snapshots(table => 'db.call_safe_tbl')").collect() // must not throw
      spark.sql(s"CALL local.system.remove_orphan_files(table => 'db.call_safe_tbl')").collect() // must not throw
      spark.sql(s"CALL local.system.ancestors_of('db.call_safe_tbl')").collect() // must not throw
    }

    assert(spark.table(tableName).count() == 10, "none of these procedures should have changed the table's row count")
  }

  // --- Regression: safe-listed Iceberg metadata commands aren't blocked ---

  test("safe-listed Iceberg metadata commands (branch/tag/partition-spec) are not blocked under an active, unrelated-checking contract") {
    val tableName = "local.db.metadata_safe_tbl"
    val expectedLocation = scratchDir.resolve("warehouse").resolve("db").resolve("metadata_safe_tbl").toString
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg PARTITIONED BY (id)")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: true
         |        - name: customer_name
         |          type: string
         |          required: true
         |""".stripMargin

    withContract(yaml) {
      spark.sql(s"ALTER TABLE $tableName CREATE BRANCH test_branch").collect() // must not throw
      spark.sql(s"ALTER TABLE $tableName CREATE TAG test_tag").collect() // must not throw
      spark.sql(s"ALTER TABLE $tableName ADD PARTITION FIELD doubled").collect() // must not throw
      spark.sql(s"ALTER TABLE $tableName DROP BRANCH test_branch").collect() // must not throw
    }
  }

  // --- Streaming: WriteToStream/StreamingRelationV2 - confirmed generic, not Iceberg-specific ---

  test("PASS: a streaming Iceberg .toTable() write satisfying its contract starts and writes normally") {
    val sourceTable = "local.db.stream_source_tbl"
    val sinkTable = "local.db.stream_sink_tbl"
    // Confirmed empirically: streamSinkLocationAndFormat's catalogTable
    // tier resolves for Iceberg's streaming sink, but (like the row-level
    // write case above) without a physical "location", landing on the
    // qualified identifier.
    val expectedLocation = sinkTable
    spark.sql(s"CREATE TABLE $sourceTable (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(sourceTable).append()
    spark.sql(s"CREATE TABLE $sinkTable (id BIGINT, doubled BIGINT) USING iceberg")

    val yaml =
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $expectedLocation
         |    schema:
         |      fields:
         |        - name: id
         |          type: long
         |          required: false
         |        - name: doubled
         |          type: long
         |          required: false
         |""".stripMargin

    val checkpointDir = scratchDir.resolve("stream_checkpoint").toString
    withContract(yaml) {
      val query = spark.readStream.format("iceberg").load(sourceTable).writeStream
        .format("iceberg")
        .option("checkpointLocation", checkpointDir)
        .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
        .toTable(sinkTable) // must not throw
      query.awaitTermination()
    }

    assert(spark.table(sinkTable).count() == 5)
  }

  // Dry-run reporting (DryRunReporter) against real Iceberg plans: the two write-shaped
  // plans plain dry-run inference never surfaced - a state-changing CALL it skips, and
  // row-level DML it infers from only weakly.

  test("dry-run reporting: a state-changing CALL is reported SKIPPED_UNSUPPORTED instead of silently ignored") {
    val tableName = "local.db.dryrun_call_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val firstSnapshotId =
      spark.sql(s"SELECT snapshot_id FROM $tableName.snapshots ORDER BY committed_at").collect().head.getLong(0)
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    capturedPlans.clear()
    spark.sql(s"CALL local.system.rollback_to_snapshot('db.dryrun_call_tbl', $firstSnapshotId)").collect()
    val callPlan = capturedPlans.toList.find(p => StateChangingCallSupport.extract(p).isDefined)
      .getOrElse(fail("the CALL's analyzed plan was never captured"))

    val sink = new com.invaract.verification.notification.TestNotificationSink
    val reporter = new DryRunReporter(sink, com.invaract.verification.notification.JobInfo(), ConnectorSpecBase.lenient)
    reporter.check(callPlan)

    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractInferenceEvent => e }
    assert(events.size == 1)
    assert(events.head.status == com.invaract.verification.notification.InferenceStatus.SkippedUnsupported)
    assert(events.head.reason.exists(_.contains("rollback_to_snapshot")))
    assert(events.head.contractYaml.isEmpty)
  }

  test("dry-run reporting: row-level DML is inferred but flagged INFERRED_DEGRADED") {
    val tableName = "local.db.dryrun_dml_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    capturedPlans.clear()
    spark.sql(s"DELETE FROM $tableName WHERE id = 1")
    val dmlPlan = capturedPlans.toList.find(p => RowMutationSupport.classify(p).isDefined)
      .getOrElse(fail("the DELETE's analyzed plan was never captured"))

    val sink = new com.invaract.verification.notification.TestNotificationSink
    val reporter = new DryRunReporter(sink, com.invaract.verification.notification.JobInfo(), ConnectorSpecBase.lenient)
    reporter.check(dmlPlan)

    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractInferenceEvent => e }
    assert(events.size == 1)
    assert(events.head.status == com.invaract.verification.notification.InferenceStatus.InferredDegraded)
    assert(events.head.diagnostics.exists(_.contains("row-level DML")))
    assert(events.head.contractYaml.exists(_.contains("dryrun_dml_tbl")))
  }

  test("job: a state-changing CALL's validation events name the job, on a pass and on a rejection") {
    val tableName = "local.db.job_call_tbl"
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, doubled BIGINT) USING iceberg")
    spark.range(5).withColumn("doubled", col("id") * 2).writeTo(tableName).append()
    val firstSnapshotId =
      spark.sql(s"SELECT snapshot_id FROM $tableName.snapshots ORDER BY committed_at").collect().head.getLong(0)
    spark.range(5, 10).withColumn("doubled", col("id") * 2).writeTo(tableName).append()

    capturedPlans.clear()
    spark.sql(s"CALL local.system.rollback_to_snapshot('db.job_call_tbl', $firstSnapshotId)").collect()
    val callPlan = capturedPlans.toList.find(p => StateChangingCallSupport.extract(p).isDefined)
      .getOrElse(fail("the CALL's analyzed plan was never captured"))

    // a required field the table's schema lacks is a violation; a present, nullable one declared optional is fine
    def contractRequiring(column: String, required: Boolean) = parseContract(
      s"""id: enforcement_demo
         |version: "1.0.0"
         |outputs:
         |  - name: out
         |    location: $tableName
         |    schema:
         |      fields:
         |        - name: $column
         |          type: long
         |          required: $required
         |""".stripMargin
    )
    val job = com.invaract.verification.notification.JobInfo(engine = Some("spark"), jobId = Some("calls"))
    val sink = new com.invaract.verification.notification.TestNotificationSink
    ContractEnforcementRule.verifyOrThrow(contractRequiring("id", required = false), callPlan, ConnectorSpecBase.lenient, Some(sink), None, job = Some(job))
    intercept[ContractViolationException] {
      ContractEnforcementRule.verifyOrThrow(contractRequiring("not_a_column", required = true), callPlan, ConnectorSpecBase.lenient, Some(sink), None, job = Some(job))
    }
    val events = sink.events.collect { case e: com.invaract.verification.notification.ContractValidationEvent => e }
    assert(events.map(e => e.status -> e.job) == List("PASSED" -> Some(job), "FAILED" -> Some(job)))
  }

  // --- check.partitioning (docs/SPARK_ADAPTER.md, "Partitioning") ---

  private def partitionedIceberg(location: String, keys: List[String], mode: String) = {
    def field(name: String) = {
      val position = keys.indexOf(name)
      val partition = if (position < 0) "" else s", partitioned: true, partitionKeyPosition: ${position + 1}"
      s"        - { name: $name, type: long$partition }"
    }
    s"""id: iceberg_partitioning
       |version: "1.0.0"
       |outputs:
       |  - name: out
       |    location: $location
       |    format: iceberg
       |    partitionOverwriteMode: $mode
       |    schema:
       |      fields:
       |${List("id", "region").map(field).mkString("\n")}
       |""".stripMargin
  }

  test("check.partitioning: overwritePartitions replaces only the partitions written (dynamic), overwrite the whole table (static)") {
    val tableName = "local.db.part_mode_tbl"
    val location = scratchDir.resolve("warehouse").resolve("db").resolve("part_mode_tbl").toString
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, region BIGINT) USING iceberg PARTITIONED BY (region)")
    def rows = spark.range(2).withColumn("region", col("id"))
    withContract(partitionedIceberg(location, List("region"), "dynamic")) {
      rows.writeTo(tableName).overwritePartitions()
      rows.writeTo(tableName).append()
      // an INSERT OVERWRITE plans the dynamic overwrite when the session asks for one
      spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
      try spark.sql(s"INSERT OVERWRITE $tableName SELECT 5L, 1L")
      finally spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
      val ex = intercept[ContractViolationException](rows.writeTo(tableName).overwrite(lit(true)))
      assert(ex.result.violations.map(v => (v.violationType, v.expected, v.actual)) ==
        List((ViolationType.OutputPartitioningMismatch, Some("dynamic overwrite"), Some("static overwrite"))))
    }
    withContract(partitionedIceberg(location, List("id"), "static")) {
      val ex = intercept[ContractViolationException](rows.writeTo(tableName).append())
      assert(ex.result.violations.map(v => (v.expected, v.actual)) == List((Some("id"), Some("region"))))
    }
  }

  test("check.partitioning: a table partitioned by a derived transform states no partition columns, so a partitioned output refuses it") {
    val tableName = "local.db.part_bucket_tbl"
    val location = scratchDir.resolve("warehouse").resolve("db").resolve("part_bucket_tbl").toString
    spark.sql(s"CREATE TABLE $tableName (id BIGINT, region BIGINT) USING iceberg PARTITIONED BY (bucket(4, region))")
    withContract(partitionedIceberg(location, List("region"), "static")) {
      val ex = intercept[ContractViolationException](spark.range(2).withColumn("region", col("id")).writeTo(tableName).append())
      val List(v) = ex.result.violations
      assert(v.violationType == ViolationType.UnverifiableWrite && v.message.contains("AppendData"))
    }
  }
}
