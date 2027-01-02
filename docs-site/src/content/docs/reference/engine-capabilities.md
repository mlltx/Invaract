---
title: Engine Capabilities
description: What each engine adapter verifies, and where it can stop a bad write.
sidebar:
  order: 7
---

<!-- GENERATED from each adapter's invaract-capabilities-<adapter>.yaml and the conformance scenarios (adapter-testkit). Do not edit by hand: change the declaration and run ./dev/capabilities. -->

Invaract checks a data transformation against a contract through an *engine adapter*. Every adapter
declares, for every capability below, whether it is supported, partly supported, unsupported, or does
not apply to its engine — an adapter cannot leave a gap undeclared. If a contract relies on something
an adapter declares **unsupported** (a catalog requirement, a rule, a nested type, a format, ...), the
write is rejected with `UNSUPPORTED_CONTRACT_FEATURE` rather than passed as if it had been checked.
A **partial** capability never blocks on its own; the notes below say which shapes are not covered.

A declaration is a claim, and a shared conformance suite checks it: the same engine-neutral scenarios run
as real jobs on every adapter, and each must come out the way that adapter's declaration promises. A
capability the suite has no scenario for yet is listed by the suite as unverified rather than assumed.

✅ supported · ◐ partial · ✖ unsupported · — not applicable

## Where each adapter enforces

| Adapter | Engine | Enforcement point |
|---|---|---|
| `beam` | Apache Beam (Java SDK) | Gates before the job is submitted — A wrapper runner, named by --runner, receives the constructed pipeline in run(), reads its graph (before any step executes), verifies it against the contract, and either throws (the pipeline is never submitted) or hands it to the real runner. Nothing inside a running pipeline is intercepted. |
| `beam-python` | Apache Beam (Python SDK) | Gates before the job is submitted — A wrapper runner, named by --runner=invaract_beam.InvaractRunner, receives the constructed pipeline in run_pipeline(), writes its portable form (the language-neutral description every Beam SDK produces) to a file, and runs the Java checker on it before any step executes; the pipeline is handed to the real runner only if the checker lets it through. Nothing inside a running pipeline is intercepted. |
| `pythonio` | Python (invaract package) | Checks each write before it is staged; publishes the run's outputs only if the whole run passed — The job reads and writes through the invaract package, which stages each output and publishes it only if the whole run passed: files (Parquet, CSV, JSON lines, ORC, Avro, Feather, Excel) by a rename (local, HDFS) or a copy with _SUCCESS written last (object storage), a Delta or Iceberg table by one commit; a refusal raises ContractViolation in the job. |
| `spark` | Apache Spark 3.5 | Blocks inside the engine, before the operation executes — A SparkSessionExtensions check rule runs on the analyzed plan and aborts the write before it executes (ContractEnforcementRule); a QueryExecutionListener additionally reports completed writes. |

## Capability matrix

### Operations an adapter recognizes

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `read.batch` | A batch read is recognized as one of the contract's inputs. | verified (72) | ✅ | ✅ | ✅ | ✅ |
| `read.streaming` | A streaming read is recognized as one of the contract's inputs. | verified (2) | ✅ | ◐ | ✖ | ✅ |
| `write.batch` | A batch write is recognized and checked against the contract before it executes. | verified (73) | ✅ | ✅ | ✅ | ✅ |
| `write.streaming` | A streaming write is recognized and checked against the contract. | verified (2) | ✅ | ✅ | ✖ | ◐ |
| `write.rowLevelDml` | Row-level MERGE / UPDATE / DELETE is recognized as a write. | verified (5) | — | — | — | ✅ |
| `write.stateChange` | A non-write operation that commits a schema change at a location (for example a snapshot rollback) is checked. | attested | — | — | — | ✅ |

### Structural checks

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `check.inputExistence` | Declared inputs must be read (MISSING_INPUT), and undeclared reads can be rejected (UNDECLARED_INPUT). *(blocks if unsupported)* | verified (10) | ✅ | ✅ | ◐ | ✅ |
| `check.location` | A write lands where the contract says (OUTPUT_LOCATION_MISMATCH). *(blocks if unsupported)* | verified (4) | ✅ | ✅ | ✅ | ◐ |
| `check.outputsWritten` | A job that never writes a declared output is refused (MISSING_OUTPUT). | verified (1) | ✅ | ✅ | ✅ | ◐ |
| `check.schema` | Field presence, type and nullability of inputs and outputs. *(blocks if unsupported)* | verified (8) | ◐ | ◐ | ✅ | ✅ |
| `check.nestedTypes` | Nested types (array, map, struct) are compared structurally, not just by keyword. *(blocks if unsupported)* | verified (2) | ✅ | ✅ | ✅ | ✅ |
| `check.format` | A declared output format is checked (OUTPUT_FORMAT_MISMATCH). *(blocks if unsupported)* | verified (2) | ◐ | ◐ | ✅ | ✅ |
| `check.inputFormat` | A declared input format is checked against the format the job reads it in (INPUT_FORMAT_MISMATCH). *(blocks if unsupported)* | verified (2) | ◐ | ◐ | ✅ | ✅ |
| `check.saveMode` | A declared save mode is checked (OUTPUT_SAVE_MODE_MISMATCH). *(blocks if unsupported)* | verified (2) | ◐ | ◐ | ✅ | ✅ |
| `check.partitioning` | An output's declared partitioning is checked: its partition keys, in order, and, for an overwrite, its partitionOverwriteMode (OUTPUT_PARTITIONING_MISMATCH). *(blocks if unsupported)* | verified (3) | ◐ | ✖ | ◐ | ◐ |
| `check.csvOptions` | A dataset's declared CSV options (delimiter, header, encoding, quote, escape, nullValue, dateFormat, timestampFormat) are checked against the options its reads and writes use (INPUT_CSV_OPTIONS_MISMATCH, OUTPUT_CSV_OPTIONS_MISMATCH). *(blocks if unsupported)* | verified (3) | ◐ | ◐ | ✅ | ◐ |
| `check.catalogRegistration` | A declared catalog requirement is checked for inputs and outputs. *(blocks if unsupported)* | verified (2) | ◐ | ◐ | ◐ | ✅ |
| `check.runtimeDataQuality` | With runtimeDataQuality on, the values a write puts in each output field are checked against the field's declared constraints (equals, oneOf, noneOf, range, length, pattern, fieldRange, unique) before the write is published (RUNTIME_DATA_QUALITY_VIOLATION). *(blocks if unsupported)* | verified (3) | ✖ | ✖ | ◐ | ✖ |

### Rules

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `rules.dml` | DML rules: merge_condition, forbid_unconditional_delete, allowed_update_columns. *(blocks if unsupported)* | verified (3) | — | — | — | ◐ |
| `rules.planShape` | Transformation-shape rules: required_group_by, forbid_cross_join, required_join_columns, required_filter_columns. *(blocks if unsupported)* | verified (8) | ◐ | ✖ | ✖ | ✅ |
| `rules.custom` | Custom rule types (customRuleTypes) resolve and run. *(blocks if unsupported)* | attested | ✖ | ✖ | ✖ | ✅ |

### Analysis and lineage

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `analysis.staticDataQuality` | Static data-quality proof of nullable and constraint declarations (required of constraints by default). *(blocks if unsupported)* | verified (6) | ✖ | ✖ | ✖ | ✅ |
| `analysis.roleConsistency` | A dataset's declared role (SOURCE / CONTROL / DATA_ASSET) is checked against its observed use (opt-in). *(blocks if unsupported)* | verified (2) | ✖ | ✖ | ✖ | ✅ |
| `analysis.fingerprint` | A semantic fingerprint of the transformation is computed (opt-in). | verified (2) | ✖ | ✖ | ✖ | ✅ |
| `analysis.functionCatalog` | Engine-native function names are mapped onto the canonical function catalog, so non-determinism is classified - and fingerprints stay comparable - the same on every engine. | verified (2) | ✖ | ✖ | ✖ | ✅ |
| `analysis.sensitivityPropagation` | Input sensitivity tags are propagated to the output columns derived from them (report-only). | verified (1) | ✖ | ✖ | ✖ | ✅ |
| `lineage.columnLevel` | Column-level lineage through the transformation (what each output column derives from). | verified (2) | ✖ | ✖ | ✖ | ◐ |
| `lineage.boundaryResolution` | A point that erases lineage (a checkpoint, a cache) is seen through to the work behind it. | verified (2) | — | — | — | ◐ |

### Governance

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `policy.organizational` | Organizational policy layers are enforced on the contract itself. | attested | ✅ | ✅ | ✅ | ✅ |
| `policy.dataLocation` | A job whose contract names a data location policy is refused before it starts unless the environment its platform describes is permitted by it. *(blocks if unsupported)* | attested | ✖ | ✖ | ✖ | ✅ |

### Attaching it to a job

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `config.zeroCodeInstall` | Installed on a job through the engine's own configuration, with no change to the job's source. | attested | ◐ | ◐ | ◐ | ✅ |
| `config.locationRefs` | ref://<id> locations in a contract resolve through configuration. | verified (4) | ✅ | ✅ | ✅ | ✅ |
| `config.contractRegistry` | The contract can be named as registry://<id>@<version> and fetched from a registry. | verified (3) | ✅ | ✅ | ✅ | ✅ |

### Reporting

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `reporting.notifications` | Validation and write events are published to a notification sink. | verified (2) | ✅ | ✅ | ✅ | ✅ |
| `reporting.dryRunInference` | Dry-run mode infers a draft contract from a real write. | attested | ◐ | ◐ | ✅ | ✅ |
| `reporting.openLineage` | OpenLineage run events are published through configuration alone: one run per job, START to COMPLETE or FAIL, its datasets with their schemas and the contract's verdict. | verified (3) | ✅ | ✅ | ✅ | ✅ |

### Fail-closed behaviour

| Capability | What it means | Suite check | beam | beam-python | pythonio | spark |
|---|---|---|---|---|---|---|
| `failClosed.unverifiableWrites` | An operation that looks like it writes but cannot be translated is rejected rather than passed unchecked. | verified (1) | ◐ | ◐ | ◐ | ✅ |

## What the conformance suite checks

The *Suite check* column says how far a declaration is verified rather than taken on trust.

- **verified** — scenarios run as real jobs on every adapter that declares the capability, and each must come out as the declaration promises.
- **attested** — no job can check it by its nature; the adapter's own tests carry it.
- **gap** — a job could check it, but the suite cannot yet; a declaration of support is a claim only.

Attested:

- `write.stateChange` — a state change is not a read-transform-write job; each engine has its own
- `rules.custom` — a custom rule type is a class resolved by the engine's own classpath; no neutral way to supply one
- `policy.organizational` — applied to the contract at session start, not part of a job
- `policy.dataLocation` — where a job runs is decided before the job does anything, from a description of the platform that no job gives
- `config.zeroCodeInstall` — how an adapter attaches to a job is engine-specific, not a job
- `reporting.dryRunInference` — dry-run mode is a mode of installing, not a job

## Conformance results

The suite has 80 scenarios. For each adapter, the scenarios it is held to conform to: its checked-in baseline, which its own test run must match exactly (a scenario that stops conforming fails the build, and one that starts must be added).

| Adapter | Scenarios conforming | Of |
|---|---|---|
| `beam` | 68 | 80 |
| `beam-python` | 68 | 80 |
| `pythonio` | 66 | 80 |
| `spark` | 80 | 80 |

## Notes

### beam

- `read.batch` — supported: For the reads whose source the graph states - TextIO, AvroIO, ParquetIO and TFRecordIO reads, FileIO.match() and the readFiles() that read what it matches, BigQueryIO tables, KafkaIO topics, JdbcIO tables and plain single-table queries, PubsubIO topics. A read from outside the pipeline that states no location (a BigQuery or complex JDBC query, Read.from a source it does not know, patterns the job computes) is still seen: a declared input it may hide is reported unverifiable rather than missing, and with rejectUndeclaredInputs the write is refused.
- `read.streaming` — supported: The same reads, unbounded - FileIO.match().continuously(), TextIO.read().watchForNewFiles(), KafkaIO, PubsubIO. The graph is the same before submission whether a collection is bounded or not, so a stream is checked like a batch; the conformance kit's streaming scenarios run one to completion on the in-process runner.
- `write.batch` — supported: File writes (TextIO, AvroIO, TFRecordIO, FileIO.write with the Parquet, Avro and text sinks), BigQueryIO tables, KafkaIO topics, JdbcIO plain INSERT INTO one table, PubsubIO topics. A terminal step it does not recognise, or one whose destination the job computes per element (dynamic destinations), is refused as unverifiable (failClosed.unverifiableWrites).
- `write.streaming` — supported: Windowed file writes, BigQueryIO, KafkaIO and PubsubIO writes of an unbounded collection, checked as their batch forms are.
- `write.rowLevelDml` — not-applicable: Beam has no row-level MERGE, UPDATE or DELETE; a pipeline reads collections and writes new output.
- `write.stateChange` — not-applicable: Beam has no operation that commits a schema change without writing rows.
- `check.location` — supported: TextIO states its read pattern as given but its write prefix as an absolute path, so both are normalised; a FileIO write states no location in its display data, so its output directory is read from FileIO.Write by reflection (Beam 2.77.0; a write it cannot read is refused as unverifiable).
- `check.outputsWritten` — supported: The whole pipeline is known before it runs, so a declared output that no recognised write lands on refuses the job before anything starts.
- `check.schema` — partial: Known where the sink or the collection carries a schema (Parquet and Avro schemas, BigQuery table schemas, Beam row schemas). A text sink, or a collection of plain Java objects with no schema, has none to compare; its write is refused unless the output declares no columns.
- `check.nestedTypes` — supported: Beam ROW, ARRAY and MAP, and Avro records, arrays and maps, map to struct, array and map wherever a schema is known.
- `check.format` — partial: The format is the IO transform (ParquetIO is parquet, AvroIO is avro). TextIO cannot tell csv from json from plain text.
- `check.inputFormat` — partial: The format is the IO transform (ParquetIO is parquet, AvroIO is avro), or the parser a text read goes straight to (JsonToRow is json, CsvIO.parseRows csv). Any other TextIO read cannot tell csv from json from plain text, so it satisfies an input declared as any of them.
- `check.saveMode` — partial: BigQueryIO writes state one (WRITE_APPEND, WRITE_TRUNCATE, WRITE_EMPTY are append, overwrite, error). File, Kafka, JDBC and Pub/Sub writes have no write disposition in Beam, so a contract that declares a save mode for one of them has the write refused as unverifiable rather than passed unchecked.
- `check.partitioning` — partial: Beam has no file writer that lays out folders by column values: a team writes one with FileIO.writeDynamic(), whose destination is the job's own code. A write to one folder (TextIO, AvroIO, TFRecordIO, CsvIO, FileIO.write()) is unpartitioned; FileIO.writeDynamic() by HivePartitions.by(keys) and HivePartitions.naming(suffix) is partitioned by those keys, read from FileIO.Write's non-public members as its destination is; a BigQuery write by the column of the time partitioning it states. Any other dynamic destination, and a BigQuery write that states no partitioning (its table may already have one), is refused when the output declares partition keys. File writes state no save mode, so a declared partitionOverwriteMode on one is refused as unverifiable rather than passed unchecked.
- `check.csvOptions` — partial: A CsvIO write (writeRows, write) states its delimiter, quote, escape, null text and header (written unless its format skips the header record). A CsvIO parse (parseRows, parse) of the lines a text read yields states the same, its header being whether that read skips a first line (withSkipHeaderLines). Lines are UTF-8 both ways. A plain TextIO file's delimiter and quoting are the pipeline's own code, which the graph does not describe, and a CSV format has no date or timestamp pattern, so a write or read whose declared dataset names an option nothing states is refused as unverifiable rather than passed unchecked.
- `check.catalogRegistration` — partial: A BigQueryIO table is registered in the bigquery catalog under its project, dataset and table, and is checked as such (on the read side too). File, Kafka and JDBC datasets have no catalog in Beam, so a contract requiring one sees them as unregistered.
- `check.runtimeDataQuality` — unsupported: The check runs on the pipeline graph before submission, when no element has been computed yet.
- `rules.dml` — not-applicable: There is no row-level DML in Beam.
- `rules.planShape` — partial: Read from Beam's schema transforms - Filter.create().whereFieldName(s), Group.byFieldNames/byFieldIds (with or without aggregation) and Group.globally(), Join (inner, outer, broadcast) and CoGroup - whose fields are read by reflection from members the version matrix checks on every Beam release; a Beam SQL query's GROUP BY and JOIN are built from these and are seen too. A filter, grouping or join written as code (Filter.by, a DoFn, GroupByKey, CoGroupByKey), or a SQL WHERE (compiled into code), is opaque: a required_* rule is not met by it, and under forbid_cross_join a step that combines several collections in code refuses the write as unverifiable, as does a schema transform whose fields cannot be read under any of these rules.
- `rules.custom` — unsupported: Custom rule verifiers are given a row-level change to judge, and Beam has none.
- `analysis.staticDataQuality` — unsupported: Proving a property of an output column needs to see how it is computed; functions in Beam are opaque Java code.
- `analysis.roleConsistency` — unsupported: Needs column-level usage, which the graph does not give.
- `analysis.fingerprint` — unsupported: A fingerprint of the graph alone would not capture the logic inside functions and would mislead.
- `analysis.functionCatalog` — unsupported: Beam jobs call Java methods, not named engine functions.
- `analysis.sensitivityPropagation` — unsupported: Needs column-level lineage.
- `lineage.columnLevel` — unsupported: Needs to see how each output column is computed, which opaque functions hide.
- `lineage.boundaryResolution` — not-applicable: A Beam pipeline is an immutable graph; there is no checkpoint or cache that erases what produced a collection.
- `policy.dataLocation` — unsupported: Where a job runs is judged only on Spark so far; a contract that names a data location policy is refused here rather than run unchecked.
- `config.zeroCodeInstall` — partial: --runner names the wrapper and the Invaract settings are Beam options registered through ServiceLoader (both shown to work). A job that sets its runner in its own code bypasses it.
- `config.locationRefs` — supported: Resolved from --invaractLocationMap (a .properties file) and --invaractLocationUrl (a location service), the map first.
- `reporting.dryRunInference` — partial: Every located read and write is in the draft, with columns where the graph states them; one with none (a text write of strings) is drafted without columns, and the draft says so. Each draft, self-checked against its own write, then one job summary merging them, is published before the pipeline runs.
- `reporting.openLineage` — supported: --invaractOpenLineageUrl or --invaractOpenLineageConfig; one run per pipeline run, ended when the pipeline finishes. No columnLineage facet (lineage.columnLevel is not declared). ([details](https://github.com/mlltx/Invaract/blob/main/docs/OPENLINEAGE.md))
- `failClosed.unverifiableWrites` — partial: A terminal step that is not a recognised sink is refused. A function that writes to an outside system in the middle of the pipeline is invisible to the graph.

### beam-python

- `read.batch` — supported: Every read the Python SDK states a source for: the file reads (ReadFromParquet, ReadFromText, ReadFromAvro, ReadFromTFRecord, and a CSV read through pandas), BigQuery tables (both read methods), Pub/Sub topics and subscriptions. A read that states no location (a BigQuery query, a source class it does not know, files matched by fileio, a template parameter, a Java transform used from Python) is still seen: a declared input it may hide is reported unverifiable rather than missing, and with rejectUndeclaredInputs the write is refused.
- `read.streaming` — partial: A Pub/Sub read is located by its topic. A file stream (fileio.MatchContinuously) states no file pattern in the pipeline's portable form, so it is a read that is not located: a declared input it may be is reported unverifiable, not checked. A stream is otherwise translated as a batch is.
- `write.batch` — supported: File writes (WriteToParquet, WriteToText, WriteToAvro, WriteToTFRecord, and a CSV write through pandas), BigQuery tables, Pub/Sub topics. A step that ends the pipeline without being one of these (fileio.WriteToFiles, a function with side effects), or a BigQuery write whose table the job computes, is refused as unverifiable (failClosed.unverifiableWrites).
- `write.streaming` — supported: A windowed file write, a BigQuery write and a Pub/Sub write of an unbounded collection are the same steps as their batch forms, and are checked as they are.
- `write.rowLevelDml` — not-applicable: Beam has no row-level MERGE, UPDATE or DELETE; a pipeline reads collections and writes new output.
- `write.stateChange` — not-applicable: Beam has no operation that commits a schema change without writing rows.
- `check.location` — supported: A read is the folder its file pattern reads; a write is its file pattern up to the shard template (the prefix a Java TextIO write is located by); a BigQuery table is project/dataset/table.
- `check.outputsWritten` — supported: The whole pipeline is known before it runs, so a declared output that no recognised write lands on refuses the job before anything starts.
- `check.schema` — partial: Known where the write states the schema its files are written with (a Parquet write's pyarrow schema, an Avro write's record schema, a BigQuery load's table schema) or the data carries a Beam row schema (typed rows, ReadFromParquet with as_rows=True). Python dictionaries, and a row schema with an untyped field (a computed beam.Select field), have no columns to compare; such a write is refused unless the output declares no columns.
- `check.nestedTypes` — supported: pyarrow lists, structs and maps, Avro records, arrays and maps, BigQuery RECORD and REPEATED fields and Beam row, array and map fields map to struct, array and map wherever a schema is known.
- `check.format` — partial: The format is the sink the write uses (parquet, avro, tfrecord, text). A text write cannot tell csv from json from plain text.
- `check.inputFormat` — partial: The format is the source the read uses (parquet, avro, tfrecord, text). A text read cannot tell csv from json from plain text, so it satisfies an input declared as any of them.
- `check.saveMode` — partial: A BigQuery write states one (WRITE_APPEND, WRITE_TRUNCATE, WRITE_EMPTY are append, overwrite, error). File and Pub/Sub writes have no write disposition in Beam, so a contract that declares a save mode for one of them has the write refused as unverifiable rather than passed unchecked.
- `check.partitioning` — unsupported: A file write's destination folders are computed by the pipeline's own code (a dynamic destination), which the graph does not describe.
- `check.csvOptions` — partial: The portable form leaves a pandas CSV read's and write's path and options pickled, so the wrapper runner states them from the live transforms (invaract_beam.pandas_csv): the delimiter (not one pandas sniffs or a regular expression), the header, encoding, quote and escape characters, a write's missing-value text, and a read's only when the job turned pandas' own list of them off for one of its own; pandas' default stands for each the job leaves unset. A plain text file's delimiter and quoting are the pipeline's own code, and a strftime date pattern is not the contract's, so a write or read whose declared dataset names an option nothing states is refused as unverifiable rather than passed unchecked.
- `check.catalogRegistration` — partial: A BigQuery table is registered in the bigquery catalog under its project, dataset and table (on the read side too). File and Pub/Sub datasets have no catalog in Beam, so a contract requiring one sees them as unregistered.
- `check.runtimeDataQuality` — unsupported: The check runs on the pipeline graph before submission, when no element has been computed yet.
- `rules.dml` — not-applicable: There is no row-level DML in Beam.
- `rules.planShape` — unsupported: Python's filters and joins are code (beam.Filter takes a function, a join is CoGroupByKey) and a beam.GroupBy's keys are held only in pickled Python, so the portable form states no filter, join or grouping column. A contract with a transformation-shape rule is refused with UNSUPPORTED_CONTRACT_FEATURE before the job starts.
- `rules.custom` — unsupported: Custom rule verifiers are given a row-level change to judge, and Beam has none.
- `analysis.staticDataQuality` — unsupported: Proving a property of an output column needs to see how it is computed; functions in a Python pipeline are pickled Python code.
- `analysis.roleConsistency` — unsupported: Needs column-level usage, which the portable form does not give.
- `analysis.fingerprint` — unsupported: A fingerprint of the pipeline's shape alone would not capture the logic inside its functions and would mislead.
- `analysis.functionCatalog` — unsupported: Python pipelines call Python functions, not named engine functions.
- `analysis.sensitivityPropagation` — unsupported: Needs column-level lineage.
- `lineage.columnLevel` — unsupported: Needs to see how each output column is computed, which pickled functions hide.
- `lineage.boundaryResolution` — not-applicable: A Beam pipeline is an immutable graph; there is no checkpoint or cache that erases what produced a collection.
- `policy.dataLocation` — unsupported: Where a job runs is judged only on Spark so far; a contract that names a data location policy is refused here rather than run unchecked.
- `config.zeroCodeInstall` — partial: --runner=invaract_beam.InvaractRunner and the --invaract_* flags on the job's command line, with the invaract-beam package installed where the job is submitted (its wheels for Linux and macOS carry the checker as a native program; the one for other systems needs Java 11 or later). A job that sets its runner in its own code, or does not pass its command line to Beam, bypasses it; a job submitted without the package does not start.
- `config.locationRefs` — supported: Resolved from --invaract_location_map (a .properties file) and --invaract_location_url (a location service), the map first.
- `reporting.dryRunInference` — partial: Every located read and write is in the draft, with columns where the pipeline states them; one whose columns cannot be told (a ReadFromParquet of dictionaries) is drafted without columns, and the draft says so. Each draft, self-checked against its own write, then one job summary merging them, is published before the pipeline runs.
- `reporting.openLineage` — supported: --invaract_open_lineage_url or --invaract_open_lineage_config; one run per pipeline run, ended when the pipeline finishes. No columnLineage facet (lineage.columnLevel is not declared). ([details](https://github.com/mlltx/Invaract/blob/main/docs/OPENLINEAGE.md))
- `failClosed.unverifiableWrites` — partial: A step that ends the pipeline without being a recognised write is refused, unless it reads only what a write reports or the platform trusts it (--invaract_trusted_steps). A function that writes to an outside system in the middle of the pipeline is invisible to any check made before it runs.

### pythonio

- `read.batch` — supported: Reads go through invaract.read by the input's declared name, so the checker knows each one exactly: Parquet, CSV, JSON lines, ORC, Avro, Feather and Excel files (local, HDFS, object storage), Delta and Iceberg tables, and PostgreSQL and SQLite tables (format jdbc).
- `read.streaming` — unsupported: The package reads whole datasets (files and tables); there is no streaming read in it.
- `write.batch` — supported: Writes go through invaract.write by the output's declared name; the table's columns are read from the data frame (Arrow).
- `write.streaming` — unsupported: The package writes whole datasets; there is no streaming write in it.
- `write.rowLevelDml` — not-applicable: The package writes whole outputs (overwrite or append) and offers no row-level change.
- `write.stateChange` — not-applicable: The package offers no operation that commits a schema or table change without writing rows.
- `check.inputExistence` — partial: Every read names the declared input it reads, so a missing read and an undeclared read are known exactly. Which reads fed a write is not: the package sends every read made before the write (docs/PYTHON_ADAPTER_SURVEY.md, D4), so it never invents a missing input, but cannot report one only a single write's own reads would show (the kit's Scenarios.partialExcuses). With rejectUndeclaredInputs, an earlier read of another output's input counts too.
- `check.location` — supported: The package writes to the location the contract declares for the output it names, so the location is the contract's own.
- `check.outputsWritten` — supported: The checker records each output written and, when the run finishes, refuses one that never wrote a declared output.
- `check.schema` — supported: The written table's columns and types come from its Arrow schema, mapped to the contract's types by the shared ArrowSchemas, and are checked before anything is staged; a required column is checked against the empty values the staged data holds (decision 3), not against the frame library's nullable flag.
- `check.format` — supported: The package writes the format itself (parquet, csv, json, orc, avro, feather, excel, delta, iceberg, or jdbc for a PostgreSQL or SQLite table) and says which.
- `check.inputFormat` — supported: The package reads each input in the format its contract declares, or in the one the job's format= names, and says which; a format= that disagrees with the contract is refused before anything is read.
- `check.saveMode` — supported: The package applies the save mode itself (overwrite, append, error or ignore) and says which.
- `check.partitioning` — partial: The package writes Hive-style folders (every file format) or the table's own partitioning (Delta, Iceberg) and reports the columns and overwrite mode it used. A dynamic overwrite of an existing Delta table is one commit that adds the new files and removes the replaced partitions' old ones, which needs deltalake's RemoveAction; a release without it does not check the write (and writes nothing) rather than do it in pieces. A table already partitioned otherwise is not written.
- `check.csvOptions` — supported: The package reads and writes a CSV dataset with the options its contract declares (a job may give its own with csv=, as a migrating job says how it read the file), and reports the options it used; the checker compares them with the declared ones.
- `check.catalogRegistration` — partial: An Iceberg dataset's location names its catalog, namespace and table, and the package sends them with each read and write (technology iceberg; the catalog service's own address is not sent, since a catalog URI can hold credentials). A PostgreSQL table is in the jdbc catalog under its database, schema and table; a SQLite table under its file's name (without its extension), main and the table. Files and Delta tables are addressed by path, so a contract requiring a registration sees them as unregistered.
- `check.runtimeDataQuality` — partial: The package evaluates each constraint (equals, oneOf, noneOf, range, length, pattern, fieldRange, unique) on the data it stages and reports how many rows broke it; a run with any is refused and publishes nothing. Only top-level fields are checked.
- `rules.dml` — not-applicable: No row-level MERGE, UPDATE or DELETE exists to judge.
- `rules.planShape` — unsupported: The transformation is the team's own pandas, Polars or DuckDB code; the checker sees only reads and writes.
- `rules.custom` — unsupported: Custom rules judge the translated plan or row-level changes, and neither exists for a Python job.
- `analysis.staticDataQuality` — unsupported: Static data-quality analysis reads the plan's expressions; the plan is opaque here.
- `analysis.roleConsistency` — unsupported: Role consistency needs column-level lineage.
- `analysis.fingerprint` — unsupported: Fingerprinting hashes the plan; the plan is opaque here.
- `analysis.functionCatalog` — unsupported: The function catalog is read from the plan's expressions; the plan is opaque here.
- `analysis.sensitivityPropagation` — unsupported: Sensitivity propagation needs column-level lineage.
- `lineage.columnLevel` — unsupported: Column lineage needs the transformation; the checker sees only reads and writes.
- `lineage.boundaryResolution` — not-applicable: No checkpoint or cache stands between a read and a write in the package.
- `policy.organizational` — supported: Set with INVARACT_ORG_POLICY, applied when the run opens.
- `policy.dataLocation` — unsupported: Where a job runs is judged only on Spark so far; a contract that names a data location policy is refused here rather than run unchecked.
- `config.zeroCodeInstall` — partial: The wheel's start-up hook (00_invaract_attach.pth) attaches Invaract before the job's first line once an INVARACT_* variable asks for it, and INVARACT_AUTO_RUN opens the run the job never opens (docs/PYTHONIO_ATTACH_DESIGN.md); `python -m invaract job.py` does the same for a platform that owns the start command. Partial: only reads and writes through the package are checked against the contract; one the job makes itself (pandas, open, ...) is refused or reported by strict mode, whatever its shape, and one strict mode cannot see (another program, compiled code) is missed. Strict mode needs the lint extra (invaract[lint]); without it a job Invaract opens the run for ends not checked. A job started with `python -S` (no site processing), or where the package is not installed, is not reached. Shown by PythonIoAttachSpec on real jobs, attached at start-up by the .pth file's own line.
- `config.locationRefs` — supported: Resolved when the run opens, from INVARACT_LOCATION_MAP (a .properties file) and INVARACT_LOCATION_URL (a location service), the map first.
- `config.contractRegistry` — supported: INVARACT_CONTRACT may name a registry:// reference, resolved with INVARACT_REGISTRY_URL.
- `reporting.notifications` — supported: Set with INVARACT_NOTIFY_CONFIG. Every check publishes a CONTRACT_VALIDATION event, every output the run publishes a WRITE event (rows, files, bytes, the Delta version or Iceberg snapshot its commit made), and every run ends with a JOB_SUMMARY; the checker delivers a run's events before it ends.
- `reporting.dryRunInference` — supported: Set with INVARACT_DRY_RUN=true: reads and writes name their locations, each staged write gets a draft contract (CONTRACT_INFERENCE), and the drafts are merged into one for the job when it finishes (DRY_RUN_SUMMARY).
- `reporting.openLineage` — supported: INVARACT_OPEN_LINEAGE_URL or INVARACT_OPEN_LINEAGE_CONFIG; one run per job, ended when the job finishes. No columnLineage facet (lineage.columnLevel is not declared). ([details](https://github.com/mlltx/Invaract/blob/main/docs/OPENLINEAGE.md))
- `failClosed.unverifiableWrites` — partial: A table invaract.write cannot read as Arrow (it offers no __arrow_c_stream__) is refused as unverifiable, never written unchecked. A write made around the package is invisible to the checker itself; two guards find it. invaract-lint reads the job's code (docs/PYTHON_IO_ADAPTER_DESIGN.md), in CI or by the package when the run starts (INVARACT_LINT: report publishes a CODE_SCAN event, enforce also refuses the run with UNGOVERNED_DATA_ACCESS for a call no marker explains, before the job reads anything, and again before it publishes for code it imported meanwhile). Strict mode watches the run (INVARACT_STRICT): a file opened to write, a compiled library's writer, SQL that reaches files, a connection or another program is reported as a CODE_SCAN event of phase RUNTIME and, enforced, refused before it happens. Both are off unless set, and what strict mode cannot see (reads, compiled code it does not wrap, another program's own writes) is listed in docs/PYTHONIO_ADAPTER.md.

### spark

- `read.batch` — supported: V1 relations, DataSourceV2 catalog tables, Hive tables and JDBC reads are recognized. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `read.streaming` — supported: Legacy V1 and DataSourceV2 streaming sources are recognized as contract inputs. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `write.batch` — supported: Every write shape of the connectors listed in the connector support page (save, saveAsTable, insertInto, writeTo, SQL INSERT/CTAS). ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `write.streaming` — partial: Recognized for file and Delta streaming sinks (WriteToStream). A foreachBatch stream is checked through the batch writes its function makes, each the write it is. Connectors that do not implement a streaming sink at all (for example ClickHouse) cannot be written to by Spark itself. ([details](https://github.com/mlltx/Invaract/blob/main/docs/connectors/delta.md))
- `write.rowLevelDml` — supported: Delta MERGE/UPDATE/DELETE, Iceberg copy-on-write and merge-on-read, and DELETE FROM are recognized. ([details](https://github.com/mlltx/Invaract/blob/main/docs/connectors/iceberg.md))
- `write.stateChange` — supported: Nine Iceberg CALL procedures that commit a schema change, and ALTER TABLE statements that change a declared output's columns, are checked against the contract; SET LOCATION, ADD PARTITION ... LOCATION and RENAME TO of a declared output are refused. DROP TABLE, TRUNCATE TABLE and DROP PARTITION are allowed on a declared output that may be overwritten, and refused on any other table. ([details](https://github.com/mlltx/Invaract/blob/main/docs/connectors/iceberg.md))
- `check.inputExistence` — supported: Also scoped per output through derivedFrom; a read hidden behind an unresolved lineage boundary is reported as unverifiable, not missing.
- `check.location` — partial: Declared locations are matched by normalized path suffix. A CTAS with no pre-existing physical path (Hive) has a known, documented location-resolution gap, and ClickHouse reads and writes report locations in different formats. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `check.outputsWritten` — partial: Spark is checked one write at a time, as each runs, so a declared output never written is found only when the application ends. It is reported then (a FAILED validation and an error in the driver log) after the job's other writes have happened; with spark.invaract.failOnMissingOutput=true the driver also exits with status 1.
- `check.schema` — supported: Column names follow spark.sql.caseSensitive.
- `check.nestedTypes` — supported: array, map and struct are compared structurally, ignoring nullability inside a container.
- `check.inputFormat` — supported: Each read is named as a write to the same dataset is: a catalog table by its provider (a Hive table is hive, whichever reader Spark plans), a Delta table read by path delta, any other file read by its file format, a JDBC read jdbc, a DataSourceV2 table by its provider, a streaming source by its data source. A read of a third-party relation that names no format is not compared.
- `check.partitioning` — partial: Checked where Spark states both the partition columns and what an overwrite replaces: a file-source write (partitionBy, an insert into a data source table or a converted Hive table, with Spark's own rule for a dynamic overwrite: the partitionOverwriteMode option, else spark.sql.sources.partitionOverwriteMode, when a partition column takes its value from the data), a new data source table, a Delta save(path) (its partitionBy, else the table's own partition columns read from its log, none for a new table or an overwrite with overwriteSchema), a DataSource V2 write into a table partitioned by plain columns (overwritePartitions is dynamic), and a stream into a file, Delta or V2 sink (a console or memory sink is a V2 table with no partitioning). A Kafka stream, a Hive serde write Spark does not convert, another source's save with no partitionBy (a JDBC save) and a V2 table partitioned by a derived transform (days(ts), bucket) do not state it, so a write of one onto an output that declares partition keys is refused as unverifiable (UNVERIFIABLE_WRITE) rather than passed unchecked.
- `check.csvOptions` — partial: The adapter hands the check the options of each CSV read (HadoopFsRelation, by path or through a USING csv table, and a streaming file source) and each CSV write to a path, into an existing table, or by CREATE TABLE ... USING csv AS SELECT, under the contract's names (sep is delimiter, charset is encoding), with Spark's default for each option the job did not set: a contract declaring header true refuses a job that never set header, since Spark reads and writes without one by default. A streaming CSV sink keeps its options to itself, so they are not compared. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `check.catalogRegistration` — supported: Hive, Delta and Iceberg catalog registrations are recognized. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `check.runtimeDataQuality` — unsupported: The check rule judges the write's plan before any row is computed; checking values would mean a check inside the write itself. Use staticDataQuality, which proves constraints from the plan, instead. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `rules.dml` — partial: Fully verified for Delta and for Iceberg copy-on-write. Iceberg merge-on-read UPDATE cannot have its changed columns extracted, so allowed_update_columns on it fails closed (RULE_UNVERIFIABLE_DML) rather than passing. ([details](https://github.com/mlltx/Invaract/blob/main/docs/connectors/iceberg.md))
- `analysis.staticDataQuality` — supported: By default a constraint nothing proves refuses the write (requireProvenConstraints). With staticDataQuality on, every verdict is reported, and a broken rule refuses the write. ([details](https://github.com/mlltx/Invaract/blob/main/docs/STATIC_DATA_QUALITY_VERIFICATION.md))
- `analysis.roleConsistency` — supported: Opt-in. Only a high-confidence contradiction blocks.
- `analysis.fingerprint` — supported: Opt-in. Disclosed when it crosses a lineage boundary it could not see through. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SEMANTIC_LINEAGE_FINGERPRINTING.md))
- `lineage.columnLevel` — partial: A user-defined function body is opaque; it is translated to an explicit UDF node over its declared arguments, and constructs the translator has no case for degrade to an UnknownPlan with a diagnostic. ([details](https://github.com/mlltx/Invaract/blob/main/docs/TRANSFORMATION_IR.md))
- `lineage.boundaryResolution` — partial: .checkpoint() and cached relations are resolved back to the work behind them when the enforcement rule saw it; a boundary created before the rule was installed, or an evicted or ambiguous one, stays opaque and is reported as unverifiable. ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))
- `policy.dataLocation` — supported: The environment is the one spark.invaract.executionEnvironment describes, believed only from the file INVARACT_PINNED_CONF names. Attached by InvaractSparkPlugin, the application is refused before it asks for an executor; attached any other way, before its first query is planned. Invaract takes the platform's description as given; it does not ask the cloud.
- `config.zeroCodeInstall` — supported: spark.plugins.defaultList (or spark.plugins)=com.invaract.sparkadapter.InvaractSparkPlugin with spark.invaract.* settings, no change to the job; the job fails if Invaract cannot be loaded, and Invaract stays installed when the job sets its own spark.sql.extensions (and, through spark.plugins.defaultList, its own spark.plugins). spark.sql.extensions=com.invaract.sparkadapter.InvaractSparkSessionExtension works too. While the INVARACT_PINNED_CONF environment variable names a file, Invaract reads its settings from that file alone, so the job's Spark configuration cannot change them.
- `config.locationRefs` — supported: Resolved from spark.invaract.locationMap (a .properties file) and spark.invaract.locationUrl (a location service), the map first.
- `config.contractRegistry` — supported: Needs the registry client on the classpath and spark.invaract.registryUrl; a job that does neither is unaffected. ([details](https://github.com/mlltx/Invaract/blob/main/docs/CONTRACT_REGISTRY.md))
- `reporting.dryRunInference` — supported: Infers from plain writes; row-level DML is inferred from only weakly and state-changing calls are skipped.
- `reporting.openLineage` — supported: spark.invaract.openLineageUrl or spark.invaract.openLineageConfig; one run per Spark application, ended when the application ends. ([details](https://github.com/mlltx/Invaract/blob/main/docs/OPENLINEAGE.md))
- `failClosed.unverifiableWrites` — supported: A Command-shaped plan that does not translate and is not on the known-safe list is rejected (UNVERIFIABLE_WRITE). ([details](https://github.com/mlltx/Invaract/blob/main/docs/SPARK_ADAPTER.md))

