# OpenLineage: Design

Invaract publishes what it verified as [OpenLineage](https://openlineage.io) run events, so the lineage tools a data
platform already runs (Marquez, DataHub, Atlan, Collibra, OpenMetadata, ...) show, for every run of every job, which
datasets it read and wrote, their columns, how each output column was derived, and whether the write passed its contract.
MISSION.md §5: OpenLineage stays the ecosystem's interoperability layer for lineage; Invaract adds the verification that
gives those relationships confidence. This document is the design and the record of how it was built.

## 1. Goals and non-goals

Goals:

1. **One implementation, every engine.** The mapping, the delivery and the settings live in `verification-core`; an adapter
   gets OpenLineage by doing what it already does (calling `VerificationPipeline` and `AttachSetup`). Spark, Beam (Java and
   Python) and plain Python jobs publish it from the first commit, and an adapter added later gets it by default.
2. **Attached by configuration alone** (CLAUDE.md's External Attachability Requirement): neutral settings in
   `InvaractConf`, spelled by each engine its own way (`spark.invaract.openLineageUrl`, `--invaractOpenLineageUrl`,
   `--invaract_open_lineage_url`, `INVARACT_OPEN_LINEAGE_URL`).
3. **Checked by the conformance kit** on every adapter: a new capability, `reporting.openLineage`, which every adapter
   declares, and scenarios that hold each adapter's events to the OpenLineage specification and to what the adapter
   declares (column lineage only from an adapter that declares it).
4. **Cheap and safe to turn on.** Nothing on the job's own thread but handing a reference to a bounded queue; mapping,
   serialization and delivery happen on one background thread. A slow, failing or unreachable endpoint never fails,
   blocks or slows the job, and memory stays bounded however long the endpoint is down.
5. **Correct to the specification**, held to it by tests: every event the tests produce is validated against the official
   OpenLineage JSON Schema (pinned, vendored), dataset names follow the OpenLineage naming conventions, and Invaract's own
   facets have published schemas.
6. **Honest.** A fact Invaract does not know is left out, never guessed: no column lineage from a plan Invaract cannot see
   into (a Python job's own code, a Beam step's function), no completion where the adapter saw none.

Non-goals (this version):

- Replacing an engine's own OpenLineage integration (`openlineage-spark`). The two can run side by side; section 9 says how
  they relate.
- A Kafka transport. HTTP covers Marquez and every hosted backend; a file transport covers a log-shipping pipeline.
  Kafka can follow as an opt-in module the way `notification-kafka` did.
- Consuming OpenLineage (reading other tools' lineage to verify against).

## 2. What is published

### 2.1 Runs

One OpenLineage **run per Invaract run**: a Spark application, a Beam pipeline submission, a Python job's run. The
specification requires each run to have one `START` and one terminal event (`COMPLETE`, `FAIL` or `ABORT`):

| When | OpenLineage event | Carries |
|---|---|---|
| The run's first Invaract event | `START` | job and run facets |
| Each contract check of a write | `RUNNING` | that write's inputs and output, with their facets; on a refused write, the `errorMessage` run facet |
| Each completed write (Spark, Python) | `RUNNING` | the output, with `outputStatistics`, `datasetVersion`, `lifecycleStateChange` |
| The run ends | `COMPLETE`, or `FAIL` when a write was refused | the run's totals (`invaract_run` facet), and every dataset the run reported, each once |

`RUNNING` events let a backend show a long Spark application's lineage while it runs. OpenLineage backends merge the
inputs and outputs of every event of a run, and the terminal event also carries every dataset the run reported, so a
consumer that keeps only a run's latest event has the whole run too (DataHub's converter replaces a job's lineage with
each event's: section 11). A dataset reported more than once (written twice, or checked and then counted) is one entry:
its column lineage is rendered, as any event's is, from the lineage of every report (`OpenLineageMapper.Traced`: each
input field with every way it reached the column, the columns sorted by name and cut to `columnLineage.maxFields`), and
any other facet is the latest report's (`OpenLineageMapper.merged`). For fewer requests, `emission=endOfRun` sends only
`START` and the terminal event.

A run keeps the first 1,000 datasets it reports for that event (`maxRunDatasets`), so an application that never ends and writes
somewhere new each time does not fill the driver's memory. What it reads and writes after that is in its `RUNNING` events alone,
which `endOfRun` then sends too, from that point on, so that nothing is lost.

The run ends when the adapter says so - `NotificationSink.endRun(job)`, a neutral signal every wrapping sink passes on and
every other sink ignores (a `JobSummaryEvent` or `DryRunSummaryEvent` ends it too) - or, failing that, when the process
ends (a JVM shutdown hook, bounded by `shutdownTimeoutMs`). A run that saw a refused write ends `FAIL`; otherwise
`COMPLETE`. Where each adapter ends it:

| Adapter | Ends the run |
|---|---|
| Spark | at application end: `DeclaredOutputs`, already the end-of-application hook for `check.outputsWritten`, calls `endRun` after any `MISSING_OUTPUT` it reports (and for a job discarded unjudged) |
| Beam Java | `InvaractRunner.run`, in a `finally`: the pipeline was refused, or checked and handed to its runner (for a blocking runner, finished) |
| Beam Python | `PortableCheck.run`, in a `finally`: the checker's verdict is the end of Invaract's part of the run |
| Python I/O | the run's end (`finish`/`published`, or the checker's `close` at end of input), after the `JobSummaryEvent` |

`requireEventDelivery` (docs/SPARK_ADAPTER.md, "Notification sinks") cannot be met through OpenLineage: a check reaches
OpenLineage only in the run's events, sent after the write goes on, so `OpenLineageSink.deliver` throws (OpenLineage
then gets the refusal, published as usual). With only OpenLineage attached every write the setting covers is refused; next to a `notifyConfig` sink,
`TeeNotificationSink.deliver` confirms delivery through that sink and publishes to OpenLineage as usual.

The kit holds every adapter to it (section 7): a run with no terminal event within 30 seconds of the job returning is a
divergence. A process killed outright (`SIGKILL`, `os._exit`) runs no hook: its run has no
terminal event, which OpenLineage backends show as still running - the honest picture of a run nobody saw end.

**Run identity.** OpenLineage requires a UUID. The run's id is a name-based UUID (version 5) of the engine and Invaract's
own run id (`JobInfo.runId`: Spark's application id, Beam's job id, the Python run's id), so every event of a run, from
every process that publishes for it, carries the same id, and the same run published twice is the same run.
Once a run has ended, a completed write reported for it afterwards (Spark reports one from a listener thread, which can
trail the end) is dropped rather than reopening the run, which OpenLineage's one-terminal-event rule forbids. A new check
under the same Invaract run id - a process whose engine gives its runs no id of their own runs one after another under the
same key - is a new run: its id is the UUID of the key and its generation (`<runId>#1`, `#2`, ...), still deterministic.

**Job identity.** `namespace` (setting `openLineageNamespace`, else the configuration file's `namespace`, else the
`OPENLINEAGE_NAMESPACE` environment variable, else `default`, OpenLineage's own default) and `name`: the job's stable id
(`jobId`), else the engine's name for the job, else the contract's id. A configured `jobName` wins over all three.

**Parent run.** When the job runs inside an orchestrator that publishes OpenLineage itself (Airflow, Dagster), the
`parent` run facet links the two: from the configuration file (`parent.runId`, `parent.job.namespace`,
`parent.job.name`) or from the `OPENLINEAGE_PARENT_ID` environment variable (`<namespace>/<name>/<runId>`, the form
Airflow's integration sets).

### 2.2 Datasets and their names

Dataset names follow the [OpenLineage naming conventions](https://openlineage.io/docs/spec/naming), so the same dataset
published by Invaract, by Spark's integration and by a warehouse's own integration is one node in the graph:

| Location | namespace | name |
|---|---|---|
| `/data/out/report`, `file:/data/out/report` | `file` | `/data/out/report` |
| a relative path (`data/out/report`) | `file` | the absolute path, resolved against the working directory |
| `C:\data\out`, `file:/C:/data/out` (Windows) | `file` | `C:/data/out`: forward slashes, the drive kept |
| `hdfs://nn:8020/warehouse/t` | `hdfs://nn:8020` | `/warehouse/t` |
| `s3://bucket/key`, `s3a://`, `s3n://` | `s3://bucket` | `key` |
| `gs://bucket/key` | `gs://bucket` | `key` |
| `abfss://container@account.dfs.core.windows.net/path`, `abfs://`; `wasbs://`, `wasb://` | `abfss://container@account.dfs.core.windows.net` (`abfs` is `abfss`, `wasb` is `wasbs`) | `path` |
| a bucket or container itself (`s3://bucket`) | `s3://bucket` | `/` |
| `hdfs:///warehouse/t` (no authority: the cluster's default file system) | `hdfs` | `/warehouse/t` |
| `postgresql://host:5432/db` and a table | `postgres://host:5432` | `db.schema.table` |
| a database URL with no port (`jdbc:postgresql://host/db`) | `postgres://host:5432`: the port openlineage-spark assumes (PostgreSQL 5432, MySQL 3306, Oracle 1521, Db2 6789, Teradata 1025, Trino 443; none for MariaDB or SQL Server) | `db.table` |
| SQL Server's and Teradata's database as a property (`jdbc:sqlserver://host:1433;databaseName=sales`, `jdbc:teradata://host/DATABASE=sales,DBS_PORT=1030`) | `sqlserver://host:1433`, `teradata://host:1030` | `sales.dbo.orders`, `sales.orders` |
| an Oracle thin URL (`oracle:thin:@db:1521:orcl`, `oracle:thin:@//db:1521/service`) and a table | `oracle://db:1521` | `orcl.SCHEMA.TABLE`, `service.SCHEMA.TABLE` |
| Trino (`jdbc:trino://host:8080/hive/sales`) and a table | `trino://host:8080` | `hive/sales.orders`, as openlineage-spark names it |
| an opaque JDBC URL (`h2:mem:bank`, `sqlite:/var/db.sqlite`) and a table | the URL, credentials stripped (`h2:mem:bank`) | the table, as openlineage-spark names it |
| `bigquery:project.dataset.table` (Beam) | `bigquery` | `project.dataset.table` |
| a Kafka topic, `broker:9092/orders` (Beam; format `kafka`) | `kafka://broker:9092` (the first server; `kafka` with none) | `orders` |
| a Pub/Sub topic or subscription, `projects/p/topics/t` (Beam; format `pubsub`) | `pubsub` | `topic:p:t`, `subscription:p:s` |
| any other `scheme://authority/path` | `scheme://authority` | `/path` |

A trailing `/` is dropped (`s3://bucket/out/` is `s3://bucket/out`). Each row is measured against openlineage-spark's
own naming (`FilesystemDatasetUtils` and `JdbcDatasetUtils`, 1.55.0, in lineage-crosscheck's `NamingParitySpec`) and agrees with it, except where Invaract is stricter: credentials in a
location (`s3://key:secret@bucket`, `postgresql://user:pass@host`) are always removed (openlineage-spark keeps them in the
namespace), and a scheme is lower-cased (`S3://bucket/key` is `s3://bucket`, `key`). A dataset that
resolved to a catalog table also carries the `symlinks` facet naming the table (`TABLE`), and `catalog` when the catalog
is known. The table is named as openlineage-spark names it (`OpenLineageNaming.table`), so a backend joins the two
producers' tables:

| The catalog | Symlink namespace | Name |
|---|---|---|
| AWS Glue Data Catalog (`hive.metastore.client.factory.class` is Glue's) | `arn:aws:glue:<region>:<catalog id>` | `table/<database>/<table>` |
| Hive metastore (`hive.metastore.uris`) | `hive://<host:port>` of the first URI | `<database>.<table>` |
| one with a warehouse (`spark.sql.warehouse.dir`, a catalog's `spark.sql.catalog.<name>.warehouse`) | the warehouse, `file:/data/warehouse` or `s3://bucket/warehouse` | `<database>.<table>` |
| any other | `<technology>://<catalog name>` | `<database>.<table>` |

A "table" that is a path (Delta's ``delta.`/data/orders` ``) is in no catalog and has no symlink. The Glue ARN needs the
catalog id (`hive.metastore.glue.catalogid`, else `spark.glue.accountId`) and the region (`AWS_DEFAULT_REGION`, else
`AWS_REGION`). openlineage-spark also asks AWS for either when it is not configured (STS, the EC2 metadata service);
Invaract does not, since a check must not wait on the network, and names the table `hive://spark_catalog` instead. Two
measure the rule: `NamingParitySpec` against openlineage-spark's own `PathUtils` for a metastore and Glue, and every
catalog-table job of the cross-check corpus (`symlink:` lines) for the session catalog, Hive and Iceberg warehouses.
The `catalog` facet's `warehouseUri` is the warehouse, its `metadataUri` the metastore's URI or the Glue ARN.

### 2.3 Facets

Standard facets (OpenLineage 2-0-2, the versions pinned in `verification-core/src/test/resources/openlineage/`):

| Facet | On | From |
|---|---|---|
| `schema` | inputs, outputs | the schemas the adapter reports (`CheckedWrite.inputSchemas`, `.outputSchema`; `WriteEvent.schema`), nested fields for structs |
| `columnLineage` | outputs | `ir.Lineage.traceDetailed` over the write's plan (section 11), each source column resolved to its read (`PlanFacts.locationResolver`). `DIRECT` edges per output column (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`, `masking` for a hash, a count, or a `mask` not told to keep capitals, small letters or digits); `INDIRECT` edges per output column (`CONDITIONAL`: a `CASE WHEN`'s tests; `WINDOW`: a window's partitioning and ordering) and for the whole output (`FILTER`, `JOIN`, `GROUP_BY`, `SORT`; with `columnLineage.datasetLineageEnabled=false`, on every output column instead), every one resolved through the plan to the read columns it comes from. A read's reported columns bound what it can be a source of, and only the columns the write has get lineage |
| `dataQualityAssertions` | outputs | the contract check: one assertion for the contract as a whole, one per violation (its type, column, expected, actual), one per static data-quality result, and one per `undeclaredRules` entry, named `invaract_undeclared_rule`. `success` is only what is shown to hold: an unproven rule is `false` with `severity` `warn`, which the facet's own schema allows for ("a test can fail without blocking the pipeline") |
| `outputStatistics` | outputs of completed writes | `WriteEvent`'s rows, bytes and files, where the engine reports them |
| `datasetVersion` | outputs of completed writes | the Delta version or Iceberg snapshot the write committed |
| `lifecycleStateChange` | outputs | `OVERWRITE` for an overwrite, `CREATE` for a write that creates its table |
| `storage` | inputs, outputs | the format (`parquet`, `delta`, ...) and the storage layer for table formats |
| `symlinks`, `catalog` | inputs, outputs | the catalog table a dataset resolved to |
| `processing_engine` | run | the engine and its version, and Invaract's version as the adapter |
| `parent` | run | section 2.1 |
| `errorMessage` | run | a refused write's explanation (`VerificationPipeline.explain`) |
| `jobType` | job | `BATCH`, integration `INVARACT`, job type `JOB` |

Invaract's own facets, each with a JSON Schema published by the docs site
(`docs-site/public/schemas/openlineage/1-0-0/`):

- `invaract_contract` (output dataset): the contract (`id@version`), the dataset's name in it, the verdict (`PASSED`,
  `FAILED`), every violation (type, message, column, expected, actual, remediation), the inputs it could not verify, and
  the transformation fingerprint when one was computed.
- `invaract_run` (run): the adapter, how it attached (`enforce`, `dryRun`), and on the terminal event the run's totals
  (checks passed and failed, violations, writes).

### 2.4 Scope settings

What is published is configurable, for cost and for privacy: `facets.disabled` (a comma-separated list of facet names,
for instance `columnLineage,schema`), `schema.maxFields` and `columnLineage.maxFields` (larger schemas and lineage are cut to
that many fields), `columnLineage.nestedFields=true` (a source read out of a struct is the field, by its path,
`payload.a`, not the struct: opt-in, as no OpenLineage convention for a nested field exists yet and openlineage-spark
publishes the struct; `ir.Lineage.traceDetailed`'s `nestedFields`), `columnLineage.datasetLineageEnabled=false` (the sources
that shape the whole output - a filter's, a join's, a grouping's, a sort's columns - are listed on every output column,
in each column's `inputFields`, instead of in the facet's `dataset` list: openlineage-spark's setting of the same name,
for a consumer that reads only each column's lineage, such as DataHub, whose converter ignores `dataset`; every column
of the output's schema gets them, and with no column known they stay the whole output's), `failuresOnly=true` (only runs
with a refused write publish at all - for a team that wants lineage tools to show problems only), `emission=perCheck|endOfRun`.

## 3. Settings

Three neutral settings in `InvaractConf`, so the conformance kit checks every adapter reaches them:

| Setting | Meaning |
|---|---|
| `openLineageUrl` | The OpenLineage HTTP endpoint's base URL (`http://marquez:5000`): publishing is on, with every default |
| `openLineageConfig` | A `.properties` file with every setting below; publishing is on when it names a transport |
| `openLineageNamespace` | The job namespace |

The configuration file (keys without a prefix):

| Key | Default | Meaning |
|---|---|---|
| `transport` | `http` when a URL is set | `http`, `file` or `console` |
| `url` | `openLineageUrl` | HTTP base URL |
| `endpoint` | `api/v1/lineage` | path under `url` |
| `apiKeyEnv` | `OPENLINEAGE_API_KEY` | environment variable holding a bearer token; never the token itself |
| `header.<Name>` | | extra request headers |
| `allowPlainHttpCredentials` | `false` | `true` allows the API key or a credential-named header over plain `http://` to another machine (`PlainHttp`); otherwise refused at setup |
| `compression` | `none` | `gzip` |
| `timeoutMs` | `5000` | per request |
| `path` | | the `file` transport's file (one event per line) |
| `namespace`, `jobName`, `parent.*` | | section 2.1 |
| `queue.capacity` | `1000` | events held for delivery; beyond it the newest are dropped, counted and logged. A queued event holds its plan until it is published, so this bounds memory: a thousand events of a 200-column job are about 100 MB at worst (an endpoint that hangs), a few MB for an ordinary one |
| `retry.maxAttempts` | `3` | per event, for a failure another try could fix (connection, timeout, 408, 429, 5xx) |
| `retry.initialBackoffMs`, `retry.maxBackoffMs` | `200`, `5000` | |
| `circuit.failures` | `5` | consecutive failed deliveries that stop delivery attempts... |
| `circuit.cooldownMs` | `30000` | ...for this long; events meanwhile are dropped (or dead-lettered), counted and logged |
| `deadLetter.path` | | a file that keeps what could not be delivered, one event per line, for replay |
| `maxEventBytes` | `1048576` | an event larger than this sheds `columnLineage`, then `schema`, before it is dropped |
| `shutdownTimeoutMs` | `5000` | how long the process end waits to close runs and deliver what is queued |
| `facets.disabled`, `schema.maxFields`, `columnLineage.maxFields`, `columnLineage.nestedFields`, `columnLineage.datasetLineageEnabled`, `failuresOnly`, `emission` | | section 2.4 |

A setting that cannot be used (an unknown `transport`, a number that is not one, an `apiKeyEnv` naming a variable that is
not set when one was asked for explicitly) fails the job at start-up under enforcement, as a broken notification sink
does, and is said once and ignored in dry-run mode, whose promise is never to fail a job.

OpenLineage publishing composes with `notifyConfig`: both can be on, and they never share a failure.

## 4. Architecture

```
adapter ─ VerificationPipeline.verifyWrite ──► ContractValidationEvent (+ WriteLineage: references only)
        ─ WriteEvent / JobSummaryEvent ──────┐
                                             ▼
                              OpenLineageSink.publish  (job's thread: enqueue a reference, O(1))
                                             │ bounded queue
                                             ▼
                              worker thread: OpenLineageMapper (run state, facets, naming)
                                             → OpenLineageJson → Transport (http | file | console)
                                                 retry, circuit breaker, dead letter
```

- `WriteLineage` (`verification-core`): the write's plan, its output and inputs (location, format, schema, catalog), as
  references the pipeline already holds. Carried on `ContractValidationEvent.lineage`, not serialized into Invaract's own
  event JSON (whose schema is unchanged). Column lineage is computed from it lazily, on the worker thread.
- `OpenLineageSink` (`com.invaract.verification.openlineage`): a `NotificationSink`. `AttachSetup` builds it from the
  settings and combines it with the `notifyConfig` sink, if any, so every adapter that already uses `AttachSetup` publishes
  OpenLineage with no change of its own.
- `OpenLineageMapper`: pure functions from Invaract's events to OpenLineage events, with the per-run state (started,
  totals, held events) kept in a bounded map. Only the worker thread touches it.
- `OpenLineageNaming`: section 2.2.
- `JsonText` (`verification-core`'s notification package): an RFC 8259 writer, written by hand (no JSON library at
  runtime); `NotificationJson` now escapes through it too, which fixed control characters and non-finite numbers in
  Invaract's own events.
- Column lineage follows the adapter's declaration: an event carries the plan for `columnLineage` only when the adapter
  declares `lineage.columnLevel` supported or partial (`VerificationPipeline.tracesColumns`), so an adapter whose plans
  are opaque never claims column lineage it does not trace.
- A write refused before it is checked in full (Python I/O judges a write before it is staged) is refused through
  `VerificationPipeline.rejectWrite`, whose event carries the write's lineage as `verifyWrite`'s does.
- An adapter installed in code with a sink of its own (Spark's `forContract`, Beam's `InvaractBeam.enforce`) still gets
  OpenLineage from configuration alone: `AttachSetup.withOpenLineage` joins the OpenLineage sink the settings ask for,
  unless the sink already carries it.
- Dry run publishes each inferred write as an output; `ContractInferenceEvent` carries no plan, so a dry run's events
  have no inputs and no column lineage.
- `Transport`: `HttpTransport` (`java.net.http`, optional gzip), `FileTransport` (appends one line per event, under a
  lock, so concurrent processes interleave whole lines), `ConsoleTransport` (SLF4J).

## 5. Performance

What turning it on costs the job:

- On the job's thread: building `WriteLineage` from references the pipeline already holds, and one `offer` to a bounded
  queue. No mapping, no JSON, no I/O. Measured in section 8.
- Off the job's thread: column lineage (`Lineage.trace`, already trampolined for deep plans), JSON, delivery. One daemon
  thread per sink.
- Memory: at most `queue.capacity` events, each one a reference to data the job already built; and per open run, each
  dataset it reported once with its column lineage edges, for the terminal event (section 2.1).
- The driver as a whole is measured beside the same driver with no lineage tool, openlineage-spark, Spline and DataHub's
  agent, on a small job, a hundred writes and a 300-step `withColumn` job (lineage-crosscheck's `DriverMemorySpec`,
  docs-site's generated "Driver Memory" page): CI's "Driver memory" job holds Invaract's live heap after each job within
  32 MB of the driver's with no lineage tool, and the 300-step job to run in 32 MB more heap than that driver needs (a heap too small ends the
  driver at its first `OutOfMemoryError`; Spark otherwise waits for ever for the thread it killed). It found the checkpoint
  registry keeping every analyzed plan's translation (docs/SPARK_ADAPTER.md, "`CheckpointRegistry`"), now fixed, and
  that Spline's agent scans the whole classpath as it starts (`spark.spline.scanClasspath=false` turns that off).
- At the job's end: at most `shutdownTimeoutMs` (default five seconds) waiting for delivery - only when there is still
  something to deliver.

## 6. Hardening

- Never throws into the job: the sink is wrapped (`SafeNotificationSink`), and the worker catches everything.
- A slow endpoint is bounded by `timeoutMs`; a down one by the circuit breaker; a flood by the queue's capacity. Every drop
  is counted, and said at WARN once per minute at most, never once per event.
- Secrets: a bearer token only from an environment variable; credentials removed from every dataset name and from every
  URL a log line shows.
- Text: every string the job controls (column names, messages, locations) is escaped; property tests hold the JSON
  well-formed for any string, control characters and unpaired surrogates included.
- Size: `maxEventBytes`, then shedding, then dropping with a WARN.
- Concurrency: one worker; state per run in a bounded map (oldest runs closed first when it is full).

## 7. The conformance kit

A capability every adapter declares, `reporting.openLineage` ("publishes OpenLineage run events through configuration
alone"), and scenarios that attach a real job through configuration (`ConformanceAdapter.attached`) with
`openLineageUrl` set to an endpoint the kit serves, then hold what arrives to:

- every event's required fields (`eventType`, `eventTime`, `producer`, `schemaURL`, a UUID run id, the job) - the events
  themselves are built by the core, whose tests hold every one to the official OpenLineage JSON Schema;
- one `START` and one terminal event per run, in that order, all with the run's id;
- the namespace `openLineageNamespace` sets;
- the inputs and the output named for the locations the job read and wrote (section 2.2), the output's `schema` facet
  equal to the columns written;
- the contract's verdict on `dataQualityAssertions` and `invaract_contract`: `PASSED` for an allowed write; for a
  refused one, `FAILED`, the violation, and a `FAIL` terminal event with `errorMessage`;
- `columnLineage` exactly when the adapter declares `lineage.columnLevel` supported or partial, and its edges naming real
  input columns;
- a job that is refused still publishes; an unreachable endpoint does not fail the job.

Three scenarios (`openlineage-run`, `openlineage-refused`, `openlineage-unreachable`), attached through
`Attachment.OpenLineage`; `OpenLineageConformance` judges them. `BrokenAdapterSpec` gains the broken adapters they exist to
catch: one that never sets the endpoint on its engine, one that loses the namespace, and one that never ends its run.

## 8. Test plan and results

**Core (`verification-core`, `com.invaract.verification.openlineage`, about 100 tests).** `JsonTextSpec` (property tests:
any string, control characters and lone surrogates included, renders as JSON a strict parser reads back unchanged);
`OpenLineageNamingSpec`; `OpenLineageSettingsSpec` (every key, every refusal); `OpenLineageMapperSpec` (every event and
facet, validated against the official OpenLineage 2-0-2 JSON Schema and each facet against its own versioned schema, the
spec vendored at release 1.55.0; Invaract's facets against the schemas the docs site publishes); `OpenLineageSchemaSpec`
(the validator itself catches what it should); `OpenLineageDeliverySpec` (ordering, retries and backoff, the circuit
breaker, dead letter, shedding, a full queue, bounded close, interrupts, many threads); `OpenLineageTransportSpec` (a
real HTTP server: statuses, no redirects, gzip, headers, timeouts, credentials never in a message; concurrent file
writers interleave whole lines); `OpenLineageAttachSpec` (through `AttachSetup` as every adapter attaches it; a real JVM
whose shutdown hook ends its run).

**Kit.** `OpenLineageConformanceTest` breaks each rule of the judge one at a time; `BrokenAdapterSpec` holds the three
scenarios to the mistakes above. The reference adapter conforms.

**Adapters, through the kit's scenarios on real jobs.** Spark (`SparkConformanceSpec`), Beam Java
(`BeamConformanceSpec`), Beam Python (`BeamPythonConformanceSpec`, a real Python pipeline and the checker), Python I/O
(`PythonIoConformanceSpec`, and `PythonIoPackageConformanceSpec` with real Python jobs and the package): all three
OpenLineage scenarios conform, and are on each adapter's baseline. Plus `SparkOpenLineageSpec` (a real application
attached by `spark.sql.extensions`, ended by `spark.stop()`; one installed in code with `forContract`) and a Beam test of a
check built in code.

**Mutation testing** (Stryker4s, scoped to the new files): `verification-core`'s OpenLineage files and `JsonText`/
`WriteLineage` scored 83% (of covered code 85%) before the targeted tests were added for the real survivors (run
eviction, the held-event cap, statistics, dataset-level lineage, credentials holding `@`, a daemon worker, interrupted
callers), which also found and fixed an empty user part (`hdfs://@nn`) left in a namespace. What survives is in the
rate-limited WARN summary's arithmetic and log text, and two equivalent mutants (a boundary the map's own invariant
never reaches; a shortcut whose fallback computes the same answer).

**Performance** (`OpenLineagePerformanceSpec`, `SparkOpenLineageSpec`; a laptop-class container):

| Measure | Result |
|---|---|
| A check of a 200-column job (two inputs joined, filtered), OpenLineage off vs on | 41-112 us vs 68-169 us across runs; the difference is within run-to-run noise (-50 to +57 us) |
| Publishing one event, on the job's thread | about 1 us (an `offer`), whatever the endpoint does |
| 1,000 events against an endpoint answering in 1 s | 0-14 ms on the job's thread |
| 50,000 events against a stalled endpoint, `queue.capacity=1000` | 1,001 kept, 48,999 dropped and counted; 0.1-1.4 us each |
| The worker, 200-column events with column lineage | 450-760 events/s; about 100 KB each uncompressed |
| A Spark job of 20 writes, OpenLineage off vs on (endpoint answering in 20 ms) | 2,960 ms vs 2,939 ms |

The worst case for memory is a wide job writing many times while the endpoint hangs: each queued event holds what
describes its write, which is why `queue.capacity` defaults to 1,000, not 10,000.

## 9. Alongside openlineage-spark

`openlineage-spark` publishes one run per Spark SQL execution, with the plan's lineage as Spark sees it; Invaract publishes
one run per application with what it verified. Both can be on: they are different jobs in the graph (set
`openLineageNamespace` and `jobName` to keep them apart, or the same `parent` to group them under one orchestrator run),
and the datasets are the same nodes, since both follow the naming conventions. That is measured, not assumed (section 11):
on every job of the cross-check corpus the two name every dataset alike, a table a write creates in a catalog
(`CREATE TABLE AS SELECT`) included: Invaract names it where it is stored, from the catalog's staged table or, for a
catalog that does not stage its creates, from the catalog once the write has made it (`hive-ctas`).

## 10. Progress

- [x] Design (this document)
- [x] Core: model, naming, mapping, JSON, transports, delivery, settings
- [x] Kit: capability, scenarios, broken adapters, declarations and baselines
- [x] Adapters: Spark, Beam Java, Beam Python, Python I/O
- [x] Hardening and performance, measured
- [x] User documentation (`docs-site`: "Publish Lineage to OpenLineage", the configuration reference, the capability pages)
- [ ] Gates on CI: coverage (blocked locally by Maven Central rate-limiting the scoverage reporter), the native checker build
- [x] Spark lineage cross-checked against openlineage-spark and Spline on real jobs (section 11), and the gaps it found
  closed or listed

## 11. Cross-checking Spark lineage

Unit tests can only hold lineage to what their author expected. `lineage-crosscheck/` holds it to two independent tools
instead, on real Spark jobs: each job of its corpus (`Corpus.scala`, 126 jobs: projections, conditions, filters, sorts,
joins of every kind (with hints, semi, anti, lateral, typed), aggregates (with `HAVING` and `FILTER`), windows, rollups,
cubes, pivots and unpivots, unions by position and by name, `INTERSECT`/`EXCEPT`, nested data and higher-order functions,
column names that differ in case or hold a dot, SQL with temporary and permanent views, CTEs and subqueries, UDFs, the
Dataset API, caching and checkpoints, inputs read from several paths, a glob, one file or a partitioned directory,
partitioned, bucketed and appending writes, catalog tables, Delta Lake MERGE/UPDATE/DELETE/replaceWhere and time travel,
Iceberg MERGE/UPDATE/DELETE, Hive, JDBC in and out, RDDs and streaming, `foreachBatch` included) runs once in a session
with all four capturing it:

| Tool | What it is held to |
|---|---|
| Invaract | the job's contract declares its output; Invaract publishes OpenLineage to a file |
| openlineage-spark 1.55.0 | the reference for dataset naming and for the transformation types of the column lineage facet |
| Spline agent 2.4.0 | an independent model of the analyzed plan: every written attribute traced back to the read attributes it comes from |
| DataHub agent 1.9.0 (`io.acryl:acryl-spark-lineage_2.12`) | what a DataHub user sees: openlineage-spark 1.55.0 (shaded inside it) converted into DataHub's model, compared with Invaract's own events put through the same converter (`DataHub.scala`) |

Each tool's report of the write is reduced to one model (`Captured`: inputs, output, direct edges with their subtypes,
indirect edges per field or for the whole output) and compared (`Comparison`). Every difference is either fixed or
explained in `Corpus.scala`, as `Gap` (Invaract's), `Reference` (the other tool misses or adds something) or `Choice` (a
convention); the spec fails on a difference with no explanation and on an explanation for a job that now agrees. The
baseline (`crosscheck-baseline.txt`) records Invaract's complete lineage of every job as well as each difference, so any
change in Invaract's lineage - even of a job every tool agrees on - or in a reference's, on an upgrade, is seen.
docs-site's "Spark Column Lineage Coverage" page is generated from the run (`Report`): each job's code, read from
`Corpus.scala` so it is the code that ran, what Invaract publishes for it, each difference with its reason, what
Invaract captures that the other tools miss, and Invaract's known gaps and limits. `CROSSCHECK_UPDATE=true sbt test`
rewrites the baseline and the page. CI runs it (`lineage-crosscheck`) on every pull request and push.

The same run pins each job's fingerprints (`fingerprint-baseline.txt`, `fingerprint-baseline-pyspark.txt`): one that
moves without `FingerprintHasher.CurrentVersion` bumped fails, and `CROSSCHECK_UPDATE` will not rewrite it.

**On Spark 4** (`INVARACT_TEST_SPARK_VERSION=4.1.4`) both corpora run again, without Spline, whose agent has no release for it, and with
baselines of their own (`crosscheck-baseline-spark4.txt`, `crosscheck-baseline-pyspark-spark4.txt`). Invaract's lineage of every job has to
be what it is on 3.5, and so do the fingerprints, but for the jobs `Corpus.fingerprintsOnSpark4` names. ANSI mode is off in both, since it
is meant to change a configuration fingerprint. The run found two defects no unit test had, both fixed: the last write of a job named its table
without the warehouse, and SQL inserts and Iceberg deletes had other fingerprints (docs/SPARK_ADAPTER.md, "Spark version compatibility").

`CROSSCHECK_ONLY=fingerprints` with `INVARACT_TEST_SPARK_VERSION=<version>` checks only that, on another Spark: CI's
`fingerprint-spark-matrix` does so on every Spark version spark-adapter is tested against
(docs/SEMANTIC_LINEAGE_FINGERPRINTING.md, section 15).

What the first runs found, and what was done:

| Found | Done |
|---|---|
| A column of one join side attributed to a read on the other that merely lacked a qualifier (`b <- orders.b`, where `orders` has no `b`) | `ir.Lineage.trace(plan, readColumns)`: a read gives only a name it has, from the schemas the adapter already reports |
| An indirect edge named a column of the filter's own computation, not of a read (`orders.spark_grouping_id`; a filter on `x = amount * 2` as `orders.x`) | indirect lineage moved into `ir.Lineage.traceDetailed`, resolved through the plan like direct lineage |
| `explode`, `ROLLUP`/`CUBE`/`GROUPING SETS` were opaque (`UnknownPlan`): no lineage through them | new IR nodes `Generate` and `Expand`, translated, traced, fingerprinted and printed |
| No `SORT`, `WINDOW` or `CONDITIONAL` lineage; no grouping for `distinct`/`dropDuplicates`; `SELECT DISTINCT` untranslated | each traced; deduplication translated as Spark's optimizer does, a grouping |
| An `IN (subquery)` condition never named the subquery's column | the subquery's columns are the `IN`'s arguments |
| No `masking` | set for a hash, a count, or a `mask` not told to keep letters or digits |
| A path-based Delta MERGE/UPDATE/DELETE was located at its plan's text (`Relation [none#0L,none#1L] parquet`), so a correct MERGE was refused, and any two tables of one shape matched one contract | located at the table's own path |
| A MERGE's lineage named columns of its source the table does not have, and not the table it reads | edges only for columns the write has; the target listed among the inputs |
| An opaque JDBC URL (H2, SQLite, Oracle thin) named apart from openlineage-spark | named as it names them, credentials stripped |
| A DataFrame made from an RDD had no inputs | the directories the RDD's file scans read are its inputs (no columns) |
| A `USING` join's key attributed to both sides: a projection matched a qualified column by name alone | a join rules out a side that only passes another read's column of that name through (`ir.Lineage`); the key is the side Spark takes it from |
| A MERGE traced by column name from its source, not through its clauses | traced through them (`WriteCommandSupport.mergeClauses`, a lineage-only plan: `CheckedWrite.lineagePlan`, so enforcement still checks the plan it checked): each clause's rows, an UPDATE keeping the row's own value of a column it leaves, an INSERT its values, a clause's condition a `FILTER`, the `ON` condition a `JOIN` |
| A source reached two ways got one type: a MERGE's UPDATE copying a column its INSERT computes made both `TRANSFORMATION` | each source typed as it reaches the column (`ColumnDependencies.copied`/`transformed`): `IDENTITY`, the computation's type, or both |
| A table created by its own write (`CREATE TABLE AS SELECT`, `writeTo(...).create()`) named by its catalog identifier | named where it will be stored when Spark's configuration says (`WriteCommandSupport.createdTableLocation`: a `LOCATION`, the session catalog, an Iceberg Hadoop or JDBC catalog), its identifier a symlink; lineage and notifications only, never the catalog identity a contract is checked against |

What stays a difference is on the generated page, each with its reason. Most are openlineage-spark reading Spark's
*optimized* plan (an inferred `isnotnull` filter on every join key; `IN`/`EXISTS` rewritten into semi joins), or a
reference missing what Invaract follows (subqueries, CTEs, checkpoints, rollup and cube keys, unpivots, a MERGE's clauses,
the table a DELETE keeps). The page also lists the limits no job measures (a catalog that reports no location for its
tables, a stream's micro-batches, UDF internals, lineage through an RDD).

A second review, of the corpus itself, by Spark construct, added 69 jobs for the plan shapes most likely to lose lineage:
names (case, dots, swapped names), plan nodes that rarely appear in tests (hints, typed operations, `observe`, `sample`,
`offset`, lateral joins), set operations matched by position, reads of several paths or one file, row-level writes on
both table formats, and streaming through `foreachBatch`. It found these gaps of Invaract's, each now fixed, its job
the test that holds it (Invaract agrees with openlineage-spark on 70 of the 126 jobs and with Spline on 87; no job shows
a gap of Invaract's):

| Found | Kind | Done |
|---|---|---|
| A union traced by column name, where Spark matches columns by position: a union whose second side has its columns in another order traced each output column to the wrong source | wrong lineage | a union's column is each input's column at its position (`ir.Lineage`); every input's columns made explicit (`SparkPlanAdapter`) |
| A source column named as the job wrote it (`AMOUNT`), not as the input's schema has it (`amount`), when Spark resolves names ignoring case (its default) | wrong lineage | a read names the column as it has it; a projection, aggregate, window, generator or expansion matches a name exactly, else the one equal ignoring case |
| Plan nodes not translated, so nothing was traced through them: a hint (`ResolvedHint`, `RebalancePartitions`), a typed filter (`TypedFilter`), `observe` (`CollectMetrics`), `sample`, `offset`, a `LATERAL` join, `INTERSECT`/`EXCEPT`, and the `MergeRows` node of an Iceberg MERGE | missing lineage | each translated (docs/SPARK_ADAPTER.md, "Translation coverage") |
| A read of several paths traced its columns to the first only | missing lineage | a union of reads alone gives each column from every read |
| A correlated scalar subquery: the outer column it correlates on was not reported | missing lineage | the column decides which value the subquery gives: `CONDITIONAL` |
| An aggregate's `FILTER (WHERE ...)` clause: the columns it filters on were not reported (openlineage-spark misses them too; Spline has them) | missing lineage | the clause is a condition of the aggregate's argument: `CONDITIONAL` |
| A Delta UPDATE traced as a copy of the table (its `SET` expressions and `WHERE` condition missing); a Delta DELETE missing its `WHERE` condition | lower quality | a lineage-only plan for each, as for a MERGE (`WriteCommandSupport.updatedOrKept`) |
| A field of a struct built in the plan (`joinWith`'s `_1.id`) traced to every column of the struct | lower quality | the field's own column, copied (`ir.Lineage`) |
| A cast to a column's own type (above a view's query, before an `insertInto`) typed `TRANSFORMATION`, not `IDENTITY`; an Iceberg UPDATE's unchanged columns typed as computed and conditional | lower quality | a cast to the type its value has, and `IF(c, x, x)`, are their value |
| A table an Iceberg MERGE, UPDATE or DELETE changes named by its catalog identifier, where an append names it by its location; a `foreachBatch` micro-batch's input named by the files it read, not the stream's source | dataset naming | the table's storage for lineage (`WriteCommandSupport.storedTableLocation`), read back included; a micro-batch reads its stream's directory |
| Nothing above a streaming watermark was traced (a windowed aggregation, a stream-stream join), nor through `dropDuplicatesWithinWatermark` or `mapGroupsWithState`; nothing through PySpark's `mapInPandas`, `applyInPandas` (grouped, cogrouped, with state) or `mapInArrow`; and a pandas-on-Spark job traced nothing at all (its default index, `AttachDistributedSequence`, was opaque) | missing lineage | each translated (docs/SPARK_ADAPTER.md, "Translation coverage"): a watermark passes through, a deduplication within it is a deduplication, and a Python or stateful function is an opaque `TRANSFORMATION` of every column it is given, its keys grouping the rows |
| A column a typed `map`, `flatMap`, `mapPartitions` or `mapGroups` function produces, or an RDD-backed DataFrame's (`rdd.toDF`), had no sources | missing lineage | every column the function was given, or the RDD read from its files, typed `TRANSFORMATION` (opaque); for an RDD in a lineage-only plan (`SparkPlanAdapter.translateForLineage`), so enforcement still checks the opaque node |
| The rows a Delta MERGE leaves were not counted, where an Iceberg MERGE's are (its plan writes them back); a MERGE's `DELETE` clause condition was not reported for Delta | inconsistent lineage | one convention for both formats: the rows no clause touches keep the table's own values (`IDENTITY` from the table), and a `DELETE` condition decides which rows remain (`FILTER`) (`WriteCommandSupport.mergeClauses`, `MergeRows`' `Filter`) |
| A Delta generated column (`GENERATED ALWAYS AS (amount * 2)`) had no lineage: Delta computes it as it writes, the query does not | missing lineage | traced through its generation expression, read from the table's log (`ContractEnforcementRule.generatedColumnsOf`); corpus job `delta-generated-column`. Neither reference reports it |
| A column a schema-evolving Delta MERGE adds (`UPDATE SET *`/`INSERT *` from a source with a column the table lacks) had no lineage | missing lineage | traced from each clause that assigns it (`mergeClauses` over `migratedSchema`); corpus job `delta-merge-schema-evolution`. Neither reference reports it |
| A Spark Kafka read was one dataset (its relation's text, or `kafka` for a stream) and a Kafka write another (`KafkaSourceProvider(no path)`, `KafkaTable`), for enforcement and lineage: a contract could not name a topic, and every topic was one node | wrong datasets | each topic located `<servers>/<topic>`, format `kafka`, on every read and write shape, a stream into Kafka checked per micro-batch (`KafkaSupport`; docs/SPARK_ADAPTER.md, "Kafka topics"); corpus jobs `kafka-*` |
| A Beam pipeline's Kafka topic (`broker:9092/orders`) named as a URL with the scheme `broker`, and its Pub/Sub topic (`projects/p/topics/t`) as a relative file path | dataset naming | named by the dataset's format as the conventions name them (`OpenLineageNaming.dataset(..., format)`): `kafka://broker:9092`, `orders`; `pubsub`, `topic:p:t` |
| JDBC tables named otherwise than openlineage-spark names them: a URL with no port had none (`postgres://db`, not `postgres://db:5432`); SQL Server's and Teradata's database properties were left in the namespace; an Oracle thin URL was the namespace itself; Db2, Teradata, MariaDB, Redshift and Trino tables were named as paths (`/sales/orders`); a URL's query swallowed the table | dataset naming | each as openlineage-spark names it (section 2.2), held by `NamingParitySpec` against its `JdbcDatasetUtils` |
| A table a write created in a catalog that does not stage its creates (the session catalog's Hive CTAS) named by its identifier in the completion event; a V2 CTAS published twice, by its outer command and by the append Spark checks inside it | dataset naming | looked up in its catalog once it exists (`WriteCommandSupport.createdTableLocationAfterCommit`); the outer command publishes no lineage when the inner append does (`CheckedWrite.publishLineage`); corpus job `hive-ctas`, which both references agree with |
| A streaming query's run showed nothing while it ran: one write's lineage when it started, and no row counts | operability | `StreamingProgressReporter`: a `WriteEvent` for its first micro-batch that wrote rows, then at most one a minute with the rows since, and the rest when it ends (`RUNNING` events with `outputStatistics`) |
| No PySpark job ran in CI: the Python operators were held only by plan nodes built in Scala | untested | the PySpark corpus (`python/corpus.py`, `PySparkCrossCheckSpec`, CI's `lineage-crosscheck-pyspark`): eleven real PySpark jobs under Invaract, openlineage-spark and Spline, with their own baseline and docs-site page (PySpark Column Lineage Coverage). Neither reference traces a column through a Python UDF or a pandas function |
| Dataset names for Azure (`abfss://c@a.dfs.core.windows.net/path` named `/path`; `abfs://` and `wasb://` their own namespaces), a trailing `/`, a bucket's root and `hdfs:///` differed from openlineage-spark's | dataset naming | each as openlineage-spark names it (section 2.2), measured against its `FilesystemDatasetUtils` |

It also showed where Invaract reports more than both references (a reliable `checkpoint()`, a cube's keys, an unpivot,
a Delta or Iceberg UPDATE's and DELETE's rows and conditions, a typed filter's columns, a typed `map`'s and an RDD's
columns, a Delta MERGE's untouched rows, a `foreachBatch` micro-batch's lineage) and where it is more precise (with `spark.sql.caseSensitive` on, a column differing only in case; `HAVING`, a
grouping expression and an aggregate's `FILTER` typed as indirect lineage).

### DataHub's Spark agent

DataHub's Spark agent (`io.acryl:acryl-spark-lineage_2.12` 1.9.0) is the third reference (`DataHub.scala`). Inside it is
openlineage-spark 1.55.0, the release the first reference is, whose events DataHub's `OpenLineageToDataHub` converts into
DataHub's model: each dataset a DataHub URN (a catalog table by its table name, on the `hive` platform), and for each
output column one fine-grained lineage entry with its upstream columns and the transformation types of all of them
together. That model has no place for lineage of the whole output (`columnLineage.dataset`: the columns a filter, join,
grouping or sort reads), for which upstream column a type belongs to, or for masking. So the agent is not compared with
Invaract's OpenLineage directly: Invaract's own events are put through the same converter, with the configuration the
agent runs with, as DataHub ingests OpenLineage from any producer, and the result is held to what the agent writes (its
file emitter, `spark.datahub.emitter=file`). The comparison says whether a DataHub user sees the same lineage from
Invaract's events as from DataHub's own agent.

Invaract agrees with it on 94 of the 133 Scala jobs and 4 of the 11 PySpark jobs. Its differences are
openlineage-spark's, as DataHub's model shows them (the jobs in `dataHubAsOpenLineageSpark`, whose openlineage-spark note
gives the reason), but for two of the agent's own, each noted per job:

- It merges every query of a run into one DataHub job (its default), so a read Spark makes for itself is an input of the
  write: the file a CSV's schema inference reads, the directory a Parquet schema read lists, the query that computes a
  checkpoint, a `toPandas()`.
- Merging, it keeps one query's lineage of each column: of a table a job creates and then MERGEs into
  (`delta-merge-clauses`), only the MERGE's.

The agent keeps its OpenLineage context factory in a static field, set by the first application a JVM runs, after which
every listener built is inert and publishes nothing; the Scala corpus, one application per job in one JVM, clears it
before each job (`DataHub.reset`).

What the comparison found, and what was done:

- **A run's lineage was lost in a store that keeps a job's latest lineage.** DataHub's converter, with the agent's
  defaults, makes each OpenLineage event an UPSERT of the job's whole `dataJobInputOutput` aspect. Invaract's terminal
  event named no dataset (OpenLineage lets a later event leave out what an earlier one reported), so a store keeping the
  latest version of the aspect kept the job with no datasets and no column lineage. The agent never hits this: it merges
  a run's events before it emits anything. Fixed: the terminal event carries every dataset the run reported, their
  column lineage merged (section 2.1). The comparison now reads Invaract's events as such a store does, the latest
  `dataJobInputOutput` of each job (`DataHub.read`), so the run's lineage has to be on its last event. Whether DataHub's
  OpenLineage endpoint ingests with UPSERT or with patches has not been checked (its documentation could not be
  reached); the terminal event is right either way.
- **The whole output's lineage does not reach DataHub.** DataHub's converter reads each column's `inputFields` and
  ignores the facet's `dataset` list, where Invaract puts the columns a filter, join, grouping or sort reads. It keeps a
  column's `INDIRECT` inputs (a `CASE WHEN`'s condition and a window's partitioning reach DataHub). Added:
  `columnLineage.datasetLineageEnabled=false` (section 2.4) lists them on every output column; `DataHubIndirectSpec`
  holds that they then reach DataHub, on the corpus's `filter`, `inner-join`, `group-by` and `sort-limit` jobs. DataHub's
  agent reports them only with openlineage-spark's setting of the same name off (it reads `spark.openlineage.*`); with
  its defaults it reports none. With both off, Invaract's events give DataHub the same lineage as the agent does, but
  for a join's keys, which the agent also reports as `FILTER` (openlineage-spark reads the optimizer's `isnotnull` on them).

Measured with the agent's defaults as well as with the harness's settings (the agent reads `spark.openlineage.*`,
which the harness sets for openlineage-spark, `columnLineage.datasetLineageEnabled=true` among them): the `filter`,
`inner-join`, `group-by`, `sort-limit` and `case-when` jobs give the same DataHub lineage either way.

## 12. Production-readiness review

A review of the whole feature as something a platform team would run on every job, against the questions that decide
that: is the lineage correct, is it complete enough and are its gaps known, can a team move to it from what they run
today, can it hurt a job, and can it be operated. Each finding, and what was done:

| # | Area | Finding | Status |
|---|---|---|---|
| 1 | Correctness | Column lineage was only ever compared with its own author's expectations | **Fixed**: the cross-check (section 11) holds it to openlineage-spark and Spline on real jobs, in CI |
| 2 | Correctness | Wrong edges: a column attributed to a read that lacks it; an indirect edge to a column of the plan's own computation; a MERGE's source columns the table does not have | **Fixed** (section 11) |
| 3 | Correctness | A path-based Delta MERGE/UPDATE/DELETE was located at its plan's text: a correct MERGE refused, two tables of one shape matching one contract | **Fixed**: located at the table's path |
| 4 | Correctness | Dataset names with backslashes on Windows, and a Windows run publishing only its terminal event | **Fixed** (string normalisation that cannot throw) |
| 5 | Correctness | A completed-write report arriving after a run's end reopened the run under the same id | **Fixed** (run generations, section 2.1) |
| 6 | Completeness | `explode`, rollups, deduplication, sorts, windows, conditions, `IN` subqueries, masking, RDD-backed inputs were missing | **Fixed** (section 11) |
| 7 | Completeness | The cross-check's remaining gaps: a `USING` join's key attributed to both sides; a MERGE traced by name, not through its clauses; a table a write creates named by its catalog identifier | **Fixed** (section 11). The limits no corpus job measures are **documented** on the generated page |
| 8 | Migration | Dry-run mode (the observe-only mode a team starts in) published no inputs, schemas or column lineage | **Fixed**: a dry run publishes the lineage enforcement would, on every adapter |
| 9 | Migration | A job launched by Airflow carries its parent and root runs in `spark.openlineage.parent*`/`rootParent*`; Invaract ignored them | **Fixed**: read as they are (`ConfigSource.environment`); the root run is published too (`ParentRunFacet` 1-2-0) |
| 10 | Migration | Dataset identity with openlineage-spark was assumed | **Measured**: identical on every corpus job, a created table, a table an Iceberg MERGE/UPDATE/DELETE changes and a `foreachBatch` micro-batch's input included; opaque JDBC URLs named as openlineage-spark names them |
| 11 | Migration | No path from openlineage-spark or Spline | **Added**: the docs-site guide "Move from openlineage-spark or Spline", with a settings mapping |
| 12 | Safety | Publishing must never slow or fail a job | **Held**: off the job's thread, bounded queue, retries, circuit breaker, size shedding, bounded shutdown (sections 5, 6); measured (section 8) |
| 13 | Safety | Secrets | **Held**: the API key is read from an environment variable named in the settings, never the settings themselves; headers the client or transport set are refused; credentials are stripped from every dataset name, opaque JDBC URLs (`user/password@`, `user=`/`password=` properties) included |
| 14 | Operability | The publisher's own health is visible only in the log (a summary of dropped, failed and skipped events, at most once a minute) | **Follow-up**: no metrics source (Spark's `MetricsSystem`, a counter an orchestrator can scrape) yet |
| 15 | Operability | A process killed outright cannot end its run | **Documented**: the backend shows it running; nothing in the process can prevent it |
| 16 | Operability | A streaming query is checked once, when it starts, so its run carries one write's lineage, not one per micro-batch | **Fixed** for liveness: the run gets the rows written while the query runs, at most once a minute (`StreamingProgressReporter`). The lineage stays the start's, as the plan does not change between batches |
| 17 | Evolution | Invaract's own facets need a versioning rule | **Set**: the schemas are published under a versioned path (`schemas/openlineage/1-0-0/`). A new optional field is a new minor version under a new path (`1-1-0/`); a removed or changed field a new major version; a published version is never edited, so every event's `_schemaURL` keeps validating |
| 18 | Transports | No Kafka or Kinesis transport, which openlineage-java has | **Follow-up**: HTTP, file and console only; the migration guide says how to reach Kafka meanwhile |
| 19 | Completeness | A review of the corpus by Spark construct (69 more jobs) found gaps no earlier job measured: a union matched by name, not position; source columns named in the job's case; plan nodes not translated (hints, typed filter, `observe`, `sample`, `offset`, `LATERAL`, `INTERSECT`/`EXCEPT`, Iceberg's `MergeRows`); a read of several paths; Delta UPDATE/DELETE conditions; Iceberg row-level targets named by identifier | **Fixed** (section 11), each held by its corpus job |
| 20 | Completeness | Typed Dataset operations, RDD-backed DataFrames, streaming watermarks and state, PySpark's pandas and Arrow functions and pandas-on-Spark had no column lineage; Delta and Iceberg MERGEs counted untouched rows differently; object-store and JDBC names differed from openlineage-spark's (Azure, trailing `/`, bucket roots, default ports, database properties, Oracle); a Beam pipeline's Kafka and Pub/Sub topics were misnamed | **Fixed** (section 11). What needs more than a fix (Kafka, PySpark in CI, schema-evolving MERGE, generated columns, connectors and catalogs, tables a catalog places, per-batch streaming events, nested fields) is planned in docs/LINEAGE_PRODUCTION_PLAN.md, where all but connectors and catalogs and nested fields are now done |

Gates every change to this feature now passes: the OpenLineage 2-0-2 schema on every event, the conformance kit's three
scenarios on every adapter, mutation testing (at or above 70% on every file changed, section 8), MiMa, coverage, the
performance specs, and the lineage cross-check with its baseline and generated page.
