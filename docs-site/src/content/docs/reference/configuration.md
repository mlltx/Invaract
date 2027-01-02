---
title: Configuration Settings
description: Every setting that turns Invaract on or changes what it checks, with its spelling on Spark, on Beam Java, on Beam Python and for Python jobs.
sidebar:
  order: 1.5
---

Every setting on this page can be set where the job is launched, without touching the job's
source code. That lets a platform team attach Invaract to a job it doesn't own. The
settings have the same meaning on every engine. Each engine spells them its own way:

| Engine | How a setting is spelled | Where it goes |
|---|---|---|
| Spark | `spark.invaract.<name>` | `spark-submit --conf spark.invaract.<name>=<value>` (or `spark-defaults.conf`) |
| Beam Java | `--invaract<Name>` | A pipeline option on the job's command line, next to `--runner=Invaract` |
| Beam Python | `--invaract_<snake_name>` | A pipeline option on the job's command line, next to `--runner=invaract_beam.InvaractRunner` |
| Python | `INVARACT_<SNAKE_NAME>` | An environment variable of the job's process |

On Spark, Invaract itself is installed with
`--conf spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin` (or
`--conf spark.sql.extensions=com.invaract.sparkadapter.InvaractSparkSessionExtension`; see
[Install the Enforcement Rule on Spark](/guides/installing-the-enforcement-rule/) for the difference); on
Beam, by the `--runner` above; a Python job, by reading and writing through the `invaract` package
([Use Invaract with Python Jobs](/guides/using-invaract-with-python/)). The settings below then apply. Every setting is optional.
Settings that switch something on take `true` or `false` (in any case), and are off unless
set to `true`. `requireProvenConstraints` is on unless set to `false`, and on Spark so are the
checks for undeclared inputs and undeclared output columns (see
[Making the checks stricter](#making-the-checks-stricter)). Any other value, such as `yes`, is refused when the job starts, with an error
naming the setting.

On Spark, a setting that names a file (`contract`, `orgPolicy`, `orgPolicyOverlays`,
`locationMap`, `notifyConfig`) takes a local path or any URI the job's Hadoop configuration can
read (`s3a://`, `hdfs://`, `abfss://`, `gs://`, `dbfs:/`, `file:/`); see
[Where the contract file can live](/guides/installing-the-enforcement-rule/#where-the-contract-file-can-live).

On Beam, such a setting takes a path on the machine that launches the pipeline, not a `gs://` or
`s3://` one. A flag given twice is an error in Java, and in Python the last one wins, so a platform puts its flags at
the end of the command ([Roll Out Invaract Across Beam Pipelines](/guides/rolling-out-on-beam/#attach-it-in-one-place)).

A setting Invaract does not read is refused too, so a typo can't leave a check switched off
without anyone noticing. On Spark, a `spark.invaract.*` key that is not on this page stops the
job at its first query, naming the setting it was probably meant to be:

```
Invaract does not read 'spark.invaract.rejectUndeclaredInput'. Did you mean 'spark.invaract.rejectUndeclaredInputs'?
```

In dry-run mode the same message is a warning and the job carries on.

A Python job refuses a variable whose name is almost a setting's, with exit status 2 (a dry run only says so):

```
INVARACT_ORG_POLCY is not a setting Invaract reads (did you mean INVARACT_ORG_POLICY?)
```

An `INVARACT_*` variable that looks like no setting is left alone, as it may be your own (`INVARACT_TOKEN`).

**A Python job's settings are the ones it was started with.** When any variable on this page is set as the job starts, what
the job's own code does to them afterwards has no effect, and Invaract says so on standard error. A job started with none of
them can set them itself. A notebook or a test runner isn't a job, so there they can change at any time.

## Choosing what to enforce

| Setting | Spark | Beam Java | Beam Python | Python | What it does | Guide |
|---|---|---|---|---|---|---|
| Contract | `spark.invaract.contract` | `--invaractContract` | `--invaract_contract` | `INVARACT_CONTRACT` | The contract to enforce: a file path, or `registry://<id>@<version>`. | [Install on Spark](/guides/installing-the-enforcement-rule/) |
| Dry run | `spark.invaract.dryRun` | `--invaractDryRun` | `--invaract_dry_run` | `INVARACT_DRY_RUN` | `true`: block nothing; infer a draft contract from each write instead. Needs no contract. | [Dry-run mode](/guides/dry-run-mode/) |
| Registry URL | `spark.invaract.registryUrl` | `--invaractRegistryUrl` | `--invaract_registry_url` | `INVARACT_REGISTRY_URL` | Where a `registry://` contract is fetched from. | [Use a contract registry](/guides/using-a-contract-registry/) |
| Registry client | `spark.invaract.registryClientClass` | `--invaractRegistryClientClass` | `--invaract_registry_client_class` | `INVARACT_REGISTRY_CLIENT_CLASS` | Class name of a registry client to use instead of the default one. | [Use a contract registry](/guides/using-a-contract-registry/) |
| Location map | `spark.invaract.locationMap` | `--invaractLocationMap` | `--invaract_location_map` | `INVARACT_LOCATION_MAP` | A `.properties` file mapping each `ref://<id>` location in the contract to a real path or table. | [Resolve dataset locations](/guides/resolving-dataset-locations/) |
| Location service | `spark.invaract.locationUrl` | `--invaractLocationUrl` | `--invaract_location_url` | `INVARACT_LOCATION_URL` | Base URL of a service asked where each `ref://<id>` location is (`GET <url>/locations/<id>`), for the ids the location map does not hold. | [Resolve dataset locations](/guides/resolving-dataset-locations/#or-ask-a-location-service) |
| Location service token | `spark.invaract.locationTokenEnv` | `--invaractLocationTokenEnv` | `--invaract_location_token_env` | `INVARACT_LOCATION_TOKEN_ENV` | The name of the environment variable holding the location service's bearer token: the name, never the token. | [Resolve dataset locations](/guides/resolving-dataset-locations/#or-ask-a-location-service) |
| Organizational policy | `spark.invaract.orgPolicy` | `--invaractOrgPolicy` | `--invaract_org_policy` | `INVARACT_ORG_POLICY` | A policy document checked against the contract before any write. | [Enforce an organizational policy](/guides/enforcing-organizational-policy/) |
| Policy overlays | `spark.invaract.orgPolicyOverlays` | `--invaractOrgPolicyOverlays` | `--invaract_org_policy_overlays` | `INVARACT_ORG_POLICY_OVERLAYS` | Further policy layers, comma-separated, applied on top of `orgPolicy`. | [Enforce an organizational policy](/guides/enforcing-organizational-policy/) |

## Making the checks stricter

| Setting | Spark | Beam Java | Beam Python | Python | What it does | Guide |
|---|---|---|---|---|---|---|
| Reject undeclared inputs | `spark.invaract.rejectUndeclaredInputs` | `--invaractRejectUndeclaredInputs` | `--invaract_reject_undeclared_inputs` | `INVARACT_REJECT_UNDECLARED_INPUTS` | On Spark, on unless `false`; elsewhere on when `true`: a read the contract doesn't declare blocks the write (`UNDECLARED_INPUT`), including one inside a subquery or in the second path of a read. On Spark, a write that reads a DataFrame built from an RDD is blocked too (`UNVERIFIABLE_WRITE`), since what the RDD was computed from can't be seen. | [Violation types](/reference/violation-types/) |
| Reject undeclared fields | `spark.invaract.rejectUndeclaredFields` | `--invaractRejectUndeclaredFields` | `--invaract_reject_undeclared_fields` | `INVARACT_REJECT_UNDECLARED_FIELDS` | A column the contract doesn't declare blocks the write. On Spark, unset checks the columns a job **writes** (`UNDECLARED_OUTPUT_COLUMN`); `true` also checks the columns it reads (`UNDECLARED_INPUT_COLUMN`); `false` checks neither. Elsewhere, on when `true`, for both. | [Violation types](/reference/violation-types/) |
| Require proven constraints | `spark.invaract.requireProvenConstraints` | `--invaractRequireProvenConstraints` | `--invaract_require_proven_constraints` | `INVARACT_REQUIRE_PROVEN_CONSTRAINTS` | On unless `false`: a write is refused unless each value constraint its output declares is proven from the job's logic or checked on its data (`DATA_QUALITY_UNPROVEN`). `false` writes it and logs what went unchecked. Beam cannot prove constraints, so it refuses a contract that has them unless this is `false`; a Python job checks them with `runtimeDataQuality`. | [Verify static data quality](/guides/verifying-static-data-quality/) |
| Static data quality | `spark.invaract.staticDataQuality` | `--invaractStaticDataQuality` | `--invaract_static_data_quality` | `INVARACT_STATIC_DATA_QUALITY` | `true`: prove the contract's value constraints from the job's logic. | [Verify static data quality](/guides/verifying-static-data-quality/) |
| Guaranteed rules | `spark.invaract.guaranteedRules` | `--invaractGuaranteedRules` | `--invaract_guaranteed_rules` | `INVARACT_GUARANTEED_RULES` | `true`: list the value rules the job's code guarantees and the contract does not declare, in each validation event (`undeclaredRules`), in OpenLineage, or with no sink in the driver's log, and declare them in the contract a dry run drafts. It shows values from the job's code. Spark only: elsewhere none are listed, and a warning says so. | [Find the rules you haven't declared](/guides/verifying-static-data-quality/#find-the-rules-you-havent-declared) |
| Runtime data quality | `spark.invaract.runtimeDataQuality` | `--invaractRuntimeDataQuality` | `--invaract_runtime_data_quality` | `INVARACT_RUNTIME_DATA_QUALITY` | `true`: check every row a job writes against its outputs' declared value constraints before publishing (Python jobs, which refuse a constrained output while it is off; Spark and Beam refuse one while it is on). | [Check data values at run time](/guides/checking-data-values-at-run-time/) |
| Role consistency | `spark.invaract.roleConsistency` | `--invaractRoleConsistency` | `--invaract_role_consistency` | `INVARACT_ROLE_CONSISTENCY` | `true`: check that each dataset is used the way its declared role says. | [Declare input and output types](/guides/declaring-input-and-output-types/) |
| Fingerprint | `spark.invaract.computeFingerprint` | `--invaractComputeFingerprint` | `--invaract_compute_fingerprint` | `INVARACT_COMPUTE_FINGERPRINT` | `true`: add a fingerprint of the transformation's logic to each validation event. | [Fingerprint a transformation](/guides/fingerprinting-transformations/) |
| Fingerprint manifest | `spark.invaract.fingerprintManifest` | `--invaractFingerprintManifest` | `--invaract_fingerprint_manifest` | `INVARACT_FINGERPRINT_MANIFEST` | `true` (or `numeric`), `all` or `hidden`: add the fingerprint and its manifest to each validation event, so `./dev/fingerprint-diff` can say what changed between two runs. The value chooses which values from the job's code the manifest shows: numbers, booleans, nulls, dates and times (`numeric`), every value (`all`), or none (`hidden`). `false` is off; any other value stops the job. Turns `computeFingerprint` on. If the job's code also chooses one, the stricter holds. Values next to a field the contract tags with `sensitivityTags` are never shown. | [Find out what changed](/guides/finding-what-changed/) |
| Fingerprint key | `spark.invaract.fingerprintKeyEnv` | `--invaractFingerprintKeyEnv` | `--invaract_fingerprint_key_env` | `INVARACT_FINGERPRINT_KEY_ENV` | Name of the environment variable holding a secret key (at least 32 characters) that every fingerprint hash is made with, so a hash can't be checked against a guessed value without it. The name, never the key. Runs compare only with runs made with the same key. An unset variable or a short key stops the job. | [Key your fingerprints](/guides/finding-what-changed/#key-your-fingerprints) |
| Fingerprint signing key | `spark.invaract.fingerprintSigningKeyEnv` | `--invaractFingerprintSigningKeyEnv` | `--invaract_fingerprint_signing_key_env` | `INVARACT_FINGERPRINT_SIGNING_KEY_ENV` | Name of the environment variable holding a PEM private key (EC, RSA or Ed25519) that every published fingerprint is signed with, so `./dev/fingerprint-diff --verify` can show it wasn't changed afterwards. The name, never the key. An unset variable or a value that isn't a private key stops the job (dry run: a warning, events unsigned). | [Sign your fingerprints](/concepts/fingerprint-security/#sign-your-fingerprints) |
| Trusted steps | — | `--invaractTrustedSteps` | `--invaract_trusted_steps` | — | Comma-separated names of steps that end the pipeline without writing governed data, such as a metrics step. `*` matches any run of characters. Such a step is let through instead of refused. | [Beam Java](/guides/using-invaract-with-apache-beam/) |
| Fail on missing output | `spark.invaract.failOnMissingOutput` | — | — | — | `true`: a job that ends without writing an output its contract declares exits with a failure status. | [Install on Spark](/guides/installing-the-enforcement-rule/#every-declared-output-must-be-written) |
| Require verified versions | `spark.invaract.requireVerifiedVersions` | `--invaractRequireVerifiedVersions` | `--invaract_require_verified_versions` | — | `true`: refuse to enforce on a Spark, Delta Lake, Iceberg or Beam release Invaract's CI has not verified, rather than warn. Dry-run mode still only warns. A Python pipeline's Beam release isn't known to the checker, so on Beam Python it has no effect (a warning says so). | [Spark Version Support](/reference/spark-version-support/) |
| Require event delivery | `spark.invaract.requireEventDelivery` | `--invaractRequireEventDelivery` | `--invaract_require_event_delivery` | `INVARACT_REQUIRE_EVENT_DELIVERY` | `true`: a write is let through only once the notification sink has delivered its validation event; one it cannot deliver, or a job with no sink, is refused (`EVENT_NOT_DELIVERED`). Refused writes are published as usual. Dry-run mode is unaffected. | [Notification sinks](/guides/notification-sinks/#require-delivery-before-a-write-goes-on) |
| Execution environment | `spark.invaract.executionEnvironment` | — | — | — | A local `.properties` file saying where the job runs, which a contract's `dataLocationPolicy` is judged against. Believed only from the file `INVARACT_PINNED_CONF` names. | [Restrict where a job runs](/guides/restricting-where-a-job-runs/) |

On Beam, static data quality and role consistency are not supported yet. If you turn one on,
the pipeline is refused before it runs; it is never run with the check silently skipped.
Fingerprints aren't supported on Beam either, but a fingerprint is a report, not a check: with
`computeFingerprint` or `fingerprintManifest` on, the pipeline runs and publishes no
fingerprint, and a warning in the log says why. Beam doesn't need `failOnMissingOutput`, because it sees the whole pipeline
before it runs: a missing output refuses the pipeline up front (`MISSING_OUTPUT`). See
[What Each Engine Checks](/reference/what-each-engine-checks/) for what each engine can do.

Python jobs are the same as Beam here: with static data quality or role consistency on, the run is refused when it
starts (`UNSUPPORTED_CONTRACT_FEATURE`), before the job reads anything; with `INVARACT_COMPUTE_FINGERPRINT=true` (or `INVARACT_FINGERPRINT_MANIFEST`) the job runs and a
warning says no fingerprint is published. A read of an input the contract doesn't declare is always refused there, since
every read names the input it reads. A declared output the job never wrote is refused when the job returns
(`MISSING_OUTPUT`), and then nothing is published.

## Reporting

| Setting | Spark | Beam Java | Beam Python | Python | What it does | Guide |
|---|---|---|---|---|---|---|
| Notification config | `spark.invaract.notifyConfig` | `--invaractNotifyConfig` | `--invaract_notify_config` | `INVARACT_NOTIFY_CONFIG` | A `.properties` file naming where validation events are sent. | [Configure a notification sink](/guides/notification-sinks/) |
| OpenLineage URL | `spark.invaract.openLineageUrl` | `--invaractOpenLineageUrl` | `--invaract_open_lineage_url` | `INVARACT_OPEN_LINEAGE_URL` | An OpenLineage endpoint (Marquez, DataHub, any OpenLineage backend) the job's runs are published to, at `<url>/api/v1/lineage`. | [Publish lineage to OpenLineage](/guides/openlineage/) |
| OpenLineage config | `spark.invaract.openLineageConfig` | `--invaractOpenLineageConfig` | `--invaract_open_lineage_config` | `INVARACT_OPEN_LINEAGE_CONFIG` | A `.properties` file configuring OpenLineage publishing: the transport, headers, compression, retries, which facets, and when events are sent. | [Publish lineage to OpenLineage](/guides/openlineage/#the-configuration-file) |
| OpenLineage namespace | `spark.invaract.openLineageNamespace` | `--invaractOpenLineageNamespace` | `--invaract_open_lineage_namespace` | `INVARACT_OPEN_LINEAGE_NAMESPACE` | The namespace the job is published under. Default: the configuration file's `namespace`, else `OPENLINEAGE_NAMESPACE`, else `default`. | [Publish lineage to OpenLineage](/guides/openlineage/) |
| Job id | `spark.invaract.jobId` | `--invaractJobId` | `--invaract_job_id` | `INVARACT_JOB_ID` | A stable name for the job across its runs, in every event (`job.jobId`). Set it: the engine's own name for a run (Spark's app name, Beam's `--jobName`) often changes from run to run under a scheduler. | [Configure a notification sink](/guides/notification-sinks/) |
| Job attributes | `spark.invaract.jobAttributes` | `--invaractJobAttributes` | `--invaract_job_attributes` | `INVARACT_JOB_ATTRIBUTES` | Facts about this run, copied into every event's `job.attributes`: comma-separated `key=value` pairs, such as `team=orders,dag=orders_daily` (a value cannot hold a comma). Pairs that are not `key=value`, or a key given twice, are refused when the job starts. | [Configure a notification sink](/guides/notification-sinks/) |
| Job metadata | `spark.invaract.job.metadata.<key>` | — | — | — | One attribute per setting, the same as a `jobAttributes` pair; for a key set both ways, this one wins. | [Dry-run mode](/guides/dry-run-mode/) |
| Contract metadata | `spark.invaract.contractMetadata` | `--invaractContractMetadata` | `--invaract_contract_metadata` | `INVARACT_CONTRACT_METADATA` | Facts about the contract a dry run drafts, written into every draft's `extensions` and every dry-run event's `metadata`: comma-separated `key=value` pairs, such as `owner=orders-team,source=erp` (a value cannot hold a comma). Malformed pairs, or a key given twice, are refused when the job starts. | [Dry-run mode](/guides/dry-run-mode/#tag-the-draft-and-link-events-back-to-the-run) |
| Contract metadata, per key | `spark.invaract.contract.metadata.<key>` | — | — | — | One pair per setting, the same as a `contractMetadata` pair; for a key set both ways, this one wins. | [Dry-run mode](/guides/dry-run-mode/#tag-the-draft-and-link-events-back-to-the-run) |

## Beam-only settings

These control the Beam wrapper runner itself, not what Invaract checks.

| Beam Java | Beam Python | What it does |
|---|---|---|
| `--invaractDelegate` | `--invaract_delegate` | The runner the pipeline is handed to once it passes, for example `DataflowRunner`. Default: `DirectRunner`. |
| `--invaractCheckOnly` | `--invaract_check_only` | `true`: check the pipeline (or, in dry-run mode, infer its contract) and stop. Nothing runs, so a CI build needs no data, cluster or credentials. |
| — | `--invaract_checker_jar` | Path of a checker jar to run with Java in place of the checker the package carries. Default: the `INVARACT_BEAM_CHECKER_JAR` environment variable. |
| — | `--invaract_java` | The `java` program, when the checker runs with Java. Default: `$JAVA_HOME/bin/java`, else `java` on the `PATH`. |
| — | `--invaract_java_options` | Options for Java, when the checker runs with it, for example `-Xmx512m`. A `-cp` runs the checker from that classpath. |

## Pinned settings (Spark)

When an application is launched with `spark.invaract.contract` (and not in dry-run mode),
Invaract reads its settings as they were when the application started. A `spark.conf.set`, a
`newSession()` with its own settings or a later `SparkSession.builder.config(...)` cannot
switch to dry run, name another contract or turn a stricter check off; the driver's log names
what was ignored. An application launched without a contract is configured by the job itself.

A `SparkSession.builder.config(...)` that runs before the application's `SparkContext` exists
is part of that launch, and replaces what `spark-submit --conf` gave. A platform that must
also stop that gives Invaract its settings in a file instead: the
environment variable `INVARACT_PINNED_CONF` of the driver names a `.properties` file of
settings, spelt as above.

```properties
spark.invaract.contract=/contracts/orders.yaml
spark.invaract.dryRun=false
spark.invaract.orgPolicy=/policies/org.yaml
```

While that variable names a file, the file is the only place Invaract reads its settings
from: a setting the file leaves out is unset, whatever the job's Spark configuration or
`spark-submit --conf` say, including a `spark.conf.set(...)` made while it runs. Invaract
logs a warning naming each setting of the job's it ignores (never their values). A file that
cannot be read, or that names a setting not on this page, stops the job.
`spark.invaract.job.metadata.*` and `spark.invaract.contract.metadata.*` cannot be pinned:
they are read from the job's configuration either way. See
[Lock Settings for a Platform](/guides/locking-settings-for-a-platform/) for how to set the
variable on each scheduler, and what pinning does and does not promise.

## Python-only settings

| Environment variable | What it does |
|---|---|
| `INVARACT_CHECKER` | The command that runs the checker, split as a shell would: a native checker, or `java -jar <path>/invaract-pythonio-checker.jar`. Default: the checker the installed package carries (see [Use Invaract with Python Jobs](/guides/using-invaract-with-python/#install-the-package)). |
| `INVARACT_LINT` | `off` (default), `report` or `enforce`: scan the job's own code with invaract-lint when the run starts (and, for code imported while it runs, when it finishes), and publish a `CODE_SCAN` event; `enforce` refuses the run for a read or write made outside the package that no `# invaract: allow` marker explains (`UNGOVERNED_DATA_ACCESS`). Needs `pip install invaract[lint]`. See [Scan the job's code when it starts](/guides/python-unchecked-reads-and-writes/#scan-the-jobs-code-when-it-starts). |
| `INVARACT_LINT_PATHS` | Files and folders to scan instead of the modules the job has loaded, comma-separated. |
| `INVARACT_LINT_EXCLUDE` | Files and folders the scan leaves out, by name or glob, comma-separated. |
| `INVARACT_STRICT` | `off` (default), `report` or `enforce`: watch what the job does as it runs, from before its first line (from `import invaract` with `INVARACT_ATTACH=import`). A read or write made around the package (a file, a table, a database, the network, another program, native code) is published in a `CODE_SCAN` event of phase `RUNTIME`; with `enforce` it is refused before it happens (`UNGOVERNED_DATA_ACCESS`). Judged by the job's run, so set it with `INVARACT_REQUIRE_RUN` or `INVARACT_AUTO_RUN` to cover a job that opens none. Slows a job's start: [what the watch costs](/guides/python-unchecked-reads-and-writes/#what-the-watch-costs). Needs `invaract-lint` installed (`pip install invaract[lint]`). See [Watch what the job does as it runs](/guides/python-unchecked-reads-and-writes/#watch-what-the-job-does-as-it-runs). |
| `INVARACT_STRICT_ALLOW` | What strict mode lets through, as comma-separated patterns (`*` matches anything) matched against what was reached: a file's path (`logs/*`, `*.log`), a connection's `host:port`, a database's `driver:host`, a program's name. Each is reported as an exception, with the pattern as its reason. |
| `INVARACT_REQUIRE_RUN` | `off` (default), `report` or `enforce`: a job that reads or writes data and opens no run says what it touched, and publishes it (a `CODE_SCAN` event and a `JOB_SUMMARY`, with `invaract.run=none` among the job's attributes); with `enforce` it ends with exit status 2. Turns the watch on in `report` mode when `INVARACT_STRICT` is not set. See [Require a run](/guides/attaching-invaract-to-python-jobs/#require-a-run). |
| `INVARACT_AUTO_RUN` | `true`: Invaract opens the job's run itself, at its first `invaract.read` or `invaract.write`, or as it ends if it touched data some other way, by the contract `INVARACT_CONTRACT` names (or a dry run). Its events carry `invaract.run=auto` and `invaract.attach`. Turns the watch on in `report` mode when `INVARACT_STRICT` is not set. See [Let Invaract open the run](/guides/attaching-invaract-to-python-jobs/#let-invaract-open-the-run). |
| `INVARACT_ATTACH` | `startup` (default): attach as Python starts, through the `.pth` file the package installs, when any of `INVARACT_STRICT`, `INVARACT_REQUIRE_RUN` or `INVARACT_AUTO_RUN` is set; `import`: attach only when the job imports `invaract`. `python -m invaract <program>` (the launcher) attaches either way. See [The start-up hook and the launcher](/guides/attaching-invaract-to-python-jobs/#the-start-up-hook-and-the-launcher). |
| `INVARACT_ATTACH_INCLUDE`, `INVARACT_ATTACH_EXCLUDE` | Which programs count as jobs, beyond the default (a script or module of the job's own, or code given with `-c`): comma-separated patterns matched against a script's path and file name, a module's dotted name, `-c` or `-`. Exclude wins. See [What counts as a job](/guides/attaching-invaract-to-python-jobs/#what-counts-as-a-job). |
