# Data location policy: implementation plan

> **Status: a first, smaller version is built (2027-01-01).** The rest of this document is the fuller plan it was cut from.
> User guide: docs-site's "Restrict Where a Job Runs".

## 0. What the first version does, and leaves out

Both decisions of section 2 are settled: a file written by the platform is enough (D1), and storage location and cloud
provider are out (D2).

**Built.** `dataLocationPolicies` in the organizational policy and `dataLocationPolicy: <id>@<version>` in the contract
(`contract`); `DataLocationCheck`, `ExecutionEnvironment` and `DataLocationCommand` (`verification-core`); the check at driver
start and at session start (`SparkDataLocation`, `spark-adapter`); `policy.dataLocation` declared `supported` by Spark and
`unsupported` by Beam and Python, which therefore refuse such a contract; `dev/regression` cases 16 and 17.

**Different from the plan below.**

| Plan | Built | Why |
|---|---|---|
| The driver-start check always runs when a contract is set | Only when `executionEnvironment` is pinned | A platform that uses none of this has nothing new read at start-up. A contract that needs it is still refused, at session start. |
| A `DATA_LOCATION` event for every decision | A refusal is the usual `FAILED` validation event; a permitted start is one INFO line | No new event type for consumers to learn. |

**Added since** (2027-01-01).

- A refused driver exits with status 1 even when its job catches the refusal (`SparkDataLocation.failDriver`, a Hadoop
  `ShutdownHookManager` hook at priority 0 that flushes the sink, then halts). It covers the driver's start, the session, and a
  contract or policy that cannot be read. `SparkDataLocationSpec` runs real jobs in JVMs of their own. It does not reach a
  PySpark job started as `python job.py` (Python's own status is the one seen; checked: 0), and probably not YARN cluster
  mode, whose ApplicationMaster reports a job's end before the hook runs (from reading Spark, not tested).
- `require_data_location_policy`, an organizational policy type: on while it is in `policies`, only reported with `mode: warn`,
  off without it. `DataLocationCheck` applies it too, so the driver's start and the command refuse for it as well.

**Left out, in the order worth adding.**

1. An auditable record of permitted starts, with a digest of the policy's content, and a lint that refuses a published
   version edited in place. Until then nothing but review stops such an edit.
2. A conformance-kit scenario: the capability is attested by a Spark test, not run as a neutral job.

What comes next, where a job's *data* may be written as well as these records, is planned in docs/CROSS_BORDER_POLICY_PLAN.md.

## 1. What this delivers

A data contract can name a centrally owned policy saying **where the job that processes this data may run**. On Spark,
Invaract refuses to start a job whose driver is somewhere the policy does not allow, or whose location it cannot establish.

A policy has exactly three attributes: hosting environment, jurisdiction and processing region.

**The promise, stated exactly.** No *Spark work* governed by a contract starts in an environment its policy does not allow.
It is not "the job's code never runs there". Spark gives a plugin no earlier moment than the creation of the
`SparkContext`, and a job's own code runs before that (section 9, probe 1). A check before submission covers that gap, but
only if the platform runs it.

### What changed from the first draft

| First draft | This plan | Why |
|---|---|---|
| A new kind of policy, stored somewhere not stated | A `dataLocationPolicies` section in the existing organizational policy document | That document is already central, platform-attached, layered, linted in CI and readable from `s3a://`, `gs://` and so on. |
| Contract references `uk-cloud-restricted`, no version | `uk-cloud-restricted@1`; the version is required | The draft also asked for an immutable version. An unversioned name cannot give one. |
| "Implement a Spark `DriverPlugin`" | Extend the existing `InvaractSparkPlugin` | It exists, runs before any session, and Spark refuses to start if it cannot load. |
| One runtime check, in the plugin | Two places, one shared function: the plugin, and the session check rule | Jobs that install Invaract in code, or open a second session with another contract, never pass through the plugin with that contract. |
| Invaract rejects "before Spark submission" | Invaract supplies a command; the platform's scheduler or CI runs it | Invaract has no hook into `spark-submit`. The runtime check is the one that must hold. |
| "Trusted" metadata, mechanism not stated | Read only when the platform's pin file (`INVARACT_PINNED_CONF`) is in force | A job's own code overrides `spark-submit --conf` (probe 2), so any other Spark setting is author-controlled. |
| Spark only, other engines not mentioned | Beam and Python refuse a contract that has a policy | Otherwise they would pass it unchecked. The capability declaration does this for free. |
| `policies.data_location`, snake_case | `dataLocationPolicy`, camelCase | The contract format's existing style (`saveMode`, `customRuleTypes`). |

## 2. Decisions (settled: yes to both recommendations)

**D1. Is a file written by the platform enough to establish the location in V1?**
*Recommended: yes.* The file is put on the machines by whoever builds them, so it stays with the environment, not the job.
Cloud metadata services could confirm the region, but they do not state a jurisdiction, and an on-premises site has none.
The catch: if the platform's file is wrong, the check is wrong. Confirming `processingRegion` against the cloud's metadata
service is the first follow-up.

**D2. Is it right to leave out storage location and cloud provider?** The example table that came with the draft lists
both; the draft's scope excludes them. *Recommended: leave both out of V1.* The table maps like this:

| Example table | V1 |
|---|---|
| Data Location Policy: Restricted | The policy's `id`, e.g. `uk-on-premises-restricted` |
| Permitted Hosting: On-premises only | `hostingEnvironments: [ON_PREMISES]` |
| Permitted Jurisdictions: UK | `jurisdictions: [UK]` |
| Permitted Cloud Providers: None | Follows from `ON_PREMISES` only. For cloud, region names already differ by provider (`europe-west2` is Google, `eu-west-2` is AWS). |
| Processing Location: UK on-premises | `processingRegions: [uk-dc-1]`, a name the platform gives its site |
| Storage Location: UK on-premises | **Not checked.** A compliant job could still write to a bucket abroad, and the user guide must say so. Invaract already knows every dataset's real location at check time, so this is a natural second follow-up. |

## 3. What users write

**The policy**, in the organizational policy document (`orgPolicy`, or a layer in `orgPolicyOverlays`):

```yaml
version: "1.0"
dataLocationPolicies:
  - id: uk-cloud-restricted
    version: 1
    description: UK customer data, processed in Google's London region only
    hostingEnvironments: [CLOUD]
    jurisdictions: [UK]
    processingRegions: [europe-west2]
  - id: uk-on-premises-restricted
    version: 1
    hostingEnvironments: [ON_PREMISES]
    jurisdictions: [UK]
    processingRegions: [uk-dc-1]
policies:
  - id: every-contract-names-a-location-policy    # optional
    type: require_data_location_policy
    mode: warn                                    # watch first, then enforce
```

**The contract**, one new top-level key:

```yaml
id: customer-transactions
version: 1.0.0
dataLocationPolicy: uk-cloud-restricted@1
outputs: [...]
```

**The environment descriptor**, one file per cluster or site, written by the platform:

```properties
# /etc/invaract/execution-environment.properties
hostingEnvironment=CLOUD
jurisdiction=UK
processingRegion=europe-west2
```

**The job's pin file**, which names the descriptor with one new setting, `executionEnvironment`:

```properties
spark.invaract.contract=registry://customer-transactions@1.0.0
spark.invaract.registryUrl=https://contracts.example.com
spark.invaract.orgPolicy=gs://governance/org-policy.yaml
spark.invaract.executionEnvironment=/etc/invaract/execution-environment.properties
```

The pin file travels with the job; the descriptor stays with the machines. Sent to the wrong cluster, the same pin file
reads that cluster's descriptor, and the job is refused.

## 4. Rules

1. **All three attributes are required in every policy**, each a non-empty list. An absent one is an error in the policy
   document, never "anything goes".
2. **Each attribute is judged on its own, and all three always are**, so one refusal lists every problem.
3. **A value matches when it equals a listed one**, ignoring case and surrounding space. There are no wildcards and no
   hierarchy: `EU` does not cover `FR`, and `UK` is not `GB`. The platform owns the vocabulary.
4. **`hostingEnvironment` is `CLOUD` or `ON_PREMISES`**, and nothing else. The other two are open text.
5. **Anything that cannot be established is a refusal**: no descriptor, an unreadable one, a missing or blank attribute, an
   unknown key in it, a policy reference that resolves to nothing, or no pin file in force.
6. **`latest` is not accepted** as a policy version. The version is a whole number, 1 or more.
7. **A policy version does not change once published.** Every decision records a SHA-256 digest of the policy's content, so
   a changed version is visible, and the lint refuses one (section 6, PR 1).
8. **The check has no warn mode and no exemption.** A contract that names a policy is held to it. Rollout is controlled by
   `require_data_location_policy`, which has both.
9. **Dry-run mode does not check**, as it enforces nothing. A pin file settles whether a job may use it.
10. **The descriptor must be a local file.** Unlike the contract and policy settings, `executionEnvironment` is deliberately
    left out of `RemoteFiles.FileSettings`: a file fetched from a bucket says nothing about the machine that fetched it.

## 5. Where it is checked

| Checkpoint | When | If refused |
|---|---|---|
| `PRE_SUBMIT` | The platform runs the command, against the target's descriptor | Exit status 1; nothing is submitted |
| `DRIVER_START` | `InvaractSparkPlugin`'s driver half, as the `SparkContext` is created | No session, no application registered with the cluster, no executor requested (probe 1) |
| `SESSION_START` | `ContractEnforcementRule`, next to `enforceOrgPolicy` | Every query of that session is refused |

All three call one function in `verification-core`, so they cannot disagree. Each resolves the contract and the policy
itself: nothing is handed from one to the next, so a stale or forged earlier result cannot matter.

**What `DRIVER_START` does when it has no contract.** With no `contract` setting (a job that installs Invaract in code) or
with `dryRun=true`, it does nothing and `SESSION_START` decides. With a contract it cannot read, it stops the job: it cannot
know whether that contract has a policy. Such a job fails today too, but at its first query; say so in the release notes.

**A job that catches the refusal.** PySpark code can wrap session creation in `try/except`, carry on without Spark, and exit
0 (probe 1). The plugin therefore also sets a shutdown hook that ends the driver with status 1, as
`failOnMissingOutput` already does, so the scheduler sees a failure (probe 3).

### What a refusal looks like

The job's error, through the existing `ContractViolationException`:

```
Contract 'customer-transactions@1.0.0' may not run here: data location policy 'uk-cloud-restricted@1' does not allow it.
  jurisdiction: this environment is EU; the policy allows UK
  processingRegion: this environment is europe-west1; the policy allows europe-west2
  (environment read from /etc/invaract/execution-environment.properties)
How to fix: submit the job to an environment the policy allows. If this environment is described wrongly, ask the
platform team to correct that file.
```

The command's `--json` output, and the new `DATA_LOCATION` notification event:

```json
{
  "decision": "DENY",
  "checkpoint": "PRE_SUBMIT",
  "contract": "customer-transactions@1.0.0",
  "policy": "uk-cloud-restricted",
  "policyVersion": 1,
  "policyDigest": "sha256:…",
  "environment": {"hostingEnvironment": "CLOUD", "jurisdiction": "EU", "processingRegion": "europe-west1"},
  "violations": [
    {"type": "DATA_LOCATION_MISMATCH", "attribute": "jurisdiction", "expected": ["UK"], "actual": "EU"},
    {"type": "DATA_LOCATION_MISMATCH", "attribute": "processingRegion", "expected": ["europe-west2"], "actual": "europe-west1"}
  ]
}
```

Two violation types: `DATA_LOCATION_MISMATCH` (known, and not allowed) and `DATA_LOCATION_UNVERIFIABLE` (not established).
`ALLOW` is published too, since an audit needs it. A `DENY` also publishes the usual `FAILED` validation event, so existing
dashboards and OpenLineage see it without a change.

## 6. Work, in order

Three pull requests. The order matters: PR 1 makes every engine *refuse* a contract with a policy, so there is never a
release that accepts the key and does not check it.

### PR 1: the contract and policy formats, refused everywhere

`contract`:
- New `DataLocationPolicy.scala`: `DataLocationPolicy`, `DataLocationPolicyRef` (parses `id@version`), `HostingEnvironment`,
  and the digest over a canonical form (sorted lists, description left out).
- `Contract.dataLocationPolicy: Option[DataLocationPolicyRef]` and `OrgPolicy.dataLocationPolicies`, each added **last**.
  Both change a constructor, a deliberate MiMa break: add the filters `mimaReportBinaryIssues` suggests, with a comment, and
  bump the minor version, as `customRuleTypes` did.
- `ContractParser`: read and write the key, and add it to `ContractKeys`. **Refuse `extensions.dataLocationPolicy`** with an
  error that explains it: a registry on an older Invaract rewrites a contract with the key moved there (probe 4), and
  ignoring it would drop the policy silently.
- `OrgPolicyParser`, `OrgPolicyValidator`: rules 1, 4 and 6; an unknown key inside a policy is an error; the same
  `id@version` twice, in one layer or across layers, is an error.
- `require_data_location_policy`: a contract-level policy type, like `require_extension`.
- `OrgPolicyLintCli`: fail a contract whose reference resolves to nothing. New `--previous <policy.yaml>`: fail when an
  existing `id@version` has a different digest than in that file.
- `ContractCompatibility`: adding, changing or removing the reference is at least MINOR. `ContractDraftMerger` and the two
  JSON schemas in `contract/schema/`.

`verification-core` and adapters:
- New `Capability.PolicyDataLocation` (`policy.dataLocation`, `enforcesContract = true`), required by
  `CapabilityCheck.required` when the contract has a reference. Declared `unsupported` in all four capability files, so a
  write under such a contract is refused with `UNSUPPORTED_CONTRACT_FEATURE`.
- `adapter-testkit`: a temporary entry in `Scenarios.gaps`, removed in PR 3. Run `./dev/capabilities`.

*Done when:* a contract with the key is refused on Spark, Beam and Python, and survives a write and re-read unchanged.

### PR 2: the decision, and the command

`verification-core` (so the decision itself is mutation-tested; `contract` is not):
- `InvaractConf.ExecutionEnvironment`, added to `All`. Spell it, or list it in `inapplicableSettings` with why, for Beam
  and Python.
- New `ExecutionEnvironment.scala`: reads the descriptor and reports everything wrong with it at once (rules 4 and 5).
- New `DataLocationCheck.scala`: `decide(contract, layers, environment)` is pure and returns a decision; `enforce(...)`
  calls it, publishes, and throws. Under `requireEventDelivery`, an `ALLOW` that cannot be delivered is a refusal.
- `DataLocationEvent` in `NotificationEvent.scala`, modelled on `CodeScanEvent`, with its JSON. `OpenLineageMapper` ignores it.
- New `DataLocationCommand.scala` and `dev/data-location`, modelled on `FingerprintDiffCommand` and `dev/fingerprint-diff`:
  plain Java, no Spark. It ships inside the `spark-adapter` jar. Exit 0 allowed, 1 refused, 2 nothing was checked (bad
  arguments). A scheduler must treat anything but 0 as a refusal.

```
java -cp invaract-spark-adapter-<version>.jar com.invaract.verification.DataLocationCommand \
  --contract customer-transactions.yaml --org-policy org-policy.yaml \
  --execution-environment environments/gcp-london.properties --json
```

*Done when:* a contract repository's CI can test a contract against any described environment on a laptop.

### PR 3: Spark enforcement

`spark-adapter`:
- `SparkConfigSource`: a second form built from the `SparkContext`, since no session exists yet at `DRIVER_START`.
  `RemoteFiles` takes a Hadoop configuration in place of a session for the same reason; it exists by then (probe 2).
  It answers `executionEnvironment` only when `PinnedSettings.inForce`; otherwise the refusal says to set a pin file.
- `InvaractSparkPlugin.Driver.init`: after the pin file is read, run `DataLocationCheck.enforce`. On refusal: publish, end the
  run (`endRun`), **flush the sink**, set the exit hook, then throw. The HTTP sink sends in the background, so without the
  flush the refusal could be lost as the driver exits.
- The application id is null at this point (probe 2): report no run id, not the text `null`. `jobId`, the application's name
  and start time identify the event.
- `ContractEnforcementRule`: the same call in both `withoutSink` and `withSink`. Publish `ALLOW` here only if
  `DRIVER_START` did not already decide for this contract.
- A new file here needs a line in a mutation shard in `.github/workflows/test.yml`.
- Capability file: `supported` for Spark, its note stating the limits in section 7.

Kit and harness:
- Two kit scenarios, `data-location-allowed` and `data-location-refused`, attached through configuration; a matching mistake
  in `BrokenAdapterSpec`; the baselines. Beam and Python must answer `UNSUPPORTED_CONTRACT_FEATURE`.
- `./dev/regression`: cases 16 and 17, one allowed, one refused with no output written. They need a pin file, so
  `dev/lib.sh` must pass the environment variable.

Documentation, in this PR because this is when users can rely on it:
- New guide, "Control Where a Job May Run": writing the descriptor, the pre-submit command in a scheduler, and the limits.
- `contract-format`, `org-policy-format`, `configuration`, `violation-types`, `notification-sinks`,
  `locking-settings-for-a-platform`; remove "residency" from the "not verified" lists in `contract-format` and
  `what-is-this`, saying that storage location still is not checked.
- `docs/CONTRACT_MODEL.md`, `docs/SPARK_ADAPTER.md`, an ADR in `ARCHITECTURE.md`, and `ROADMAP.md`'s governance item, for the
  residency of processing only.

*Done when:* section 8 holds, `./dev/test` and `./dev/regression` pass, and each changed file scores 70% or more in
mutation testing.

## 7. Limits the documentation must state

- **The driver's location only.** Executors are not checked. A cluster that spans regions needs one descriptor per region
  and its own follow-up (`InvaractSparkPlugin` has no executor half today).
- **Driver code before the `SparkContext` runs.** In cluster mode the driver's own container has started too.
- **Attached through `spark.sql.extensions` alone**, the check waits for the first query. Attach with
  `spark.plugins.defaultList`, which survives a job that sets its own `spark.plugins` (probe 2).
- **Someone who can submit jobs with their own environment variables, or write the descriptor, can lie.** This is the
  existing promise of a pin file, no more: a job's Spark configuration cannot loosen the check; hostile driver code can.
  Keep both files where the job's user cannot write.
- **Versions of Invaract before this feature ignore the contract key and the new policy type** (probe 4). They do refuse a
  pin file that names `executionEnvironment`, so the pin file is also the guard against an old jar.

## 8. Acceptance and tests

| # | Holds when | Proved by |
|---|---|---|
| 1 | A contract names a versioned policy; an unversioned, `latest` or unknown one is refused | PR 1 parser, validator and lint tests |
| 2 | A compliant environment is allowed, and the decision is published with the policy's digest | `DataLocationCheck` tests; regression case 11 |
| 3 | Each attribute's mismatch is refused alone, and all three are reported together | `DataLocationCheck` tests, one per attribute, asserting the other two are not reported |
| 4 | Every case in rule 5 is refused as unverifiable | `ExecutionEnvironment` tests, one per case |
| 5 | The command refuses before submission, with no Spark present | `DataLocationCommand` tests on exit status and JSON |
| 6 | A job allowed by the command but started elsewhere is refused at driver start | Real job in its own JVM, as `InvaractSparkPluginJobSpec` does, with a different descriptor |
| 7 | No query runs and no output exists after a refusal; the exit status is not 0 even if the job catches it | The same spec; regression case 12 |
| 8 | A job cannot supply its own descriptor, contract or `dryRun` past a pin file; without one it is refused | The same spec, extending `PinnedAttachJob` |
| 9 | A job that installs Invaract in code, or opens a second session under another contract, is still checked | `ContractEnforcementRule` tests on a real session |
| 10 | A new policy version does not affect a contract naming the old one; a version edited in place shows a new digest and fails the lint | Lint tests; `DataLocationCheck` tests |
| 11 | Beam and Python refuse a contract with a policy | Conformance kit |
| 12 | A refusal reaches the HTTP sink before the driver exits | Real job against a local HTTP server |

## 9. What was checked

Run on 2027-01-01 with Spark 3.5.9 and the repository's built 0.11.0 jar, using a throwaway plugin.

1. **A refusal in `DriverPlugin.init`**, on a `local-cluster` master: `SparkContext` creation fails, and the master logs no
   application and no executor (the same job without the refusal logs both). The Python job's first line had already run.
   The job caught the error and exited 0. A second attempt to create a session ran the plugin again and was refused again.
2. **In `init`**: the application id is null; the Hadoop configuration is available; a `spark.invaract.*` value set in the
   job's builder had replaced the one from `spark-submit --conf`; and a plugin named in `spark.plugins.defaultList` ran even
   though the job set `spark.plugins` to empty.
3. **With a shutdown hook that halts with status 1**, the PySpark job that caught the error ended with status 1.
4. **Today's parser on the new keys**: `dataLocationPolicy` lands in `extensions` with no warning, and `ContractParser.write`
   puts it under `extensions:`. `require_data_location_policy` gives one warning and never blocks. A pin file naming
   `spark.invaract.executionEnvironment` is refused.

Not tried: YARN and Kubernetes cluster mode, Spark Connect, and managed or serverless Spark, where a platform may not be able
to place a file on the driver. Try the descriptor on the first platform that will use this before PR 3 is called done.

## 10. Not in V1

Storage location; cross-region data movement; confirming the region with a cloud's metadata service; checking executors;
policies written inline in a contract; policies held in the contract registry; enforcement on Beam and Python; choosing a
cluster; a general attribute-based policy engine; encryption and classification policies; any administration screen.
