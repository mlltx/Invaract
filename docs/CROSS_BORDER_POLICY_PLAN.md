# Cross-border data policy: implementation plan

> **Status: agreed (2027-01-01), and built one phase at a time. PR 1, tag tracing, is built; nothing else is.** It extends the data location policy
> (docs/DATA_LOCATION_POLICY_PLAN.md), which decides where a *job* may run, to where its *data* may be written.
> The four decisions in section 3 were agreed as recommended.

## 1. What this delivers

1. **Border control.** A policy says which storage jurisdictions sensitive data may be written to. Invaract refuses a write
   that would put it anywhere else, including data worked out from it under another name.
2. **Decision records.** Every decision, allowed or refused, leaves a signed record of what was decided, under exactly which
   policy text, and why.

**The promise, stated exactly.** *A write Invaract checks does not put a value that comes from a tagged column into storage
the policy does not allow for that tag, unless it passed through a function the policy accepts.* It is not "no data leaves the
country": section 8 lists what it does not cover.

### The demo it is built around

A job in London reads UK customer data. Its contract tags `account` and `salary` as `pii`. It writes a report
to a US bucket. What happens depends on which of these columns the report has:

| Report column | How the job makes it | Policy accepts `sum` | Policy accepts nothing |
|---|---|---|---|
| `region` | copied, not tagged | allowed | allowed |
| `region_total` | `sum(salary)` | allowed | **refused** |
| `customer_ref` | `sha2(account, 256)` | **refused** | **refused** |
| `risk_band` | `CASE WHEN salary > 500 THEN 'high' ...` | **refused** | **refused** |

One refused column refuses the whole write, and nothing reaches the bucket. Take it out and the job runs. Nobody tagged `risk_band`. Today's lineage already
traces it to `salary` (section 7), so this is mostly a matter of acting on what Invaract knows, after closing some holes.

## 2. What users write

**The policy**: two additions to the organizational policy document.

```yaml
version: "1.0"
storageJurisdictions:                       # new: the platform says where its storage is
  - {location: "gs://bank-uk-", match: prefix, jurisdiction: UK}
  - {location: "s3://bank-us-reports", jurisdiction: US}
  - {location: "jdbc:postgresql://ledger.uk.bank.internal:5432", jurisdiction: UK}
dataLocationPolicies:
  - id: uk-customer-data
    version: 1
    hostingEnvironments: [CLOUD]
    jurisdictions: [UK]
    processingRegions: [europe-west2]
    storageRules:                           # new, optional
      - sensitivityTags: [pii, financial]
        jurisdictions: [UK]                 # where data with these tags may be stored
        acceptedFunctions: [sum, count]     # what makes it acceptable elsewhere; none when left out
        mode: enforce                       # or warn: record what would be refused, and allow it
```

**The contract**: nothing new. It already names a policy and can already tag a field:

```yaml
dataLocationPolicy: uk-customer-data@1
inputs:
  - name: customers
    location: gs://bank-uk-raw/customers
    schema:
      fields:
        - {name: salary, type: double, sensitivityTags: [pii]}
```

**The refusal**:

```
Contract 'customer-report@1.0.0': this write would move data out of where policy 'uk-customer-data@1' keeps it.
  risk_band carries 'pii' (from salary in gs://bank-uk-raw/customers, which decides its value)
  's3://bank-us-reports/customers' is in US; the policy allows UK
How to fix: write it to storage in UK, leave the column out, or ask the policy's owner which functions it accepts.
```

## 3. Decisions

**D1. Who can say a column is sensitive?** The tags are in the job's contract. Whoever writes that contract could leave one out.
*Recommended: keep tags in contracts, and add a check that compares contracts.* If the contract that produces a dataset tags a
column, every contract that reads it must carry the tag. This runs where contracts are reviewed (CI), and the pinned settings stop
a job swapping its contract later. The catch: the first contract to read data nobody has described must still be reviewed by a person.

**D2. Must an output declare the tags it carries?** Without this there is a two-step way round: job 1 copies `salary` to an
untagged UK table, and job 2 sends that table to the US. *Recommended: yes.* The catch: teams adopting a policy will have tags to
add to existing contracts. `mode: warn` shows them which.

**D3. Does choosing rows count as moving data?** `WHERE salary > 500` writes no salary, but says who earns over 500.
*Recommended: record it, do not refuse it.* Nearly every job joins or filters on a customer identifier, and refusing them all would
make the policy unusable. The record lists the tagged columns that chose the rows.

**D4. Which functions may a policy accept?** *Recommended: a closed list of `count`, `sum`, `avg` and `sha2`, with none accepted
by default.* `max` and `collect_list` hand back real values. `hash` and `crc32` are not protection. `mask` can be told to hide
nothing (section 7). Even the accepted ones have limits that compliance must own: a `sum` over a group of one is that person's
salary, and a plain `sha2` of an account number can be reversed by hashing every account number.

## 4. Rules

1. **The destination is judged first.** When every tag a rule governs may be stored there, no tracing is needed for that rule.
2. **A column carries the tags of every column its value depends on**: copied, computed, or deciding a `CASE WHEN`, unless an accepted
   function stands between them on every path.
3. **Each source column must be declared by the contract.** Declared and untagged is free; declared and tagged carries its
   tags. Anything else (an undeclared input, a column the contract does not mention, a source that cannot be traced) is *not
   established*, and is treated as carrying every tag a rule governs.
4. **Code Invaract cannot see into keeps its inputs' tags.** A UDF's result carries the tags of its arguments.
5. **Storage with no known jurisdiction** refuses a column that carries a governed tag, and nothing else.
6. **Locations match at a `/` boundary**, so `s3://bank-us` is not `s3://bank-us-reports`; `match: prefix` lifts that, for naming
   conventions. The longest match wins; the same location twice with different jurisdictions is an error. A location must be absolute.
7. **Reading the table being changed adds nothing** (a `MERGE`, an `UPDATE`): that data is already there.
8. **An exception is a new policy version**, not a switch on the job. There are no exemptions.
9. **All of it is believed only from the platform's pinned settings**, as the environment is today.

## 5. The record

One new event, `DATA_LOCATION`, for each permitted or refused start; and a `dataBorder` section on the validation event each write
already publishes. A refusal still publishes its usual `FAILED` validation, so existing dashboards keep working.

```json
{
  "eventType": "DATA_LOCATION", "decision": "ALLOW", "checkpoint": "DRIVER_START",
  "contract": "customer-report@1.0.0", "contractDigest": "sha256:...",
  "policy": "uk-customer-data@1", "policyDigest": "sha256:...", "storageMapDigest": "sha256:...",
  "environment": {"hostingEnvironment": "CLOUD", "jurisdiction": "UK", "processingRegion": "europe-west2"},
  "attestation": {"algorithm": "SHA256withECDSA", "signature": "..."}
}
```

- **Three digests**, because each of these can be edited in place under an unchanged name: the contract, the policy and the
  storage map. A digest covers a normalized form, so reordering or a new description does not change it.
- **The signature** reuses `FingerprintSigning` and its key setting. It shows a record was not altered since it was published.
- **A missing record** is a different problem. `requireEventDelivery`, which exists, covers it: with it on, a start or a write whose
  record cannot be delivered is refused. Stopping someone deleting records later is the job of the store (write-once storage).
- **No data is ever in a record**: column names, tags, locations and decisions only.

## 6. Work, in order

Five pull requests. Each is useful alone.

### PR 1: make tag tracing safe to enforce on

Today's tracing was built to inform a reader, so it says nothing when it is unsure. These are defects in today's reports too.

- `ir.Lineage.traceOrigins`: every place a trace stops short, named, instead of a column with no source.
- `SensitivityLineage.classify`: tags matched ignoring case, tags on nested fields, and *not established* as an answer of its own
  (rule 3), with the reason. `propagate` keeps its signature.
- `mask` counts as masking only when its arguments keep neither letters nor digits.
- The same lookup decides which values are hidden in data quality messages and fingerprints, so those lost the tag too: a job that
  wrote `SALARY` for a column tagged as `salary` had the numbers in its code shown.

*Done when:* each row marked "hole" in section 7 is a failing test that now passes, and the lineage cross-check's differences are
explained. (`crc32` and `hash` are left to PR 4, which is where a policy names the functions it accepts.)

### PR 2: decision records for where a job runs

- `contract`: digests of a contract and of a policy. `OrgPolicyLintCli --previous <policy.yaml>` fails when a published `id@version`
  has changed.
- `verification-core`: `DataLocationEvent` and its JSON, signed; `OpenLineageMapper` ignores it. `SparkDataLocation`: publish it at
  driver start, and at session start only when the driver's start did not already decide for that contract. Flush before a refused
  driver exits.

*Done when:* a permitted job leaves a record that verifies against the public key; changing
what a policy permits changes its digest.

### PR 3: the format, refused everywhere

- `contract`: parse and validate `storageJurisdictions` and `storageRules`, and add them to the schema. An older Invaract already
  refuses an unknown key inside a policy, so it stops rather than ignoring the rules.
- `CrossContractLintCli`: the check in D1.
- `verification-core`: capability `policy.dataMovement`, unsupported on every engine, so a policy with `storageRules` is refused
  until PR 4. Beam and Python already refuse any contract that names a data location policy.

*Done when:* there is no release that accepts the keys and does not check them.

### PR 4: enforcement on Spark, and the demo

- `verification-core`: new `DataBorderCheck`, pure, called from `VerificationPipeline.evaluateWrite` beside the other checks.
  Violations `DATA_BORDER_CROSSED`, `DATA_BORDER_UNVERIFIABLE` and `SENSITIVITY_TAG_DROPPED` (D2).
- `spark-adapter`: pass the write's *stored* location, which a contract's table name is not. Invaract already finds it for lineage
  (`createdAt`, `stagedTableLocation`, `storedTableLocation`). When a catalog picks the location only as the table is filled, the
  write that fills it is the one judged.
- `ir.Lineage`: which tagged columns reach an output only through the functions a policy accepts (D4), conditions inside them
  included (`sum(CASE WHEN salary > 500 ...)`).
- `./dev/regression`: the section 1 table as real jobs, with two local folders standing for the two buckets.
- A new guide, "Keep Sensitive Data in Its Jurisdiction", with section 8 in it; `contract-format`'s "isn't part of" list; an ADR.

*Done when:* the demo runs, each refused case leaves no output, and the changed files meet the mutation bar.

### PR 5: conformance scenarios

The same demo as neutral jobs in `adapter-testkit`, plus an adapter in `BrokenAdapterSpec` that lets a renamed column through.
This is what a later Beam or Python version is held to.

## 7. What was tested for this plan

Real DataFrames on Spark 3.5.9 before PR 1, contract tagging `salary` and `account`. Each hole but `crc32` and `hash` was closed by
PR 1 (`SensitivityTagsSpec`, `DetailedLineageSpec`):

| The job | What today's tracing says | |
|---|---|---|
| Rename, `CASE WHEN`, join, self-join, union, `struct`, `to_json`, scalar subquery, rank by salary | carries `pii` | works |
| UDF, `Dataset.map` | carries `pii` | works |
| The code writes `SALARY`, or the contract `Salary`, for a column `salary` | **no tag** | hole |
| The data goes through an RDD and back | **no sources, no tag** | hole |
| The tag is on a field inside a struct (`who.salary`) | **no tag** | hole |
| `mask(account, NULL, NULL, NULL, NULL)`, which returns the account number | **counted as masked** | hole |
| `crc32(account)`, `hash(account)` | counted as masked | hole for this use |
| `max(salary)`, `collect_list(salary)` | carries `pii`, not masked | works |
| `WHERE salary > 500`, writing `customer_id` | `customer_id` has no tag; `salary` is listed as a filter | D3 |

A source column the contract does not declare had no tag and was not reported as unknown either; PR 1 reports it. Through an RDD,
a column carries the tags of the files read, and is still *not established*: nothing says those files are all the RDD used. PR 4
has to decide what that means for a job that takes clean data through an RDD.

Not tried: the time tracing adds to a write on a very wide job; streams; tables in a REST or Glue catalog; and two contracts in
one application.

## 8. Limits the documentation must state

- **Only writes Invaract checks.** `collect()` followed by an HTTP call, an RDD's `saveAsTextFile`, or a library that opens its own
  connection is not seen. Network controls are still needed.
- **Columns, not rows.** It cannot tell UK customers from US customers in one table.
- **Tags are the input.** Data nobody tagged moves freely. `mode: warn` and the contract comparison help; they do not find it.
- **The storage map is the platform's word.** If it says a bucket is in the UK and it is not, the check is wrong. Buckets that
  replicate to another region must be described by everywhere they replicate to, or not at all.
- **Copies made outside Spark** (bucket replication, backups, a BI tool's extract) are not checked.
- **It supports a compliance decision, and is not one.** Whether a total or a hash may leave a country is for legal and
  compliance to say.

## 9. Not in this plan

"What if?" runs of a new policy against past events (the next stage, and the reason the records carry what they do); confirming a
location with the cloud provider; Beam and Python; row-level jurisdiction; finding untagged sensitive data; minimum group sizes;
keyed hashing; encryption; approval workflows; an administration screen; a general policy engine.
