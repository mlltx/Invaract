# MLflow Integration: Plan and Learning Guide

**Status:** plan; nothing here is built. Everything marked *measured* was run on 2026-12-25 with MLflow 3.19.0, Spark 3.5.9
and the published `invaract-spark-adapter` 0.12.1 (section 10).

This document has two jobs. It is the plan for connecting Invaract to MLflow, and it teaches the machine learning (ML) ideas
the plan rests on, for a reader who knows data pipelines and has never used MLflow. Each idea is explained where it is first
needed. Section 9 says how the rest of this work will be explained.

**The plan in short:** Invaract already proves that a job wrote a table correctly. MLflow already records which table a model
was trained on. We connect the two, so that a model goes live only if the data it learned from passed its contract.

---

## 1. The ideas you need

### 1.1 What a model is

Ordinary code turns inputs into outputs using rules a person wrote. A **model** does the same using rules worked out from
examples. Working them out is called **training**.

Say we want to predict house prices. We have past sales:

| size_m2 | price (thousands) |
|---|---|
| 50 | 150 |
| 70 | 210 |
| 90 | 270 |
| 120 | 360 |

Training on this table finds the pattern "price is 3 times size". Asked about a 100 m² house, the model answers 300.

- **Features** are the columns the model learns from (`size_m2`).
- The **label** (or target) is the column it learns to predict (`price`).
- A **feature table** is a table prepared for training. An ordinary data pipeline builds it, which is where Invaract
  already works.

**Why this matters to us:** a model has no rules anyone can read and check. If a pipeline bug put prices in pounds instead of
thousands, training would still succeed, and the model would be confidently wrong. A bad table breaks a report visibly; it
breaks a model silently. So the place to catch it is the table, before training.

### 1.2 What MLflow is

Training is trial and error: many attempts, with different data and settings. **MLflow** is an open-source tool that keeps
track of them. If you know Git and a package registry, you know most of its shape:

| MLflow term | What it is | Closest thing you know |
|---|---|---|
| **Run** | the record of one training attempt | one CI build |
| **Experiment** | a group of runs with one goal | the build history of one project |
| **Parameter** | a setting chosen before training | a build flag |
| **Metric** | a score measured after training | a test result |
| **Dataset input** | a note on the run: "trained on this data" | an entry in a lock file |
| **Registered model** | a named model with numbered versions | a package and its versions |
| **Alias** | a movable name for one version, such as `production` | a Docker tag |
| **Signature** | the columns and types a model accepts and returns | a function's type |

**Promotion** means moving the `production` alias to a new version. Applications load "whatever `production` points at", so
that one small step puts a model live. It is the natural place for a check.

### 1.3 Lab 1: see all of it in one minute

```bash
python3 -m venv lab && . lab/bin/activate
pip install mlflow==3.19.0
python lab1.py
```

`lab1.py`:

```python
import mlflow
import pandas as pd
from sklearn.linear_model import LinearRegression

mlflow.set_tracking_uri("sqlite:///lab.db")   # keep MLflow's records in a local file
mlflow.set_experiment("house-prices")

sales = pd.DataFrame({"size_m2": [50.0, 70.0, 90.0, 120.0], "price": [150.0, 210.0, 270.0, 360.0]})
sales.to_csv("sales.csv", index=False)

with mlflow.start_run():                       # one training attempt
    model = LinearRegression().fit(sales[["size_m2"]], sales["price"])
    mlflow.log_metric("r2", model.score(sales[["size_m2"]], sales["price"]))   # 1.0 is a perfect fit
    data = mlflow.data.from_pandas(sales, source="sales.csv", name="house_sales", targets="price")
    mlflow.log_input(data, context="training")  # "trained on this data"
    mlflow.sklearn.log_model(model, name="model", registered_model_name="house_price",
                             input_example=sales[["size_m2"]])

client = mlflow.MlflowClient()
client.set_registered_model_alias("house_price", "production", "1")   # promotion

# Now the question an auditor asks: what was the live model trained on?
live = client.get_model_version_by_alias("house_price", "production")
run = client.get_run(live.run_id)
for used in run.inputs.dataset_inputs:
    print("trained on:", used.dataset.name, used.dataset.source, "digest", used.dataset.digest)

predict = mlflow.pyfunc.load_model("models:/house_price@production").predict
print("100 m2 costs:", predict(pd.DataFrame({"size_m2": [100.0]})))
```

It ends with (measured):

```
trained on: house_sales {"uri": "sales.csv"} digest a29aab2d
100 m2 costs: [300.]
```

`mlflow ui --backend-store-uri sqlite:///lab.db` shows the same records in a browser.

**What to notice:** the last lines walk backwards, from *alias* to *version* to *run* to *dataset*. The gate we will build
walks exactly this path, then asks Invaract one more question: did that dataset pass its contract?

---

## 2. The gap

Lab 1 tells us *which* data. It does not tell us whether the data was *right*. Measured:

| We tried | What MLflow did |
|---|---|
| Promoting a model whose run recorded no dataset | Allowed |
| Registering a model with no run at all | Allowed; there is nothing to walk back to |
| Overwriting a Parquet table with different data, then recording it again | Same digest (`1d0608d7`) both times |
| Appending a row to a Delta table | New digest, and the table version is recorded |
| Adding a tag `invaract.verdict=PASSED` by hand to a finished run | Allowed |

None of these is a fault in MLflow, which is a notebook, not an inspector. Two terms explain the middle rows:

- A **digest** is a short fingerprint meant to show whether data is the same. For Spark data, MLflow computes it from the
  *query*, not the rows, so a plain Parquet folder read the same way looks unchanged.
- **Delta** is a table format that numbers every change: version 0, 1, 2 and so on. "Version 7 of this table" always means the
  same rows, so it is a reliable name for training data. A Parquet folder has no such number.

The last row matters most: **a tag is a claim, not proof.** The gate must never decide from a tag.

---

## 3. The design

### 3.1 The whole picture

```
 feature job (Spark)             training job                    promotion
 ───────────────────             ────────────                    ─────────
 Invaract checks the write       reads table, version 7          gate: may version 3 of
 table becomes version 7   ───►  MLflow records                  house_price go live?
 Invaract publishes an           "trained on version 7"            1. model version ► run ► table, version 7
 event: "version 7 written       model version 3 registered        2. find Invaract's event for version 7
 under contract C"                                                 3. found: move the alias. Not found: refuse
        │                                                                 ▲
        └──────────────────────── Invaract's events ──────────────────────┘
```

**The table's location and version number join the two systems.** Invaract's write event already carries both (`location` and
`deltaVersion`, or `icebergSnapshotId`), and MLflow's Delta dataset records both. So the first useful version needs **no change
to the training job**, provided it records its dataset as in Lab 1, and little or none to the engine.

An event for a version means it passed: Invaract blocks a failing write before it happens, so a refused write creates neither a
table version nor a write event. The event must name a contract; in dry-run mode, which checks nothing, it names none.

### 3.2 The trap: a version includes its history

If version 7 *appended* rows, the table still holds everything from versions 0 to 6. Were version 5 written by an unchecked job,
its bad rows are in version 7 too, although version 7 passed.

So the gate walks back from the training version to the last write that replaced the whole table, and needs evidence for every
write on the way:

| Version | Write | Checked? | |
|---|---|---|---|
| 4 | overwrite (replaces everything) | yes | the walk stops here |
| 5 | append | **no** | **refused: these rows were never checked** |
| 6 | append | yes | |
| 7 | append | yes | the model trained on this |

Housekeeping commits that change no rows (Delta's `OPTIMIZE`) have no Invaract event; the gate recognises them from the table's
own history. Anything it does not recognise counts as unchecked.

### 3.3 The gate's rules

It follows Invaract's own principle, **fail closed**: when it cannot tell, the answer is no.

| Situation | Answer |
|---|---|
| Every dataset has evidence back to its last full overwrite | Promote |
| A dataset version has no evidence | Refuse, naming the version |
| The dataset has no version (Parquet, CSV) | Refuse: it cannot be identified |
| The run recorded no dataset, or the model has no run | Refuse |
| Invaract's events cannot be read | Refuse, as "could not check", not "failed" |

What a user would see (a sketch, not real output):

```
$ invaract-mlflow promote house_price 3 --alias production
REFUSED  house_price version 3 was not promoted.
  Trained on  s3://lake/house_features, version 7
  Problem     version 5 (append, 3 Dec) has no Invaract check, and its rows are still in version 7
  Fix         rebuild the table with a checked job, then train again
```

### 3.4 What the gate does not prove

- **That the model is good.** It checks the data's contract, not the predictions. Metrics and human review still matter.
- **That the run told the truth.** The training job says which table it used, and could say the wrong one. Track B's training
  reads (section 5) narrow this.
- **That nobody goes around it.** Anyone allowed to move the `production` alias can skip the gate. The platform must give that
  permission to the gate's account only. This is an access setting in MLflow, not something Invaract can enforce.

---

## 4. Track A: the promotion gate

A thin slice first: one Delta feature table, one scikit-learn model, one gate. The order puts learning before building.

| Step | We build | You learn | Done when |
|---|---|---|---|
| **A1. Walk-through** | A runnable demo: a checked Spark job writes a Delta table, a small job trains on it, and a script prints the join | How a model is traced to its data | The demo runs with one command and prints model, table version and contract |
| **A2. The gate, check only** | `invaract-mlflow check <model> <version>`: section 3.3's rules, for tables that are fully overwritten | Model versions, aliases, why "no evidence" means no | Every row of section 3.3 has a test against a real MLflow and a real Delta table |
| **A3. History** | The walk back through appends (section 3.2) | How versioned tables work | The version 5 example is refused, and passes once rebuilt |
| **A4. Promotion** | `promote`, which moves the alias only after a pass, and a CI example | How teams release models | A refused model leaves `production` where it was |
| **Stop and ask** | Show it to two or three ML platform teams | | They would use the *gate*, not only the labels |

If they want only the labels, we stop at recording evidence on the run and drop the rest.

**Where it lives:** a separate, optional Python package, `invaract-mlflow`, because MLflow users work in Python and the engine
should not depend on MLflow. A platform configures it with environment variables or in its CI, never in the training job, as
the External Attachability Requirement (CLAUDE.md) asks.

**A likely engine change.** The write event has the table version; the validation event has the verdict's details and the
fingerprint. Nothing in their JSON reliably ties the two together when one job writes several tables. Putting the validation
event's `writeKey` on the write event would. A2 does not need it; fingerprints (section 6) do.

**A detail to handle:** MLflow 3.19 leaves out the version when it is 0, a table's very first. The gate must treat a missing
version as unknown, and refuse, rather than guess 0.

---

## 5. Track B: Spark training jobs

Independent of Track A, and worth doing for any Spark ML user, with or without MLflow. **Spark ML** is Spark's own library for
training on data too big for one machine.

### B1. Saving a model is blocked today

Measured: under enforcement, `mlflow.spark.log_model` fails; without Invaract, the same script succeeds. Spark ML saves a model
as a folder of small Parquet files. To Invaract that is an ordinary write to an undeclared place, so it is refused
(`OUTPUT_LOCATION_MISMATCH`).

Declaring the folder in the contract does not help: MLflow saves through a new random folder each time
(`/tmp/mlflow/16276879-.../stages/...`), then copies it.

**Proposal:** let a contract declare a model as an output, and accept a write as part of it only when **both** hold:

1. it is under the declared folder (MLflow's `MLFLOW_DFS_TMP` setting puts its random folders under one the platform picks);
2. Spark ML's own save code is making it.

The first alone would let any data through that folder. The second alone would let a model go anywhere. Rule 2 needs a spike (a
short experiment to see if an idea works) before we commit: can the check reliably tell who is writing, on every Spark
version we support? If not, we come back with a different design rather than ship rule 1 alone.

### B2. Training reads are not checked

Measured: training on a table the contract never mentions succeeds silently, because Invaract checks *writes* and training only
*reads*. A contract also must declare an output, so a job that only trains cannot be described. B1 solves that second part: the
model becomes the output.

**Proposal:** when a model is saved, compare everything the job has read so far with the contract's inputs, and refuse if one is
undeclared. We cannot tell which read fed the model, so every read counts, the rule the Python adapter already uses. The cost is
that a job reading an extra table for another reason must declare it.

**Done when** (both): a real Spark ML job saves its declared model, directly and through MLflow; an undeclared model location,
an undeclared read and an ordinary table written into the model folder are each refused; and `./dev/regression` covers them.

---

## 6. Later, only if Track A earns it

| Idea | In plain words | Depends on |
|---|---|---|
| **Model impact** | "The formula for `net_revenue` changed on Tuesday. These four live models learned from it." | Fingerprints tied to table versions (section 4) |
| **Sensitive data policy** | "No column tagged `pii` may reach a model." Contracts already have the tags | B1, B2 |
| **Training/serving mismatch** | A model is trained on features computed one way and used on features computed another: a common, silent ML bug, called *training-serving skew*. Comparing the two pipelines' fingerprints would catch it, in Spark, where Invaract sees the logic | Fingerprints tied to table versions |
| **Signed evidence** | Events that cannot be altered unnoticed, for auditors | An owner for the signing keys |

**Not planned:** scoring models, detecting drift (live data slowly changing from the training data), tracking experiments, or
tracing AI chat applications. MLflow and others do these, and none is contract verification.

---

## 7. Decisions for you

| # | Question | Recommendation | Why |
|---|---|---|---|
| 1 | Which track first? | **A** | It tests whether anyone wants this. B is a real fix but teaches us less about demand. If you have Spark ML users now, do B1 first |
| 2 | Where does the gate read Invaract's events from? | **The event files Invaract already writes**, then a service later | No new system to run while we learn |
| 3 | Which table formats first? | **Delta**, then Iceberg | Both have version numbers; MLflow has built-in support for recording Delta's |
| 4 | Open-source MLflow, or Databricks' version? | **Open source** | We can test it in CI with no account. Databricks' Unity Catalog may cover part of this for its customers, which we have not studied |

Work can start on the recommendations; only decision 1 changes what happens first.

---

## 8. Risks

| Risk | What we do |
|---|---|
| Teams do not record datasets in MLflow, so the gate refuses everything | Ask this in the interviews. If common, let `invaract.read` record it for them |
| Feature tables get many unchecked writes, so few models pass | Report what *would* be refused before refusing: `check` before `promote` |
| An event names the wrong version. Invaract looks up a table's version just after its write, so if another job writes at the same moment, the event could name *that* job's version (from reading the code, not measured) | Settle this in A2, before the gate is trusted: match the event to the commit in the table's own history, or fix the lookup |
| MLflow changes quickly | Use only its documented client; test the oldest and newest versions we claim |
| The gate is taken as approval of the model itself | Say "data verified", never "model approved" |

---

## 9. How we will work

For everything on this topic (this document, pull requests, progress updates and user documentation):

1. **Plain words first.** A new term is explained in the sentence that introduces it.
2. **The house-price example throughout**, so each step adds one new idea, not a new scenario.
3. **Something to run.** Each step ships a short lab with its real output.
4. **What we learned.** Each step ends with what surprised us and what it changes here.

### Check your understanding

1. A model scored 1.0 in training. Does that show its data was correct?
2. Version 7 of a table passed its contract. What else must the gate look at?
3. Why does the gate ignore a tag saying `PASSED`?

<details>
<summary>Answers</summary>

1. No. It shows the model matches the data it was given. If the data is wrong, the model matches the wrong data.
2. How versions 0 to 6 were written, back to the last full overwrite, because their rows may still be there (section 3.2).
3. Anyone who can edit the run can write it (section 2). Invaract's own event is the evidence.

</details>

---

## 10. Evidence

Run on 2026-12-25, locally. The first probe is Lab 1 in a longer form.

| Probe | Result |
|---|---|
| Train, register, promote, walk back | Alias to version to run to dataset works. A model version made with `create_model_version` from a saved folder has no run. A later version with no dataset was promoted unhindered |
| Tags after the fact | `set_tag` on a finished run succeeded |
| Dataset digests | Parquet overwritten with other rows: `1d0608d7` before and after. Delta, one row appended: `127f47fd`, then `6cda187c` |
| Delta version recorded | Version 1 recorded as `delta_table_version: 1`. Version 0 left out, because `delta_dataset_source.py` tests `if self._delta_table_version:`, and 0 is false |
| Spark ML's own `save`, enforced | Refused; the model's metadata files, already written, stayed behind |
| `mlflow.spark.log_model`, enforced | Refused: `MISSING_INPUT`, `OUTPUT_LOCATION_MISMATCH`, `UNDECLARED_OUTPUT_COLUMN`. The same script without Invaract succeeded |
| Training on an undeclared table, enforced | Succeeded; no event published |

Not yet verified: Iceberg and MLflow together; MLflow's permission settings for aliases; whether rule 2 of B1 is feasible;
Databricks' managed MLflow.

MLflow's own documentation: [dataset tracking](https://mlflow.org/docs/latest/ml/dataset/).
