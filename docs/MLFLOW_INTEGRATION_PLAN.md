# MLflow Integration: Plan and Learning Guide

**Status:** plan; nothing here is built. Everything marked *measured* was run on 2026-12-25 with MLflow 3.19.0, Spark 3.5.9
and the published `invaract-spark-adapter` 0.12.1 (section 10).

This document has two jobs. It is the plan for connecting Invaract to MLflow, and it teaches the machine learning (ML) ideas
the plan rests on, for a reader who knows data pipelines and has never used MLflow. Each idea is explained where it is first
needed. Section 9 says how the rest of this work will be explained.

**The plan in short:** Invaract records how every column of a table was computed. MLflow records each model. We connect the two, so an
ML engineer can ask "my model got worse; what changed in its data?", be warned *before* a change breaks a live model, and
later prove what a model was trained on. (Revised after the review in section 2; it first led with the proof.)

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

**Why this matters to us:** a model has no rules anyone can read and check. If a column's meaning changes, training and
predicting still run, and the model is confidently wrong. Lab 2 shows it. So the place to catch it is the table, not the model.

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
that one small step puts a model live.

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

**What to notice:** the last lines walk backwards, from *alias* to *version* to *run* to *dataset*. Everything
we build walks this path, then asks Invaract one more question: how was that dataset computed?

### 1.4 Lab 2: a model breaking in silence

This is the problem the plan is now built around. A model learns prices from size and age **in years**. Later, someone changes
the feature job to give age **in months**. The column keeps its name and type, so nothing fails. In the same environment as
Lab 1, `lab2.py`:

```python
import random
import pandas as pd
from sklearn.linear_model import LinearRegression

random.seed(1)
houses = pd.DataFrame([{"size_m2": random.randint(40, 200), "age": random.randint(1, 75)} for _ in range(400)])
houses["price"] = 3 * houses["size_m2"] - 1.5 * houses["age"] + [random.gauss(0, 15) for _ in range(400)]

train, new = houses[:300], houses[300:]          # keep some houses back, to test on ones the model never saw
features = ["size_m2", "age"]
model = LinearRegression().fit(train[features], train["price"])

def average_error(rows):
    return round(abs(model.predict(rows[features]) - rows["price"]).mean(), 1)

print("average error, age in years: ", average_error(new))
print("average error, age in months:", average_error(new.assign(age=new["age"] * 12)))
```

It prints (measured):

```
average error, age in years:  10.8
average error, age in months: 664.4
```

Every prediction is now badly wrong, and there was no error message. The usual way to find out is a complaint, days later.

---

## 2. The review: what a senior ML engineer would say

The first version of this plan led with a gate that blocks bad promotions. I then reviewed it as a senior ML engineer would, and
tested what I doubted. **This is a reasoned view, not evidence from real users**; step A2 ends by asking some.

### 2.1 What they would push back on

| The first plan said | The objection | What we found |
|---|---|---|
| Lead with the promotion gate | "It tells me no *after* a day of training. That helps my platform team, not me" | Fair. The check belongs before training, and the gate comes later |
| "Passed its contract" means the data is right | "My worst bugs have the right columns and types" | Correct. We ran Lab 2's change through a real Spark job: **the contract passed both versions** |
| Training jobs need no change | "Nobody on my team records table versions" | Correct. MLflow's automatic logging names the *script* as the data's source, not the table |
| Join the tools on MLflow's dataset record | "Can I trust that record?" | **No.** See 2.2 |
| Walk back to the last full overwrite | "My feature table has been appended to daily for two years" | The walk may never end, and by default Delta keeps its change log for [about 30 days](https://docs.databricks.com/aws/en/tables/operations/vacuum.md) |

### 2.2 The trap in MLflow's dataset record

MLflow recognises a pandas dataset by its digest, which covers the first 10,000 rows, the row count and the column names. If
it has seen that digest under that name in the experiment, it reuses the old record. Measured: we trained on version 7 of a
table, then on version 8, where 5,000 later rows had changed. **For the second run, MLflow recorded version 7.**

A **tag on the run's input** did keep the right version. So we record the version there. This does not contradict "a tag is
a claim, not proof": the tag says *which* table version was used; whether that version was checked, and how it was computed,
always comes from Invaract's own events.

### 2.3 What they would value most

| # | Their question | Can Invaract answer it? | Value to them | Effort |
|---|---|---|---|---|
| 1 | **"My model got worse. What changed in my features?"** | Yes, for Spark: the comparison exists (`./dev/fingerprint-diff`). It needs connecting to model versions | **Highest**: days of guessing become one command | **Low** |
| 2 | **"Will this change to a feature job break a live model?"** | The same comparison, run before release | **Highest**: prevents the problem instead of explaining it | Low, after 1 |
| 3 | **"Is the answer hidden in my features?"** (*leakage*, 2.4) | Column lineage already shows it; a rule is needed | High: hard to see, embarrassing to find late | Medium |
| 4 | "Is old and new logic mixed in one table?" | Yes, from the history of events | High for append-only tables, where a formula changed and old rows were never recomputed | Medium |
| 5 | "Is this data safe to train on?" before a long run | Partly: contract and logic, not value statistics | Medium | Low |
| 6 | "Prove this model used checked data" | Yes: the gate | Low for them, **high for platform and regulated teams** | Medium |

Here is the real report for Lab 2's change, from Invaract as it is today:

```
house_features: CHANGED - 1 column, datasets

What changed
  - Column age: its values are computed differently
      sales.sold - sales.built
        -> (sales.sold - sales.built) * 12

Unchanged: columns id, price, rate and size_m2; the rows it keeps; configuration
```

(Shortened. The "datasets" change is only that our two test runs wrote to different folders.) **No statistics, no
thresholds to tune, and it names the line of logic.** That matters: in [an interview study of 18 ML
engineers](https://arxiv.org/abs/2209.09125), one of the pain points reported was alert fatigue from data checks.

### 2.4 Leakage: the second opportunity

**Leakage** is when training data contains the answer, or something computed from it, that will not exist when the model is
used. The model looks excellent in testing and fails in use. Suppose someone adds a feature `rate = price / size_m2`. Price is
what we are predicting! For a house not yet sold, there is no price, so there is no `rate`.

Measured, on the same kind of data:

| | Average error |
|---|---|
| Without `rate`, in testing | 16.0 |
| With `rate`, in testing | **6.7**, so it looks like a great improvement |
| With `rate`, on unsold houses (`rate` filled with 0) | **68.8** |

The contract passed that table too. But Invaract's lineage for the job already says `rate <- price, size_m2`. A contract rule
could refuse it before anyone trains: "nothing but the label may be computed from `sales.price`". Leakage is common even among
experts: [one survey](https://pmc.ncbi.nlm.nih.gov/articles/PMC10499856/) found it in 294 papers across 17 scientific fields.

**The limits, stated plainly.** Some features come from past labels quite properly, such as last year's average price, so the rule
needs named exceptions. It would not see leakage through *time* (using facts recorded after the moment of prediction) or
through how rows are split between training and testing.

### 2.5 What Invaract should not claim

- **It does not watch the data's values.** If the logic is the same but the incoming data changes, the fingerprint does not
  move. Data-quality and drift tools cover that, and teams need both.
- **It sees feature logic only in Spark.** Features computed in pandas, or by a separate online service, are opaque to it.
- **A passed contract is not "good training data".** Say "contract checked" and "logic unchanged", never "data verified".

---

## 3. The design

### 3.1 One link, several uses

```
 feature job (Spark)              training job                   the uses
 ───────────────────              ────────────                   ────────
 Invaract records how each        records on its MLflow run      EXPLAIN  model 3 against model 4
 column was computed, and         "trained on this table,        PROTECT  a new feature job against the live model
 which table version it wrote ──► version 8"  (one line)    ──►  CHECK    before training starts
                                                                 GATE     before a model goes live
```

Everything rests on one chain: **model version → run → table version → how that version was computed.** The first version of the
plan built the chain for the gate alone. Once built, *explain* and *protect* cost little more, and are worth more.

### 3.2 Recording the table version

| The training job | What it takes |
|---|---|
| reads with pandas, Polars or DuckDB | one line: `invaract_mlflow.log_training_data("s3://lake/house_features", version=8)` |
| reads with `invaract.read(...)` | nothing: a platform setting records it. (Building this includes making `invaract.read` report the version it read) |
| records nothing | nothing breaks. Invaract answers "unknown", never a guess |

The middle row is how a platform turns this on without touching jobs, as the External Attachability Requirement (CLAUDE.md)
asks. The first is for everyone else, and is honest about needing a line of code.

### 3.3 From a table version to its logic

- **Joining the events.** The write event has the table version (`deltaVersion`); the validation event has the fingerprint. For a
  job writing one table, the run and contract tie them. For several, nothing in the JSON does reliably, so the engine should put
  the validation event's `writeKey` on the write event too.
- **The right version.** Invaract looks up the version just *after* its write. If another job writes at the same moment, the event could
  name that job's version (from reading the code, not measured). Settle this in A1.
- **History.** An appended table's version 8 also holds the rows of versions 0 to 7, perhaps computed differently. So a table
  version maps to a *set* of logics. More than one is question 4's finding: "rows written before 3 December have age in years;
  later rows have it in months".
- **Where history starts.** We keep it in Invaract's events, not Delta's 30-day log. For existing tables a platform declares a
  starting version: "trusted from 412 on". Anything earlier is reported as "before Invaract", not hidden.

---

## 4. Track A: for the ML engineer first, then the platform

| Step | We build | You learn | Done when |
|---|---|---|---|
| **A1. The link** | `log_training_data`, and a one-command demo: Spark feature job, Delta table, model, and the chain printed | How a model is traced to its data | The right version is found even in section 2.2's trap |
| **A2. Explain** | `invaract-mlflow explain house_price 3 4`: which features were computed differently between two model versions | Comparing models; why a score moves | Lab 2's change is named. When logic is the same, it says so, and suggests looking at the data's values |
| **Stop and ask** | Show A2 to 3 to 5 ML engineers, on their own models if possible | | They would use it again. If not, stop here |
| **A3. Protect** | `invaract-mlflow impact`: run in the feature job's CI, it lists the live models trained on the logic being changed. The same comparison works before training and before scoring | Training/serving mismatch: training on features computed one way, and using the model on another | Lab 2's change is reported before release, naming `house_price` |
| **A4. Leakage rule** | The contract rule of section 2.4, checked in the feature job, with named exceptions | Labels, leakage | `rate` is refused before the table is written; last year's average price, once excepted, is allowed |
| **A5. The gate** | `promote`: moves the alias only if every training table has evidence from its starting version on | How teams release models | Section 4.2's cases each have a test |

`explain` might look like this (a sketch, not real output):

```
$ invaract-mlflow explain house_price 3 4
house_price: version 3 -> version 4
  Trained on   s3://lake/house_features     version 7 -> version 8
  Features     age   computed differently
                       sold - built  ->  (sold - built) * 12
               size_m2 unchanged
  Not checked  whether the data's values changed
```

### 4.1 Where it lives

An optional Python package, `invaract-mlflow`, because MLflow users work in Python and the engine should not depend on MLflow.
The leakage rule belongs in the engine: it is useful without MLflow, and needs the plan.

### 4.2 The gate's rules, when we reach it

It **fails closed**: when it cannot tell, the answer is no.

| Situation | Answer |
|---|---|
| Evidence for every write since the table's starting version | Promote |
| A version with no evidence, or no version recorded | Refuse, naming what is missing |
| The run recorded no dataset, or the model has no run | Refuse |
| The events cannot be read | Refuse, as "could not check", not "failed" |

A write event naming a contract means the write passed, because Invaract blocks a failing write before it happens. The gate does
not prove the model is good, or that the training job named the right table. It works only if the platform lets nobody else
move the `production` alias.

---

## 5. Track B: Spark training jobs

Independent of Track A. **Spark ML** is Spark's own library for training on data too big for one machine. Many teams use Spark
only to build features and train elsewhere, which is why this is not first. **If you have Spark ML users under enforcement today,
do B1 before anything else: it is a bug for them.**

### B1. Saving a model is blocked today

Measured: under enforcement `mlflow.spark.log_model` fails; without Invaract, the same script succeeds. Spark ML saves a model as
a folder of small Parquet files. To Invaract that is a write to an undeclared place (`OUTPUT_LOCATION_MISMATCH`). Declaring the
folder does not help: MLflow saves through a new random folder each time (`/tmp/mlflow/16276879-.../`), then copies it.

**Proposal:** let a contract declare a model as an output, and accept a write as part of it only when **both** hold:

1. it is under the declared folder (MLflow's `MLFLOW_DFS_TMP` setting puts its random folders under one the platform picks);
2. Spark ML's own save code is making it.

The first alone would let any data through that folder; the second alone would let a model go anywhere. Rule 2 needs a spike (a
short experiment) first: can the check reliably tell who is writing, on every supported Spark version? If not, we come
back with a different design rather than ship rule 1 alone.

### B2. Training reads are not checked

Measured: training on a table the contract never mentions succeeds, because Invaract checks *writes* and training only *reads*.
A contract also must declare an output, so a job that only trains cannot be described; with B1, the model is the output.

**Proposal:** when a model is saved, compare everything the job has read with the contract's inputs, and refuse an undeclared one.
We cannot tell which read fed the model, so every read counts, as in the Python adapter.

**Done when** (both): a real Spark ML job saves its declared model, directly and through MLflow; an undeclared model location, an
undeclared read, and an ordinary table written into the model folder are each refused; `./dev/regression` covers them.

---

## 6. Later, only if Track A earns it

| Idea | In plain words |
|---|---|
| **Point-in-time rule** | Refuse a join that could give a training row facts from its own future: leakage through time. Probably the most valuable idea here, and the hardest |
| **Whole-pipeline explain** | Follow the change through upstream jobs, not only the one that wrote the feature table |
| **Sensitive data policy** | "No column tagged `pii` may reach a model." Contracts already have the tags |
| **Repeatable training data** | Warn when a feature job uses unrepeatable logic, such as an unseeded random. The fingerprint already classifies it |
| **Signed evidence** | Fingerprints can already be signed (`fingerprintSigningKeyEnv`); extend this to the verdict and table version, for auditors |

**Not planned:** scoring models, detecting drift (live data slowly moving away from the training data), experiment tracking, a
feature store, or tracing AI chat applications. Other tools do these, and none is contract verification.

---

## 7. Decisions for you

| # | Question | Recommendation | Why |
|---|---|---|---|
| 1 | Who is this for first? | **The ML engineer** (A1, A2), then the platform team (A5) | Engineers adopt what saves them time; the gate needs the link they create |
| 2 | Track A or B first? | **A**, unless you have Spark ML users today | Section 5 |
| 3 | Where do we read events from? | **The event files Invaract already writes**, a service later | No new system to run while we learn |
| 4 | Which tables first? | **Delta**, then Iceberg | Both number their versions |
| 5 | Open-source MLflow, or Databricks'? | **Open source** | We can test it in CI with no account. We have not studied what Databricks' Unity Catalog already covers |

---

## 8. Risks

| Risk | What we do |
|---|---|
| Teams build features in pandas, where Invaract cannot see the logic | Ask first in the interviews. If common, this product fits fewer teams than we hope |
| Nobody adds the one line | Measure it after A2; the `invaract.read` setting is the fallback |
| `explain` says "logic unchanged" and the engineer hears "data is fine" | Every report ends with what was not checked |
| `impact` becomes noise | Report only columns a live model was trained on, never every change |
| The version race of section 3.3 | Settled in A1, before anything relies on it |
| MLflow changes quickly | Use its documented client; test the oldest and newest versions we claim |

**Questions for the interviews:** Where are your features computed? When a model last got worse, how did you find out why, and how
long did it take? Do you know which table version your live model was trained on? Who can put a model live?

---

## 9. How we will work

For everything on this topic (this document, pull requests, progress updates and user documentation):

1. **Plain words first.** A new term is explained in the sentence that introduces it.
2. **The house-price example throughout**, so each step adds one new idea, not a new scenario.
3. **Something to run.** Each step ships a short lab with its real output.
4. **What we learned.** Each step ends with what surprised us and what it changes here.

### Check your understanding

1. A model scored almost perfectly in testing. Name two reasons to be suspicious.
2. The feature table passed its contract, yet the model got worse. How?
3. Why record the table version as a tag, when MLflow has its own dataset record?

<details>
<summary>Answers</summary>

1. The answer may be hidden in the features (leakage, 2.4), or the data may be wrong in a way the model learned faithfully.
2. The columns and types were right, but a column's meaning changed, like years to months (Lab 2).
3. MLflow may reuse an older record when the data looks the same, and so name the wrong version (2.2).

</details>

---

## 10. Evidence

Run on 2026-12-25, locally, on made-up house data.

| Probe | Result |
|---|---|
| Lab 2's change as two real Spark jobs, enforced | Contract `PASSED` both. A linear model's average error: 13.0 on the first job's table, 628.5 on the second's. `fingerprint-diff` named `age`. The contract had no value rules; one limiting `age` might have caught it |
| `rate = price / size_m2`, enforced | Contract `PASSED`; published lineage `rate <- price, size_m2`. Random forest errors as in 2.4 |
| MLflow's scikit-learn autologging | Dataset source type `code`, naming the script. A plain `log_model` records no dataset |
| Dataset record reuse | 20,000 rows recorded as Delta version 7; the last 5,000 changed and recorded as version 8: same digest, record says 7, input tag says 8 |
| Spark dataset digests | Parquet overwritten with other rows: same digest. Delta with a row appended: new digest |
| Delta version 0 | Left out of MLflow's record: `delta_dataset_source.py` tests `if self._delta_table_version:`, and 0 is false |
| Promotion with no evidence | A version whose run had no dataset was promoted. A version made with `create_model_version` from a saved folder has no run |
| Tags after the fact | `set_tag` on a finished run succeeded, so a tag is never a verdict |
| `mlflow.spark.log_model`, enforced | Refused: `MISSING_INPUT`, `OUTPUT_LOCATION_MISMATCH`, `UNDECLARED_OUTPUT_COLUMN`. The same script without Invaract succeeded. Spark ML's own `save` was refused too, leaving part of the model behind |
| Training on an undeclared table, enforced | Succeeded; no event published |

Not yet verified: Iceberg with MLflow; MLflow's permissions for aliases; rule 2 of B1; the version race; Databricks' managed
MLflow; and whether real ML engineers agree with section 2.
