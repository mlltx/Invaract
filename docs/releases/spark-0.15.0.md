A job and a contract that work with 0.14.0 work with this version. Download the jar for your Spark, check it against its `.sha256`, and
use it in place of the old one. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

| Your Spark | Jar |
|---|---|
| 3.5, Scala 2.12 (verified on 3.5.6, 3.5.7, 3.5.9 and 3.5.10) | `invaract-spark-adapter-0.15.0.jar` |
| 4.1, Scala 2.13 (**beta**, verified on 4.1.4) | `invaract-spark-adapter-4.1_2.13-0.15.0.jar` |

Upgrading from before 0.14.0? Read [its notes](https://github.com/mlltx/Invaract/releases/tag/spark-v0.14.0) too.

## New

- **Rules for patterns, forbidden values, dates and keys.** A contract can now say, and Invaract can show from the job's code alone, that a
  column
  - matches a pattern: `{ type: pattern, regex: '^[A-Z]{2}$' }`
  - never holds a placeholder: `{ type: noneOf, values: [UNKNOWN, TEST] }`
  - is within a range of dates: `{ type: range, gte: 2024-01-01 }`
  - has one row for each value, alone or with other columns: `{ type: unique }`, `{ type: unique, with: [day] }`

  [Which rule do I need?](https://mlltx.github.io/Invaract/guides/data-quality-rule-examples/#which-rule-do-i-need)
- **A join that repeats a key is found before the data shows it.** `unique` is proven by a `GROUP BY`, a `DISTINCT`, a `UNION`, or keeping
  the first `row_number()` of each key, and is lost at a join to a table that can have several rows for a key.
  [One row for each](https://mlltx.github.io/Invaract/guides/data-quality-rule-examples/#one-row-for-each)
- **Nearly two hundred examples**, each a rule with the query that guarantees, breaks or fails to prove it. Invaract's tests run them all.
  [Data Quality Rule Examples](https://mlltx.github.io/Invaract/guides/data-quality-rule-examples/)
- **Guides for both sides.** [Verify Static Data Quality](https://mlltx.github.io/Invaract/guides/verifying-static-data-quality/) takes one job
  from refused to accepted. [Manage Data Quality Rules Across Teams](https://mlltx.github.io/Invaract/guides/managing-data-quality-rules/) is for the
  team that runs Spark for others: a rollout that blocks nothing until you choose, and a report of every job's rules.

## Changed

- **Many more everyday queries are proven**, so fewer writes are refused with `DATA_QUALITY_UNPROVEN`:
  - filtering on an expression and then writing it: `SELECT upper(status) ... WHERE upper(status) IN ('OPEN', 'CLOSED')`
  - one column bounded by another: `WHERE amount >= discount AND discount >= 0`, and `amount - discount` after it
  - columns compared by how they are made: `date_add(ordered_on, 30)`, `greatest(...)`, and `min(x)` beside `max(x)`
  - functions whose range is always known, such as `month`, `hour`, `sqrt`, `pmod`, `ntile` and `percent_rank`
  - a `CASE`, an `IF` or a `coalesce` used as the condition
  - other spellings of a function: `substr`, `len`, `ucase`, `pow`, `regexp_like`, `date_diff`, `std`, `d + INTERVAL 30 DAYS`
- **`pattern`, `noneOf` and `unique` in an existing contract now mean something.** Until now Invaract did not know these types: it said so when the
  job started, and checked nothing. A contract that already has one is now held to it. On an output, a rule the job's code does not show refuses
  the write, unless `requireProvenConstraints` is `false`, and one written in another way than the
  [contract format](https://mlltx.github.io/Invaract/reference/contract-format/#static-data-quality-constraints) says makes the contract invalid.

## Fixed

- **Spark 4.1: a comparison that ignores case was taken as proof of the exact text.** With a column that has `COLLATE UTF8_LCASE`,
  `WHERE status = 'OPEN'` also keeps `open`, and Invaract said the column held only `OPEN`. It now says it is not proven. Only jobs that
  use collations other than the default are affected; the fingerprint of such a job changes once.
- **A date listed without quotes** (`{ type: oneOf, values: [2024-01-31] }`) was shown as `Wed Jan 31 00:00:00 UTC 2024` in a refusal. It is now
  shown as it is written, and a Python job's rows are compared with it as a date: before, no row ever matched one.
- **The log said `NOT CHECKED: the write ... goes ahead`** of a write that was then refused for another reason. It now says so only of
  a write that does go ahead.
