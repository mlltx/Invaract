---
title: Data Contracts
description: What an Invaract contract declares, what it doesn't, and its relationship to ODCS.
sidebar:
  order: 1
---

A contract, in Invaract, is a YAML file that says what **one job** is expected and allowed to do:
which datasets it may read, which it must write, where they are, and what their columns are. It can
also hold rules about how the job does it, such as which columns a `MERGE` must match on.

That makes it more than either of the things it is often taken for:

| | Says | Can it tell you a job wrote to the wrong place? |
|---|---|---|
| A schema | what columns a dataset has | No |
| A set of data quality rules | what the values in a dataset should be | No |
| An Invaract contract | what a job may read and write, and how | Yes |

A contract contains schemas, and can contain rules for values. But its subject is the job.

## What it declares

| Part | Says | Checked as |
|---|---|---|
| `id`, `version`, `status` | Which contract this is | Named in every violation and event |
| `inputs[]` | The datasets the job may read: `location`, `format`, `schema`, `catalog` | Reads |
| `outputs[]` | The datasets it must write: also `saveMode`, partition keys, `derivedFrom` | Writes |
| Fields | `name`, `type`, `required`, `nullable`, nested `properties`, `constraints`, `sensitivityTags` | Columns, and where the engine allows, values |
| `rules[]` | Conditions on the transformation: `merge_condition`, `required_filter_columns`, ... | The plan, where the engine shows enough of it |
| `dataLocationPolicy` | Which cloud and regions the job may run in (Spark) | Where the job runs |
| Other top-level keys | Owners, SLAs and so on | Kept as `extensions`, not checked |

[Contract Format](/reference/contract-format/) specifies every field, and
[What Each Engine Checks](/reference/what-each-engine-checks/) says which of them each engine can
hold a job to.

## What it doesn't declare

- **That the logic is right.** `total: long` is met by a correct sum and by a wrong one.
- **What the data looked like.** Without constraints, any values of the right type pass.
- **Who may read a dataset.** That is the platform's access control. A contract limits one job.
- **When the job runs, or how fresh the data is.** No schedules or freshness targets are checked.
- **A promise about a table.** Other jobs can write the same table. Each needs its own contract.

## Jobs and data products

A data product is usually a set of datasets with an owner. A contract describes the **job that
produces or maintains** them, so a product built by three jobs has three contracts, and an output
of one is an input of the next. A contract can name its product in a field such as `dataProduct`,
which is kept and reported but not checked.

## Relationship to ODCS

Invaract borrows field names and ideas from the
[Open Data Contract Standard (ODCS)](https://github.com/bitol-io/open-data-contract-standard),
but the documents aren't interchangeable. An ODCS document describes a **dataset**. An Invaract
contract describes a **job**: the datasets it reads and the ones it writes. An ODCS document has
no `outputs`, so Invaract refuses it as a contract.

What carries over:

- **The vocabulary.** `id`, `version`, `status`, `partitioned` and others mean the same.
- **Your extra fields.** Top-level keys Invaract doesn't read (owners, SLAs, support channels)
  are kept in the contract's `extensions`, not rejected. An
  [organizational policy](/guides/enforcing-organizational-policy/) can require them.

[Bring Contracts from ODCS, dbt or a Data Quality Tool](/guides/bring-existing-contracts/) shows
how to turn one into the other.

## Parsing is not validation

- **Parsing** stops at the first thing it can't build a contract from: a missing `id`, an
  unreadable `version`, a dataset without a `location`.
- **Validation** then collects every problem, as **errors** (duplicate names, no outputs) or
  **warnings** (an unknown field type, a dataset that declares no fields).

A contract with errors never reaches enforcement. A dataset with no fields is allowed, and its
columns are not checked.

## Learn more

- [Write a Contract](/guides/writing-a-contract/)
- [How Invaract Works](/concepts/how-invaract-works/)
- [Check Contract Compatibility](/guides/checking-contract-compatibility/) between two versions
