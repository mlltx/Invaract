---
title: Data Contracts
description: What an Invaract contract is, and its relationship to ODCS.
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

A contract can be *structurally interpretable* (it parses) without being *well-formed*.
These are two separate passes:

- **Parsing** (`ContractParser`) is fail-fast on structure it must understand to build
  the model at all — a missing `id`, an unparsable `version`, a dataset without a
  `location`. It's permissive on everything else.
- **Validation** (`ContractValidator`) runs a second pass over an already-parsed
  contract and collects every issue in one call, distinguishing **errors** (duplicate
  names, an empty schema, zero declared outputs) from **warnings** (an unrecognized field
  type, a dataset that declares no fields).

A contract that fails validation never reaches enforcement — see
[Fail-Closed by Default](/concepts/fail-closed/).

## A contract is not the verification engine

The contract is a plain data structure — parsing and validating one has no dependency on
Spark at all. **Verification** — checking a contract against a real transformation's
actual plan — is a separate concern, handled by translating that plan into the
[transformation IR](/concepts/transformation-ir/) and comparing the two. See
[What is Invaract?](/introduction/what-is-this/) for how the pieces fit
together end to end.

## Learn more

- [Write a Contract](/guides/writing-a-contract/) — a hands-on walkthrough of
  the format
- [Reference → Contract Format](/reference/contract-format/) — every field,
  fully specified
- [Check Contract Compatibility](/guides/checking-contract-compatibility/) —
  classifying changes between two versions of the same contract
