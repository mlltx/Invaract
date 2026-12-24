---
title: Data Contracts
description: What an Invaract contract is, and its relationship to ODCS.
sidebar:
  order: 1
---

A data contract, in Invaract, is a plain YAML document describing what a transformation
is supposed to produce: an identity, a version, one or more input/output datasets with
physical locations, and per-dataset schemas made of typed, nullable fields.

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

An ODCS file is not itself an Invaract contract, though: Invaract lists a job's datasets under `inputs` and `outputs`
([what to change](/troubleshooting/faq/#can-i-use-my-existing-odcs-contracts-as-is)).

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
