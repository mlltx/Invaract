---
title: Fingerprint Security
description: What a published fingerprint can reveal, who it protects against, and the settings that close each gap.
sidebar:
  order: 6
---

A fingerprint, and the manifest that comes with it, leave your job in every validation event.
They go wherever your [notification sink](/guides/notification-sinks/) sends events, and often
on to a CI log. This page explains what they can give away, who could misuse them, and what
Invaract does about each risk. Most of the protections are on by default; the rest take one
setting.

## What a fingerprint contains

- **Hashes**: one per level and per column. A hash can't be turned back into what it was made
  from.
- **The manifest** (`fingerprintManifest`): the structure of the job's code (column names,
  functions, operators) and the constant values in it, such as `amount * 0.9` or
  `status = 'shipped'`.
- **Where the job reads and writes**: dataset locations and table names.

It never contains the data itself: no rows and no column values from your tables.

## The risks, and what protects you

| Risk | What protects you | On by default? |
| --- | --- | --- |
| A constant in the code that is personal or sensitive, such as an email address in a filter, shows up in an event | The [literal policy](/guides/finding-what-changed/#show-or-hide-values): strings are hidden unless you choose `all` | Yes |
| A constant next to data your contract marks as sensitive, such as a date-of-birth cut-off, shows up in an event | [Classified values are always hidden](/guides/finding-what-changed/#values-next-to-classified-data-are-always-hidden), whatever the literal policy | Yes, once fields have `sensitivityTags` |
| A job's code shows more than the platform allows | The stricter literal policy wins, so a pinned `hidden` can't be overruled | Yes |
| A password or token inside a location (`postgresql://etl:secret@db`, a signed URL) is published | Credentials are removed from every event, rejection message and drafted contract | Yes |
| Someone guesses a hidden value and checks the guess against its hash | [Keyed fingerprints](/guides/finding-what-changed/#key-your-fingerprints) (`fingerprintKeyEnv`) | No: set a key |
| A report kept in a CI log shows values | [`--literals hidden`](/guides/finding-what-changed/#use-it-in-ci) | No: add the option |
| Someone with access to your event store edits a published fingerprint, or copies an old one over a new one, to hide a change | [Signed fingerprints](#sign-your-fingerprints) (`fingerprintSigningKeyEnv`), checked with `--verify` | No: set a signing key |
| A token for your event endpoint travels unencrypted | Sinks refuse to send credentials over plain `http://` to another machine | Yes |
| Other users on the machine read event files | Event files are created readable by their owner only | Yes |
| Two different parts of a plan share a manifest id, so the manifest shows one in place of the other | The manifest is withheld for that run, and the fingerprint is published without it | Yes |

## Sign your fingerprints

Signing lets you show that a fingerprint is the one a run published. A signed fingerprint
can't be edited, and it can't be moved into another run's event, without the signature
failing. The signature covers:

- the fingerprint, with its manifest;
- the run it was published for: the contract, the event's time, the run id, the job, and the
  write.

1. **Make a key pair.** The private key signs; the public key checks:

   ```bash
   openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out signing.pem
   openssl pkey -in signing.pem -pubout -out signing.pub
   ```

   EC, RSA and Ed25519 keys all work (Ed25519 needs Java 15 or later).

2. **Give the private key to the job in an environment variable** on the driver, and name the
   variable in the job's configuration. The configuration holds the variable's name, never
   the key:

   ```bash
   export INVARACT_SIGNING_KEY="$(cat signing.pem)"   # from your secret store
   spark-submit \
     --conf spark.plugins=com.invaract.sparkadapter.InvaractSparkPlugin \
     --conf spark.invaract.contract=/path/to/contract.yaml \
     --conf spark.invaract.fingerprintManifest=true \
     --conf spark.invaract.fingerprintSigningKeyEnv=INVARACT_SIGNING_KEY \
     ...
   ```

   Each fingerprint the job publishes then carries an `attestation`, with the signature
   algorithm and the signature.

3. **Check runs before you trust a comparison**, with the public key:

   ```bash
   ./dev/fingerprint-diff --verify signing.pub --fail-on rows baseline.jsonl candidate.jsonl
   ```

   If both runs verify, the report is printed as usual. Otherwise nothing is compared, and the
   command exits with status `2`:

   ```
   BEFORE (baseline.jsonl): its signature does not match the public key: the event was changed after it was signed, or signed with another key.
   ```

   ```
   AFTER (candidate.jsonl): its fingerprint is not signed.
     Sign runs with the fingerprintSigningKeyEnv setting, and compare runs made after that.
   ```

A variable that isn't set, or that holds something other than a private key, stops the job
when it starts, with a message naming the setting. In dry-run mode it costs a warning instead,
and events are published unsigned.

## What none of this protects against

- **Someone who can read the signing key or the fingerprint key.** Anyone who can read the
  driver's environment can sign or key whatever they like. Keep the keys in your secret
  store, readable only where jobs run, and give them only to the platform, not to the teams
  whose jobs are checked.
- **A job that misbehaves on purpose.** A signature proves that a fingerprint was published
  by something holding the key, not that the job did what it should. The fingerprint itself
  is what shows what the job does.
- **Old events.** Invaract doesn't delete events. How long they are kept, and who can read
  them, is up to your event store. A manifest holds the structure of a job's code, so treat it
  as you treat the code.
- **Log lines.** Credentials are removed from events and rejection messages, not from every
  line Spark or your own code logs.
