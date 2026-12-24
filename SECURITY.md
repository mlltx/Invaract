# Security Policy

## Reporting a vulnerability

**Do not describe a vulnerability in a public issue or pull request.**

Report it privately through GitHub: the repository's **Security** tab, then **Report a
vulnerability**. If that button is not there, open a public issue that only asks for a private
way to reach the maintainers, with no details of the problem.

Please include what you found, the version (or commit), how to reproduce it and, if you have
one, a suggested fix.

### What happens next

- We acknowledge a report within 48 hours and give an initial assessment within 5 business days.
- We agree disclosure with you: the fix is released before the details are published.
- We credit the reporter unless you ask us not to.

| Severity (CVSS) | Target for a fixed release |
|---|---|
| Critical (9.0–10.0) | 1 week |
| High (7.0–8.9) | 2 weeks |
| Medium (4.0–6.9) | 4 weeks |
| Low (0.1–3.9) | The next release |

## Supported versions

Invaract is before 1.0. Security fixes go into `main` and into the next release; there is no
long-term support line, and a published release is never changed.

| Version | Security fixes |
|---|---|
| The latest release (`spark-v0.12.x`) and `main` | Yes |
| Anything earlier, including older `jars-latest` (first named `spark-jars-latest`) downloads | No: upgrade |

## What is and is not a vulnerability

Invaract checks a job's query plans against its contract. It is a guard against mistakes and
drift, **not a sandbox**: code in a Spark driver runs with every permission the driver has.

**In scope:** a write that Invaract's documentation says it refuses but that gets through; a way
for a job's configuration to loosen settings a platform has pinned; secrets or data values
appearing in logs, refusal messages or published events; a vulnerability in the released jar.

**Not a vulnerability, by design:** the gaps listed in
[What Invaract on Spark Cannot See](https://mlltx.github.io/Invaract/concepts/what-invaract-cannot-see/)
(RDD actions, code on the executors, data collected to the driver), and code that deliberately
tampers with Invaract inside the driver. Use storage permissions as the real access control.

## Running it safely

- Use a `spark-v<version>` release, check its `.sha256`, and keep your own copy of the jar.
- On a platform, attach with `spark.plugins.defaultList` and pin the settings in a file the job
  cannot write:
  [Lock Settings for a Platform](https://mlltx.github.io/Invaract/guides/locking-settings-for-a-platform/).
- Contracts, events and lineage name your datasets and columns. Restrict who can read them as
  you would a schema catalog. Before publishing fingerprints, read
  [Fingerprint security](https://mlltx.github.io/Invaract/concepts/fingerprint-security/).
- Give a notification sink its credentials through the environment or your platform's secret
  store, not in a file that is checked in.
- Keep Spark and the JDK patched: they are yours, not part of the jar.

## How the project checks itself

- **Code:** every pull request is reviewed by static analysis, and fails on a new finding at
  High or above ([docs/SAST_SCAN.md](docs/SAST_SCAN.md)).
- **Dependencies:** each module's open-source components are scanned for known vulnerabilities,
  daily and when they change, against a checked-in baseline that records why each accepted
  finding is accepted ([docs/CVE_REMEDIATION.md](docs/CVE_REMEDIATION.md)). Some findings are in
  libraries bundled inside Spark itself, which only a Spark release can fix.
- Invaract has **not** had an independent security audit.
