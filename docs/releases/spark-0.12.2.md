A job and a contract that work with 0.12.1 work with this version, unless the job deletes every row with a predicate such as
`WHERE 1 = 1` under a contract that forbids it (below). Download the jar, check it against its `.sha256`, and use it in place
of the 0.12.1 jar. New to Invaract? Follow
[Run Invaract on Your Spark Platform](https://mlltx.github.io/Invaract/getting-started/run-on-your-platform/), or, for many
jobs, [Roll Out Across Your Platform](https://mlltx.github.io/Invaract/getting-started/roll-out-across-your-platform/).

Verified on Spark 3.5.6, 3.5.7, 3.5.9 and 3.5.10, Scala 2.12. Spark 4 is not supported.

## New

- **Dry run checks your organizational policy.** Set `spark.invaract.orgPolicy` on a dry run, and each draft contract's
  `selfCheck` says whether the policy would refuse it, before anything is enforced. A dry run still never stops a job. If you
  already set a policy on dry runs, where it was ignored, some drafts that were `PASSED` are now `FAILED` with an
  `ORG_POLICY_VIOLATION`.
- **Spark 3.5.10 is verified**, so Invaract no longer warns about it, and `spark.invaract.requireVerifiedVersions=true`
  accepts it.
- **One call to install Invaract from code:** `.withExtensions(ContractEnforcementRule.install(_, rule))`. It replaces
  `.withExtensions(_.injectCheckRule(rule))`, which still works the same on Spark 3.5; the coming Spark 4 version needs the
  new call to check `CALL` statements.
- **Contract metadata is in the logged draft too.** `spark.invaract.contract.metadata.owner=...` only reached the drafts sent
  to a sink.

## Fixed

- **`forbid_unconditional_delete` let `DELETE FROM t WHERE 1 = 1` through.** A predicate that is true for every row now
  counts as no predicate, so the delete is refused with `RULE_UNCONDITIONAL_DELETE`.
- **A short stream's last report could be lost.** If a stream ended before Spark passed on its progress, the rows it wrote
  were never reported to your notification sink or OpenLineage. They now are.
- **Dry run's log keeps each finding on one line.** With no sink, a line break in a location, a policy's description or an
  error message could start a new log line that looked like Invaract's own. It is now written as `\n`.
