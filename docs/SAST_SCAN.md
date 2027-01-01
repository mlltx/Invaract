# The SAST scan: security flaws in this repository's own code

`./dev/sast-scan` looks for the kind of flaw a scanner can see in the code written here: path traversal, unsafe
deserialization, weak cryptography, command and SQL injection, XML entity expansion, disabled TLS verification, and, in the
workflows, unpinned actions and shell injection through `${{ }}`. It is the
counterpart of the FOSS scan (docs/CVE_REMEDIATION.md, section 9), which asks the same of the open-source components the
build uses. CI runs it (`.github/workflows/sast-scan.yml`, called by `test.yml`, so the `summary` gate waits for it) on every
pull request and push, and daily on `main`.

## What it scans, and what it does not yet

| Code | Files | Scanned by |
|---|---:|---|
| Scala, main sources | 187 | Semgrep (source), SpotBugs with Find Security Bugs (the compiled classes of 9 modules) |
| GitHub Actions workflows, composite actions, Dependabot's configuration | 16 | zizmor, CodeQL |
| Python | 107 | CodeQL |
| TypeScript and JavaScript | 10 | CodeQL |
| Scala, tests | 287 | not scanned: test code |
| Shell | 20 | **not yet**: no shell scanner (phase 3) |

The report says this itself, from the tracked files and from which tools actually ran, so it cannot drift from the repository: a
language whose tool did not run says "not scanned". The Scala is the product, and CodeQL (which scans the rest) does not support
Scala, so before this scan none of the 112,000 lines of it had any static analysis.

## The tools, and why these

- **Semgrep** (Community Edition) reads the source. Its rules are GitLab's SAST rules for Scala (MIT-licensed, 87 rule files, mostly
  written for web applications), plus this repository's own in `.github/sast/semgrep/invaract.yml`. The own rules are what give
  real coverage of a library that runs inside Spark and Beam jobs: SnakeYAML parsing without `SafeConstructor` (this repository's
  convention, and it found four parses that do not follow it), Java deserialization, SQL built by string interpolation, disabled
  TLS verification, XML parser factories, process execution, and class loading by a computed name. Each has a test in
  `invaract.scala`; `./dev/sast-scan --test-rules` runs them, and CI does before scanning.
- **SpotBugs with Find Security Bugs** reads the compiled classes, which is where taint tracking across method calls lives. It
  reports a great deal that is not security (Scala's generated code trips naming and serialization patterns), so only the
  rules tagged as security are kept, and the report says how many others it left out. Find Security Bugs has had no release
  since April 2025; if a successor appears it replaces it in `.github/sast/tools.json`.

- **zizmor** audits the workflows, the composite actions and `dependabot.yml`: actions pinned to a tag instead of a commit, shell
  injection through `${{ }}` expressions, writes to `GITHUB_ENV`, credentials left in the checkout, `workflow_run` and
  `pull_request_target` triggers. It runs **offline**, so a local run and CI's give the same findings; the audits that need the
  GitHub API (known-vulnerable actions, impostor commits) are not run, and Dependabot covers part of that.
- **CodeQL** runs as a job of this workflow (not GitHub's default setup), for Python, TypeScript and JavaScript, and the workflows,
  with its default query suite. Its SARIF is read into the same report and also uploaded to GitHub's code scanning, so the
  Security tab shows it too. CodeQL does not read Scala, so it cannot replace Semgrep and SpotBugs. It runs in CI only (the
  CodeQL CLI is not part of `./dev/sast-scan`); locally the scan reports Python and TypeScript as "not scanned: CodeQL did not run".

**Turn GitHub's default CodeQL setup off** once this is merged (Settings, Code security, Code scanning): while it is on, GitHub
refuses the upload of an advanced configuration's results. The scan does not depend on the upload (the report reads the SARIF
directly), so until then the only symptom is an upload step that fails and is allowed to.

## Reading the report

On a pull request a **new** finding goes in the comment all the security scans share (`.github/scripts/scan_comment.py`), laid
out to read on a phone and updated in place, the findings that fail the scan opened; when no scan has anything new there is no
comment. The scan's own `target/sast/comment.md` also has the **known findings**, one collapsed entry per kind of flaw: what it
means, how to fix it (once, not 19 times), and every place it is, each a link that opens the code. The whole report, with the code around every
finding, is the job's summary and the `sast-report` artifact (`report.md`, `report.json`).

**Severity.** Semgrep rules carry their own (GitLab's `security-severity`, this repository's rules likewise). SpotBugs'
own level says how sure the tool is of the pattern, not how bad the flaw is (a harmless synchronization pattern is an "error"),
so a SpotBugs finding's severity is chosen by its kind in `sast_scan.py`: the injection and deserialization classes are High, a
few patterns Scala code produces everywhere (`IMPROPER_UNICODE`, `CRLF_INJECTION_LOGS`, `USO_UNSAFE_METHOD_SYNCHRONIZATION`) are
Low, the rest Medium or Low by the tool's level.

## The baseline, and what fails

`.github/sast/baseline.txt` lists every known finding, one per line, with a disposition: `untriaged`, `accepted: <why the risk
is acceptable, and what would end it>`, `false-positive: <why the tool is wrong here>`, or `fixing: <the change under way>`.

A finding is keyed by tool, rule, file and a hash of the flagged code, never its line number, so moving code does not make a
finding new and changing the flagged line does: a changed vulnerable line gets looked at again.

The scan **fails** on a new finding at or above the gate (**High**, `--fail-on`), and on a coverage problem. Lower new findings
are listed and do not fail, but are resolved in the same pull request all the same, Low included (CLAUDE.md, "Security Findings
Requirement"). A baseline entry nothing matches any more (the code was fixed or changed) is reported, not failed:
`./dev/sast-scan --update-baseline` removes it. The gate starts at High; lowering it to Medium is `--fail-on Medium` in
`dev/sast-scan`'s callers once the Medium findings have been triaged.

Working through it: take a finding, fix it or decide it is acceptable, then `--update-baseline` and replace `untriaged` on its
line with the reason. Commit both. Update the baseline from a scan of everything: with `--module`, the other modules' entries are removed.

## Why a clean result can be trusted

A scan that has silently stopped detecting anything looks exactly like a clean one, so the result is only accepted when:

- **Canaries.** Each tool must detect a known-bad file (`.github/sast/canaries`): Semgrep a weak digest and a Java
  deserialization, SpotBugs a path traversal in a class the scan compiles itself, zizmor an unpinned action and a template injection
  in a workflow-shaped file, CodeQL the path injections below. A missing detection is a coverage problem. Findings in the canaries are
  never reported as findings.
- **Every main Scala file was read.** Semgrep's list of files it analysed is compared with the tracked main sources. One it could not
  parse fails the scan unless it is in `.github/sast/coverage-exceptions.txt` with a reason, and an exception for a file that now
  parses fails too, so the list cannot go stale. Today there is one: `PortableCheck.scala` names a value `given`, which Semgrep's
  Scala grammar reads as the Scala 3 keyword (its classes are still analysed by SpotBugs).
- **Every workflow file was audited.** zizmor reports each file it audits, and the tracked workflows, composite actions and
  `dependabot.yml` are compared with that list. `--strict-collection` makes a file it cannot parse an error.
- **CodeQL produced results for every language it was asked to analyse**, and found its canary: a Python and a JavaScript file in
  `.github/sast/canaries` with a textbook path injection. Without the canary, "CodeQL ran and found nothing" and "CodeQL silently
  analysed nothing" would look the same. The CodeQL job turns off the two ways CodeQL narrows a pull request's analysis to the change
  (`CODEQL_ACTION_DIFF_INFORMED_QUERIES=false`: only alerts on changed lines are reported; `CODEQL_OVERLAY_DATABASE_MODE=none`:
  only changed files are re-analysed). With either on, the unchanged canaries were never reported and every pull request that left them alone failed this check.
- **Every module's classes were analysed.** A module with none compiled is a problem. `modules.json`'s `"sastBytecode": false`
  leaves out the four modules that are example, test-only or need another module's jar (`plugin`, `runner`,
  `notification-kafka`, `lineage-crosscheck`); their source is still scanned.

## Staying up to date

Pull requests scan with the tools pinned in `.github/sast/tools.json` (Semgrep, the GitLab rules' commit, SpotBugs, Find Security
Bugs), so a new release cannot fail an unrelated pull request. The daily run on `main` uses the newest of each
(`./dev/sast-scan --latest`) and fails on a new finding like any other run, so a new rule or detector surfaces without anyone
pushing; its report says how far the pins are behind. When the daily run is clean on newer tools, bump the pins. Every report
states the versions it ran with.

## Running it

```bash
./dev/sast-scan                      # report + gate; exit 0 passed, 1 failed, 2 could not run
./dev/sast-scan --update-baseline    # rewrite the baseline from this scan, keeping dispositions
./dev/sast-scan --no-build           # the modules are already compiled
./dev/sast-scan --module ir          # only this module's bytecode (the source scan always covers all of it)
./dev/sast-scan --latest             # the newest tools, as the daily run does
./dev/sast-scan --test-rules         # test this repository's Semgrep rules and stop
```

It needs Java (the JDK), sbt, Git and Python 3 with `venv`. The tools install under `~/.cache/invaract/sast` on the first run
(Semgrep from PyPI, GitLab's rules from a fetch of the pinned commit, SpotBugs through sbt); a full scan is about three minutes
once they are there. The output is `target/sast/report.md`, `report.json` and `comment.md`.

SpotBugs' jars are copied into that directory too, and its classpath names the copies: CI restores this directory (keyed by
`tools.json` and `sast_tools.py`) without sbt's own download cache, and a classpath naming the jars where sbt found them started
no JVM on a PR run that hit the cache (`spotbugs wrote no readable SARIF`, from an exit status the scan accepts). A cached
classpath with a jar missing is resolved again, and a SpotBugs run that writes no report now says what it printed.

## Adding a rule

Write it in `.github/sast/semgrep/invaract.yml` with an id that has no dots (the report uses what follows the last one), a
`security-severity` (Critical, High, Medium or Low) and a CWE in its `metadata`, and a test in `invaract.scala` (`// ruleid:` on
the line before code it must report, `// ok:` before code it must not). `./dev/sast-scan --test-rules` runs the tests. A rule that
reports on code already here adds its findings to the baseline in the same change (`--update-baseline`), each with a reason.

## Two patterns this repository settled in code

**Case conversion names its language.** `toLowerCase`/`toUpperCase` with no `Locale` follow the machine's default language, and in
Turkish `"I".toLowerCase` is a dotless `ı`: a contract's `INTEGER`, a location's `FILE:` scheme and a signature's `SIG=` parameter were
not recognised on such a machine, the last leaving the signature in a location that should have been scrubbed. Every call in the
engine now passes `Locale.ROOT`, `LocaleIndependenceTest`/`LocaleIndependenceSpec` run the names that matter under a Turkish default,
and the rule `invaract-locale-dependent-case` (Medium) reports a new call without one. SpotBugs' `IMPROPER_UNICODE` still reports
`equalsIgnoreCase` and a conversion compared with another string; neither depends on the machine's language, so those stay accepted.

**A log line is one line.** Text that can come from outside the job (a contract's id from a registry, an exception's message, a
step's name) goes through `LogText.oneLine` (`verification-core`), which writes out its line breaks so it cannot start a line that
reads as one Invaract logged. Output meant to take several lines (an inferred contract, a list of unknown settings) and events
already encoded as JSON do not, and those `CRLF_INJECTION_LOGS` findings stay accepted. SpotBugs reads one module at a time and
cannot see what a method in another module does, so `.github/sast/spotbugs-taint.txt` tells Find Security Bugs what `oneLine`
removes. Add a method there only when a test holds it to what the line says.

## Pinned actions

Every `uses:` in the workflows and composite actions names an action by the **commit** it was written against, with the version in a
trailing comment (`uses: actions/checkout@3d3c42e5... # v7`), not by a tag: a tag can be moved to different code after the fact, which
is how a compromised action reaches every repository that references it, and a commit cannot. zizmor rates a reference by tag as High,
so **a pull request that adds an action by tag fails the gate**. The fix is one command:

```bash
./dev/pin-actions             # pin every unpinned reference (git ls-remote resolves each tag to its commit)
./dev/pin-actions --check     # list what would change; exit 1 if anything would
```

Dependabot's github-actions updater reads the SHA and the comment together and bumps both (with a 7-day cooldown, so a release
published in the last week is not proposed yet); its configuration covers the composite actions under `.github/actions` as well as the
workflows. A reference the tool cannot resolve is an error, never a guess.

## What comes next

**Phase 3: depth and the rest.** Bandit on the Python (a first run: 44 findings, mostly Low) alongside CodeQL, ShellCheck and hadolint
for the shell and the Dockerfile, and a decision on running CodeQL's `security-extended` suite instead of the default. Each is another
reader of SARIF or JSON into the same findings, baseline and report; the gate, the canary and the coverage table apply to it unchanged.
