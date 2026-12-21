import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

import sast_scan as ss
import sast_tools as st


def finding(**kw):
    base = dict(tool="semgrep", rule="rule-a", title="A title", severity="Medium", path="m/src/main/scala/A.scala", line=3,
                end_line=3, message="Fix it.", cwe=["CWE-22"], references=[], snippet=[(3, "val x = 1")], code_hash="h1")
    base.update(kw)
    return ss.Finding(**base)


def git(cwd, *args):
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True,
                   env={**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                        "GIT_COMMITTER_EMAIL": "t@t"})


class Severities(unittest.TestCase):
    def test_levels(self):
        self.assertEqual([ss.severity_from_level(l) for l in ("error", "WARNING", "note", "info", "", None, "other")],
                         ["High", "Medium", "Low", "Low", "Low", "Low", "Low"])

    def test_the_rules_own_severity_wins_over_the_level(self):
        self.assertEqual(ss.normalise_severity("high", "INFO"), "High")
        self.assertEqual(ss.normalise_severity("Critical", "INFO"), "Critical")
        self.assertEqual(ss.normalise_severity("", "ERROR"), "High")
        self.assertEqual(ss.normalise_severity("nonsense", "WARNING"), "Medium")

    def test_rank_orders_known_severities_first(self):
        self.assertLess(ss.severity_rank("Critical"), ss.severity_rank("High"))
        self.assertLess(ss.severity_rank("Low"), ss.severity_rank("Unknown"))

    def test_spotbugs_severity_is_by_kind_of_flaw(self):
        self.assertEqual(ss.spotbugs_severity("IMPROPER_UNICODE", "error"), "Low")
        self.assertEqual(ss.spotbugs_severity("USO_UNSAFE_METHOD_SYNCHRONIZATION", "error"), "Low")
        for rule in ("SQL_INJECTION_SPARK", "COMMAND_INJECTION", "OBJECT_DESERIALIZATION", "XXE_DOCUMENT", "HARD_CODE_PASSWORD",
                     "SCRIPT_ENGINE_INJECTION", "SPEL_INJECTION", "TRUST_BOUNDARY_VIOLATION", "NULL_CIPHER"):
            self.assertEqual(ss.spotbugs_severity(rule, "note"), "High", rule)
        self.assertEqual(ss.spotbugs_severity("PATH_TRAVERSAL_IN", "warning"), "Medium")
        self.assertEqual(ss.spotbugs_severity("POTENTIAL_XML_INJECTION", "warning"), "Medium")
        self.assertEqual(ss.spotbugs_severity("POTENTIAL_XML_INJECTION", "note"), "Low")
        self.assertEqual(ss.spotbugs_severity("SOMETHING_NEW", "error"), "Medium")
        self.assertEqual(ss.spotbugs_severity("SOMETHING_NEW", "note"), "Low")

    def test_cwe_list(self):
        self.assertEqual(ss.cwe_list("CWE-22"), ["CWE-22"])
        self.assertEqual(ss.cwe_list(["CWE-22: Improper limitation", "CWE-22", "CWE-79"]), ["CWE-22", "CWE-79"])
        self.assertEqual(ss.cwe_list("see CWE-502 and CWE-15"), ["CWE-502"])
        self.assertEqual(ss.cwe_list(None), [])
        self.assertEqual(ss.cwe_list("no number"), [])

    def test_first_sentences(self):
        self.assertEqual(ss.first_sentences("  one\n two  "), "one two")
        # a long text is cut at the last full sentence when that keeps at least half of the limit, else at the limit
        long = "A" * 60 + ". " + "b" * 400
        self.assertEqual(ss.first_sentences(long, 100), "A" * 60 + ".")
        self.assertEqual(ss.first_sentences("x" * 700, 600), "x" * 600 + "…")
        self.assertTrue(ss.first_sentences("A" * 10 + ". " + "b" * 400, 100).endswith("…"))


class Keys(unittest.TestCase):
    def test_hash_ignores_whitespace_and_line_numbers_but_not_code(self):
        self.assertEqual(ss.code_hash(["  val x  =  1 "]), ss.code_hash(["val x = 1"]))
        self.assertNotEqual(ss.code_hash(["val x = 1"]), ss.code_hash(["val x = 2"]))
        self.assertEqual(len(ss.code_hash(["a"])), 10)

    def test_attach_code_reads_the_lines_and_context(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "a").mkdir()
            (root / "a" / "F.scala").write_text("\n".join(f"line{i}" for i in range(1, 11)))
            f = finding(path="a/F.scala", line=5, end_line=6)
            ss.attach_code(f, root)
            self.assertEqual([n for n, _ in f.snippet], [3, 4, 5, 6, 7, 8])
            self.assertEqual(f.code_hash, ss.code_hash(["line5", "line6"]))
            top = finding(path="a/F.scala", line=1, end_line=1)
            ss.attach_code(top, root)
            self.assertEqual([n for n, _ in top.snippet], [1, 2, 3])
            bottom = finding(path="a/F.scala", line=10, end_line=10)
            ss.attach_code(bottom, root)
            self.assertEqual([n for n, _ in bottom.snippet], [8, 9, 10])

    def test_a_missing_file_still_gets_a_key(self):
        f = finding(path="gone/F.scala")
        ss.attach_code(f, Path("/nonexistent-root"))
        self.assertEqual((f.snippet, f.code_hash), ([], "nocode"))

    def test_keys_are_tool_rule_path_hash_and_a_repeat_gets_a_number(self):
        a, b, c = finding(line=3), finding(line=9), finding(line=5, rule="rule-b")
        ss.assign_keys([b, a, c])
        self.assertEqual(a.key, "semgrep/rule-a m/src/main/scala/A.scala h1")
        self.assertEqual(b.key, a.key + "#2")
        self.assertEqual(c.key, "semgrep/rule-b m/src/main/scala/A.scala h1")

    def test_sort_puts_the_worst_first_then_by_place(self):
        low, high, med2, med1 = (finding(severity="Low"), finding(severity="High"), finding(severity="Medium", path="z"),
                                 finding(severity="Medium", path="a"))
        self.assertEqual(sorted([low, med2, high, med1], key=ss.sort_key), [high, med1, med2, low])

    def test_properties_and_json(self):
        f = finding()
        self.assertEqual((f.rule_ref, f.where), ("semgrep/rule-a", "m/src/main/scala/A.scala:3"))
        self.assertEqual(f.to_json()["snippet"], [[3, "val x = 1"]])


SEMGREP_JSON = {
    "results": [
        {"check_id": "tmp.rules.scala.inject.scala_inject_rule-PathTraversalIn", "path": "m/src/main/scala/A.scala",
         "start": {"line": 2}, "end": {"line": 2},
         "extra": {"message": "A file is opened.\nBad.", "severity": "ERROR",
                   "metadata": {"cwe": "CWE-22", "security-severity": "Medium", "shortDescription": "Path traversal",
                                "references": "https://example.test/a"}}},
        {"check_id": "invaract-x", "path": "m/src/main/scala/A.scala", "start": {"line": 1}, "end": {"line": 2},
         "extra": {"message": "m", "severity": "WARNING", "metadata": {"cwe": ["CWE-502: x"], "references": ["r1", "r2"]}}},
    ],
    "errors": [], "paths": {"scanned": ["m/src/main/scala/A.scala"]},
}


class ReadingSemgrep(unittest.TestCase):
    def test_results_become_findings(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "m/src/main/scala").mkdir(parents=True)
            (root / "m/src/main/scala/A.scala").write_text("one\ntwo\nthree\n")
            first, second = ss.findings_from_semgrep(SEMGREP_JSON, root)
            self.assertEqual((first.rule, first.title, first.severity, first.cwe), ("scala_inject_rule-PathTraversalIn", "Path traversal", "Medium", ["CWE-22"]))
            self.assertEqual((first.line, first.end_line, first.message, first.references), (2, 2, "A file is opened. Bad.", ["https://example.test/a"]))
            self.assertEqual(first.code_hash, ss.code_hash(["two"]))
            self.assertEqual((second.rule, second.title, second.severity, second.cwe, second.references),
                             ("invaract-x", "invaract-x", "Medium", ["CWE-502"], ["r1", "r2"]))
            self.assertEqual(second.code_hash, ss.code_hash(["one", "two"]))


def sarif(results, core_rules=(), plugin_rules=()):
    return {"runs": [{"tool": {"driver": {"rules": list(core_rules)},
                               "extensions": [{"name": "com.h3xstream.findsecbugs", "rules": list(plugin_rules)}]},
                      "results": results}]}


def result(rule, uri="com/x/A.scala", line=7, level="warning"):
    return {"ruleId": rule, "level": level, "locations": [{"physicalLocation": {"artifactLocation": {"uri": uri}, "region": {"startLine": line}}}]}


class ReadingSpotBugs(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "m/src/main/scala/com/x").mkdir(parents=True)
        (self.root / "m/src/main/scala/com/x/A.scala").write_text("\n".join(f"l{i}" for i in range(1, 12)))
        self.tracked = ["m/src/main/scala/com/x/A.scala"]

    def tearDown(self):
        self.tmp.cleanup()

    def test_only_security_rules_are_findings_and_the_rest_are_counted(self):
        core = [{"id": "PATH_TRAVERSAL_IN", "properties": {"tags": ["SECURITY"]}, "helpUri": "https://h/PATH",
                 "shortDescription": {"text": "Path traversal (read)"}, "fullDescription": {"text": "Reads a file. See CWE-22: x"}},
                {"id": "NM_METHOD_NAMING_CONVENTION", "properties": {"tags": ["BAD_PRACTICE"]}}]
        plugin = [{"id": "SQL_INJECTION_SPARK", "shortDescription": {"text": "SQL"}, "fullDescription": {"text": "CWE-89 here"}}]
        data = sarif([result("PATH_TRAVERSAL_IN"), result("NM_METHOD_NAMING_CONVENTION"), result("NM_METHOD_NAMING_CONVENTION"),
                      result("SQL_INJECTION_SPARK", line=9, level="note")], core, plugin)
        found, skipped = ss.findings_from_spotbugs(data, "m", self.root, self.tracked)
        self.assertEqual(skipped, 2)
        by = {f.rule: f for f in found}
        path = by["PATH_TRAVERSAL_IN"]
        self.assertEqual((path.tool, path.severity, path.path, path.line, path.cwe), ("spotbugs", "Medium", self.tracked[0], 7, ["CWE-22"]))
        self.assertEqual((path.title, path.references), ("Path traversal (read)", ["https://h/PATH"]))
        self.assertIn("fixed base directory", path.message)
        sql = by["SQL_INJECTION_SPARK"]
        self.assertEqual((sql.severity, sql.line, sql.cwe), ("High", 9, ["CWE-89"]))
        self.assertEqual(sql.references, ["https://find-sec-bugs.github.io/bugs.htm#SQL_INJECTION_SPARK"])
        self.assertEqual(path.code_hash, ss.code_hash(["l7"]))

    def test_the_same_pattern_on_one_line_is_one_finding(self):
        core = [{"id": "IMPROPER_UNICODE", "properties": {"tags": ["SECURITY"]}}]
        found, _ = ss.findings_from_spotbugs(sarif([result("IMPROPER_UNICODE"), result("IMPROPER_UNICODE"),
                                                   result("IMPROPER_UNICODE", line=8)], core), "m", self.root, self.tracked)
        self.assertEqual([f.line for f in found], [7, 8])

    def test_an_unknown_rule_is_not_security_and_a_missing_location_defaults(self):
        found, skipped = ss.findings_from_spotbugs(sarif([{"ruleId": "UNKNOWN", "level": "note"}]), "m", self.root, self.tracked)
        self.assertEqual((found, skipped), ([], 1))
        plugin = [{"id": "X_RULE", "shortDescription": {"text": "x"}}]
        found, _ = ss.findings_from_spotbugs(sarif([{"ruleId": "X_RULE", "level": "error"}], (), plugin), "m", self.root, self.tracked)
        self.assertEqual((found[0].line, found[0].path), (1, "m/"))

    def test_locating_the_source_file(self):
        tracked = ["m/src/main/scala/com/x/A.scala", "m/other/B.scala", "n/src/main/scala/com/x/A.scala"]
        self.assertEqual(ss.locate_source(self.root, "m", "com/x/A.scala", tracked), "m/src/main/scala/com/x/A.scala")
        self.assertEqual(ss.locate_source(self.root, "m", "B.scala", tracked), "m/other/B.scala")
        self.assertEqual(ss.locate_source(self.root, "m", "Z.scala", tracked), "m/Z.scala")

    def test_advice_falls_back_to_the_tools_description(self):
        self.assertEqual(ss.spotbugs_advice({"fullDescription": {"text": "Plain. Vulnerable Code: x = 1"}}, "NEW_RULE"), "Plain.")
        self.assertEqual(ss.spotbugs_advice({"shortDescription": {"text": "Short"}}, "NEW_RULE"), "Short")
        self.assertEqual(ss.spotbugs_advice({}, "NEW_RULE"), "")
        self.assertIn("Locale.ROOT", ss.spotbugs_advice({}, "IMPROPER_UNICODE"))
        self.assertTrue(ss.is_security_rule({}, True))
        self.assertTrue(ss.is_security_rule({"properties": {"tags": ["security"]}}, False))
        self.assertFalse(ss.is_security_rule({"properties": {"tags": ["PERFORMANCE"]}}, False))


class Baseline(unittest.TestCase):
    def test_parse_render_and_apply(self):
        text = "# c\n\nsemgrep/a p/F.scala h1 | accepted: why\nsemgrep/b p/G.scala h2\nspotbugs/c p/H.scala h3 | untriaged\n"
        base = ss.parse_baseline(text)
        self.assertEqual(base, {"semgrep/a p/F.scala h1": "accepted: why", "semgrep/b p/G.scala h2": "untriaged",
                                "spotbugs/c p/H.scala h3": "untriaged"})
        with self.assertRaises(ss.ScanError):
            ss.parse_baseline("two tokens | x\n")
        a, new = finding(rule="a", path="p/F.scala", code_hash="h1"), finding(rule="z", path="p/N.scala", code_hash="h9")
        ss.assign_keys([a, new])
        stale = ss.apply_baseline([a, new], base)
        self.assertEqual((a.status, a.disposition, new.status, new.disposition), ("known", "accepted: why", "new", ""))
        self.assertEqual(stale, ["semgrep/b p/G.scala h2", "spotbugs/c p/H.scala h3"])
        rendered = ss.render_baseline([a, new], base)
        self.assertIn("semgrep/a p/F.scala h1 | accepted: why", rendered)
        self.assertIn("semgrep/z p/N.scala h9 | untriaged", rendered)
        self.assertNotIn("semgrep/b", rendered)
        self.assertEqual(ss.parse_baseline(rendered)["semgrep/a p/F.scala h1"], "accepted: why")

    def test_exceptions(self):
        self.assertEqual(ss.parse_exceptions("# c\n\na/F.scala | why not\n"), {"a/F.scala": "why not"})
        with self.assertRaises(ss.ScanError):
            ss.parse_exceptions("a/F.scala\n")
        with self.assertRaises(ss.ScanError):
            ss.parse_exceptions("a/F.scala |  \n")


class Decide(unittest.TestCase):
    def test_gate(self):
        new_high, new_med, known_high = finding(severity="High"), finding(severity="Medium"), finding(severity="High", status="known")
        v = ss.decide([new_high, new_med, known_high], "High", [])
        self.assertEqual((v.passed, v.gating), (False, [new_high]))
        self.assertIn("1 new finding at High or above", v.reasons[0])
        self.assertTrue(ss.decide([new_med, known_high], "High", []).passed)
        self.assertFalse(ss.decide([new_med], "Medium", []).passed)
        self.assertTrue(ss.decide([finding(severity="Low")], "Medium", []).passed)

    def test_a_coverage_problem_fails_even_with_no_findings(self):
        v = ss.decide([], "High", ["canary missing"])
        self.assertEqual((v.passed, v.reasons), (False, ["canary missing"]))
        self.assertFalse(ss.decide([finding(severity="Critical")], "High", []).passed)


class Coverage(unittest.TestCase):
    TRACKED = ["a/src/main/scala/F.scala", "a/src/main/scala/G.scala", "a/src/test/scala/T.scala", ".github/sast/canaries/Canary.scala",
               "x.py", "web/p.tsx", ".github/workflows/t.yml", "dev/build", "README.md"]

    def test_languages_each_file_counted_once(self):
        table = {n: (c, how) for n, c, how in ss.language_table(self.TRACKED)}
        self.assertEqual(table["Scala (main sources)"], (2, "Semgrep, SpotBugs"))
        self.assertEqual(table["Scala (tests)"][0], 1)
        self.assertEqual([table[k][0] for k in ("Python", "TypeScript and JavaScript", "GitHub Actions workflows", "Shell")], [1, 1, 1, 1])
        self.assertEqual(table["Python"][1], "CodeQL")
        self.assertEqual(table["GitHub Actions workflows"][1], "zizmor, CodeQL")
        self.assertNotIn("README", str(table))
        self.assertEqual(ss.main_scala(self.TRACKED), ["a/src/main/scala/F.scala", "a/src/main/scala/G.scala"])

    def semgrep(self, scanned, errors=()):
        return {"paths": {"scanned": scanned}, "errors": [{"path": p, "message": f"Syntax error at {p}\nmore"} for p in errors]}

    def test_everything_parsed_is_clean(self):
        self.assertEqual(ss.check_source_coverage(self.semgrep(ss.main_scala(self.TRACKED)), self.TRACKED, {}), [])

    def test_an_unparsed_file_without_an_exception_is_a_problem(self):
        problems = ss.check_source_coverage(self.semgrep(["a/src/main/scala/F.scala"], ["a/src/main/scala/G.scala"]), self.TRACKED, {})
        self.assertEqual(len(problems), 1)
        self.assertIn("did not analyse a/src/main/scala/G.scala (Syntax error", problems[0])
        self.assertIn("coverage-exceptions.txt", problems[0])

    def test_a_file_that_was_never_scanned_is_a_problem(self):
        problems = ss.check_source_coverage(self.semgrep(["a/src/main/scala/F.scala"]), self.TRACKED, {})
        self.assertIn("(not scanned)", problems[0])

    def test_an_exception_covers_it_and_a_stale_one_is_a_problem(self):
        both = ss.main_scala(self.TRACKED)
        parsed_err = self.semgrep(both, ["a/src/main/scala/G.scala"])
        self.assertEqual(ss.check_source_coverage(parsed_err, self.TRACKED, {"a/src/main/scala/G.scala": "why"}), [])
        stale = ss.check_source_coverage(self.semgrep(both), self.TRACKED, {"a/src/main/scala/G.scala": "why"})
        self.assertEqual(len(stale), 1)
        self.assertIn("is stale: the file is parsed now", stale[0])
        gone = ss.check_source_coverage(self.semgrep(both), self.TRACKED, {"a/Other.scala": "why"})
        self.assertIn("is stale: the file is not a main Scala source", gone[0])

    def test_canary(self):
        self.assertEqual(ss.check_canary({"x", "y"}, ["x"], "Semgrep"), [])
        missing = ss.check_canary({"x"}, ["x", "y", "z"], "Semgrep")
        self.assertEqual(len(missing), 1)
        self.assertIn("y, z not reported", missing[0])
        self.assertIn("Semgrep canary was not detected", missing[0])


class Rendering(unittest.TestCase):
    def report(self, problems=(), **kw):
        r = {"scanned": "2026-12-20 09:00 UTC", "tools": {"Semgrep": "1.2", "SpotBugs": "4.1"}, "floating": False, "behind": [],
             "failOn": "High", "coverage": {"languages": [("Scala (main sources)", 2, "Semgrep"), ("Python", 5, "not yet scanned")],
                                            "checks": ["Semgrep parsed 2 files."], "problems": list(problems), "summary": "2 files · canaries ✓"}}
        r.update(kw)
        return r

    def known(self, **kw):
        return finding(status="known", disposition="untriaged", **kw)

    def tearDown(self):
        ss.BLOB_BASE = ""

    def test_comment_passed(self):
        fs = [self.known(), self.known(line=9, code_hash="h2"), self.known(rule="rule-b", severity="Low", tool="spotbugs", title="B")]
        text = ss.render_comment(self.report(), fs, [], ss.decide(fs, "High", []), "https://run")
        self.assertTrue(text.startswith(ss.COMMENT_MARKER + "\n## ✅ SAST scan"))
        self.assertIn("No new finding at High or above.", text)
        self.assertIn("### Known findings: 3", text)
        self.assertIn("3 still untriaged", text)
        self.assertIn("2 places · Semgrep", text)
        self.assertIn("**Not scanned yet:** Python 5: not yet scanned.", text)
        self.assertIn("[Full report: every finding and how to fix it](https://run)", text)
        self.assertIn("canaries ✓ · Semgrep 1.2", text)

    def test_comment_with_a_gating_finding_opens_it(self):
        new = finding(severity="High", rule="rule-h", title="Bad", status="new")
        v = ss.decide([new], "High", [])
        text = ss.render_comment(self.report(), [new], [], v, None)
        self.assertIn("## ❌ SAST scan", text)
        self.assertIn("**1 new finding** at High or above", text)
        self.assertIn("<details open>", text)
        self.assertIn("```\n>3 val x = 1\n```", text)
        self.assertNotIn("Full report", text)

    def test_a_new_finding_below_the_gate_is_listed_closed_and_does_not_fail(self):
        new = finding(severity="Medium", status="new")
        v = ss.decide([new], "High", [])
        text = ss.render_comment(self.report(), [new], [], v, None)
        self.assertIn("## ✅ SAST scan", text)
        self.assertIn("### New (1)", text)
        self.assertNotIn("<details open>", text)

    def test_comment_with_coverage_problems_says_it_cannot_be_trusted(self):
        text = ss.render_comment(self.report(["canary gone"]), [], [], ss.decide([], "High", ["canary gone"]), None)
        self.assertIn("coverage checks failed", text)
        self.assertIn("- canary gone", text)
        self.assertNotIn("### Known findings: 0\n\n🟡", text)

    def test_stale_entries_are_reported(self):
        text = ss.render_comment(self.report(), [], ["semgrep/a p h"], ss.decide([], "High", []), None)
        self.assertIn("Baseline entries nothing matches (1)", text)
        md = ss.render_markdown(self.report(), [], ["semgrep/a p h"], ss.decide([], "High", []))
        self.assertIn("- `semgrep/a p h`", md)

    def test_links_to_the_code(self):
        ss.BLOB_BASE = "https://github.com/o/r/blob/abc"
        f = self.known()
        self.assertEqual(ss.where_link(f), "[m/src/main/scala/A.scala:3](https://github.com/o/r/blob/abc/m/src/main/scala/A.scala#L3)")
        self.assertIn("Open it: [m/src", "\n".join(ss.finding_details(f)))
        ss.BLOB_BASE = ""
        self.assertEqual(ss.where_link(f), "`m/src/main/scala/A.scala:3`")
        self.assertNotIn("Open it", "\n".join(ss.finding_details(f)))

    def test_groups_are_worst_first_then_biggest_and_capped(self):
        many = [self.known(line=i, code_hash=f"h{i}") for i in range(1, ss.GROUP_LIMIT + 6)]
        lows = [self.known(rule="rule-low", severity="Low", line=i, code_hash=f"l{i}") for i in range(1, 60)]
        high = [self.known(rule="rule-high", severity="High")]
        groups = ss.grouped(many + lows + high)
        self.assertEqual([g[0].rule for g in groups], ["rule-high", "rule-a", "rule-low"])
        text = "\n".join(ss.group_details(groups[1]))
        self.assertEqual(text.count("\n- ["), 0)
        self.assertIn(f"- … and {5} more in the full report", text)
        self.assertEqual(sum(1 for l in text.splitlines() if l.startswith("- `")), ss.GROUP_LIMIT)

    def test_accepted_dispositions_show_their_kind(self):
        f = finding(status="known", disposition="accepted: because")
        self.assertIn("· accepted", "\n".join(ss.group_details([f])))
        self.assertIn("**Baseline:** accepted: because", "\n".join(ss.finding_details(f)))

    def test_a_huge_comment_keeps_its_ending_and_drops_only_whole_kinds(self):
        fs = [self.known(rule=f"rule-{i:03}", line=j, code_hash=f"h{i}-{j}", title="T" * 60, message="m" * 500)
              for i in range(300) for j in range(1, 30)]
        text = ss.render_comment(self.report(), fs, [], ss.decide(fs, "High", []), "https://run")
        self.assertLessEqual(len(text), ss.COMMENT_LIMIT)
        self.assertIn("more kinds of finding in the full report", text)
        self.assertIn("[Full report: every finding and how to fix it](https://run)", text)
        self.assertIn("**Not scanned yet:**", text)
        self.assertTrue(text.rstrip().endswith("</sub>"))
        self.assertEqual(text.count("<details>"), text.count("</details>"))

    def test_a_small_comment_drops_nothing(self):
        fs = [self.known(rule=f"rule-{i}", code_hash=f"h{i}") for i in range(5)]
        text = ss.render_comment(self.report(), fs, [], ss.decide(fs, "High", []), None)
        self.assertEqual(text.count("<details>"), 5)
        self.assertNotIn("more kind", text)

    def test_many_new_findings_are_listed_worst_first_up_to_half_the_comment(self):
        fs = [finding(status="new", severity="High" if i == 0 else "Medium", rule=f"rule-{i:03}", line=i + 1, code_hash=f"n{i}",
                      message="m" * 800) for i in range(400)]
        text = ss.render_comment(self.report(), fs, [], ss.decide(fs, "High", []), "https://run")
        self.assertLessEqual(len(text), ss.COMMENT_LIMIT)
        self.assertIn("more new findings in the full report", text)
        self.assertLess(text.index("rule-000"), text.index("rule-001"))
        self.assertIn("[Full report", text)

    def test_markdown_report(self):
        fs = [finding(status="new", severity="High"), self.known()]
        v = ss.decide(fs, "High", [])
        md = ss.render_markdown(self.report(floating=True, behind=["semgrep 1 → 2"]), fs, [], v)
        self.assertIn("# SAST scan: FAILED", md)
        self.assertIn("**Fails because:** 1 new finding at High or above", md)
        self.assertIn("the newest of each, not the pinned releases", md)
        self.assertIn("Pinned tools behind the newest:** semgrep 1 → 2", md)
        self.assertIn("| Scala (main sources) | 2 | Semgrep |", md)
        self.assertIn("## New (1)", md)
        self.assertIn("## Known (1)", md)
        self.assertIn("- **Problem:**", ss.render_markdown(self.report(["p"]), [], [], ss.decide([], "High", ["p"])))

    def test_console(self):
        fs = [finding(status="new", severity="High"), self.known(line=8, code_hash="z")]
        text = ss.render_console(self.report(), fs, ["k"], ss.decide(fs, "High", []))
        self.assertIn("SAST scan: FAILED", text)
        self.assertIn("NEW High", text)
        self.assertIn("STALE (remove from baseline): k", text)
        self.assertIn("SAST scan: PASSED", ss.render_console(self.report(), [], [], ss.decide([], "High", [])))


FAKE_SEMGREP = r'''#!__PY__
import json, os, sys
args = sys.argv[1:]
target = args[args.index("--include") + 2:]
if os.environ.get("FAKE_FAIL"):
    sys.stderr.write("boom"); sys.exit(2)
if any("canaries" in t for t in target):
    rules = ["tmp.scala_crypto_rule-WeakMessageDigest", "invaract-java-deserialization"]
    if os.environ.get("FAKE_NO_CANARY"):
        rules = rules[:1]
    results = [{"check_id": r, "path": "c", "start": {"line": 1}, "end": {"line": 1}, "extra": {"message": "m", "severity": "ERROR", "metadata": {}}} for r in rules]
    print(json.dumps({"results": results, "errors": [], "paths": {"scanned": []}})); sys.exit(1)
scanned = ["m/src/main/scala/A.scala", "h/src/main/scala/C.scala"] + ([] if os.environ.get("FAKE_MISS") else ["m/src/main/scala/B.scala"])
results = [{"check_id": "x.invaract-java-deserialization", "path": "m/src/main/scala/A.scala", "start": {"line": 2}, "end": {"line": 2},
            "extra": {"message": "No.", "severity": "ERROR", "metadata": {"security-severity": os.environ.get("FAKE_SEVERITY", "High"), "cwe": "CWE-502"}}}]
print(json.dumps({"results": results, "errors": [], "paths": {"scanned": scanned}})); sys.exit(1)
'''

FAKE_JAVA = r'''#!__PY__
import json, os, sys
a = sys.argv[1:]
out = a[a.index("-output") + 1]
classes = a[-1]
if os.environ.get("FAKE_JAVA_FAIL"):
    sys.exit(3)
if os.path.exists(os.path.join(classes, "Canary.class")):
    results = [] if os.environ.get("FAKE_NO_BYTECODE_CANARY") else [{"ruleId": "PATH_TRAVERSAL_IN", "level": "warning"}]
else:
    results = [{"ruleId": "PATH_TRAVERSAL_IN", "level": "warning", "locations": [{"physicalLocation": {"artifactLocation": {"uri": "A.scala"}, "region": {"startLine": 3}}}]},
               {"ruleId": "NM_METHOD_NAMING_CONVENTION", "level": "note"}]
rules = [{"id": "PATH_TRAVERSAL_IN", "properties": {"tags": ["SECURITY"]}, "shortDescription": {"text": "Path traversal"}},
         {"id": "NM_METHOD_NAMING_CONVENTION", "properties": {"tags": ["BAD_PRACTICE"]}}]
if os.environ.get("FAKE_JAVA_NO_OUTPUT"):
    sys.stderr.write("Error: Could not find or load main class edu.umd.cs.findbugs.FindBugs2\\n")
    sys.exit(1)
else:
    open(out, "w").write(json.dumps({"runs": [{"tool": {"driver": {"rules": rules}}, "results": results}]}))
'''

FAKE_JAVAC = r'''#!__PY__
import os, sys
a = sys.argv[1:]
open(os.path.join(a[a.index("-d") + 1], "Canary.class"), "w").write("x")
'''


class EndToEnd(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.env = dict(os.environ)
        for k in list(os.environ):
            if k.startswith("FAKE_") or k in ("GITHUB_STEP_SUMMARY", "GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_SHA"):
                os.environ.pop(k)
        (self.root / "modules.json").write_text(json.dumps({"modules": [{"name": "m"}, {"name": "h", "sastBytecode": False}]}))
        src = self.root / "m" / "src" / "main" / "scala"
        src.mkdir(parents=True)
        (src / "A.scala").write_text("one\ntwo\nthree\n")
        (src / "B.scala").write_text("b\n")
        (self.root / "m" / "target" / "scala-2.12" / "classes").mkdir(parents=True)
        (self.root / "m" / "target" / "scala-2.12" / "classes" / "A.class").write_text("x")
        (self.root / "h" / "src" / "main" / "scala").mkdir(parents=True)
        (self.root / "h" / "src" / "main" / "scala" / "C.scala").write_text("c\n")
        (self.root / ".github" / "sast" / "canaries").mkdir(parents=True)
        (self.root / ".github" / "sast" / "canaries" / "Canary.java").write_text("class Canary {}\n")
        (self.root / ".github" / "sast" / "semgrep").mkdir()
        (self.root / ".github" / "sast" / "semgrep" / "invaract.yml").write_text("rules: []\n")
        (self.root / "rules" / "scala").mkdir(parents=True)
        (self.root / "rules" / "scala" / "rule-x.yml").write_text("rules: []\n")
        git(self.root, "init", "-q")
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "base")
        for name, body in (("semgrep", FAKE_SEMGREP), ("java", FAKE_JAVA), ("javac", FAKE_JAVAC)):
            p = self.root / f"fake-{name}"
            p.write_text(body.replace("#!__PY__", "#!" + sys.executable))
            p.chmod(0o755)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self.env)
        self.tmp.cleanup()

    def go(self, *extra, bytecode=True):
        args = ["--root", str(self.root), "--semgrep", str(self.root / "fake-semgrep"), "--gitlab-rules", str(self.root / "rules"),
                "--sbt", "", "--versions", json.dumps({"Semgrep": "1.0"}), *extra]
        if bytecode:
            args += ["--spotbugs-classpath", "cp", "--findsecbugs", "fsb.jar", "--java", str(self.root / "fake-java"),
                     "--javac", str(self.root / "fake-javac")]
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = ss.main(args)
        report = self.root / "target" / "sast" / "report.json"
        return code, out.getvalue() + err.getvalue(), json.loads(report.read_text()) if report.is_file() else None

    def test_a_new_high_finding_fails_and_everything_is_written(self):
        code, text, report = self.go()
        self.assertEqual(code, 1, text)
        by = {(f["tool"], f["rule"]): f for f in report["findings"]}
        self.assertEqual(set(by), {("semgrep", "invaract-java-deserialization"), ("spotbugs", "PATH_TRAVERSAL_IN")})
        self.assertEqual(by[("semgrep", "invaract-java-deserialization")]["severity"], "High")
        self.assertEqual(by[("spotbugs", "PATH_TRAVERSAL_IN")]["path"], "m/src/main/scala/A.scala")
        self.assertEqual(report["coverage"]["problems"], [])
        self.assertIn("canaries ✓", report["coverage"]["summary"])
        out = self.root / "target" / "sast"
        for name in ("report.md", "comment.md", "report.json"):
            self.assertTrue((out / name).is_file(), name)
        self.assertTrue((out / "spotbugs-m.sarif").is_file())
        self.assertFalse((out / "spotbugs-h.sarif").exists())
        self.assertIn("SAST scan: FAILED", text)
        self.assertTrue((out / "comment.md").read_text().startswith(ss.COMMENT_MARKER))
        self.assertIn("analysed the classes of 1 modules (m)", " ".join(report["coverage"]["checks"]))

    def test_update_baseline_records_and_then_it_passes(self):
        code, text, _ = self.go("--update-baseline")
        self.assertEqual(code, 0, text)
        baseline = (self.root / ".github" / "sast" / "baseline.txt").read_text()
        self.assertEqual(sum(1 for l in baseline.splitlines() if l and not l.startswith("#")), 2)
        self.assertIn("untriaged", baseline)
        code, text, report = self.go()
        self.assertEqual(code, 0, text)
        self.assertEqual({f["status"] for f in report["findings"]}, {"known"})

    def test_a_finding_below_the_gate_is_new_but_passes(self):
        os.environ["FAKE_SEVERITY"] = "Medium"
        (self.root / ".github" / "sast" / "baseline.txt").write_text("spotbugs/PATH_TRAVERSAL_IN m/src/main/scala/A.scala " +
                                                                    ss.code_hash(["three"]) + " | accepted: x\n")
        code, text, report = self.go()
        self.assertEqual(code, 0, text)
        self.assertEqual({f["status"] for f in report["findings"]}, {"new", "known"})

    def test_a_fixed_finding_leaves_a_stale_entry_which_is_reported_not_failed(self):
        (self.root / ".github" / "sast" / "baseline.txt").write_text("semgrep/gone m/src/main/scala/A.scala abc | untriaged\n")
        os.environ["FAKE_SEVERITY"] = "Low"
        code, text, report = self.go()
        self.assertEqual(code, 0, text)
        self.assertEqual(report["stale"], ["semgrep/gone m/src/main/scala/A.scala abc"])
        self.assertIn("STALE", text)

    def test_a_missing_canary_fails_the_scan(self):
        os.environ["FAKE_NO_CANARY"] = "1"
        code, text, report = self.go("--update-baseline")
        self.assertEqual(code, 1, text)
        self.assertTrue(any("Semgrep canary was not detected" in p for p in report["coverage"]["problems"]))
        self.assertIn("✗", report["coverage"]["summary"])

    def test_a_missing_bytecode_canary_fails_the_scan(self):
        os.environ["FAKE_NO_BYTECODE_CANARY"] = "1"
        code, _, report = self.go("--update-baseline")
        self.assertEqual(code, 1)
        self.assertTrue(any("SpotBugs canary was not detected" in p for p in report["coverage"]["problems"]))

    def test_a_file_semgrep_missed_fails_unless_excepted(self):
        os.environ["FAKE_MISS"] = "1"
        code, _, report = self.go("--update-baseline")
        self.assertEqual(code, 1)
        self.assertTrue(any("did not analyse m/src/main/scala/B.scala" in p for p in report["coverage"]["problems"]))
        (self.root / ".github" / "sast" / "coverage-exceptions.txt").write_text("m/src/main/scala/B.scala | the grammar\n")
        code, _, report = self.go()
        self.assertEqual(code, 0)
        self.assertIn("`m/src/main/scala/B.scala`", " ".join(report["coverage"]["checks"]))

    def test_a_module_with_no_classes_is_a_problem(self):
        os.remove(self.root / "m" / "target" / "scala-2.12" / "classes" / "A.class")
        code, _, report = self.go("--update-baseline")
        self.assertEqual(code, 1)
        self.assertTrue(any("m has no compiled classes" in p for p in report["coverage"]["problems"]))

    def test_one_module_can_be_chosen(self):
        code, _, report = self.go("--update-baseline", "--module", "m")
        self.assertEqual(code, 0)
        self.assertIn("analysed the classes of 1 modules (m)", " ".join(report["coverage"]["checks"]))

    def test_without_spotbugs_only_the_source_is_scanned(self):
        code, _, report = self.go("--update-baseline", bytecode=False)
        self.assertEqual(code, 0)
        self.assertEqual({f["tool"] for f in report["findings"]}, {"semgrep"})
        self.assertFalse(any("SpotBugs" in c for c in report["coverage"]["checks"]))

    def test_no_canary_flag_skips_them(self):
        os.environ["FAKE_NO_CANARY"] = "1"
        code, _, report = self.go("--update-baseline", "--no-canary")
        self.assertEqual(code, 0)
        self.assertIn("✗", report["coverage"]["summary"])  # not run, so not claimed

    def test_the_tools_failing_is_could_not_run(self):
        os.environ["FAKE_FAIL"] = "1"
        code, text, _ = self.go()
        self.assertEqual(code, 2)
        self.assertIn("could not run: semgrep failed (exit 2)", text)
        del os.environ["FAKE_FAIL"]
        os.environ["FAKE_JAVA_FAIL"] = "1"
        code, text, _ = self.go()
        self.assertEqual(code, 2)
        self.assertIn("spotbugs failed", text)
        del os.environ["FAKE_JAVA_FAIL"]
        os.environ["FAKE_JAVA_NO_OUTPUT"] = "1"
        code, text, _ = self.go()
        self.assertEqual(code, 2)
        self.assertIn("wrote no readable SARIF", text)
        self.assertIn("it printed: Error: Could not find or load main class", text)

    def test_spotbugs_without_its_plugin_is_refused(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            ss.main(["--root", str(self.root), "--semgrep", "s", "--gitlab-rules", "r", "--spotbugs-classpath", "cp"])

    def test_ci_writes_the_job_summary_and_links_the_code(self):
        os.environ.update({"GITHUB_STEP_SUMMARY": str(self.root / "summary.md"), "GITHUB_SERVER_URL": "https://github.com",
                           "GITHUB_REPOSITORY": "o/r", "GITHUB_SHA": "abc"})
        self.go("--update-baseline", "--run-url", "https://run")
        self.assertIn("# SAST scan: PASSED", (self.root / "summary.md").read_text())
        comment = (self.root / "target" / "sast" / "comment.md").read_text()
        self.assertIn("https://github.com/o/r/blob/abc/m/src/main/scala/A.scala#L2", comment)
        self.assertIn("[Full report: every finding and how to fix it](https://run)", comment)

    def test_an_explicit_blob_base_wins(self):
        self.go("--update-baseline", "--blob-base", "https://x/blob/y")
        self.assertIn("https://x/blob/y/m/src/main/scala/A.scala#L2", (self.root / "target" / "sast" / "comment.md").read_text())

    def test_bytecode_modules_come_from_the_registry(self):
        self.assertEqual(ss.bytecode_modules(self.root), ["m"])
        self.assertIsNone(ss.classes_dir(self.root / "h"))
        self.assertEqual(ss.classes_dir(self.root / "m").name, "classes")

    def test_tracked_files_needs_git(self):
        with tempfile.TemporaryDirectory() as d, self.assertRaises(ss.ScanError):
            ss.tracked_files(Path(d))


class Classpath(unittest.TestCase):
    def test_the_last_classpath_like_line_is_taken_and_terminal_codes_are_stripped(self):
        out = "[info] loading\n/a/b.jar:/c/d.jar\n\x1b[0K/x/y.jar:/z/w.jar\x1b[0J\n"
        with mock.patch.object(ss, "run", return_value=mock.Mock(stdout=out)) as run:
            self.assertEqual(ss.sbt_classpath("sbt", Path("/m"), build=True), "/x/y.jar:/z/w.jar")
            self.assertEqual(run.call_args[0][0], ["sbt", "-batch", "-error", "compile", "export Compile/dependencyClasspath"])
            ss.sbt_classpath("sbt", Path("/m"), build=False)
            self.assertEqual(run.call_args[0][0], ["sbt", "-batch", "-error", "export Compile/dependencyClasspath"])

    def test_nothing_printed_is_an_empty_classpath(self):
        with mock.patch.object(ss, "run", return_value=mock.Mock(stdout="[info] done\n")):
            self.assertEqual(ss.sbt_classpath("sbt", Path("/m"), build=True), "")

    def test_a_failing_command_is_a_scan_error(self):
        with self.assertRaises(ss.ScanError) as e:
            ss.run(["python3", "-c", "import sys; sys.stderr.write('bad'); sys.exit(4)"], Path("."), "the thing")
        self.assertIn("the thing failed (exit 4): bad", str(e.exception))

    def test_semgrep_output_that_is_not_json(self):
        with mock.patch.object(ss, "run", return_value=mock.Mock(stdout="not json")):
            with self.assertRaises(ss.ScanError):
                ss.semgrep_scan("semgrep", [], ["."], Path("."), [])


class Tools(unittest.TestCase):
    PINS = {"semgrep": "1.0", "zizmor": "2.0", "gitlabSastRules": {"url": "https://g/r.git", "commit": "a" * 40}, "spotbugs": "4.1",
            "findsecbugs": "1.2"}

    def test_pinned_and_behind(self):
        pinned = st.pinned_versions(self.PINS)
        self.assertEqual(pinned, {"semgrep": "1.0", "zizmor": "2.0", "gitlabSastRules": "a" * 40, "spotbugs": "4.1", "findsecbugs": "1.2"})
        self.assertEqual(st.behind(pinned, dict(pinned)), [])
        newest = {**pinned, "semgrep": "1.5", "gitlabSastRules": "b" * 40}
        self.assertEqual(st.behind(pinned, newest), ["semgrep 1.0 → 1.5", "gitlabSastRules aaaaaaaa → bbbbbbbb"])

    def test_latest_versions(self):
        with mock.patch.object(st, "sh", return_value="c" * 40 + "\tHEAD\n"), \
                mock.patch.object(st, "fetch_json", return_value={"info": {"version": "9.9"}}), \
                mock.patch.object(st, "maven_release", side_effect=["5.0", "2.0"]):
            self.assertEqual(st.latest_versions(self.PINS), {"semgrep": "9.9", "zizmor": "9.9", "gitlabSastRules": "c" * 40,
                                                             "spotbugs": "5.0", "findsecbugs": "2.0"})

    def test_maven_release(self):
        class Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False
        with mock.patch.object(st.urllib.request, "urlopen", return_value=Resp(b"<metadata><release>4.2</release></metadata>")) as u:
            self.assertEqual(st.maven_release("com.x.y", "art"), "4.2")
            self.assertIn("com/x/y/art/maven-metadata.xml", u.call_args[0][0])
        with mock.patch.object(st.urllib.request, "urlopen", return_value=Resp(b"<metadata/>")):
            with self.assertRaises(st.ToolError):
                st.maven_release("g", "a")

    def test_sh(self):
        self.assertEqual(st.sh(["python3", "-c", "print('hi')"]), "hi\n")
        with self.assertRaises(st.ToolError) as e:
            st.sh(["python3", "-c", "import sys; sys.stderr.write('no'); sys.exit(3)"], what="thing")
        self.assertIn("thing failed (exit 3): no", str(e.exception))

    def test_ensure_zizmor_is_the_same_install_by_name(self):
        with tempfile.TemporaryDirectory() as d, redirect_stderr(io.StringIO()):
            cache = Path(d)
            made = []

            def fake(cmd, cwd=None, what=""):
                made.append(cmd)
                if "venv" in cmd:
                    (cache / "zizmor-3.0" / "bin").mkdir(parents=True)
                    (cache / "zizmor-3.0" / "bin" / "zizmor").write_text("")
                return ""
            with mock.patch.object(st, "sh", side_effect=fake):
                self.assertEqual(st.ensure_zizmor("3.0", cache), str(cache / "zizmor-3.0" / "bin" / "zizmor"))
            self.assertIn("zizmor==3.0", made[-1])

    def test_ensure_semgrep_installs_once(self):
        with tempfile.TemporaryDirectory() as d:
            cache = Path(d)
            calls = []

            def fake(cmd, cwd=None, what=""):
                calls.append(cmd)
                if "venv" in cmd:
                    (cache / "semgrep-1.0" / "bin").mkdir(parents=True)
                    (cache / "semgrep-1.0" / "bin" / "semgrep").write_text("")
                return ""
            with mock.patch.object(st, "sh", side_effect=fake), redirect_stderr(io.StringIO()):
                exe = st.ensure_semgrep("1.0", cache)
                self.assertEqual(exe, str(cache / "semgrep-1.0" / "bin" / "semgrep"))
                self.assertEqual(len(calls), 2)
                st.ensure_semgrep("1.0", cache)
                self.assertEqual(len(calls), 2)

    def test_ensure_rules_fetches_the_pinned_commit_once(self):
        with tempfile.TemporaryDirectory() as d:
            cache = Path(d)
            calls = []

            def fake(cmd, cwd=None, what=""):
                calls.append(cmd[:3])
                if cmd[1] == "checkout":
                    (cwd / "scala").mkdir()
                return ""
            with mock.patch.object(st, "sh", side_effect=fake), redirect_stderr(io.StringIO()):
                path = st.ensure_rules("https://g/r.git", "a" * 40, cache)
                self.assertEqual(Path(path).name, "sast-rules-" + "a" * 12)
                self.assertEqual([c[1] for c in calls], ["init", "remote", "fetch", "checkout"])
                st.ensure_rules("https://g/r.git", "a" * 40, cache)
                self.assertEqual(len(calls), 4)

    def _jars(self, root, *names):
        (root / "ivy").mkdir(exist_ok=True)
        paths = []
        for n in names:
            (root / "ivy" / n).write_text(n)
            paths.append(str(root / "ivy" / n))
        return paths

    def test_ensure_spotbugs_reads_the_plugin_off_the_classpath(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            cache = root / "cache"
            cp = ":".join(self._jars(root, "spotbugs-4.1.jar", "findsecbugs-plugin-1.2.jar", "other.jar"))
            with mock.patch.object(st, "sh", return_value="[info] hi\n" + cp + "\n") as sh, redirect_stderr(io.StringIO()):
                classpath, plugin = st.ensure_spotbugs("4.1", "1.2", cache, "sbt")
                build = (cache / "spotbugs-4.1-fsb-1.2" / "build.sbt").read_text()
                self.assertIn('"spotbugs" % "4.1"', build)
                self.assertIn('"findsecbugs-plugin" % "1.2"', build)
                # the jars are copied under the cache, and the classpath names the copies, not where sbt found them
                lib = cache / "spotbugs-4.1-fsb-1.2" / "lib"
                self.assertEqual(sorted(p.name for p in lib.iterdir()),
                                 ["000-spotbugs-4.1.jar", "001-findsecbugs-plugin-1.2.jar", "002-other.jar"])
                self.assertEqual(classpath, ":".join(str(lib / n) for n in ("000-spotbugs-4.1.jar", "001-findsecbugs-plugin-1.2.jar", "002-other.jar")))
                self.assertEqual(plugin, str(lib / "001-findsecbugs-plugin-1.2.jar"))
                st.ensure_spotbugs("4.1", "1.2", cache, "sbt")
                self.assertEqual(sh.call_count, 1)

    def test_a_cached_classpath_with_a_missing_jar_is_resolved_again(self):
        # a CI run restores the tool cache but not sbt's own download cache: a classpath naming jars where sbt found them points at nothing
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            cache = root / "cache"
            cp = ":".join(self._jars(root, "spotbugs-4.1.jar", "findsecbugs-plugin-1.2.jar"))
            with mock.patch.object(st, "sh", return_value=cp + "\n") as sh, redirect_stderr(io.StringIO()) as err:
                st.ensure_spotbugs("4.1", "1.2", cache, "sbt")
                self.assertEqual(sh.call_count, 1)
                (cache / "spotbugs-4.1-fsb-1.2" / "lib" / "000-spotbugs-4.1.jar").unlink()
                classpath, _ = st.ensure_spotbugs("4.1", "1.2", cache, "sbt")
                self.assertEqual(sh.call_count, 2)
                self.assertIn("resolving it again", err.getvalue())
                self.assertTrue(all(Path(e).is_file() for e in classpath.split(":")))

    def test_a_directory_that_is_not_there_on_the_cached_classpath_is_not_a_missing_jar(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            cache = root / "cache"
            classes = root / "no-such-dir" / "classes"  # sbt names the helper project's own, empty, classes directory
            cp = ":".join([str(classes)] + self._jars(root, "spotbugs-4.1.jar", "findsecbugs-plugin-1.2.jar"))
            with mock.patch.object(st, "sh", return_value=cp + "\n") as sh, redirect_stderr(io.StringIO()):
                st.ensure_spotbugs("4.1", "1.2", cache, "sbt")
                st.ensure_spotbugs("4.1", "1.2", cache, "sbt")
                self.assertEqual(sh.call_count, 1)

    def test_ensure_spotbugs_failures(self):
        with tempfile.TemporaryDirectory() as d, redirect_stderr(io.StringIO()):
            with mock.patch.object(st, "sh", return_value="[info] nothing\n"), self.assertRaises(st.ToolError):
                st.ensure_spotbugs("4.1", "1.2", Path(d), "sbt")
            (Path(d) / "spotbugs-4.1-fsb-1.3").mkdir()
            jar = Path(d) / "spotbugs.jar"
            jar.write_text("x")
            (Path(d) / "spotbugs-4.1-fsb-1.3" / "classpath.txt").write_text(str(jar))
            with self.assertRaises(st.ToolError):
                st.ensure_spotbugs("4.1", "1.3", Path(d), "sbt")

    def test_cache_dir_honours_xdg(self):
        with tempfile.TemporaryDirectory() as d, mock.patch.dict(os.environ, {"XDG_CACHE_HOME": d}):
            self.assertEqual(st.cache_dir(), Path(d) / "invaract" / "sast")

    def test_main_runs_the_scan_with_the_pinned_tools(self):
        with mock.patch.object(st, "ensure_semgrep", return_value="/s"), mock.patch.object(st, "ensure_rules", return_value="/r"), \
                mock.patch.object(st, "ensure_zizmor", return_value="/z"), \
                mock.patch.object(st, "ensure_spotbugs", return_value=("cp", "/p.jar")), \
                mock.patch.object(st.sast_scan, "main", return_value=0) as scan:
            self.assertEqual(st.main(["--no-build"]), 0)
            args = scan.call_args[0][0]
            self.assertEqual(args[args.index("--semgrep") + 1], "/s")
            self.assertEqual(args[args.index("--findsecbugs") + 1], "/p.jar")
            self.assertEqual(args[args.index("--zizmor") + 1], "/z")
            self.assertEqual(args[-1], "--no-build")
            self.assertNotIn("--floating", args)
            self.assertIn("Semgrep", json.loads(args[args.index("--versions") + 1]))

    def test_main_latest_scans_with_the_newest_and_says_what_is_behind(self):
        pins = json.loads((st.ROOT / ".github" / "sast" / "tools.json").read_text())
        newest = {**st.pinned_versions(pins), "semgrep": "99.0"}
        with mock.patch.object(st, "latest_versions", return_value=newest), mock.patch.object(st, "ensure_zizmor", return_value="/z"), \
                mock.patch.object(st, "ensure_semgrep", return_value="/s") as sem, mock.patch.object(st, "ensure_rules", return_value="/r"), \
                mock.patch.object(st, "ensure_spotbugs", return_value=("cp", "/p.jar")), \
                mock.patch.object(st.sast_scan, "main", return_value=1) as scan:
            self.assertEqual(st.main(["--latest"]), 1)
            sem.assert_called_once()
            self.assertEqual(sem.call_args[0][0], "99.0")
            args = scan.call_args[0][0]
            self.assertIn("--floating", args)
            self.assertIn("semgrep", json.loads(args[args.index("--behind") + 1])[0])

    def test_main_test_rules_runs_semgrep_test(self):
        with mock.patch.object(st, "ensure_semgrep", return_value="/s"), mock.patch.object(st.subprocess, "run", return_value=mock.Mock(returncode=0)) as run:
            self.assertEqual(st.main(["--test-rules"]), 0)
            self.assertEqual(run.call_args[0][0], ["/s", "--metrics=off", "--disable-version-check", "--test", ".github/sast/semgrep"])

    def test_main_reports_a_tool_that_cannot_be_installed(self):
        with mock.patch.object(st, "ensure_semgrep", side_effect=st.ToolError("pip said no")), redirect_stderr(io.StringIO()) as err:
            self.assertEqual(st.main([]), 2)
        self.assertIn("could not run: pip said no", err.getvalue())


def codeql_sarif(results, rules=(), automation="/language:python"):
    return {"runs": [{"tool": {"driver": {"name": "CodeQL", "rules": list(rules)}}, "automationDetails": {"id": automation},
                      "results": results}]}


def codeql_result(rule, uri, line=4, level="error", text="Uses [user-provided value](1)."):
    return {"ruleId": rule, "level": level, "message": {"text": text},
            "locations": [{"physicalLocation": {"artifactLocation": {"uri": uri}, "region": {"startLine": line, "endLine": line + 1}}}]}


CODEQL_RULES = [{"id": "py/path-injection", "name": "py/path-injection", "shortDescription": {"text": "Uncontrolled data used in path expression"},
                 "fullDescription": {"text": "Accessing paths influenced by users can allow an attacker to access unexpected resources."},
                 "helpUri": "https://codeql.github.com/x", "properties": {"security-severity": "7.5", "tags": ["security", "external/cwe/cwe-022", "external/cwe/cwe-023"]}},
                {"id": "py/unused-import", "properties": {"problem.severity": "recommendation"}},
                {"id": "js/low", "properties": {"security-severity": "2.0", "tags": []}},
                {"id": "js/crit", "properties": {"security-severity": "9.8"}},
                {"id": "js/med", "properties": {"security-severity": "5.0"}}]


class ReadingSarifFromOtherTools(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "app").mkdir()
        (self.root / "app" / "views.py").write_text("a\nb\nc\nd\ne\nf\n")

    def tearDown(self):
        self.tmp.cleanup()

    def test_codeql_results_become_findings_with_its_own_severity_and_cwes(self):
        data = codeql_sarif([codeql_result("py/path-injection", "app/views.py", 4)], CODEQL_RULES)
        (f,), canaries = ss.findings_from_sarif(data, self.root)
        self.assertEqual((f.tool, f.rule, f.rule_ref, f.severity, f.path, f.line, f.end_line),
                         ("codeql", "py/path-injection", "codeql/py/path-injection", "High", "app/views.py", 4, 5))
        self.assertEqual((f.title, f.cwe, f.references), ("Uncontrolled data used in path expression", ["CWE-22", "CWE-23"], ["https://codeql.github.com/x"]))
        self.assertIn("Uses user-provided value.", f.message)
        self.assertIn("Accessing paths", f.message)
        self.assertEqual(f.code_hash, ss.code_hash(["d", "e"]))
        self.assertEqual(canaries, {})
        ss.assign_keys([f])
        self.assertEqual(f.key, "codeql/py/path-injection app/views.py " + f.code_hash)

    def test_codeql_severity_bands(self):
        sev = lambda rid, level="warning": ss.codeql_severity(next(r for r in CODEQL_RULES if r["id"] == rid), level)
        self.assertEqual([sev("js/crit"), sev("py/path-injection"), sev("js/med"), sev("js/low")], ["Critical", "High", "Medium", "Low"])
        self.assertEqual(ss.codeql_severity({"properties": {"security-severity": "9.0"}}, ""), "Critical")
        self.assertEqual(ss.codeql_severity({"properties": {"security-severity": "7.0"}}, ""), "High")
        self.assertEqual(ss.codeql_severity({"properties": {"security-severity": "4.0"}}, ""), "Medium")
        self.assertEqual(ss.codeql_severity({"properties": {"security-severity": "0.1"}}, ""), "Low")
        # a query with no impact score is a quality check: Medium at most
        self.assertEqual(sev("py/unused-import", "error"), "Medium")
        self.assertEqual(sev("py/unused-import", "warning"), "Low")
        self.assertEqual(ss.codeql_severity({"properties": {"security-severity": "n/a"}}, "error"), "Medium")

    def test_a_result_in_the_canaries_is_not_a_finding_but_is_remembered(self):
        data = codeql_sarif([codeql_result("py/path-injection", ".github/sast/canaries/canary.py"),
                             codeql_result("py/path-injection", "./app/views.py")], CODEQL_RULES)
        findings, canaries = ss.findings_from_sarif(data, self.root)
        self.assertEqual([f.path for f in findings], ["app/views.py"])
        self.assertEqual(canaries, {"codeql": {"py/path-injection"}})

    def test_zizmor_results(self):
        data = {"runs": [{"tool": {"driver": {"name": "zizmor", "rules": [
            {"id": "zizmor/unpinned-uses", "help": {"text": "unpinned action reference"}, "helpUri": "https://docs.zizmor.sh/audits/#unpinned-uses"},
            {"id": "zizmor/brand-new", "help": {"text": "something new"}}]}},
            "results": [codeql_result("zizmor/unpinned-uses", ".github/workflows/t.yml", 55, "error", "unpinned action reference: not pinned"),
                        codeql_result("zizmor/brand-new", ".github/workflows/t.yml", 7, "note", "a new thing"),
                        codeql_result("zizmor/template-injection", ".github/sast/canaries/canary-workflow.yml", 9, "error", "x")]}]}
        findings, canaries = ss.findings_from_sarif(data, self.root)
        a, b = sorted(findings, key=lambda f: f.line)[::-1]
        self.assertEqual((a.tool, a.rule, a.title, a.severity, a.cwe), ("zizmor", "unpinned-uses", "Unpinned action reference", "High", []))
        self.assertIn("Pin the action to a full commit SHA", a.message)
        self.assertEqual(a.references, ["https://docs.zizmor.sh/audits/#unpinned-uses"])
        self.assertEqual((b.rule, b.severity, b.message), ("brand-new", "Low", "a new thing"))
        self.assertEqual(canaries, {"zizmor": {"template-injection"}})

    def test_an_unknown_tool_is_refused(self):
        with self.assertRaises(ss.ScanError):
            ss.findings_from_sarif({"runs": [{"tool": {"driver": {"name": "Mystery"}}, "results": []}]}, self.root)

    def test_a_directory_of_sarif(self):
        d = self.root / "sarif"
        d.mkdir()
        (d / "python.sarif").write_text(json.dumps(codeql_sarif([codeql_result("py/path-injection", "app/views.py")], CODEQL_RULES)))
        (d / "javascript.sarif").write_text(json.dumps(codeql_sarif([codeql_result("js/path-injection", ".github/sast/canaries/canary.js")],
                                                                    CODEQL_RULES, "/language:javascript-typescript")))
        findings, canaries, names = ss.read_sarif_dir(d, self.root)
        self.assertEqual(len(findings), 1)
        self.assertEqual(canaries, {"codeql": {"js/path-injection"}})
        self.assertEqual(sorted(n.split()[0] for n in names), ["javascript", "python"])
        self.assertIn("/language:javascript-typescript", " ".join(names))
        self.assertEqual(ss.read_sarif_dir(self.root / "missing", self.root), ([], {}, []))
        (d / "bad.sarif").write_text("not json")
        with self.assertRaises(ss.ScanError):
            ss.read_sarif_dir(d, self.root)


class CodeqlAndZizmorCoverage(unittest.TestCase):
    def test_every_requested_language_must_have_results_and_its_canary(self):
        names = ["python /language:python", "javascript /language:javascript-typescript", "actions /language:actions"]
        both = {"py/path-injection", "js/path-injection"}
        langs = ["python", "javascript-typescript", "actions"]
        self.assertEqual(ss.check_codeql(langs, names, both), [])
        missing = ss.check_codeql(langs, names[:1] + names[2:], both)
        self.assertEqual(len(missing), 1)
        self.assertIn("no results for javascript-typescript", missing[0])
        no_canary = ss.check_codeql(langs, names, {"js/path-injection"})
        self.assertEqual(len(no_canary), 1)
        self.assertIn("canary for python was not detected (py/path-injection", no_canary[0])
        self.assertEqual(ss.check_codeql(["actions"], ["actions"], set()), [])  # no canary is defined for the workflows
        self.assertEqual(len(ss.check_codeql(["python"], [], set())), 1)

    def test_the_files_zizmor_must_audit(self):
        tracked = [".github/workflows/a.yml", ".github/workflows/b.yaml", ".github/workflows/README.md", ".github/actions/x/action.yml",
                   ".github/actions/x/script.sh", ".github/actions/y/action.yaml", ".github/dependabot.yml", ".github/sast/canaries/canary-workflow.yml",
                   "src/a.yml"]
        expected = ss.zizmor_expected(tracked)
        self.assertEqual(expected, [".github/actions/x/action.yml", ".github/actions/y/action.yaml", ".github/dependabot.yml",
                                    ".github/workflows/a.yml", ".github/workflows/b.yaml"])
        self.assertEqual(ss.check_zizmor_coverage(set(expected), tracked), [])
        problems = ss.check_zizmor_coverage(set(expected[:3]), tracked)
        self.assertEqual(len(problems), 1)
        self.assertIn("did not audit 2 tracked workflow files (.github/workflows/a.yml, .github/workflows/b.yaml)", problems[0])
        many = [f".github/workflows/w{i}.yml" for i in range(8)]
        self.assertIn(", ...)", ss.check_zizmor_coverage(set(), many)[0])

    def test_zizmor_scan_reads_stdout_and_the_files_it_says_it_audited(self):
        class R:
            returncode, stdout = 0, json.dumps({"runs": []})
            stderr = "INFO audit: zizmor: completed .github/workflows/a.yml\nINFO audit: zizmor: completed .github/dependabot.yml\n"
        with mock.patch.object(ss.subprocess, "run", return_value=R()) as run:
            sarif, audited = ss.zizmor_scan("zizmor", [".github"], Path("."))
            cmd = run.call_args[0][0]
        self.assertEqual((sarif, audited), ({"runs": []}, {".github/workflows/a.yml", ".github/dependabot.yml"}))
        for flag in ("--offline", "--no-exit-codes", "--strict-collection"):
            self.assertIn(flag, cmd)
        self.assertEqual(cmd[-1], ".github")

    def test_zizmor_failures(self):
        class Bad:
            returncode, stdout, stderr = 3, "", "no such file"
        with mock.patch.object(ss.subprocess, "run", return_value=Bad()), self.assertRaises(ss.ScanError) as e:
            ss.zizmor_scan("zizmor", ["x"], Path("."))
        self.assertIn("zizmor failed (exit 3): no such file", str(e.exception))

        class NotJson:
            returncode, stdout, stderr = 0, "oops", ""
        with mock.patch.object(ss.subprocess, "run", return_value=NotJson()), self.assertRaises(ss.ScanError):
            ss.zizmor_scan("zizmor", ["x"], Path("."))

    def test_the_language_table_says_what_did_not_run(self):
        tracked = ["a/src/main/scala/F.scala", "x.py", ".github/workflows/t.yml", "dev/build", ".github/sast/canaries/canary.py"]
        none = {n: how for n, _, how in ss.language_table(tracked, {ss.SOURCE_TOOL})}
        self.assertEqual(none["Scala (main sources)"], "Semgrep")
        self.assertEqual(none["Python"], "not scanned: CodeQL did not run")
        self.assertEqual(none["GitHub Actions workflows"], "not scanned")
        self.assertEqual(none["Shell"], "not scanned: no shell scanner yet")
        some = {n: (c, how) for n, c, how in ss.language_table(tracked, {ss.SOURCE_TOOL, ss.ZIZMOR_TOOL, ss.CODEQL_TOOL})}
        self.assertEqual(some["Python"], (1, "CodeQL"))  # the canary is not counted
        self.assertEqual(some["GitHub Actions workflows"], (1, "zizmor, CodeQL"))
        self.assertTrue(ss.is_ci_file(".github/dependabot.yml"))
        self.assertFalse(ss.is_ci_file(".github/sast/baseline.txt"))


FAKE_ZIZMOR = r'''#!__PY__
import json, os, sys
args = sys.argv[1:]
targets = [a for a in args if not a.startswith("-") and a not in ("never", "sarif")]
if os.environ.get("FAKE_ZIZMOR_FAIL"):
    sys.stderr.write("boom"); sys.exit(2)
audited, results = [], []
for t in targets:
    paths = [t] if os.path.isfile(t) else [os.path.join(d, f) for d, _, fs in os.walk(t) for f in fs if f.endswith((".yml", ".yaml"))]
    for p in paths:
        audited.append(p)
        if "canaries" in p:
            if not os.environ.get("FAKE_NO_ZIZMOR_CANARY"):
                for rule in ("template-injection", "unpinned-uses"):
                    results.append({"ruleId": "zizmor/" + rule, "level": "error", "message": {"text": "x"},
                                    "locations": [{"physicalLocation": {"artifactLocation": {"uri": p}, "region": {"startLine": 3}}}]})
        elif not os.environ.get("FAKE_ZIZMOR_NONE"):
            results.append({"ruleId": "zizmor/unpinned-uses", "level": os.environ.get("FAKE_ZIZMOR_LEVEL", "error"), "message": {"text": "unpinned"},
                            "locations": [{"physicalLocation": {"artifactLocation": {"uri": p}, "region": {"startLine": 2}}}]})
if os.environ.get("FAKE_ZIZMOR_SKIP"):
    audited = [a for a in audited if not a.endswith(os.environ["FAKE_ZIZMOR_SKIP"])]
for a in audited:
    sys.stderr.write("INFO audit: zizmor: completed " + a + "\n")
rules = [{"id": "zizmor/unpinned-uses", "help": {"text": "unpinned action reference"}}, {"id": "zizmor/template-injection", "help": {"text": "code injection"}}]
print(json.dumps({"runs": [{"tool": {"driver": {"name": "zizmor", "rules": rules}}, "results": results}]}))
'''


class EndToEndWorkflowsAndCodeql(EndToEnd):
    """The same fixture, with zizmor and CodeQL's results switched on."""

    def setUp(self):
        super().setUp()
        (self.root / ".github" / "workflows").mkdir(parents=True)
        (self.root / ".github" / "workflows" / "w.yml").write_text("on: push\njobs: {}\n")
        (self.root / ".github" / "sast" / "canaries" / "canary-workflow.yml").write_text("on: push\n")
        (self.root / "app.py").write_text("one\ntwo\n")
        (self.root / "fake-zizmor").write_text(FAKE_ZIZMOR.replace("#!__PY__", "#!" + sys.executable))
        (self.root / "fake-zizmor").chmod(0o755)
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "ci files")
        self.sarif = self.root / "codeql"
        self.sarif.mkdir()
        for lang, canary, rule in (("python", "canary.py", "py/path-injection"), ("javascript", "canary.js", "js/path-injection"),
                                   ("actions", None, "actions/x")):
            results = [codeql_result(rule, ".github/sast/canaries/" + canary)] if canary else []
            if lang == "python":
                results.append(codeql_result("py/path-injection", "app.py", 2))
            (self.sarif / f"{lang}.sarif").write_text(json.dumps(codeql_sarif(results, CODEQL_RULES + [{"id": "js/path-injection", "properties": {"security-severity": "7.5"}}],
                                                                              f"/language:{lang}")))
        for k in ("FAKE_ZIZMOR_FAIL", "FAKE_NO_ZIZMOR_CANARY", "FAKE_ZIZMOR_NONE", "FAKE_ZIZMOR_LEVEL", "FAKE_ZIZMOR_SKIP"):
            os.environ.pop(k, None)

    def run_all(self, *extra):
        return self.go("--zizmor", str(self.root / "fake-zizmor"), "--codeql-sarif", str(self.sarif), *extra)

    def test_findings_from_every_tool_are_in_one_report(self):
        code, text, report = self.run_all("--update-baseline")
        self.assertEqual(code, 0, text)
        tools = {f["tool"] for f in report["findings"]}
        self.assertEqual(tools, {"semgrep", "spotbugs", "zizmor", "codeql"})
        checks = " ".join(report["coverage"]["checks"])
        self.assertIn("zizmor audited 1 of the 1 workflow", checks)
        self.assertIn("CodeQL analysed python, javascript-typescript, actions", checks)
        self.assertIn("zizmor its own", checks)
        self.assertEqual(report["coverage"]["problems"], [])
        self.assertIn("1 workflow files", report["coverage"]["summary"])
        languages = {n: how for n, _, how in [tuple(l) for l in report["coverage"]["languages"]]}
        self.assertEqual(languages["Python"], "CodeQL")
        self.assertEqual(languages["GitHub Actions workflows"], "zizmor, CodeQL")

    def test_a_new_high_zizmor_finding_fails(self):
        self.run_all("--update-baseline")
        # the flagged line (line 2) is edited: it is a new finding, not the baselined one
        (self.root / ".github" / "workflows" / "w.yml").write_text("on: push\njobs: {changed: true}\n")
        os.environ["FAKE_ZIZMOR_LEVEL"] = "error"
        (self.root / ".github" / "workflows" / "v.yml").write_text("on: push\n")
        git(self.root, "add", ".")
        code, text, report = self.run_all()
        self.assertEqual(code, 1, text)
        new = [f for f in report["findings"] if f["status"] == "new"]
        self.assertEqual({(f["tool"], f["path"]) for f in new}, {("zizmor", ".github/workflows/v.yml"), ("zizmor", ".github/workflows/w.yml")})

    def test_a_file_zizmor_did_not_audit_fails(self):
        os.environ["FAKE_ZIZMOR_SKIP"] = "w.yml"
        code, _, report = self.run_all("--update-baseline")
        self.assertEqual(code, 1)
        self.assertTrue(any("zizmor did not audit 1 tracked workflow files (.github/workflows/w.yml)" in p for p in report["coverage"]["problems"]))

    def test_a_missing_zizmor_canary_fails(self):
        os.environ["FAKE_NO_ZIZMOR_CANARY"] = "1"
        code, _, report = self.run_all("--update-baseline")
        self.assertEqual(code, 1)
        self.assertTrue(any("zizmor canary was not detected" in p for p in report["coverage"]["problems"]))

    def test_a_language_codeql_did_not_produce_fails(self):
        os.remove(self.sarif / "javascript.sarif")
        code, _, report = self.run_all("--update-baseline")
        self.assertEqual(code, 1)
        self.assertTrue(any("CodeQL produced no results for javascript-typescript" in p for p in report["coverage"]["problems"]))

    def test_a_missing_codeql_directory_is_one_problem_per_language(self):
        code, _, report = self.go("--codeql-sarif", str(self.root / "nowhere"), "--update-baseline")
        self.assertEqual(code, 1)
        self.assertEqual(sum("CodeQL produced no results" in p for p in report["coverage"]["problems"]), 3)

    def test_the_languages_codeql_is_asked_for_can_be_chosen(self):
        os.remove(self.sarif / "javascript.sarif")
        code, _, report = self.run_all("--update-baseline", "--codeql-languages", "python,actions")
        self.assertEqual(code, 0)

    def test_a_missing_codeql_canary_fails(self):
        (self.sarif / "python.sarif").write_text(json.dumps(codeql_sarif([], CODEQL_RULES, "/language:python")))
        code, _, report = self.run_all("--update-baseline")
        self.assertEqual(code, 1)
        self.assertTrue(any("CodeQL canary for python was not detected" in p for p in report["coverage"]["problems"]))

    def test_zizmor_failing_is_could_not_run(self):
        os.environ["FAKE_ZIZMOR_FAIL"] = "1"
        code, text, _ = self.run_all()
        self.assertEqual(code, 2)
        self.assertIn("zizmor failed", text)

    def test_without_the_new_tools_the_table_says_so(self):
        code, _, report = self.go("--update-baseline")
        self.assertEqual(code, 0)
        languages = {n: how for n, _, how in [tuple(l) for l in report["coverage"]["languages"]]}
        self.assertEqual(languages["Python"], "not scanned: CodeQL did not run")
        self.assertEqual(languages["GitHub Actions workflows"], "not scanned")


if __name__ == "__main__":
    unittest.main()
