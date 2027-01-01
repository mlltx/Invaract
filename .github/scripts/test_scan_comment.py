"""One comment for every scan, posted only when one of them found something new."""
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import scan_comment as c

OK = {"foss": "success", "sast": "success"}


def report(status=(), passed=True, reasons=(), problems=(), module=None):
    r = {"passed": passed, "reasons": list(reasons), "coverage": {"problems": list(problems)}, "findings": [{"status": x} for x in status]}
    return dict(r, module=module) if module else r


class ScanComment(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)

    def add(self, where, comment, **kw):
        folder = self.folder / where
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "report.json").write_text(json.dumps(report(**kw)))
        if comment is not None:
            (folder / "comment.md").write_text(comment, encoding="utf-8")

    def text(self, results=OK):
        return c.compose(c.read_reports(self.folder), results, "https://run")

    def test_nothing_new_is_no_comment(self):
        self.add("foss-report-ir", "<!-- m -->\n## ✅ FOSS scan: ir\n", module="ir", status=["known"])
        self.add("sast-report", "<!-- s -->\n## ✅ SAST scan\n", status=["known"])
        self.assertIsNone(self.text())

    def test_no_reports_and_nothing_failed_is_no_comment(self):
        self.assertIsNone(self.text({"foss": "skipped", "sast": "success"}))

    def test_only_what_is_new_goes_in_without_the_known_findings(self):
        self.add("foss-report-ir", "<!-- m -->\n## ❌ FOSS scan: ir\n\n### New (1)\n\nN\n\n### All known findings: 9\n\nK\n",
                 module="ir", status=["new"], passed=False, reasons=["x"])
        self.add("foss-report-contract", "<!-- m -->\n## ✅ FOSS scan: contract\n", module="contract")
        self.add("sast-report", "<!-- s -->\n## ✅ SAST scan\n\n### New (1)\n\nS\n\n### Known findings: 3\n\nK\n", status=["new"])
        text = self.text({"foss": "failure", "sast": "success"})
        self.assertTrue(text.startswith(c.MARKER + "\n## ❌ FOSS scan: ir\n"))
        self.assertIn("\n\n## ✅ SAST scan\n\n### New (1)\n\nS\n", text)
        self.assertNotIn("nown findings", text)
        self.assertNotIn("K", text)
        self.assertIn("Nothing new: FOSS scan: contract.", text)
        self.assertIn("(https://run)", text)
        self.assertNotIn("could not run", text)

    def test_each_kind_of_news(self):
        for name, kw in (("a baseline entry no longer found", {"reasons": ["1 baseline entry no longer found"]}),
                         ("a scan that cannot be trusted", {"problems": ["canary"]}), ("a new finding", {"status": ["known", "new"]})):
            with self.subTest(name):
                self.add("sast-report", "## x", **kw)
                self.assertIn("## x", self.text())

    def test_one_report_is_downloaded_without_a_folder_of_its_own(self):
        self.add(".", "<!-- s -->\n## SAST\n", status=["new"], passed=False)
        self.assertEqual([(label, kind) for label, kind, _, _ in c.read_reports(self.folder)], [("SAST scan", "sast")])
        self.add(".", "<!-- m -->\n## FOSS\n", status=["new"], module="ir")
        self.assertEqual([(label, kind) for label, kind, _, _ in c.read_reports(self.folder)], [("FOSS scan: ir", "foss")])

    def test_a_scan_that_could_not_run_is_said(self):
        self.add("sast-report", "## ✅ SAST scan\n")
        for ended in ("failure", "cancelled"):
            text = self.text({"foss": ended, "sast": "success"})
            self.assertIn("## ❌ FOSS scan\n\nA scan could not run, or did not finish", text)
        self.assertIn("## ❌ SAST scan", self.text({"foss": "success", "sast": "failure"}))

    def test_many_long_ones_fit_and_no_section_is_cut_open(self):
        block = "<details>\n<summary>f</summary>\n\n" + "x" * 500 + "\n\n</details>\n"
        for i in range(12):
            self.add(f"foss-report-m{i}", f"<!-- m -->\n## ❌ m{i}\n\n" + block * 200, module=f"m{i}", status=["new"], passed=False)
        text = self.text()
        self.assertLessEqual(len(text), c.LIMIT)
        self.assertEqual(text.count("<details>"), text.count("</details>"))
        self.assertEqual(text.count("(Cut to fit a comment"), 12)
        self.assertIn("Full report", text)

    def post(self, body, existing):
        calls = []

        def gh(*args):
            sent = next((a[len("body=@"):] for a in args if a.startswith("body=@")), None)
            calls.append((args, Path(sent).read_text(encoding="utf-8") if sent else None))
            return existing if sent is None else ""
        with mock.patch.object(c, "gh", gh), mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "o/r", "PR": "7"}):
            said = c.post(body, "https://run")
        return said, calls

    def test_posts_once_then_updates_in_place(self):
        _, calls = self.post("new", "")
        self.assertEqual(calls[1][0][:3], ("-X", "POST", "repos/o/r/issues/7/comments"))
        self.assertEqual(calls[1][1], "new")
        _, calls = self.post("new", "11\n12\n")
        self.assertEqual(calls[1][0][:3], ("-X", "PATCH", "repos/o/r/issues/comments/11"))

    def test_nothing_new_posts_nothing_but_clears_an_earlier_comment(self):
        said, calls = self.post(None, "")
        self.assertEqual((said, len(calls)), ("Nothing new: no comment.", 1))
        _, calls = self.post(None, "11\n")
        self.assertEqual(calls[1][0][1], "PATCH")
        self.assertIn("What was reported here is resolved", calls[1][1])
        self.assertTrue(calls[1][1].startswith(c.MARKER))


if __name__ == "__main__":
    unittest.main()
