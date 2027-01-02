"""dev/report: the summary ./dev/test ends with."""
import contextlib
import importlib.machinery
import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "dev" / "report"
loader = importlib.machinery.SourceFileLoader("dev_report", str(SCRIPT))
loader_spec = importlib.util.spec_from_loader("dev_report", loader)
dev_report = importlib.util.module_from_spec(loader_spec)
loader.exec_module(dev_report)

PASSED = {
    "status": "PASS", "sparkVersion": "3.5.9", "javaVersion": "21", "durationMs": 7039, "error": None,
    "input": {"rowCount": 10, "schema": [{"name": "id", "type": "integer"}]},
    "output": {"rowCount": 9, "schema": [{"name": "id", "type": "integer"}, {"name": "tier", "type": "string"}],
               "sample": [{"id": n, "tier": "low"} for n in range(1, 6)]},
    "transformationIR": {"renderedPlan": "Write(file:/repo/out)\n└─ Read(file:/repo/in.csv)\n", "diagnostics": [],
                         "lineage": [{"output": "tier", "sources": ["file:/repo/in.csv.id"], "derivation": "Computed"}]},
    "contractVerification": {"contractPath": "demo/c.yaml", "status": "PASSED", "violations": []},
}
REFUSED = {
    "status": "FAIL", "error": "Write aborted", "input": None, "output": None,
    "contractVerification": {"status": "FAILED", "violations": [
        {"type": "MISSING_OUTPUT_FIELD", "message": "'customer_name' is absent", "column": "customer_name",
         "expected": "string", "remediation": "Add the column", "location": "file:/repo/out"}]},
}


class SummaryTest(unittest.TestCase):
    def text(self, report, width=80, **kw):
        return "\n".join(dev_report.summary(report, width, "/repo", **kw))

    def test_a_run_that_passed(self):
        text = self.text(PASSED)
        self.assertIn("Job:      ✓ PASS", text)
        self.assertIn("Contract: ✓ PASSED", text)
        self.assertIn("Input: 10 rows", text)
        self.assertIn("Output: 9 rows", text)
        self.assertIn("id (integer), tier (string)", text)
        self.assertIn("id=3, tier=low", text)
        self.assertNotIn("id=4", text)
        self.assertNotIn("Error", text)
        self.assertNotIn("Plan:", text)

    def test_a_refused_write_says_what_is_wrong_and_how_to_fix_it(self):
        text = self.text(REFUSED)
        self.assertIn("Job:      ✕ FAIL", text)
        self.assertIn("Contract: ✕ FAILED", text)
        self.assertIn("✕ MISSING_OUTPUT_FIELD: 'customer_name' is absent", text)
        self.assertIn("Expected: string", text)
        self.assertNotIn("Actual", text)
        self.assertIn("At: out", text)
        self.assertIn("Fix: Add the column", text)
        self.assertIn("Error: Write aborted", text)
        self.assertIn("Output: not reported", text)

    def test_the_plan_is_printed_when_asked_for(self):
        text = self.text(PASSED, plan=True)
        self.assertIn("  Write(out)\n  └─ Read(in.csv)", text)
        self.assertIn("tier <- in.csv.id (Computed)", text)

    def test_the_plan_says_which_columns_are_sensitive_and_which_it_cannot_tell(self):
        columns = [{"output": "pay", "sources": ["a.pay"], "derivation": "Direct", "sensitivityTags": ["internal", "pii"], "sensitivityUnknown": []},
                   {"output": "note", "sources": [], "derivation": "Direct", "sensitivityTags": [], "sensitivityUnknown": ["it is from a cache"]}]
        text = self.text({**PASSED, "transformationIR": {"renderedPlan": "", "lineage": columns}}, plan=True)
        self.assertIn("  pay <- a.pay (Direct)\n    Carries: internal, pii\n  note <-", text)
        self.assertIn("(Direct)\n    Can't tell if it is sensitive: it is from a cache", text)
        self.assertEqual(text.count("Carries"), 1)
        self.assertEqual(text.count("Can't tell"), 1)

    def test_lines_fit_a_phone(self):
        for report in (PASSED, REFUSED):
            self.assertLessEqual(max(map(len, dev_report.summary(report, 40, "/repo"))), 40)

    def test_an_unexpected_report_is_still_summarised(self):
        self.assertIn("Contract: ? not reported", self.text({"status": "PASS"}))


class CommandTest(unittest.TestCase):
    def run_on(self, content):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "r.json"
            if content is not None:
                path.write_text(content, encoding="utf-8")
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                status = dev_report.main([str(path)])
            return status, out.getvalue(), err.getvalue()

    def test_a_readable_report_exits_0_whatever_it_says(self):
        self.assertEqual(self.run_on(json.dumps(REFUSED))[0], 0)
        self.assertEqual(self.run_on(json.dumps(PASSED))[0], 0)

    def test_a_report_that_cannot_be_read_exits_2(self):
        for content in (None, "{not json", "[]"):
            status, out, err = self.run_on(content)
            self.assertEqual((status, out), (2, ""))
            self.assertIn("./dev/test", err)


if __name__ == "__main__":
    unittest.main()
