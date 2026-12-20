import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import sarif_strip_canaries as ssc


def result(uri, rule="x"):
    return {"ruleId": rule, "locations": [{"physicalLocation": {"artifactLocation": {"uri": uri}}}]}


class StripCanaries(unittest.TestCase):
    def test_results_in_the_canaries_are_left_out_and_nothing_else_changes(self):
        sarif = {"version": "2.1.0", "runs": [{"tool": {"driver": {"name": "CodeQL"}}, "automationDetails": {"id": "/language:python"},
                                              "results": [result(".github/sast/canaries/canary.py"), result("app/views.py"),
                                                          result("./.github/sast/canaries/canary.js"), {"ruleId": "no-location"}]}]}
        out, left_out = ssc.strip(sarif)
        self.assertEqual(left_out, 2)
        run = out["runs"][0]
        self.assertEqual([r["ruleId"] for r in run["results"]], ["x", "no-location"])
        self.assertEqual((run["tool"], run["automationDetails"], out["version"]), ({"driver": {"name": "CodeQL"}}, {"id": "/language:python"}, "2.1.0"))

    def test_a_similar_path_is_not_a_canary(self):
        out, left_out = ssc.strip({"runs": [{"results": [result(".github/sast/canaries-not/x.py"), result(".github/sast/semgrep/x.yml")]}]})
        self.assertEqual((left_out, len(out["runs"][0]["results"])), (0, 2))

    def test_a_run_without_results_and_a_sarif_without_runs(self):
        self.assertEqual(ssc.strip({"runs": [{"tool": {}}]}), ({"runs": [{"tool": {}}]}, 0))
        self.assertEqual(ssc.strip({}), ({}, 0))

    def test_the_directory(self):
        with tempfile.TemporaryDirectory() as d:
            src, dst = Path(d) / "in", Path(d) / "out"
            src.mkdir()
            (src / "python.sarif").write_text(json.dumps({"runs": [{"results": [result(".github/sast/canaries/canary.py"), result("a.py")]}]}))
            (src / "notes.txt").write_text("not sarif")
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(ssc.main([str(src), str(dst)]), 0)
            self.assertEqual([p.name for p in dst.iterdir()], ["python.sarif"])
            self.assertEqual(len(json.loads((dst / "python.sarif").read_text())["runs"][0]["results"]), 1)
            self.assertIn("python.sarif: 1 canary results left out", out.getvalue())
            self.assertIn("1 canary results left out of the upload.", out.getvalue())

    def test_usage(self):
        with redirect_stderr(io.StringIO()):
            self.assertEqual(ssc.main(["only-one"]), 2)

    def test_an_empty_directory_is_fine(self):
        with tempfile.TemporaryDirectory() as d, redirect_stdout(io.StringIO()):
            self.assertEqual(ssc.main([d, str(Path(d) / "out")]), 0)


if __name__ == "__main__":
    unittest.main()
