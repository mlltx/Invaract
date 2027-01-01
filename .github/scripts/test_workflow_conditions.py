"""A job whose `if:` reads another job's result must also call a status function.

GitHub adds `success()` to a condition that calls none, and `success()` is false when any job earlier in the chain was skipped, not
only the ones named in `needs`. The jobs that publish the engine jars and submit the dependency graph were skipped on every green
push to main that way: their condition read `needs.summary.result == 'success'`, and a job before `summary` is skipped on a push.
"""
import re
import unittest
from pathlib import Path

WORKFLOWS = Path(__file__).resolve().parents[1] / "workflows"
STATUS = re.compile(r"\b(always|cancelled|failure|success)\(\)")


def job_conditions(text):
    """(line number, condition) for each job's own `if:`, which sits four spaces in; a folded one runs over the deeper lines."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if line.startswith("    if:"):
            condition = [line[7:].strip()]
            for following in lines[i + 1:]:
                if not following.startswith("      "):
                    break
                condition.append(following.strip())
            yield i + 1, " ".join(condition)


def missing_status(text):
    return [n for n, c in job_conditions(text) if re.search(r"needs\.[\w-]+\.result", c) and not STATUS.search(c)]


class WorkflowConditions(unittest.TestCase):
    def test_no_job_reads_a_result_without_a_status_function(self):
        for path in sorted(WORKFLOWS.glob("*.yml")):
            with self.subTest(path.name):
                self.assertEqual(missing_status(path.read_text(encoding="utf-8")), [])

    def test_the_mistake_is_found(self):
        self.assertEqual(missing_status("jobs:\n  a:\n    if: needs.b.result == 'success'\n"), [3])
        self.assertEqual(missing_status("jobs:\n  a:\n    if: >-\n      github.ref == 'x' &&\n      needs.b.result == 'success'\n"), [3])

    def test_a_status_function_or_no_result_is_fine(self):
        self.assertEqual(missing_status("    if: ${{ !cancelled() && needs.b.result == 'success' }}\n    if: github.ref == 'x'\n"), [])


class EngineJobsSkipOnlyDocumentation(unittest.TestCase):
    """In test.yml, a job either runs always or asks the `changes` job; one that asks also waits for it, or it never runs."""

    def test_a_job_that_reads_changes_waits_for_it(self):
        text = (WORKFLOWS / "test.yml").read_text(encoding="utf-8")
        jobs = re.findall(r"^  ([a-z0-9-]+):\n((?:(?:    .*)?\n)+)", text.split("\njobs:\n", 1)[1], re.M)
        readers = [(name, body) for name, body in jobs if "needs.changes." in body and name != "summary"]
        self.assertGreater(len(readers), 15)
        for name, body in readers:
            with self.subTest(name):
                self.assertRegex(body, r"(?m)^    needs: (changes$|\[changes, )")


if __name__ == "__main__":
    unittest.main()
