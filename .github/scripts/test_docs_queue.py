"""Every workflow that writes to gh-pages waits its turn in one queue, and no waiting one is cancelled.

They share a concurrency group because two pushes to the branch at once can fail. A group keeps only one waiting run unless it says
`queue: max`: a newer one cancels it, and a cancelled deploy leaves the live documentation behind main with nothing marked as failed.
"""
import re
import unittest
from pathlib import Path

WORKFLOWS = Path(__file__).resolve().parents[1] / "workflows"
WRITES_PAGES = re.compile(r"^\s*(?:preview-)?branch: gh-pages\s*$", re.M)
QUEUE = {"group": '"gh-pages-write"', "cancel-in-progress": "false", "queue": "max"}


def concurrency(text):
    """The workflow's own `concurrency:` block (the one at the start of a line), as written."""
    block = re.search(r"^concurrency:\n((?:  \S.*\n)+)", text, re.M)
    return dict(line.strip().split(": ", 1) for line in block.group(1).splitlines()) if block else {}


class DocsQueue(unittest.TestCase):
    def test_every_workflow_that_writes_gh_pages_queues(self):
        writers = [p for p in sorted(WORKFLOWS.glob("*.yml")) if WRITES_PAGES.search(p.read_text(encoding="utf-8"))]
        self.assertEqual([p.name for p in writers], ["deploy-contributor-docs.yml", "deploy-docs.yml", "preview-contributor-docs.yml", "preview-docs.yml"])
        for path in writers:
            with self.subTest(path.name):
                self.assertEqual(concurrency(path.read_text(encoding="utf-8")), QUEUE)

    def test_a_missing_setting_is_noticed(self):
        self.assertNotEqual(concurrency('concurrency:\n  group: "gh-pages-write"\n  cancel-in-progress: false\n\njobs:\n'), QUEUE)
        self.assertEqual(concurrency("jobs:\n  a:\n    concurrency:\n      group: x\n"), {})


if __name__ == "__main__":
    unittest.main()
