"""What CI skips: only documentation nothing reads, and only modules whose mutation score cannot have changed."""
import contextlib
import io
import json
import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import ci_scope as s

ROOT = Path(__file__).resolve().parents[2]
MODULES = [("contract", False), ("ir", True), ("kit", True), ("a-adapter", True), ("b-adapter", True), ("harness", False)]
DEPENDS = {"kit": ["contract"], "a-adapter": ["ir", "kit"], "b-adapter": ["contract"]}


class Repository(unittest.TestCase):
    """A small repository with the module list's shape."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.write("modules.json", json.dumps({"modules": [{"name": n, "mutation": m} for n, m in MODULES]}))
        for name, _ in MODULES:
            lines = [f'  "com.invaract" %% "invaract-{d}" % "1.0",' for d in DEPENDS.get(name, [])]
            self.write(f"{name}/build.sbt", "\n".join(["// \"com.invaract\" %% \"invaract-harness\" in a comment", *lines]))
        self.write("docs/a.md", "x\n" * 20)
        self.git("init", "-q")
        self.first = self.commit()

    def write(self, path, text):
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(text)

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", *args],
                              cwd=self.root, check=True, capture_output=True, text=True).stdout.strip()

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-qm", "x")
        return self.git("rev-parse", "HEAD")

    def run_main(self, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = s.main(["--root", str(self.root), *args])
        return status, out.getvalue().strip()


class Docs(unittest.TestCase):
    def test_documentation(self):
        for path in ("README.md", "CLAUDE.md", "docs/SPARK_ADAPTER.md", "docs/connectors/delta.md", "docs-site/package-lock.json",
                     "docs-site/src/content/docs/guides/x.mdx", "contributor-docs/package.json"):
            self.assertTrue(s.is_docs(path), path)

    def test_not_documentation(self):
        for path in ("modules.json", "dev/build", "ir/src/main/scala/A.scala", "pythonio-adapter/python/README.md",
                     ".github/workflows/test.yml", "docs/releases/spark-1.0.0.md", "docs-site/public/schemas/a.json",
                     "docs-site/src/content/docs/reference/violation-types.md", "documents/a.md"):
            self.assertFalse(s.is_docs(path), path)

    def test_every_page_a_test_reads_counts_as_code(self):
        """A test that compares a page with the code must run when the page changes."""
        sources = subprocess.run(["git", "ls-files", "*.scala", "*.py", "*.sbt"], cwd=ROOT, capture_output=True, text=True, check=True).stdout
        read = set()
        for name in sources.splitlines():
            if name.startswith(".github/"):
                continue
            for line in (ROOT / name).read_text(encoding="utf-8").splitlines():
                if re.match(r"\s*(//|\*|/\*|#)", line):
                    continue
                read |= set(re.findall(r'"(?:\.\./)*((?:docs|docs-site|contributor-docs)/[\w./-]*[\w-]\.\w+)"', line))
        self.assertIn("docs-site/src/content/docs/reference/violation-types.md", read)
        self.assertEqual([p for p in sorted(read) if s.is_docs(p) and (ROOT / p).is_file()], [])


class Code(Repository):
    def test_only_documentation(self):
        self.write("docs/b.md", "y")
        self.write("README.md", "y")
        self.commit()
        self.assertEqual(self.run_main("code", "--base", self.first), (0, "false"))

    def test_one_code_file_among_documentation(self):
        self.write("docs/b.md", "y")
        self.write("ir/a.txt", "y")
        self.commit()
        self.assertEqual(self.run_main("code", "--base", self.first), (0, "true"))

    def test_code_moved_into_documentation_is_a_change_of_code(self):
        self.write("ir/notes.txt", "z\n" * 20)
        base = self.commit()
        self.git("mv", "ir/notes.txt", "docs/notes.txt")
        self.commit()
        self.assertEqual(self.run_main("code", "--base", base), (0, "true"))

    def test_nothing_changed(self):
        self.assertEqual(self.run_main("code", "--base", self.first), (0, "false"))

    def test_nothing_to_compare_with_runs_everything(self):
        for base in ("", "0" * 40, "f" * 40):
            self.assertEqual(self.run_main("code", "--base", base), (0, "true"), base)
        self.assertEqual(self.run_main("code"), (0, "true"))


class Mutation(Repository):
    def changed(self, *paths, base=None):
        for path in paths:
            self.write(path, "changed")
        self.commit()
        return json.loads(self.run_main("mutation", "--base", base or self.first)[1])

    def test_a_module_and_what_is_built_from_it(self):
        self.assertEqual(self.changed("ir/src/main/scala/A.scala"), ["ir", "a-adapter"])

    def test_through_another_module(self):
        self.assertEqual(self.changed("contract/src/main/scala/A.scala"), ["kit", "a-adapter", "b-adapter"])

    def test_tests_and_build_files_count(self):
        self.assertEqual(self.changed("b-adapter/src/test/scala/ASpec.scala"), ["b-adapter"])
        self.assertEqual(self.changed("a-adapter/project/plugins.sbt"), ["a-adapter", "b-adapter"])

    def test_what_cannot_change_a_score(self):
        self.assertEqual(self.changed("ir/foss-baseline.txt", "ir/README.md", "harness/A.scala", "docs/a.md"), [])

    def test_the_mutation_workflow_itself(self):
        self.assertEqual(self.changed(s.MUTATION_WORKFLOW), ["ir", "kit", "a-adapter", "b-adapter"])

    def test_no_base_is_everything(self):
        self.assertEqual(json.loads(self.run_main("mutation", "--base", "")[1]), ["ir", "kit", "a-adapter", "b-adapter"])

    def test_a_pull_request_is_scored_on_its_main_scala_files_only(self):
        self.write("ir/src/test/scala/ASpec.scala", "t")
        self.write("kit/src/main/resources/a.yaml", "t")
        self.write("a-adapter/src/main/scala/A.scala", "t")
        self.commit()
        self.assertEqual(json.loads(self.run_main("mutation", "--pr-base", self.first)[1]), ["a-adapter"])


class Passed(Repository):
    def covers(self, *passed):
        with mock.patch.object(s, "fetch_passed", return_value=list(passed)) as fetch, \
             mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "o/r"}):
            result = self.run_main("mutation-passed")
        fetch.assert_called_once_with("o/r", "mutation.yml")
        return result

    def test_covered_by_a_run_on_this_code(self):
        self.write("docs/b.md", "y")
        self.commit()
        self.assertEqual(self.covers(self.first)[0], 0)

    def test_covered_by_a_run_on_a_later_commit_with_the_same_code(self):
        self.write("docs/b.md", "y")
        later = self.commit()
        self.git("checkout", "-q", self.first)
        self.assertEqual(self.covers(later)[0], 0)

    def test_an_older_run_covers_code_put_back_as_it_was(self):
        self.write("ir/a.txt", "y")
        second = self.commit()
        self.git("rm", "-q", "ir/a.txt")
        self.commit()
        self.assertEqual(self.covers(second, self.first)[0], 0)

    def test_code_changed_since(self):
        self.write("b-adapter/a.txt", "y")
        self.commit()
        status, said = self.covers(self.first)
        self.assertEqual(status, 1)
        self.assertIn("Not mutation-tested as they are now: b-adapter.", said)

    def test_no_run_has_passed(self):
        status, said = self.covers()
        self.assertEqual(status, 1)
        self.assertIn("ir, kit, a-adapter, b-adapter", said)

    def test_only_successful_runs_of_main_itself_count(self):
        def run(sha, conclusion="success", branch="main", event="push"):
            return {"head_sha": sha, "conclusion": conclusion, "head_branch": branch, "event": event}
        runs = [run("a", conclusion="failure"), run("b", branch="other"), run("c", event="pull_request"), run("d"),
                run("e", event="schedule"), run("f", event="workflow_dispatch"), run("g", conclusion=None)]
        self.assertEqual(s.passed_runs({"workflow_runs": runs}), ["d", "e", "f"])


class ThisRepository(unittest.TestCase):
    def test_what_the_adapters_are_built_from(self):
        self.assertEqual(s.built_from(ROOT, "spark-adapter"),
                         {"spark-adapter", "contract", "ir", "fingerprint", "verification-core", "adapter-testkit"})
        self.assertNotIn("spark-adapter", s.built_from(ROOT, "beam-adapter"))


if __name__ == "__main__":
    unittest.main()
