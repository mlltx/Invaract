import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

import pin_actions as pa

A, B = "a" * 40, "b" * 40


def fake(repo, ref):
    return {("actions/checkout", "v7"): A, ("github/codeql-action", "v4"): B, ("pypa/gh-action-pypi-publish", "release"): B}[(repo, ref)]


class PinText(unittest.TestCase):
    def pin(self, text, resolver=fake):
        return pa.pin_text(text, resolver)

    def test_a_tag_becomes_a_commit_with_the_tag_as_a_comment(self):
        out, changes = self.pin("      - uses: actions/checkout@v7\n")
        self.assertEqual(out, f"      - uses: actions/checkout@{A} # v7\n")
        self.assertEqual(changes, [(1, "actions/checkout", "v7", A)])

    def test_an_action_inside_a_repository_resolves_the_repository(self):
        seen = []
        out, _ = self.pin("    uses: github/codeql-action/init@v4", lambda r, ref: seen.append((r, ref)) or B)
        self.assertEqual(seen, [("github/codeql-action", "v4")])
        self.assertEqual(out, f"    uses: github/codeql-action/init@{B} # v4")

    def test_a_branch_ref_is_pinned_too(self):
        out, _ = self.pin("uses: pypa/gh-action-pypi-publish@release")
        self.assertEqual(out, f"uses: pypa/gh-action-pypi-publish@{B} # release")

    def test_quotes_are_kept_and_an_existing_comment_is_kept_after_the_version(self):
        out, _ = self.pin("  - uses: 'actions/checkout@v7'  # needed for submodules")
        self.assertEqual(out, f"  - uses: 'actions/checkout@{A}' # v7 (needed for submodules)")
        out, _ = self.pin('  uses: "actions/checkout@v7"')
        self.assertEqual(out, f'  uses: "actions/checkout@{A}" # v7')

    def test_what_is_already_pinned_or_not_a_remote_action_is_left_alone(self):
        text = "\n".join([f"- uses: actions/checkout@{A} # v7", "- uses: ./.github/actions/setup-jdk-sbt", "- uses: docker://alpine:3.20",
                          "- run: echo uses actions/checkout@v7", "  name: uses: not a step", "# uses: actions/checkout@v7"])
        out, changes = self.pin(text, lambda r, ref: self.fail("resolved something it should have left alone"))
        self.assertEqual((out, changes), (text, []))

    def test_several_lines_and_the_line_numbers(self):
        out, changes = self.pin("a: 1\nuses: actions/checkout@v7\nb: 2\nuses: github/codeql-action/init@v4\n")
        self.assertEqual([c[0] for c in changes], [2, 4])
        self.assertEqual(out.count("# v"), 2)
        self.assertTrue(out.endswith("\n"))

    def test_repo_of(self):
        self.assertEqual(pa.repo_of("actions/checkout"), "actions/checkout")
        self.assertEqual(pa.repo_of("github/codeql-action/upload-sarif"), "github/codeql-action")


class Resolve(unittest.TestCase):
    def ls(self, stdout, code=0, err=""):
        return mock.patch.object(pa.subprocess, "run", return_value=mock.Mock(returncode=code, stdout=stdout, stderr=err))

    def test_an_annotated_tag_resolves_to_its_peeled_commit(self):
        out = f"{'1' * 40}\trefs/tags/v7\n{A}\trefs/tags/v7^{{}}\n"
        with self.ls(out) as run:
            self.assertEqual(pa.resolve("actions/checkout", "v7"), A)
        self.assertEqual(run.call_args[0][0][:3], ["git", "ls-remote", "https://github.com/actions/checkout.git"])

    def test_a_lightweight_tag_and_a_branch(self):
        with self.ls(f"{B}\trefs/tags/v1\n"):
            self.assertEqual(pa.resolve("o/r", "v1"), B)
        with self.ls(f"{A}\trefs/heads/release\n"):
            self.assertEqual(pa.resolve("o/r", "release"), A)

    def test_a_tag_wins_over_a_branch_of_the_same_name(self):
        with self.ls(f"{A}\trefs/heads/v1\n{B}\trefs/tags/v1\n"):
            self.assertEqual(pa.resolve("o/r", "v1"), B)

    def test_nothing_that_is_not_a_commit_is_ever_used(self):
        with self.ls("not-a-sha\trefs/tags/v1\n"), self.assertRaises(pa.PinError):
            pa.resolve("o/r", "v1")
        with self.ls(""), self.assertRaises(pa.PinError) as e:
            pa.resolve("o/r", "v9")
        self.assertIn("o/r has no tag or branch 'v9'", str(e.exception))

    def test_a_failing_git(self):
        with self.ls("", code=128, err="fatal: not found"), self.assertRaises(pa.PinError) as e:
            pa.resolve("o/r", "v1")
        self.assertIn("fatal: not found", str(e.exception))


class Main(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / ".github" / "workflows").mkdir(parents=True)
        (self.root / ".github" / "actions" / "x").mkdir(parents=True)
        self.wf = self.root / ".github" / "workflows" / "t.yml"
        self.wf.write_text("steps:\n  - uses: actions/checkout@v7\n  - uses: actions/checkout@v7\n")
        self.action = self.root / ".github" / "actions" / "x" / "action.yml"
        self.action.write_text("runs:\n  steps:\n    - uses: github/codeql-action/init@v4\n")

    def tearDown(self):
        self.tmp.cleanup()

    def run_main(self, *argv, resolver=fake):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = pa.main(list(argv), resolver=resolver, root=self.root)
        return code, out.getvalue(), err.getvalue()

    def test_pins_workflows_and_composite_actions_and_resolves_each_ref_once(self):
        calls = []
        code, out, _ = self.run_main(resolver=lambda r, ref: calls.append((r, ref)) or fake(r, ref))
        self.assertEqual(code, 0)
        self.assertIn(f"actions/checkout@{A} # v7", self.wf.read_text())
        self.assertIn(f"github/codeql-action/init@{B} # v4", self.action.read_text())
        self.assertEqual(sorted(calls), [("actions/checkout", "v7"), ("github/codeql-action", "v4")])
        self.assertIn("3 action reference(s) pinned.", out)

    def test_pinning_twice_changes_nothing_more(self):
        self.run_main()
        before = self.wf.read_text()
        code, out, _ = self.run_main()
        self.assertEqual((code, self.wf.read_text()), (0, before))
        self.assertIn("0 action reference(s) pinned.", out)

    def test_dry_run_and_check_change_nothing(self):
        before = self.wf.read_text()
        code, out, _ = self.run_main("--dry-run")
        self.assertEqual((code, self.wf.read_text()), (0, before))
        self.assertIn("3 action reference(s) to pin.", out)
        code, out, _ = self.run_main("--check")
        self.assertEqual((code, self.wf.read_text()), (1, before))

    def test_check_passes_when_everything_is_pinned(self):
        self.run_main()
        self.assertEqual(self.run_main("--check")[0], 0)

    def test_named_files_only(self):
        code, _, _ = self.run_main(str(self.wf))
        self.assertEqual(code, 0)
        self.assertIn(f"@{A}", self.wf.read_text())
        self.assertIn("init@v4", self.action.read_text())

    def test_an_unresolvable_ref_stops_with_nothing_written(self):
        def bad(repo, ref):
            if repo == "github/codeql-action":
                raise pa.PinError("github/codeql-action has no tag or branch 'v4'")
            return fake(repo, ref)
        before = self.action.read_text()
        code, _, err = self.run_main(resolver=bad)
        self.assertEqual(code, 2)
        self.assertIn("pin-actions: github/codeql-action has no tag or branch 'v4'", err)
        self.assertEqual(self.action.read_text(), before)

    def test_files_are_found_by_both_extensions(self):
        (self.root / ".github" / "workflows" / "u.yaml").write_text("uses: actions/checkout@v7\n")
        self.assertEqual(len(pa.workflow_files(self.root, [])), 3)


if __name__ == "__main__":
    unittest.main()
