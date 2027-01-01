"""Runs spark-release.sh against a fake `gh` that records what it was asked to do."""
import hashlib
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "spark-release.sh"

FAKE_GH = """#!/usr/bin/env bash
echo "$*" >> "$GH_LOG"
if [ "$1 $2" = "release view" ]; then
  [ -n "${GH_EXISTS:-}" ] && exit 0 || exit 1
fi
if [ "$1 $2" = "release create" ]; then
  # keep a copy of the checksum files, which the script's temporary folder does not outlive
  for arg in "$@"; do
    case "$arg" in *.sha256) cat "$arg" >> "$GH_LOG.sha256" ;; esac
  done
fi
if [ "$1" = "api" ]; then
  printf '{"workflow_runs": [{"conclusion": "success", "head_branch": "main", "event": "schedule", "head_sha": "%s"}]}' "$GH_PASSED"
fi
"""


@unittest.skipIf(os.name == "nt", "a bash script, run on Linux")
class SparkReleaseTest(unittest.TestCase):
    def run_script(self, jars=("invaract-spark-adapter-1.2.3.jar",), notes="1.2.3", exists=False, mutation_passed=True,
                   spark4=("4.1/assembly/invaract-spark-adapter-4.1_2.13-1.2.3.jar",)):
        root = Path(self.temp.name)
        target = root / "spark-adapter" / "target" / "scala-2.12"
        target.mkdir(parents=True)
        for jar in jars:
            (target / jar).write_bytes(b"jar bytes")
        for jar in spark4:
            path = root / "spark-adapter" / "target" / f"spark-{jar}"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"spark 4 jar bytes")
        if notes:
            (root / "docs" / "releases").mkdir(parents=True)
            (root / "docs" / "releases" / f"spark-{notes}.md").write_text("notes")
        gh = root / "bin" / "gh"
        gh.parent.mkdir()
        gh.write_text(FAKE_GH)
        gh.chmod(0o755)
        env = dict(os.environ, PATH=f"{gh.parent}:{os.environ['PATH']}", GH_LOG=str(root / "gh.log"), JAR_SHA="abc123")
        env.pop("GH_EXISTS", None)
        # ci_scope.py asks which commits mutation testing passed on, and compares this one with them
        (root / "modules.json").write_text('{"modules": [{"name": "spark-adapter", "mutation": true}]}')
        (root / "spark-adapter" / "build.sbt").write_text("")
        git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        for command in (["init", "-q"], ["add", "spark-adapter/build.sbt", "modules.json"], ["commit", "-qm", "x"]):
            subprocess.run([*git, *command], cwd=root, check=True)
        head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, check=True, capture_output=True, text=True).stdout.strip()
        env.update(GITHUB_REPOSITORY="o/r", GH_PASSED=head if mutation_passed else "f" * 40)
        if exists:
            env["GH_EXISTS"] = "1"
        done = subprocess.run(["bash", str(SCRIPT)], cwd=root, env=env, capture_output=True, text=True)
        log = root / "gh.log"
        return done, (log.read_text().splitlines() if log.exists() else [])

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def test_a_new_version_is_released_from_the_tested_commit_with_its_notes_and_checksum(self):
        done, calls = self.run_script()
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(calls[0], "release view spark-v1.2.3")
        self.assertIn("actions/workflows/mutation.yml/runs", calls[1])
        create = calls[2]
        self.assertIn("release create spark-v1.2.3 --target abc123", create)
        self.assertIn("--notes-file docs/releases/spark-1.2.3.md", create)
        self.assertIn("invaract-spark-adapter-1.2.3.jar.sha256", create)
        self.assertIn("invaract-spark-adapter-4.1_2.13-1.2.3.jar.sha256", create)
        checksums = {name: digest for digest, name in (line.split() for line in (Path(self.temp.name) / "gh.log.sha256").read_text().splitlines())}
        self.assertEqual(checksums, {
            "invaract-spark-adapter-1.2.3.jar": hashlib.sha256(b"jar bytes").hexdigest(),
            "invaract-spark-adapter-4.1_2.13-1.2.3.jar": hashlib.sha256(b"spark 4 jar bytes").hexdigest(),
        })

    def test_without_this_version_s_spark_4_jar_nothing_is_released(self):
        for spark4 in ((), ("4.1/assembly/invaract-spark-adapter-4.1_2.13-1.2.2.jar",)):
            self.temp.cleanup()
            self.temp = tempfile.TemporaryDirectory()
            done, calls = self.run_script(spark4=spark4)
            self.assertEqual(done.returncode, 1, spark4)
            self.assertIn("expected the Spark 4 jar of version 1.2.3", done.stderr)
            self.assertEqual(calls, [], spark4)

    def test_a_version_already_released_is_left_alone(self):
        done, calls = self.run_script(exists=True)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(calls, ["release view spark-v1.2.3"])

    def test_a_version_without_release_notes_is_not_released(self):
        done, calls = self.run_script(notes=None)
        self.assertEqual(done.returncode, 1)
        self.assertIn("docs/releases/spark-1.2.3.md is missing", done.stderr)
        self.assertEqual(calls, ["release view spark-v1.2.3"])

    def test_a_version_mutation_testing_has_not_passed_on_is_held_without_failing(self):
        done, calls = self.run_script(mutation_passed=False)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("::warning title=spark-v1.2.3 is held::Not mutation-tested as they are now: spark-adapter.", done.stdout)
        self.assertFalse([c for c in calls if c.startswith("release create")])

    def test_the_sbt_jars_beside_it_are_not_mistaken_for_it(self):
        done, calls = self.run_script(jars=("invaract-spark-adapter-1.2.3.jar", "invaract-spark-adapter_2.12-1.2.3.jar"))
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("release create spark-v1.2.3 ", calls[2])

    def test_two_versions_or_no_jar_stop_without_calling_gh(self):
        for jars in ((), ("invaract-spark-adapter-1.2.3.jar", "invaract-spark-adapter-1.2.4.jar")):
            self.temp.cleanup()
            self.temp = tempfile.TemporaryDirectory()
            done, calls = self.run_script(jars=jars)
            self.assertEqual(done.returncode, 1, jars)
            self.assertEqual(calls, [], jars)


if __name__ == "__main__":
    unittest.main()
