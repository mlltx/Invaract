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
  # keep a copy of the checksum file, which the script's temporary folder does not outlive
  for arg in "$@"; do
    case "$arg" in *.sha256) cp "$arg" "$GH_LOG.sha256" ;; esac
  done
fi
"""


@unittest.skipIf(os.name == "nt", "a bash script, run on Linux")
class SparkReleaseTest(unittest.TestCase):
    def run_script(self, jars=("invaract-spark-adapter-1.2.3.jar",), notes="1.2.3", exists=False):
        root = Path(self.temp.name)
        target = root / "spark-adapter" / "target" / "scala-2.12"
        target.mkdir(parents=True)
        for jar in jars:
            (target / jar).write_bytes(b"jar bytes")
        if notes:
            (root / "docs" / "releases").mkdir(parents=True)
            (root / "docs" / "releases" / f"spark-{notes}.md").write_text("notes")
        gh = root / "bin" / "gh"
        gh.parent.mkdir()
        gh.write_text(FAKE_GH)
        gh.chmod(0o755)
        env = dict(os.environ, PATH=f"{gh.parent}:{os.environ['PATH']}", GH_LOG=str(root / "gh.log"), JAR_SHA="abc123")
        env.pop("GH_EXISTS", None)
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
        create = calls[1]
        self.assertIn("release create spark-v1.2.3 --target abc123", create)
        self.assertIn("--notes-file docs/releases/spark-1.2.3.md", create)
        self.assertIn("invaract-spark-adapter-1.2.3.jar.sha256", create)
        checksum = (Path(self.temp.name) / "gh.log.sha256").read_text().split()
        self.assertEqual(checksum, [hashlib.sha256(b"jar bytes").hexdigest(), "invaract-spark-adapter-1.2.3.jar"])

    def test_a_version_already_released_is_left_alone(self):
        done, calls = self.run_script(exists=True)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(calls, ["release view spark-v1.2.3"])

    def test_a_version_without_release_notes_is_not_released(self):
        done, calls = self.run_script(notes=None)
        self.assertEqual(done.returncode, 1)
        self.assertIn("docs/releases/spark-1.2.3.md is missing", done.stderr)
        self.assertEqual(calls, ["release view spark-v1.2.3"])

    def test_the_sbt_jars_beside_it_are_not_mistaken_for_it(self):
        done, calls = self.run_script(jars=("invaract-spark-adapter-1.2.3.jar", "invaract-spark-adapter_2.12-1.2.3.jar"))
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("release create spark-v1.2.3 ", calls[1])

    def test_two_versions_or_no_jar_stop_without_calling_gh(self):
        for jars in ((), ("invaract-spark-adapter-1.2.3.jar", "invaract-spark-adapter-1.2.4.jar")):
            self.temp.cleanup()
            self.temp = tempfile.TemporaryDirectory()
            done, calls = self.run_script(jars=jars)
            self.assertEqual(done.returncode, 1, jars)
            self.assertEqual(calls, [], jars)


if __name__ == "__main__":
    unittest.main()
