"""sbt-retry: runs sbt again only when it failed resolving a dependency a repository refused or dropped."""
import os
import shutil
import subprocess
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sbt-retry")
REPOSITORIES = os.path.join(os.path.dirname(SCRIPT), "maven-mirror.repositories")

# As the real runs printed them (PR #246, run 47334859775; PR #240, run 46582840947)
LAUNCHER_429 = (
    "[error] [launcher] xsbt.boot.internal.shaded.coursier.error.ResolutionError$CantDownloadModule: "
    "Error downloading org.scala-sbt:sbt:1.9.8\n"
    "  retryable HTTP error: https://repo1.maven.org/maven2/org/scala-sbt/sbt/1.9.8/sbt-1.9.8.pom (HTTP 429)\n"
)
UPDATE_429 = (
    "[error] sbt.librarymanagement.ResolveException: Error downloading io.stryker-mutator:stryker4s-testrunner_2.12:1.1.1\n"
    "[error]   download error: Caught java.io.IOException (Server returned HTTP response code: 429 for URL: "
    "https://repo1.maven.org/maven2/io/stryker-mutator/stryker4s-testrunner_2.12/1.1.1/stryker4s-testrunner_2.12-1.1.1.pom)\n"
)
# Maven Central answering "not found" for sbt itself, a release it has, as it did under load (PR #246, run 47444894421)
LAUNCHER_NOT_FOUND = (
    "[error] [launcher] xsbt.boot.internal.shaded.coursier.error.ResolutionError$CantDownloadModule: "
    "Error downloading org.scala-sbt:sbt:1.11.7\n"
    "  not found: /home/runner/.ivy2/local/org.scala-sbt/sbt/1.11.7/ivys/ivy.xml\n"
    "  not found: https://repo1.maven.org/maven2/org/scala-sbt/sbt/1.11.7/sbt-1.11.7.pom\n"
    "[error] [launcher] could not retrieve sbt 1.11.7\n"
)
NOT_FOUND = "[error] sbt.librarymanagement.ResolveException: Error downloading com.example:missing_2.12:1.0\n[error]   Not found\n"
TEST_FAILURE = "[info] *** 1 TEST FAILED ***\n[error] Failed tests: com.example.SomeSpec\n"
# a failing test that itself talks about 429s (OpenLineage delivery retries them) is still a failing test
TEST_FAILURE_ABOUT_429 = "[info] - retries an HTTP 429 *** FAILED ***\n[error] Failed tests: com.example.DeliverySpec\n"


class SbtRetry(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.calls = os.path.join(self.dir, "calls")

    def script(self, body):
        path = os.path.join(self.dir, "sbt")
        with open(path, "w") as f:
            f.write("#!/usr/bin/env bash\n" + body)
        os.chmod(path, 0o755)
        return path

    def fake_sbt(self, *outcomes):
        """A stand-in for sbt: its n-th run prints outcomes[n]'s text, as written, and exits with its status; runs past
        the last repeat the last."""
        for i, (status, text) in enumerate(outcomes, start=1):
            with open(os.path.join(self.dir, f"out{i}"), "w") as f:
                f.write(text)
            with open(os.path.join(self.dir, f"status{i}"), "w") as f:
                f.write(str(status))
        open(self.calls, "w").close()
        return self.script(
            f'echo "$*" >> {self.calls!r}\n'
            f"n=$(wc -l < {self.calls!r}); [ $n -le {len(outcomes)} ] || n={len(outcomes)}\n"
            f'cat {self.dir!r}/out$n\n'
            f'exit $(cat {self.dir!r}/status$n)\n')

    def run_wrapper(self, sbt, attempts="4", args=("-batch", "test"), real=True):
        env = dict(os.environ, INVARACT_SBT_ATTEMPTS=attempts, INVARACT_SBT_RETRY_DELAY="0")
        if real:
            env["INVARACT_REAL_SBT"] = sbt
        else:
            env.pop("INVARACT_REAL_SBT", None)
        return subprocess.run([SCRIPT, *args], env=env, capture_output=True, text=True)

    def calls_made(self):
        with open(self.calls) as f:
            return f.read().splitlines()

    def test_success_runs_once_and_passes_output_and_arguments_through(self):
        result = self.run_wrapper(self.fake_sbt((0, "[success] Total time: 1 s\n")), args=("-batch", "testOnly *Spec"))
        self.assertEqual(result.returncode, 0)
        self.assertIn("[success] Total time: 1 s", result.stdout)
        self.assertEqual(self.calls_made(), ["-batch testOnly *Spec"])

    def test_a_rate_limited_launcher_is_run_again_until_it_succeeds(self):
        result = self.run_wrapper(self.fake_sbt((1, LAUNCHER_429), (1, LAUNCHER_429), (0, "[success]\n")))
        self.assertEqual(result.returncode, 0)
        self.assertEqual(len(self.calls_made()), 3)
        self.assertEqual(result.stdout.count("::warning::sbt could not download a dependency"), 2)
        self.assertIn("attempt 2 of 4", result.stdout)
        self.assertIn("attempt 3 of 4", result.stdout)
        self.assertIn("(HTTP 429)\n", result.stdout, "the output as sbt printed it, line by line")

    def test_a_rate_limited_update_is_run_again(self):
        result = self.run_wrapper(self.fake_sbt((1, UPDATE_429), (0, "[success]\n")))
        self.assertEqual(result.returncode, 0)
        self.assertEqual(len(self.calls_made()), 2)

    def test_the_launcher_not_finding_sbt_itself_is_run_again(self):
        result = self.run_wrapper(self.fake_sbt((1, LAUNCHER_NOT_FOUND), (0, "[success]\n")))
        self.assertEqual(result.returncode, 0)
        self.assertEqual(len(self.calls_made()), 2)

    def test_it_gives_up_after_the_attempts_with_sbts_own_status(self):
        result = self.run_wrapper(self.fake_sbt((3, LAUNCHER_429)), attempts="3")
        self.assertEqual(result.returncode, 3)
        self.assertEqual(len(self.calls_made()), 3)
        self.assertEqual(result.stdout.count("::warning::"), 2, "no warning after the last attempt")

    def test_one_attempt_means_no_retry(self):
        result = self.run_wrapper(self.fake_sbt((1, LAUNCHER_429)), attempts="1")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(len(self.calls_made()), 1)

    def test_a_missing_artifact_is_not_retried(self):
        result = self.run_wrapper(self.fake_sbt((1, NOT_FOUND)))
        self.assertEqual(result.returncode, 1)
        self.assertEqual(len(self.calls_made()), 1, "not found is not a refusal: another attempt would not help")

    def test_a_failing_test_is_not_retried(self):
        for output in (TEST_FAILURE, TEST_FAILURE_ABOUT_429):
            with self.subTest(output=output):
                result = self.run_wrapper(self.fake_sbt((1, output)))
                self.assertEqual(result.returncode, 1)
                self.assertEqual(len(self.calls_made()), 1)
                self.assertNotIn("::warning::", result.stdout)

    def test_a_download_refused_early_in_a_run_that_then_fails_a_test_is_not_retried(self):
        # a recovered download, or a test logging one, long before the run ends: only the end says why sbt stopped
        early = UPDATE_429 + "".join(f"[info] - test {i}\n" for i in range(300))
        result = self.run_wrapper(self.fake_sbt((1, early + TEST_FAILURE)))
        self.assertEqual(result.returncode, 1)
        self.assertEqual(len(self.calls_made()), 1)

    def test_stderr_is_passed_through_too(self):
        result = self.run_wrapper(self.script("echo to-stderr >&2\n"))
        self.assertEqual(result.returncode, 0)
        self.assertIn("to-stderr", result.stdout)

    def test_the_real_sbt_can_be_named_by_a_file_next_to_the_symlink_it_is_run_through(self):
        sbt = self.fake_sbt((0, "[success] Total time: 1 s\n"))
        link_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, link_dir, ignore_errors=True)
        os.symlink(SCRIPT, os.path.join(link_dir, "sbt"))
        with open(os.path.join(link_dir, "real-sbt"), "w") as f:
            f.write(sbt + "\n")
        env = dict(os.environ, INVARACT_SBT_ATTEMPTS="1", INVARACT_SBT_RETRY_DELAY="0")
        env.pop("INVARACT_REAL_SBT", None)
        result = subprocess.run([os.path.join(link_dir, "sbt"), "-batch", "test"], env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls_made(), ["-batch test"])

    def test_the_environment_variable_wins_over_the_file(self):
        good = self.fake_sbt((0, "ok\n"))
        link_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, link_dir, ignore_errors=True)
        os.symlink(SCRIPT, os.path.join(link_dir, "sbt"))
        with open(os.path.join(link_dir, "real-sbt"), "w") as f:
            f.write("/nonexistent/sbt\n")
        env = dict(os.environ, INVARACT_REAL_SBT=good, INVARACT_SBT_ATTEMPTS="1")
        result = subprocess.run([os.path.join(link_dir, "sbt"), "test"], env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def installed(self, with_repositories):
        """The wrapper linked as `sbt` in a directory of its own, as setup-jdk-sbt installs it, over a fake sbt."""
        link_dir = os.path.join(tempfile.mkdtemp(), "with space")
        self.addCleanup(shutil.rmtree, os.path.dirname(link_dir), ignore_errors=True)
        os.mkdir(link_dir)
        os.symlink(SCRIPT, os.path.join(link_dir, "sbt"))
        if with_repositories:
            os.symlink(REPOSITORIES, os.path.join(link_dir, "sbt-repositories"))
        return link_dir

    def test_sbt_downloads_from_the_repositories_file_next_to_the_wrapper(self):
        link_dir = self.installed(with_repositories=True)
        sbt = self.script(f'printf "%s\\n" "$@" > {self.calls!r}\n')
        env = dict(os.environ, INVARACT_REAL_SBT=sbt)
        subprocess.run([os.path.join(link_dir, "sbt"), "-batch", "stryker --mutate a b"], env=env, check=True, capture_output=True)
        self.assertEqual(self.calls_made(), [
            "-Dsbt.override.build.repos=true", f"-Dsbt.repository.config={link_dir}/sbt-repositories",
            "-batch", "stryker --mutate a b"])

    def test_without_that_file_sbt_is_run_as_it_was_asked_to_be(self):
        link_dir = self.installed(with_repositories=False)
        env = dict(os.environ, INVARACT_REAL_SBT=self.fake_sbt((0, "ok\n")))
        subprocess.run([os.path.join(link_dir, "sbt"), "-batch", "test"], env=env, check=True, capture_output=True)
        self.assertEqual(self.calls_made(), ["-batch test"])

    def test_the_mirror_comes_after_local_and_before_maven_central(self):
        with open(REPOSITORIES) as f:
            lines = [line.strip() for line in f]
        self.assertEqual(lines[:4], ["[repositories]", "local", "maven-central-mirror: "
                                     "https://maven-central.storage-download.googleapis.com/maven2/", "maven-central"])

    def test_the_real_sbt_must_be_named(self):
        result = self.run_wrapper(self.script("exit 0\n"), real=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("INVARACT_REAL_SBT", result.stderr)


if __name__ == "__main__":
    unittest.main()
