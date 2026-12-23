"""package_scan.py: every package list in the repository is scanned, and read as npm and pip would install it."""
import contextlib
import io
import json
import subprocess
import tempfile
import unittest
import unittest.mock
from pathlib import Path

import foss_scan as fs
import package_scan as ps

ROOT = Path(__file__).resolve().parents[2]


def entry(version, **more):
    return {"version": version, "resolved": "https://registry.npmjs.org/x.tgz", "integrity": "sha512-x", **more}


LOCK = {"packages": {
    "": {"dependencies": {"a": "1"}, "devDependencies": {"@s/dev": "1"}},
    "node_modules/a": entry("1.0.0", dependencies={"b": "1"}),
    "node_modules/b": entry("2.0.0", peerDependencies={"c": "1", "absent": "1"}),
    "node_modules/a/node_modules/b": entry("1.0.0", optionalDependencies={"c": "1"}),
    "node_modules/c": entry("3.0.0"),
    "node_modules/@s/dev": entry("4.0.0", dependencies={"b": "2"}),
}}


class Lists(unittest.TestCase):
    def test_every_package_list_in_the_repository_is_scanned(self):
        tracked = subprocess.run(["git", "ls-files", "*package-lock.json", "*requirements*.txt", "*pyproject.toml", "*uv.lock", "*poetry.lock",
                                  "*Pipfile.lock", "*yarn.lock", "*pnpm-lock.yaml"], cwd=ROOT, capture_output=True, text=True, check=True)
        listed = {f for m in ps.MANIFESTS for f in m.files}
        # the scanner's own uv: one tool, pinned with hashes, which resolves names and runs nothing it downloads
        self.assertEqual(set(tracked.stdout.split()) - listed - {".github/foss/requirements.txt"}, set())
        for f in listed:
            self.assertTrue((ROOT / f).is_file(), f)

    def test_the_baseline_parses_and_names_lists_that_exist(self):
        for key, disposition in fs.parse_baseline((ROOT / ps.BASELINE).read_text()).items():
            self.assertIn(key.split(" ")[2], {f"from:{m.directory}" for m in ps.MANIFESTS})
            self.assertRegex(disposition, "^(accepted|fixing): .")


class Npm(unittest.TestCase):
    def test_the_packages_and_what_brings_each_in(self):
        packages, problems = ps.npm_packages(LOCK, "site", fs.BUILD)
        self.assertEqual(problems, [])
        self.assertEqual({k: p.parents for k, p in packages.items()},
                         {"a@1.0.0": {"site"}, "b@1.0.0": {"a"}, "b@2.0.0": {"@s/dev"}, "c@3.0.0": {"b"}, "@s/dev@4.0.0": {"site"}})
        self.assertEqual(packages["@s/dev@4.0.0"].purl, "pkg:npm/%40s/dev@4.0.0")
        self.assertEqual(fs.path_to(packages["b@2.0.0"], {"b@2.0.0": packages["b@2.0.0"], "@s/dev@4.0.0": packages["@s/dev@4.0.0"]}),
                         ["site", "@s/dev", "b"])

    def test_a_package_from_elsewhere_or_without_a_checksum_is_a_problem(self):
        for changed in ({"resolved": "https://example.com/a.tgz"}, {"integrity": ""}):
            lock = {"packages": {"": {}, "node_modules/a": {**entry("1.0.0"), **changed}}}
            self.assertEqual(len(ps.npm_packages(lock, "site", fs.BUILD)[1]), 1)

    def test_an_empty_lockfile_is_an_error(self):
        with self.assertRaises(fs.ScanError):
            ps.npm_packages({"packages": {}}, "site", fs.BUILD)


class Python(unittest.TestCase):
    def test_what_the_test_extra_alone_brings_in_is_test_only(self):
        resolved = "app==1.0\nshared==1.0  # via app, py-test\npy-test==9.0\nplug.In==1.0  # via py-test\nboth==1.0  # via py-test\n"
        packages = ps.python_packages(resolved, "pkg", fs.SHIPPED, ["app>=1"], ("py_test[x]>=7", "Both"))
        self.assertEqual({p.name: (p.reach, sorted(p.parents)) for p in packages.values()}, {
            "app": (fs.SHIPPED, ["pkg"]), "shared": (fs.SHIPPED, ["app", "py-test"]), "py-test": (fs.TEST, ["pkg"]),
            "plug-in": (fs.TEST, ["py-test"]), "both": (fs.TEST, ["pkg"])})

    def test_a_requirement_also_brought_in_by_another_keeps_its_reach(self):
        packages = ps.python_packages("app==1\ndep==1  # via app\n", "pkg", fs.SHIPPED, ["app"], ("dep",))
        self.assertEqual(packages["dep@1"].reach, fs.SHIPPED)

    def test_a_line_that_is_no_pin_is_an_error(self):
        with self.assertRaises(fs.ScanError):
            ps.python_packages("app>=1\n", "pkg", fs.SHIPPED, ["app"])

    def test_pyproject(self):
        needs, tests = ps.pyproject_requirements("""[project]
            dependencies = ["pyarrow>=15"]
            [project.optional-dependencies]
            pandas = ["pandas>=2.2"]
            lint = ["invaract-lint>=0.1"]
            test = ["pytest>=7", "pandas>=2.2", "invaract"]""")
        self.assertEqual((needs, tests), (["pyarrow>=15", "pandas>=2.2"], ["pytest>=7"]))
        self.assertEqual(ps.pyproject_requirements("[project]\nname = 'x'"), ([], []))

    def test_requirements(self):
        self.assertEqual(ps.requirement_lines('# a\na==1 # why\nb==2 ; python_version < "3.11" \\\n    --hash=sha256:x \\\n    --hash=sha256:y\n\nc<2\n'),
                         ["a==1", 'b==2 ; python_version < "3.11"', "c<2"])


class Canary(unittest.TestCase):
    def test_reported_or_a_problem(self):
        for eco, (name, version, advisory) in ps.CANARIES.items():
            osv = {"results": [{"packages": [{"package": {"name": name, "version": version}, "groups": [{"ids": [advisory]}]}]}]}
            self.assertEqual(ps.canary_problems(eco, osv), [])
            osv["results"][0]["packages"][0]["groups"] = []
            self.assertEqual(len(ps.canary_problems(eco, osv)), 1)
            self.assertEqual(len(ps.canary_problems(eco, {})), 1)


class Advice(unittest.TestCase):
    NPM, PINS = ps.Manifest("site", "npm", fs.BUILD), ps.Manifest("py", "requirements", fs.TEST)

    def finding(self, path, fix="2.0"):
        return fs.Finding("GHSA-1", [], "", "", "High", "", [], path[-1], "1.0", fs.BUILD, None, path, fix, [fix] if fix else [], manifest="site")

    def test_where_the_change_goes(self):
        self.assertIn("in `site/package.json` to 2.0", ps.advise(self.finding(["site", "a"]), self.NPM))
        self.assertIn("If a doesn't allow 2.0 yet, add `\"b\": \"^2.0\"` to `overrides`", ps.advise(self.finding(["site", "a", "b"]), self.NPM))
        self.assertIn("in `py/requirements.txt` to 2.0", ps.advise(self.finding(["py", "a"]), self.PINS))
        self.assertIn("so a (or another package here) doesn't allow 2.0", ps.advise(self.finding(["py", "a", "b"]), self.PINS))
        self.assertIn("No fixed release", ps.advise(self.finding(["site", "a"], None), self.NPM))

    def test_the_baseline_key_names_the_list(self):
        self.assertEqual(self.finding(["site", "@s/a"]).key, "GHSA-1 @s/a@1.0 from:site")

    def test_scoped_names_are_kept_whole_in_the_report(self):
        self.assertEqual((fs.short_name("@s/a@1.0"), fs.short_name("@s/a"), fs.short_name("g:a@1.0")), ("@s/a", "@s/a", "a"))
        [action] = fs.fix_plan([self.finding(["site", "@s/a"])])
        self.assertEqual(action.describe(), "Upgrade `@s/a` from 1.0 to 2.0 or later")
        self.assertIn("**@s/a** 1.0 → 2.0", fs.action_line(action))


class Scan(unittest.TestCase):
    """The whole scan, with a scanner and a uv that answer from files: the gate, the reports and the baseline."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for m in ps.MANIFESTS:
            (self.root / m.directory).mkdir(parents=True, exist_ok=True)
            for f in m.files:
                (self.root / f).write_text({"npm": json.dumps(LOCK), "pyproject": "[project]\nname='x'\n", "requirements": "# none\n"}[m.kind])
        (self.root / ps.BASELINE).parent.mkdir(parents=True, exist_ok=True)
        # reports every package of the SBOM as scanned, and `vulnerable` and the canaries with an advisory
        (self.root / "osv").write_text("""#!/usr/bin/env python3
import json, os, sys
bom = json.load(open(sys.argv[sys.argv.index("-L") + 1]))
bad = {"lodash": "GHSA-p6mc-m468-83gw", "pyyaml": "GHSA-6757-jp84-gxfx", os.environ.get("VULNERABLE", ""): "GHSA-new"}
print(json.dumps({"results": [{"packages": [{"package": {"name": c["name"], "version": c["version"]},
    **({"vulnerabilities": [{"id": bad[c["name"]]}], "groups": [{"ids": [bad[c["name"]]]}]} if c["name"] in bad else {})}
    for c in bom["components"] if c["name"] != os.environ.get("UNREAD")]}]}))
""")
        (self.root / "osv").chmod(0o755)

    def scan(self, *args, **env):
        with unittest.mock.patch.dict("os.environ", env), contextlib.redirect_stdout(io.StringIO()) as out, \
                contextlib.redirect_stderr(io.StringIO()):
            code = ps.main(["--root", str(self.root), "--osv-scanner", str(self.root / "osv"), *args])
        return code, out.getvalue()

    def test_clean_then_a_new_finding_then_recorded_then_stale(self):
        self.assertEqual(self.scan()[0], 0)
        code, out = self.scan(VULNERABLE="c")
        self.assertEqual(code, 1)
        sites = sum(m.kind == "npm" for m in ps.MANIFESTS)
        self.assertIn(f"{sites} findings not in the baseline", out)  # one per list the package is in
        comment = (self.root / "target/foss-packages/comment.md").read_text()
        self.assertTrue(comment.startswith("<!-- invaract-foss-scan:packages -->"))
        self.assertIn(ps.BASELINE, comment)
        self.assertEqual(self.scan("--update-baseline", VULNERABLE="c")[0], 0)
        self.assertIn("GHSA-new c@3.0.0 from:docs-site | untriaged", (self.root / ps.BASELINE).read_text())
        self.assertEqual(self.scan()[0], 1)

    def test_a_package_the_scanner_did_not_read_fails(self):
        code, out = self.scan(UNREAD="c")
        self.assertEqual(code, 1)
        self.assertIn("did not read 1 of docs-site's 5 packages: c@3.0.0", out)

    def test_a_scanner_that_reports_nothing_fails(self):
        self.assertEqual(self.scan(UNREAD="lodash")[0], 1)

    def test_a_pull_request_that_changes_no_list_is_warned_not_failed(self):
        def git(*a):
            subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *a], cwd=self.root, check=True, capture_output=True)
        git("init", "-q"), git("add", "."), git("commit", "-qm", "base")
        base = subprocess.run(["git", "rev-parse", "HEAD"], cwd=self.root, capture_output=True, text=True).stdout.strip()
        (self.root / "README.md").write_text("x")
        git("add", "README.md"), git("commit", "-qm", "docs")
        self.assertEqual(self.scan("--pr-base", base, VULNERABLE="c")[0], 0)
        self.assertEqual([self.scan("--plan", "--pr-base", b)[1].strip() for b in (base, "0" * 40, "f" * 40)], ["false", "true", "true"])
        (self.root / "docs-site/package.json").write_text("{}")
        git("add", "docs-site"), git("commit", "-qm", "list")
        self.assertEqual(self.scan("--pr-base", base, VULNERABLE="c")[0], 1)
        self.assertEqual(self.scan("--plan", "--pr-base", base)[1].strip(), "true")
        self.assertEqual(self.scan("--plan")[1].strip(), "true")


if __name__ == "__main__":
    unittest.main()
