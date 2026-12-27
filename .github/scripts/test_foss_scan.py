import io
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import foss_scan as fs


def comp(group, artifact, version, configs=("compile",), callers=None, meta=False, jars=()):
    c = fs.Component(group, artifact, version, set(configs), list(jars), {}, meta)
    for cfg in configs:
        c.callers_by_config[cfg] = set((callers or {}).get(cfg, set()))
    return c


def finding(**kw):
    base = dict(advisory="GHSA-aaaa-bbbb-cccc", aliases=["CVE-2025-1"], summary="s", details="d", severity="High",
                cvss="7.5", cwes=[], package="g.x:lib", version="1.0", reach=fs.TEST, container=None,
                path=["root:mod", "g.x:lib"], first_fix="1.1", fixes=["1.1"])
    base.update(kw)
    return fs.Finding(**base)


def record(package, ranges, severity="HIGH", rid="GHSA-aaaa-bbbb-cccc"):
    return {"id": rid, "summary": "a summary", "details": "some details", "database_specific": {"severity": severity},
            "affected": [{"package": {"ecosystem": "Maven", "name": package},
                          "ranges": [{"type": "ECOSYSTEM", "events": ev} for ev in ranges]}]}


class CompareVersions(unittest.TestCase):
    def check(self, a, b, expected):
        self.assertEqual(fs.compare_versions(a, b), expected, f"{a} vs {b}")
        self.assertEqual(fs.compare_versions(b, a), -expected, f"{b} vs {a}")

    def test_numbers_numerically(self):
        self.check("2.10.0", "2.9.9", 1)
        self.check("1.2", "1.2", 0)

    def test_missing_parts_equal_zero(self):
        self.check("1.0", "1", 0)
        self.check("1.0.0", "1", 0)
        self.check("2.13.4.2", "2.13.4", 1)

    def test_qualifiers(self):
        self.check("1.0-alpha1", "1.0-beta1", -1)
        self.check("1.0-beta1", "1.0-m1", -1)
        self.check("1.0-m1", "1.0-rc1", -1)
        self.check("1.0-rc1", "1.0-snapshot", -1)
        self.check("1.0-snapshot", "1.0", -1)
        self.check("1.0-rc1", "1.0", -1)
        self.check("1.0", "1.0.final", 0)
        self.check("1.0-sp1", "1.0", 1)
        self.check("1.0-cr1", "1.0-rc1", 0)

    def test_unknown_qualifier_after_known_ones(self):
        self.check("1.0-zzz", "1.0-sp", 1)
        self.check("1.0-jre", "1.0-android", 1)

    def test_number_after_qualifier(self):
        self.check("1.0.1", "1.0-rc1", 1)

    def test_jetty_and_guava_shapes(self):
        self.check("9.4.58.v20250814", "9.4.43.v20210629", 1)
        self.check("9.4.63", "9.4.58.v20250814", 1)
        self.check("33.7.2-jre", "30.1.1-jre", 1)


class FixedVersions(unittest.TestCase):
    def test_single_range(self):
        r = record("g:a", [[{"introduced": "0"}, {"fixed": "2.0"}]])
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.5"), ("2.0", ["2.0"]))

    def test_backported_lines_pick_the_containing_one(self):
        r = record("g:a", [[{"introduced": "1.59"}, {"fixed": "1.80.2"}], [{"introduced": "1.81.0"}, {"fixed": "1.81.1"}],
                           [{"introduced": "1.82"}, {"fixed": "1.84"}]])
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.78.1"), ("1.80.2", ["1.80.2", "1.81.1", "1.84"]))
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.83"), ("1.84", ["1.84"]))

    def test_events_in_one_range(self):
        r = record("g:a", [[{"introduced": "0"}, {"fixed": "1.2"}, {"introduced": "2.0"}, {"fixed": "2.3"}]])
        self.assertEqual(fs.fixed_versions(r, "g:a", "2.1")[0], "2.3")
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.0")[0], "1.2")

    def test_boundaries(self):
        r = record("g:a", [[{"introduced": "1.5"}, {"fixed": "2.0"}]])
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.5")[0], "2.0")  # introduced is affected
        # below introduced and at fixed: in no range; the next fix above is offered
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.4"), ("2.0", ["2.0"]))
        self.assertEqual(fs.fixed_versions(r, "g:a", "2.0"), (None, []))

    def test_open_range_has_no_fix(self):
        r = record("g:a", [[{"introduced": "0"}]])
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.0"), (None, []))

    def test_last_affected_has_no_fix(self):
        r = record("g:a", [[{"introduced": "0"}, {"last_affected": "1.0"}]])
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.0"), (None, []))
        self.assertEqual(fs.fixed_versions(r, "g:a", "0.9"), (None, []))

    def test_open_range_alongside_a_fixed_one_means_no_fix(self):
        r = record("g:a", [[{"introduced": "0"}, {"fixed": "3.0"}], [{"introduced": "1.0"}]])
        self.assertEqual(fs.fixed_versions(r, "g:a", "2.0"), (None, ["3.0"]))

    def test_other_packages_and_git_ranges_ignored(self):
        r = record("other:pkg", [[{"introduced": "0"}, {"fixed": "9.0"}]])
        r["affected"].append({"package": {"name": "g:a"}, "ranges": [{"type": "GIT", "events": [{"introduced": "0"}, {"fixed": "abc"}]}]})
        self.assertEqual(fs.fixed_versions(r, "g:a", "1.0"), (None, []))


class SameFlavour(unittest.TestCase):
    def test_android_fix_for_a_jre_build(self):
        self.assertEqual(fs.same_flavour("32.0.0-android", "30.1.1-jre"), "32.0.0-jre")

    def test_unflavoured_old_guava_gets_jre(self):
        self.assertEqual(fs.same_flavour("33.7.2-android", "14.0.1"), "33.7.2-jre")

    def test_android_build_kept(self):
        self.assertEqual(fs.same_flavour("32.0.0-android", "31.0-android"), "32.0.0-android")

    def test_other_versions_untouched(self):
        self.assertEqual(fs.same_flavour("2.18.11", "2.12.7"), "2.18.11")
        self.assertEqual(fs.same_flavour("1.0-jre", "0.9-jre"), "1.0-jre")


class Severity(unittest.TestCase):
    def test_advisory_rating_wins(self):
        self.assertEqual(fs.severity_of({"database_specific": {"severity": "MODERATE"}}, "9.8"), "Medium")
        self.assertEqual(fs.severity_of({"database_specific": {"severity": "critical"}}, ""), "Critical")
        self.assertEqual(fs.severity_of({"database_specific": {"severity": "LOW"}}, ""), "Low")
        self.assertEqual(fs.severity_of({"database_specific": {"severity": "HIGH"}}, ""), "High")

    def test_cvss_bands(self):
        for score, label in [("10", "Critical"), ("9.0", "Critical"), ("8.99", "High"), ("7.0", "High"),
                             ("6.9", "Medium"), ("4.0", "Medium"), ("3.9", "Low"), ("0.1", "Low"), ("0", "Unknown"),
                             ("", "Unknown"), (None, "Unknown"), ("n/a", "Unknown")]:
            self.assertEqual(fs.severity_of({}, score), label, score)


class Reach(unittest.TestCase):
    def test_widest_reach_wins(self):
        self.assertEqual(fs.reach_of({"compile", "test", "provided"}, False), fs.SHIPPED)
        self.assertEqual(fs.reach_of({"runtime"}, False), fs.SHIPPED)
        self.assertEqual(fs.reach_of({"provided", "test"}, False), fs.PROVIDED)
        self.assertEqual(fs.reach_of({"optional"}, False), fs.PROVIDED)
        self.assertEqual(fs.reach_of({"test", "test-internal"}, False), fs.TEST)
        self.assertEqual(fs.reach_of({"compile-internal"}, False), fs.BUILD)
        self.assertEqual(fs.reach_of({"scala-tool"}, False), fs.BUILD)

    def test_plugin_build_is_build_tooling(self):
        self.assertEqual(fs.reach_of({"compile", "runtime"}, True), fs.BUILD)


DUMP = textwrap.dedent("""\
    compile\torg.yaml\tsnakeyaml\t2.2\tfalse\t=/c/snakeyaml-2.2.jar\tcom.invaract:invaract-contract_2.12:0.13.0
    runtime\torg.yaml\tsnakeyaml\t2.2\tfalse\t=/c/snakeyaml-2.2.jar\tcom.invaract:invaract-contract_2.12:0.13.0
    compile\tcom.invaract\tinvaract-contract_2.12\t0.13.0\tfalse\t=/i/contract.jar\tcom.invaract:invaract-spark-adapter_2.12:0.11.0
    provided\torg.apache.spark\tspark-core_2.12\t3.5.9\tfalse\t=/c/spark-core.jar\tcom.invaract:invaract-spark-adapter_2.12:0.11.0
    test\torg.apache.spark\tspark-core_2.12\t3.5.9\tfalse\t=/c/spark-core.jar|tests=/c/spark-core-tests.jar|sources=/c/spark-core-src.zip\tcom.invaract:invaract-spark-adapter_2.12:0.11.0
    provided\tcom.google.guava\tguava\t14.0.1\tfalse\t=/c/guava.jar\torg.apache.spark:spark-core_2.12:3.5.9
    test\tcom.google.guava\tguava\t14.0.1\tfalse\t=/c/guava.jar\torg.apache.spark:spark-core_2.12:3.5.9,org.apache.hive:hive-exec:2.3.9
    test\torg.apache.hive\thive-exec\t2.3.9\tfalse\t\tcom.invaract:invaract-spark-adapter_2.12:0.11.0
    test\tcom.google.guava\tguava\t11.0\ttrue\t=/c/old.jar\torg.apache.hive:hive-exec:2.3.9
    pom
    """)


class ParseDump(unittest.TestCase):
    def setUp(self):
        self.comps = fs.parse_dump(DUMP)

    def test_evicted_and_short_lines_left_out(self):
        self.assertNotIn("com.google.guava:guava@11.0", self.comps)
        self.assertEqual(len(self.comps), 5)  # the "pom" line names no module
        self.assertNotIn(":@", self.comps)

    def test_configurations_merged(self):
        self.assertEqual(self.comps["org.yaml:snakeyaml@2.2"].configs, {"compile", "runtime"})
        self.assertEqual(self.comps["org.apache.spark:spark-core_2.12@3.5.9"].configs, {"provided", "test"})

    def test_jars_only_once_and_only_jars(self):
        self.assertEqual(self.comps["org.apache.spark:spark-core_2.12@3.5.9"].jars,
                         ["/c/spark-core.jar", "/c/spark-core-tests.jar"])

    def test_callers_per_configuration_without_versions(self):
        g = self.comps["com.google.guava:guava@14.0.1"]
        self.assertEqual(g.callers_by_config["provided"], {"org.apache.spark:spark-core_2.12"})
        self.assertEqual(g.callers({"test"}), {"org.apache.spark:spark-core_2.12", "org.apache.hive:hive-exec"})
        self.assertEqual(g.callers(), {"org.apache.spark:spark-core_2.12", "org.apache.hive:hive-exec"})

    def test_open_source_leaves_out_the_projects_own(self):
        names = [c.name for c in fs.open_source(self.comps)]
        self.assertNotIn("com.invaract:invaract-contract_2.12", names)
        self.assertIn("org.yaml:snakeyaml", names)

    def test_meta_merge_keeps_main_reach(self):
        meta = fs.parse_dump("compile\torg.yaml\tsnakeyaml\t2.2\tfalse\t\tx:y:1\ncompile\tcom.p\tplug\t1\tfalse\t\t", meta=True)
        merged = fs.merge_components(self.comps, meta)
        self.assertEqual(merged["org.yaml:snakeyaml@2.2"].reach, fs.SHIPPED)
        self.assertEqual(merged["com.p:plug@1"].reach, fs.BUILD)


class PathTo(unittest.TestCase):
    def setUp(self):
        self.comps = fs.parse_dump(DUMP)

    def test_transitive_through_own_module(self):
        self.assertEqual(fs.path_to(self.comps["org.yaml:snakeyaml@2.2"], self.comps),
                         ["com.invaract:invaract-spark-adapter_2.12", "com.invaract:invaract-contract_2.12", "org.yaml:snakeyaml"])

    def test_direct(self):
        self.assertEqual(fs.path_to(self.comps["org.apache.spark:spark-core_2.12@3.5.9"], self.comps),
                         ["com.invaract:invaract-spark-adapter_2.12", "org.apache.spark:spark-core_2.12"])

    def test_uses_the_callers_of_its_reach(self):
        # guava is provided through spark-core; hive-exec only calls it on the test classpath
        self.assertEqual(fs.path_to(self.comps["com.google.guava:guava@14.0.1"], self.comps),
                         ["com.invaract:invaract-spark-adapter_2.12", "org.apache.spark:spark-core_2.12", "com.google.guava:guava"])

    def test_no_callers_is_its_own_root(self):
        c = comp("a", "b", "1", configs=("test",))
        self.assertEqual(fs.path_to(c, {"a:b@1": c}), ["a:b"])

    def test_plugin_build_does_not_cross_into_main_build(self):
        main = comp("x", "lib", "1", configs=("test",), callers={"test": {"root:mod"}})
        plug = comp("x", "lib", "1", configs=("compile",), callers={"compile": {"sbt:plugin"}}, meta=True)
        sbtplugin = comp("sbt", "plugin", "1", configs=("compile",), callers={"compile": {"default:project"}}, meta=True)
        comps = {"x:lib@1": main, "x:lib@1#meta": plug, "sbt:plugin@1": sbtplugin}
        self.assertEqual(fs.path_to(plug, comps), ["default:project", "sbt:plugin", "x:lib"])


BUILD_SBT = textwrap.dedent("""\
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
      // "org.yaml" % "snakeyaml" % "1.0"  (a comment, not a declaration)
      "org.postgresql" % "postgresql" % "42.7.15" % "test"
    )
    dependencyOverrides ++= Seq(
      "com.google.guava" % "guava" % "33.7.2-jre"
    )
    """)


class Declarations(unittest.TestCase):
    files = {"m/build.sbt": BUILD_SBT, "m/project/pgp.sbt": 'addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.3.1")\n'}

    def test_scala_suffix_and_section(self):
        d = fs.find_declarations(self.files, "org.apache.spark", "spark-core_2.12")
        self.assertEqual([(x.path, x.line, x.kind) for x in d], [("m/build.sbt", 2, "libraryDependencies")])

    def test_override_section(self):
        d = fs.find_declarations(self.files, "com.google.guava", "guava")
        self.assertEqual([(x.line, x.kind) for x in d], [(7, "dependencyOverrides")])

    def test_comments_ignored_and_absent(self):
        self.assertEqual(fs.find_declarations(self.files, "org.yaml", "snakeyaml"), [])

    def test_plugin(self):
        d = fs.find_declarations(self.files, "com.github.sbt", "sbt-pgp")
        self.assertEqual([(x.path, x.line, x.kind) for x in d], [("m/project/pgp.sbt", 1, "addSbtPlugin")])


class Advise(unittest.TestCase):
    def test_raise_existing_override(self):
        f = finding(package="com.google.guava:guava", version="33.6.0-jre", first_fix="33.7.2-jre", fixes=["33.7.2-jre"],
                    path=["r", "a", "com.google.guava:guava"])
        a = fs.advise(f, [fs.Declaration("m/build.sbt", 7, "dependencyOverrides")], "m")
        self.assertIn("Raise the existing pin at `m/build.sbt:7`", a)
        self.assertIn("`33.7.2-jre` or later", a)

    def test_direct_dependency(self):
        f = finding(path=["r", "g.x:lib"], fixes=["1.1", "2.0"])
        a = fs.advise(f, [fs.Declaration("m/build.sbt", 3, "libraryDependencies")], "m")
        self.assertTrue(a.startswith("Bump it where it is declared, `m/build.sbt:3`"), a)
        self.assertIn("(fixed releases: 2.0)", a)

    def test_declared_but_reached_transitively_gets_an_override(self):
        f = finding(path=["r", "top:dep", "g.x:lib"])
        a = fs.advise(f, [fs.Declaration("m/build.sbt", 3, "libraryDependencies")], "m",
                      fs.Declaration("m/build.sbt", 9, "libraryDependencies"))
        self.assertIn('Add `"g.x" % "lib" % "1.1"` to dependencyOverrides in `m/build.sbt`', a)
        self.assertIn("It comes in through top:dep (declared at `m/build.sbt:9`).", a)

    def test_build_tool_goes_to_the_plugin_build(self):
        f = finding(reach=fs.BUILD, path=["default:project", "com.github.sbt:sbt-pgp", "g.x:lib"])
        a = fs.advise(f, [], "m", fs.Declaration("m/project/pgp.sbt", 1, "addSbtPlugin"))
        self.assertIn("a `.sbt` file in `m/project/` (the plugin build)", a)
        self.assertIn("com.github.sbt:sbt-pgp (declared at `m/project/pgp.sbt:1`)", a)

    def test_provided_says_it_only_changes_the_tests(self):
        f = finding(reach=fs.PROVIDED, path=["r", "s:spark", "g.x:lib"])
        a = fs.advise(f, [], "m")
        self.assertIn("comes with Spark (`provided`)", a)
        f = finding(reach=fs.TEST, path=["r", "s:spark", "g.x:lib"])
        self.assertNotIn("comes with Spark", fs.advise(f, [], "m"))

    def test_bundled(self):
        f = finding(container="org.apache.hadoop:hadoop-client-runtime@3.3.4", reach=fs.PROVIDED,
                    path=["r", "org.apache.spark:spark-core_2.12", "org.apache.hadoop:hadoop-client-runtime"])
        a = fs.advise(f, [], "m", fs.Declaration("m/build.sbt", 2, "libraryDependencies"))
        self.assertIn("bundled (shaded) inside `org.apache.hadoop:hadoop-client-runtime@3.3.4`", a)
        self.assertIn("upgrade `org.apache.hadoop:hadoop-client-runtime`, or the dependency that brings "
                      "`org.apache.hadoop:hadoop-client-runtime` in, `org.apache.spark:spark-core_2.12` (declared at `m/build.sbt:2`),", a)
        self.assertIn("a Spark release that ships one", a)

    def test_bundled_in_a_direct_dependency(self):
        f = finding(container="x:runtime@1", path=["r", "x:runtime"])
        a = fs.advise(f, [], "m", None)
        self.assertIn("upgrade `x:runtime` to a release that bundles `g.x:lib` `1.1` or later", a)
        self.assertNotIn("a Spark release", a)

    def test_bundled_without_any_fix(self):
        f = finding(container="x:runtime@1", first_fix=None, fixes=[])
        self.assertIn("no fixed release of it is published yet", fs.advise(f, [], "m"))

    def test_no_fix_in_this_line(self):
        f = finding(first_fix=None, fixes=["4.0.1"])
        a = fs.advise(f, [], "m")
        self.assertIn("No release in `1.0`'s line fixes it. Releases with a fix: 4.0.1", a)

    def test_no_fix_at_all(self):
        f = finding(first_fix=None, fixes=[])
        self.assertIn("No fixed release of `g.x:lib` is published yet", fs.advise(f, [], "m"))


def osv_package(name, version, groups=(), vulns=()):
    return {"package": {"name": name, "version": version, "ecosystem": "Maven"}, "groups": list(groups),
            "vulnerabilities": list(vulns)}


class FindingsFromOsv(unittest.TestCase):
    def test_group_to_finding(self):
        rec = record("g:a", [[{"introduced": "0"}, {"fixed": "1.2"}]], severity="CRITICAL", rid="GHSA-zzzz-zzzz-zzzz")
        rec["database_specific"]["cwe_ids"] = ["CWE-502"]
        osv = {"results": [{"source": {"path": "/x"}, "packages": [
            osv_package("g:a", "1.0", [{"ids": ["GHSA-zzzz-zzzz-zzzz", "CVE-1"], "aliases": ["CVE-1", "GHSA-zzzz-zzzz-zzzz"],
                                        "max_severity": "9.8"}], [rec]),
            osv_package("g:clean", "1.0"),
            osv_package("g:skip", "1.0", [{"ids": ["GHSA-1"], "aliases": []}], [record("g:skip", [], rid="GHSA-1")]),
        ]}]}
        owner = comp("g", "a", "1.0", configs=("test",), callers={"test": {"root:m"}})
        comps = {"g:a@1.0": owner}
        out = fs.findings_from_osv(osv, lambda src, n, v: (owner, None) if n == "g:a" else None, comps)
        self.assertEqual(len(out), 1)
        f = out[0]
        self.assertEqual((f.advisory, f.aliases, f.severity, f.cvss, f.cwes), ("GHSA-zzzz-zzzz-zzzz", ["CVE-1"], "Critical", "9.8", ["CWE-502"]))
        self.assertEqual((f.reach, f.container, f.first_fix, f.path), (fs.TEST, None, "1.2", ["root:m", "g:a"]))
        self.assertEqual(f.key, "GHSA-zzzz-zzzz-zzzz g:a@1.0 resolved")

    def test_ghsa_preferred_over_other_ids(self):
        self.assertEqual(fs.pick_advisory_id(["CVE-1", "GHSA-b", "GHSA-a"]), "GHSA-a")
        self.assertEqual(fs.pick_advisory_id(["PYSEC-2", "CVE-1"]), "CVE-1")


class FixPlan(unittest.TestCase):
    def test_resolved_component_takes_the_highest_fix(self):
        a = finding(advisory="GHSA-1", first_fix="1.80.2", severity="Critical")
        b = finding(advisory="GHSA-2", first_fix="1.85", severity="High")
        plan = fs.fix_plan([a, b])
        self.assertEqual(len(plan), 1)
        self.assertEqual((plan[0].target, plan[0].severity), ("1.85", "Critical"))
        self.assertEqual(plan[0].describe(), "Upgrade `g.x:lib` from 1.0 to 1.85 or later")

    def test_bundled_copies_grouped_by_jar(self):
        c = "x:runtime@3"
        fsx = [finding(advisory="GHSA-1", package="p:one", version="1", container=c, first_fix="2"),
               finding(advisory="GHSA-2", package="p:one", version="1", container=c, first_fix="3"),
               finding(advisory="GHSA-3", package="p:two", version="1", container=c, first_fix=None),
               finding(advisory="GHSA-4", package="p:two", version="1", container=c, first_fix="5")]
        plan = fs.fix_plan(fsx)
        self.assertEqual(len(plan), 1)
        self.assertEqual(plan[0].needs, {"p:one@1": "3", "p:two@1": "5"})
        self.assertEqual((plan[0].unfixed("p:one@1"), plan[0].unfixed("p:two@1")), (0, 1))
        self.assertEqual(plan[0].describe(), "Upgrade `x:runtime` (now 3) to a release that bundles `p:one@1` to 3, "
                                             "`p:two@1` to 5 (1 advisory with no fix)")

    def test_bundled_copy_with_no_fix_at_all(self):
        plan = fs.fix_plan([finding(container="x:r@1", first_fix=None, fixes=[])])
        self.assertEqual(plan[0].needs, {"g.x:lib@1.0": None})
        self.assertEqual(plan[0].need_text("g.x:lib@1.0"), "no fix published")

    def test_no_fix(self):
        plan = fs.fix_plan([finding(first_fix=None, fixes=[])])
        self.assertEqual(plan[0].describe(), "`g.x:lib` 1.0: no fixed release in this line")
        self.assertEqual(len(plan[0].unfixable), 1)

    def test_order_severity_then_reach(self):
        low_shipped = finding(package="a:low", severity="Low", reach=fs.SHIPPED)
        high_test = finding(package="a:high", severity="High", reach=fs.TEST)
        high_shipped = finding(package="a:hs", severity="High", reach=fs.SHIPPED)
        self.assertEqual([a.subject for a in fs.fix_plan([low_shipped, high_test, high_shipped])],
                         ["a:hs@1.0", "a:high@1.0", "a:low@1.0"])


class Baseline(unittest.TestCase):
    def test_parse(self):
        b = fs.parse_baseline("# c\n\nGHSA-1  g:a@1   resolved | accepted: because\nGHSA-2 g:b@2 in:x:y@3\n")
        self.assertEqual(b, {"GHSA-1 g:a@1 resolved": "accepted: because", "GHSA-2 g:b@2 in:x:y@3": "untriaged"})

    def test_malformed_line(self):
        with self.assertRaises(fs.ScanError):
            fs.parse_baseline("GHSA-1 g:a@1 | x\n")

    def test_apply_and_render(self):
        known = finding(advisory="GHSA-1")
        new = finding(advisory="GHSA-2", container="x:y@3")
        base = {known.key: "accepted: because", "GHSA-9 g:gone@1 resolved": "untriaged"}
        stale = fs.apply_baseline([known, new], base)
        self.assertEqual(stale, ["GHSA-9 g:gone@1 resolved"])
        self.assertEqual((known.status, known.disposition), ("known", "accepted: because"))
        self.assertEqual((new.status, new.disposition), ("new", ""))
        text = fs.render_baseline("m", [new, known], base)
        self.assertIn("GHSA-1 g.x:lib@1.0 resolved | accepted: because\nGHSA-2 g.x:lib@1.0 in:x:y@3 | untriaged\n", text)
        self.assertNotIn("g:gone", text)
        self.assertEqual(len(fs.parse_baseline(text)), 2)


class Decide(unittest.TestCase):
    def test_clean(self):
        v = fs.decide([finding(status="known")], [], True, [])
        self.assertEqual((v.passed, v.reasons), (True, []))

    def test_new_fails_when_enforced(self):
        v = fs.decide([finding(status="new")], [], True, [])
        self.assertFalse(v.passed)
        self.assertEqual(v.reasons, ["1 finding not in the baseline"])
        self.assertEqual(fs.decide([finding(), finding()], [], True, []).reasons, ["2 findings not in the baseline"])

    def test_stale_fails_when_enforced(self):
        v = fs.decide([], ["k"], True, [])
        self.assertEqual((v.passed, v.reasons), (False, ["1 baseline entry no longer found (remove them)"]))
        self.assertIn("2 baseline entries", fs.decide([], ["k", "l"], True, []).reasons[0])

    def test_not_enforced_warns(self):
        v = fs.decide([finding(status="new")], ["k"], False, [])
        self.assertTrue(v.passed)
        self.assertEqual(len(v.reasons), 2)

    def test_coverage_problem_always_fails(self):
        v = fs.decide([], [], False, ["the canary..."])
        self.assertEqual((v.passed, v.reasons), (False, ["the canary..."]))


def git(cwd, *args):
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True,
                   env={**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                        "GIT_COMMITTER_EMAIL": "t@t"})


class ChangedFiles(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "modules.json").write_text(json.dumps({"modules": [{"name": "core"}, {"name": "adapter"}, {"name": "later"}]}))
        for m in ("core", "adapter", "later"):
            (self.root / m / "project").mkdir(parents=True)
            (self.root / m / "build.sbt").write_text("x\n")
            (self.root / m / "src.scala").write_text("x\n")
        git(self.root, "init", "-q")
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "base")
        self.base = subprocess.run(["git", "rev-parse", "HEAD"], cwd=self.root, capture_output=True, text=True).stdout.strip()

    def tearDown(self):
        self.tmp.cleanup()

    def changed(self, path):
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text("changed\n")
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "change")
        return fs.dependency_files_changed(self.root, self.base, fs.modules_built_from(self.root, "adapter"), "adapter")

    def test_modules_built_from(self):
        self.assertEqual(fs.modules_built_from(self.root, "adapter"), ["core", "adapter"])
        with self.assertRaises(fs.ScanError):
            fs.modules_built_from(self.root, "nope")

    def test_upstream_build_file(self):
        self.assertEqual(self.changed("core/build.sbt"), ["core/build.sbt"])

    def test_plugin_build_file(self):
        self.assertEqual(self.changed("adapter/project/plugins.sbt"), ["adapter/project/plugins.sbt"])

    def test_baseline(self):
        self.assertEqual(self.changed("adapter/foss-baseline.txt"), ["adapter/foss-baseline.txt"])

    def test_sources_and_later_modules_do_not_count(self):
        self.assertEqual(self.changed("adapter/src.scala"), [])
        self.assertEqual(self.changed("later/build.sbt"), [])

    def test_bad_base(self):
        with self.assertRaises(fs.ScanError):
            fs.dependency_files_changed(self.root, "0" * 40, ["adapter"], "adapter")


class Plan(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        names = ["core", "adapter", "later"]
        (self.root / "modules.json").write_text(json.dumps({"modules": [{"name": n} for n in names]}))
        for m in names:
            (self.root / m / "project").mkdir(parents=True)
            (self.root / m / "build.sbt").write_text("x\n")
        (self.root / "dev").mkdir()
        (self.root / "dev" / "foss-scan").write_text("x\n")
        git(self.root, "init", "-q")
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "base")
        self.base = subprocess.run(["git", "rev-parse", "HEAD"], cwd=self.root, capture_output=True, text=True).stdout.strip()

    def tearDown(self):
        self.tmp.cleanup()

    def change(self, path):
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text("changed\n")
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "change")

    def test_everything_without_a_base(self):
        self.assertEqual(fs.plan_modules(self.root), ["core", "adapter", "later"])
        self.assertEqual(fs.plan_modules(self.root, ""), ["core", "adapter", "later"])

    def test_everything_for_a_new_branch(self):
        self.assertEqual(fs.plan_modules(self.root, "0" * 40), ["core", "adapter", "later"])

    def test_everything_when_the_base_is_unknown(self):
        self.assertEqual(fs.plan_modules(self.root, "1" * 40), ["core", "adapter", "later"])

    def test_nothing_when_no_build_file_changed(self):
        self.change("adapter/src.scala")
        self.assertEqual(fs.plan_modules(self.root, self.base), [])

    def test_a_build_file_selects_its_module_and_the_ones_after_it(self):
        self.change("adapter/build.sbt")
        self.assertEqual(fs.plan_modules(self.root, self.base), ["adapter", "later"])

    def test_the_first_module_selects_all(self):
        self.change("core/project/plugins.sbt")
        self.assertEqual(fs.plan_modules(self.root, self.base), ["core", "adapter", "later"])

    def test_a_baseline_selects_its_module(self):
        self.change("later/foss-baseline.txt")
        self.assertEqual(fs.plan_modules(self.root, self.base), ["later"])

    def test_the_scan_itself_selects_all(self):
        self.change("dev/foss-scan")
        self.assertEqual(fs.plan_modules(self.root, self.base), ["core", "adapter", "later"])

    def test_cli_prints_json(self):
        self.change("later/build.sbt")
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(fs.main(["--plan", "--root", str(self.root), "--pr-base", self.base]), 0)
        self.assertEqual(json.loads(out.getvalue()), ["later"])

    def mark_spark4(self):
        """`adapter` is also built for Spark 4, from the base commit on."""
        (self.root / "modules.json").write_text(json.dumps({"modules": [{"name": "core"}, {"name": "adapter", "spark4": True}, {"name": "later"}]}))
        self.change("adapter/src/main/resources/supported-versions.properties")
        self.base = subprocess.run(["git", "rev-parse", "HEAD"], cwd=self.root, capture_output=True, text=True).stdout.strip()

    def test_a_spark4_build_is_a_scan_of_its_own(self):
        self.mark_spark4()
        self.assertEqual(fs.plan_modules(self.root), ["core", "adapter", "adapter@spark4", "later"])
        self.change("adapter/build.sbt")
        self.assertEqual(fs.plan_modules(self.root, self.base), ["adapter", "adapter@spark4", "later"])

    def test_each_baseline_selects_its_own_build(self):
        self.mark_spark4()
        self.change("adapter/foss-baseline-spark4.txt")
        self.assertEqual(fs.plan_modules(self.root, self.base), ["adapter@spark4"])

    def test_naming_another_spark_version_selects_the_spark4_build(self):
        self.mark_spark4()
        (self.root / "adapter/src/main/resources/supported-versions.properties").write_text("spark4.spark.primary=4.1.5\n")
        git(self.root, "commit", "-qam", "bump")
        self.assertEqual(fs.plan_modules(self.root, self.base), ["adapter@spark4"])

    def test_cli_wants_a_module_and_scanner(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            fs.main(["--root", str(self.root)])


class SparkFourTarget(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.versions = self.root / "adapter" / "src" / "main" / "resources" / "supported-versions.properties"
        self.versions.parent.mkdir(parents=True)
        self.versions.write_text("spark.primary=3.5.9\nspark4.spark.primary=4.1.4\n")

    def tearDown(self):
        self.tmp.cleanup()

    def test_a_module_is_built_as_it_is(self):
        t = fs.Target(self.root, "adapter")
        self.assertEqual((t.module, t.spark4, t.sbt()), ("adapter", False, ({}, self.root / "adapter/target")))
        self.assertEqual((t.baseline, t.out), (self.root / "adapter/foss-baseline.txt", self.root / "adapter/target/foss"))

    def test_its_spark4_build_has_a_version_a_directory_and_a_baseline_of_its_own(self):
        t = fs.Target(self.root, "adapter@spark4")
        self.assertEqual((t.module, t.spark4), ("adapter", True))
        self.assertEqual(t.sbt(), ({"INVARACT_TEST_SPARK_VERSION": "4.1.4"}, self.root / "adapter/target/spark-4.1"))
        self.assertEqual((t.baseline, t.out), (self.root / "adapter/foss-baseline-spark4.txt", self.root / "adapter/target/foss-spark4"))

    def test_no_spark4_version_is_an_error(self):
        self.versions.write_text("spark.primary=3.5.9\n")
        with self.assertRaises(fs.ScanError):
            fs.Target(self.root, "adapter@spark4").sbt()


class Engine(unittest.TestCase):
    def tearDown(self):
        fs.set_engine("Spark")

    def test_default_is_spark(self):
        self.assertEqual(fs.REACH_LABEL[fs.PROVIDED], "Provided by Spark")
        self.assertEqual(fs.REACH_SHORT[fs.PROVIDED], "from Spark")

    def test_wording_follows_the_engine(self):
        fs.set_engine("Beam")
        self.assertEqual(fs.REACH_LABEL[fs.PROVIDED], "Provided by Beam")
        self.assertEqual(fs.REACH_SHORT[fs.PROVIDED], "from Beam")
        self.assertIn("their own Beam installation", fs.REACH_MEANING[fs.PROVIDED])
        f = finding(reach=fs.PROVIDED, container="g:shaded@1", fixes=["2"], path=["m", "g:shaded"], version="1")
        self.assertIn("a Beam release that ships one", fs.advise(f, [], "m", None))
        self.assertNotIn("Spark", fs.advise(f, [], "m", None))

    def test_module_engine(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "modules.json").write_text(json.dumps({"modules": [{"name": "a"}, {"name": "b", "engine": "Beam"}]}))
            self.assertEqual(fs.module_engine(Path(d), "a"), "Spark")
            self.assertEqual(fs.module_engine(Path(d), "b"), "Beam")
            with self.assertRaises(fs.ScanError):
                fs.module_engine(Path(d), "c")


class Bundling(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def comps(self, *cs):
        return {c.coord: c for c in cs}

    def test_provided_component_in_the_jar_is_shipped(self):
        lib = comp("g", "lib", "1", configs=("provided",), jars=[make_jar(self.dir / "lib.jar", ["a/A.class", "a/B.class"])])
        jar = make_jar(self.dir / "fat.jar", ["a/A.class", "a/B.class"])
        self.assertEqual(lib.reach, fs.PROVIDED)
        self.assertEqual(fs.mark_bundled(self.comps(lib), Path(jar)), [lib])
        self.assertEqual(lib.reach, fs.SHIPPED)

    def test_most_of_its_classes_must_be_there(self):
        lib = comp("g", "lib", "1", configs=("provided",),
                   jars=[make_jar(self.dir / "lib.jar", ["a/A.class", "a/B.class", "a/C.class", "a/D.class"])])
        half = make_jar(self.dir / "half.jar", ["a/A.class", "a/B.class"])
        self.assertEqual(fs.mark_bundled(self.comps(lib), Path(half)), [])
        self.assertEqual(lib.reach, fs.PROVIDED)
        most = make_jar(self.dir / "most.jar", ["a/A.class", "a/B.class", "a/C.class"])
        self.assertEqual(fs.mark_bundled(self.comps(lib), Path(most)), [lib])

    def test_only_provided_components_change(self):
        jar = make_jar(self.dir / "fat.jar", ["a/A.class"])
        shipped = comp("g", "s", "1", configs=("compile",), jars=[make_jar(self.dir / "s.jar", ["a/A.class"])])
        tests = comp("g", "t", "1", configs=("test",), jars=[make_jar(self.dir / "t.jar", ["a/A.class"])])
        build = comp("g", "b", "1", configs=("provided",), meta=True, jars=[make_jar(self.dir / "b.jar", ["a/A.class"])])
        empty = comp("g", "e", "1", configs=("provided",), jars=[make_jar(self.dir / "e.jar", [])])
        own = comp("g", "o", "1", configs=("provided",), jars=[make_jar(self.dir / "o.jar", ["com/invaract/X.class"])])
        found = fs.mark_bundled(self.comps(shipped, tests, build, empty, own), Path(jar))
        self.assertEqual(found, [])
        self.assertEqual((tests.reach, build.reach, empty.reach), (fs.TEST, fs.BUILD, fs.PROVIDED))

    def test_a_bundled_component_counts_as_known_to_the_jar_check(self):
        lib = comp("g", "lib", "1", configs=("provided",), jars=[make_jar(self.dir / "lib.jar", ["a/A.class"])])
        jar = make_jar(self.dir / "fat.jar", ["a/A.class"])
        self.assertIn("come from no scanned component", fs.check_shipped_jar(Path(jar), [])[0][0])
        fs.mark_bundled(self.comps(lib), Path(jar))
        self.assertEqual(fs.check_shipped_jar(Path(jar), [lib]), ([], 1))


class Unmanaged(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.mod = self.root / "mod"
        self.mod.mkdir()
        make_jar(self.root / "other" / "out.jar", ["x/X.class"])

    def tearDown(self):
        self.tmp.cleanup()

    def test_dump_lists_them(self):
        comps = fs.parse_dump("compile\tunmanaged\tout.jar\t0\tfalse\t=../other/out.jar\t\n")
        (c,) = comps.values()
        self.assertEqual((c.group, c.artifact, c.jars), ("unmanaged", "out.jar", ["../other/out.jar"]))
        self.assertEqual(c.reach, fs.SHIPPED)
        self.assertEqual(fs.open_source(comps), [])

    def test_inside_the_repository(self):
        comps = fs.parse_dump("compile\tunmanaged\tout.jar\t0\tfalse\t=../other/out.jar\t\n")
        inside, problems = fs.unmanaged_jars(comps, self.root, self.mod)
        self.assertEqual([c.artifact for c in inside], ["out.jar"])
        self.assertEqual(problems, [])
        self.assertEqual(inside[0].jars, [str(self.root / "other" / "out.jar")])

    def test_outside_the_repository(self):
        comps = fs.parse_dump("compile\tunmanaged\tout.jar\t0\tfalse\t=/elsewhere/out.jar\t\n")
        inside, problems = fs.unmanaged_jars(comps, self.root, self.mod)
        self.assertEqual(inside, [])
        self.assertIn("out.jar is a jar listed by path from outside the repository (/elsewhere/out.jar)", problems[0])

    def test_the_plugin_build_and_resolved_components_are_not_listed(self):
        comps = fs.merge_components(fs.parse_dump("compile\tg\ta\t1\tfalse\t=/x/a.jar\t\n"),
                                    fs.parse_dump("compile\tunmanaged\tp.jar\t0\tfalse\t=/y/p.jar\t\n", meta=True))
        self.assertEqual(fs.unmanaged_jars(comps, self.root, self.mod), ([], []))


def make_jar(path, classes):
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as z:
        for c in classes:
            z.writestr(c, b"x")
        z.writestr("META-INF/MANIFEST.MF", "x")
    return str(path)


class Coverage(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_sbom_coverage(self):
        a, b = comp("g", "a", "1"), comp("g", "b", "2")
        osv = {"results": [{"packages": [osv_package("g:a", "1")]}]}
        self.assertEqual(fs.check_sbom_coverage([a], osv), [])
        problems = fs.check_sbom_coverage([a, b], osv)
        self.assertEqual(len(problems), 1)
        self.assertIn("1 of the 2 components: g:b@2", problems[0])

    def test_canary(self):
        g, a, v, adv = fs.CANARY
        hit = {"results": [{"packages": [osv_package(f"{g}:{a}", v, vulns=[{"id": adv}])]}]}
        by_alias = {"results": [{"packages": [osv_package(f"{g}:{a}", v, [{"ids": ["X"], "aliases": [adv]}])]}]}
        self.assertEqual(fs.check_canary(hit), [])
        self.assertEqual(fs.check_canary(by_alias), [])
        self.assertEqual(len(fs.check_canary({"results": [{"packages": [osv_package(f"{g}:{a}", v)]}]})), 1)
        self.assertEqual(len(fs.check_canary({"results": [{"packages": [osv_package(f"{g}:{a}", "2.17.1", vulns=[{"id": adv}])]}]})), 1)
        self.assertEqual(len(fs.check_canary({})), 1)

    def test_shipped_jar_attributed(self):
        lib = comp("g", "lib", "1", jars=[make_jar(self.dir / "lib.jar", ["org/lib/A.class", "org/lib/B.class"])])
        shipped = make_jar(self.dir / "fat.jar", ["org/lib/A.class", "com/invaract/X.class"])
        self.assertEqual(fs.check_shipped_jar(Path(shipped), [lib]), ([], 2))

    def test_shipped_jar_with_unscanned_classes(self):
        lib = comp("g", "lib", "1", jars=[make_jar(self.dir / "lib.jar", ["org/lib/A.class"])])
        shipped = make_jar(self.dir / "fat.jar", ["org/lib/A.class", "org/other/pkg/C.class", "org/other/pkg/D.class"])
        problems, n = fs.check_shipped_jar(Path(shipped), [lib])
        self.assertEqual(n, 3)
        self.assertIn("2 classes in fat.jar come from no scanned component", problems[0])
        self.assertIn("org/other/pkg", problems[0])

    def test_shipped_jar_empty_or_missing(self):
        self.assertIn("has no classes", fs.check_shipped_jar(self.dir / "missing.jar", [])[0][0])

    def test_link_jars(self):
        a = comp("g", "a", "1", jars=[make_jar(self.dir / "c" / "a.jar", ["A.class"]), make_jar(self.dir / "c" / "a-tests.jar", [])])
        owners = fs.link_jars([a], self.dir / "jars")
        self.assertEqual(len(owners), 2)
        self.assertTrue(all(o is a for o in owners.values()))
        self.assertTrue(all(Path(p).is_file() for p in owners))
        missing = comp("g", "b", "1", jars=[str(self.dir / "nope.jar")])
        with self.assertRaises(fs.ScanError):
            fs.link_jars([missing], self.dir / "jars")

    def test_jar_identity(self):
        owner = comp("org.tukaani", "xz", "1.9")
        self.assertTrue(fs.is_jar_itself("org.tukaani:xz", "1.9", owner))
        self.assertTrue(fs.is_jar_itself("xz:xz", "1.9", owner))  # guessed from the file name
        self.assertFalse(fs.is_jar_itself("com.google:guava", "1.9", owner))
        self.assertFalse(fs.is_jar_itself("other:xz", "2.0", owner))

    def test_db_date_is_the_newest_advisory(self):
        db = self.dir / "db" / "Maven"
        db.mkdir(parents=True)
        with zipfile.ZipFile(db / "all.zip", "w") as z:
            z.writestr("a.json", '{"id": "A", "modified": "2026-12-18T10:30:12.5Z"}')
            z.writestr("b.json", '{"modified":"2026-12-19T01:02:00Z", "id": "B"}')
            z.writestr("c.json", '{"id": "C"}')
        (self.dir / "db" / "bad").mkdir()
        (self.dir / "db" / "bad" / "all.zip").write_text("not a zip")
        self.assertEqual(fs.db_date(self.dir / "db"), "2026-12-19 01:02")
        self.assertEqual(fs.db_date(self.dir / "nothing"), "unknown")


class Render(unittest.TestCase):
    def report(self):
        return {"module": "m", "scanned": "now", "scanner": "v1", "dbDate": "today",
                "coverage": {"components": 3, "byReach": {fs.SHIPPED: 1, fs.TEST: 2}, "jars": 4, "bundled": 5,
                             "shippedJar": "Shipped jar ok.", "canary": "detected", "problems": ["a problem"]}}

    def test_markdown(self):
        fsx = [finding(advisory="GHSA-1", severity="Low", status="known", disposition="accepted: why"),
               finding(advisory="GHSA-2", severity="Critical", container="x:y@1", reach=fs.PROVIDED, aliases=["CVE-9"])]
        md = fs.render_markdown(self.report(), fsx, ["GHSA-9 g:gone@1 resolved"], fs.Verdict(False, True, ["1 finding(s) not in the baseline"]))
        self.assertIn("# FOSS scan: m — FAILED", md)
        self.assertIn("**Fails because:** 1 finding(s) not in the baseline.", md)
        self.assertLess(md.index("### Critical (1)"), md.index("### Low (1)"))
        self.assertIn("**NEW** · g.x:lib@1.0", md)
        self.assertIn("[GHSA-2](https://osv.dev/vulnerability/GHSA-2) (CVE-9)", md)
        self.assertIn("Provided by Spark, bundled inside `x:y@1`", md)
        self.assertIn("- **Baseline:** accepted: why", md)
        self.assertIn("`GHSA-9 g:gone@1 resolved`", md)
        self.assertIn("**Coverage problem:** a problem", md)
        self.assertIn("3 open-source components resolved: 1 shipped, 0 provided by Spark, 2 test only, 0 build tools", md)
        self.assertIn("## Fix plan", md)
        self.assertIn("| Low | 0 | 0 | 1 | 0 | 1 |", md)
        self.assertNotIn("| Unknown |", md)

    def test_unenforced_wording_and_no_findings(self):
        md = fs.render_markdown(self.report(), [], [], fs.Verdict(True, False, ["1 finding(s) not in the baseline"]))
        self.assertIn("PASSED", md)
        self.assertIn("Not enforced on this pull request", md)
        self.assertIn("None.", md)
        self.assertNotIn("## Fix plan", md)

    def test_console(self):
        text = fs.render_console(self.report(), [finding(status="new", first_fix=None, fixes=["2.0"])], ["k"],
                                 fs.Verdict(False, True, ["x"]))
        self.assertIn("FOSS scan: m: FAILED", text)
        self.assertIn("NEW High", text)
        self.assertIn("fix: no fix in line", text)
        self.assertIn("STALE (remove from baseline): k", text)
        self.assertIn("1 advisory]", text)


class Comment(unittest.TestCase):
    def report(self, problems=(), canary="detected Log4Shell"):
        return {"module": "m", "dbDate": "2026-12-19 01:02", "scanner": "v2.7.1",
                "coverage": {"components": 3, "jars": 4, "shippedJar": "ok", "canary": canary, "problems": list(problems)}}

    def known(self, **kw):
        kw.setdefault("status", "known")
        kw.setdefault("disposition", "untriaged")
        return finding(**kw)

    def test_marker_first_and_clean_pass(self):
        md = fs.render_comment(self.report(), [self.known()], [], fs.Verdict(True, True, []), "https://run")
        self.assertTrue(md.startswith("<!-- invaract-foss-scan:m -->\n## ✅ FOSS scan: m\n"))
        self.assertIn("No new known vulnerabilities", md)
        self.assertIn("📄 **[Full report: every finding and how to fix it](https://run)**", md)
        self.assertIn("canary ✓ · OSV database 2026-12-19 01:02 · OSV-Scanner v2.7.1", md)
        self.assertIn("shipped jar fully scanned", md)
        self.assertIn("1 still untriaged in the baseline.", md)
        self.assertNotIn("### New", md)

    def test_failure_lists_new_and_stale(self):
        new = finding(advisory="GHSA-new", severity="Critical", status="new", container="o.a:host@2", reach=fs.PROVIDED,
                      package="org.apache.avro:avro", version="1.7.7", aliases=["CVE-2024-1"], advice="do this")
        md = fs.render_comment(self.report(), [new], ["GHSA-old g:a@1 resolved"], fs.Verdict(False, True, ["x"]))
        self.assertIn("## ❌ FOSS scan: m", md)
        self.assertIn("**1 new finding** not in the baseline and **1 baseline entry** no longer found.", md)
        self.assertIn("`./dev/foss-scan m --update-baseline`", md)
        self.assertIn("### New (1)", md)
        self.assertIn("<summary>🔴 Critical · avro 1.7.7</summary>", md)
        self.assertIn("**[GHSA-new](https://osv.dev/vulnerability/GHSA-new)** (CVE-2024-1) · CVSS 7.5", md)
        self.assertIn("- **Where:** Provided by Spark, inside host 2", md)
        self.assertIn("- **How to fix:** do this", md)
        self.assertIn("### No longer found (1)", md)
        self.assertIn("- `GHSA-old g:a@1 resolved`", md)
        self.assertNotIn("Full report", md)  # no run link outside CI

    def test_plural_failure_wording(self):
        fsx = [finding(advisory="A", status="new"), finding(advisory="B", status="new")]
        md = fs.render_comment(self.report(), fsx, [], fs.Verdict(False, True, ["x"]))
        self.assertIn("**2 new findings** not in the baseline.", md)
        md = fs.render_comment(self.report(), [], ["a", "b"], fs.Verdict(False, True, ["x"]))
        self.assertIn("**2 baseline entries** no longer found.", md)

    def test_not_enforced_is_a_warning(self):
        md = fs.render_comment(self.report(), [finding(status="new")], [], fs.Verdict(True, False, ["1 finding not in the baseline"]))
        self.assertIn("## ⚠️ FOSS scan: m", md)
        self.assertIn("Not caused by this pull request", md)
        self.assertIn("1 finding not in the baseline", md)

    def test_coverage_problem_comes_first(self):
        md = fs.render_comment(self.report(problems=["the canary failed"], canary="FAILED"), [], [],
                               fs.Verdict(False, True, ["the canary failed"]))
        self.assertIn("## ❌ FOSS scan: m", md)
        self.assertIn("coverage checks failed, so its result can't be trusted", md)
        self.assertIn("- the canary failed", md)
        self.assertIn("canary ✗", md)

    def test_counts_always_say_how_many_ship(self):
        fsx = [self.known(severity="High", reach=fs.TEST), self.known(advisory="B", severity="Low", reach=fs.BUILD)]
        md = fs.render_comment(self.report(), fsx, [], fs.Verdict(True, True, []))
        self.assertIn("🟠 1 high · ⚪ 1 low", md)
        self.assertNotIn("critical", md)
        self.assertIn("0 shipped · 1 tests only · 1 build tools", md)

    def test_fix_sections(self):
        bundled = [self.known(advisory="GHSA-1", container="org.apache.hadoop:hadoop-client-runtime@3.3.4", reach=fs.PROVIDED,
                              package="g:jackson-core", version="2.12.7", first_fix="2.15.0", severity="High",
                              path=["root", "org.apache.spark:spark-core_2.12", "org.apache.hadoop:hadoop-client-runtime"]),
                   self.known(advisory="GHSA-2", container="org.apache.hadoop:hadoop-client-runtime@3.3.4", reach=fs.PROVIDED,
                              package="g:jetty-http", version="9.4.43", first_fix=None, fixes=[], severity="Medium",
                              path=["root", "org.apache.spark:spark-core_2.12", "org.apache.hadoop:hadoop-client-runtime"])]
        resolved = [self.known(advisory="GHSA-3", package="org.bouncycastle:bcprov-jdk18on", version="1.78.1",
                               first_fix="1.85", severity="Critical", reach=fs.BUILD, advice="Add an override",
                               disposition="accepted: because")]
        md = fs.render_comment(self.report(), bundled + resolved, [], fs.Verdict(True, True, []))
        self.assertIn("### Fixes (2), most severe first", md)
        self.assertLess(md.index("bcprov-jdk18on"), md.index("hadoop-client-runtime"))
        self.assertIn("<summary>🔴 **bcprov-jdk18on** 1.78.1 → 1.85 · build tools · 1 advisory</summary>", md)
        self.assertIn("**How to fix:** Add an override", md)
        self.assertIn("**Baseline:** accepted: because", md)
        self.assertIn("<summary>🟠 **hadoop-client-runtime** 3.3.4: bundles 2 vulnerable libraries · from Spark · 2 advisories</summary>", md)
        self.assertIn("Upgrade `hadoop-client-runtime` (or `spark-core_2.12`, which brings it in)", md)
        self.assertIn("- jackson-core 2.12.7 → 2.15.0", md)
        self.assertIn("- jetty-http 9.4.43 → no fix published", md)
        self.assertIn("It comes with Spark", md)
        self.assertIn("- 🟠 [GHSA-1](https://osv.dev/vulnerability/GHSA-1) CVE-2025-1 · jackson-core 2.12.7 · fixed 2.15.0 · s", md)
        self.assertIn("- 🔴 [GHSA-3](https://osv.dev/vulnerability/GHSA-3) CVE-2025-1 · fixed 1.85 · s", md)
        self.assertEqual(md.count("<details>"), md.count("</details>"))

    def test_bundled_in_a_direct_dependency_names_no_parent(self):
        f = self.known(container="x:runtime@1", path=["root", "x:runtime"], reach=fs.TEST)
        md = fs.render_comment(self.report(), [f], [], fs.Verdict(True, True, []))
        self.assertIn("Upgrade `runtime` to a release whose copies are fixed:", md)
        self.assertNotIn("It comes with Spark", md)

    def test_cut_to_fit(self):
        many = [self.known(advisory=f"GHSA-{i}", package=f"g:p{i}", summary="x" * 300, details="y" * 900, advice="z" * 400)
                for i in range(400)]
        md = fs.render_comment(self.report(), many, [], fs.Verdict(True, True, []), "https://run")
        self.assertLessEqual(len(md), fs.COMMENT_LIMIT)
        self.assertTrue(md.endswith("(Cut to fit a comment. [The full report](https://run) has everything.)\n"))
        self.assertEqual(md.count("<details>"), md.count("</details>"))

    def test_short_name(self):
        self.assertEqual(fs.short_name("org.apache.avro:avro@1.7.7"), "avro")
        self.assertEqual(fs.short_name("avro"), "avro")


FAKE_SCANNER = r'''#!/usr/bin/env python3
# Answers as OSV-Scanner would, for the end-to-end test: a canary hit, every SBOM component scanned (lib:vuln 1.0
# vulnerable), and inside each jar its own identity plus, in the "fat-runtime" jar, a vulnerable bundled copy.
import json, os, sys, zipfile
args = sys.argv[1:]
if os.environ.get("FAKE_FAIL"):
    sys.stderr.write("boom"); sys.exit(127)
def vuln(name, version, rid, fixed, sev):
    rec = {"id": rid, "summary": "bad " + name, "details": "details", "database_specific": {"severity": sev},
           "affected": [{"package": {"name": name}, "ranges": [{"type": "ECOSYSTEM", "events": [{"introduced": "0"}, {"fixed": fixed}]}]}]}
    return {"vulnerabilities": [rec], "groups": [{"ids": [rid], "aliases": [rid, "CVE-" + rid[-4:]], "max_severity": "8.1"}]}
def pkg(name, version, extra=None):
    p = {"package": {"name": name, "version": version, "ecosystem": "Maven"}}
    p.update(extra or {})
    return p
results = []
if "-L" in args:
    path = args[args.index("-L") + 1]
    bom = json.load(open(path))
    pkgs = []
    for c in bom["components"]:
        name, v = c["group"] + ":" + c["name"], c["version"]
        if name == "org.apache.logging.log4j:log4j-core" and os.environ.get("FAKE_CANARY") != "miss":
            pkgs.append(pkg(name, v, vuln(name, v, "GHSA-jfh8-c2jp-5v3q", "2.15.0", "CRITICAL")))
        elif name == "lib:vuln":
            pkgs.append(pkg(name, v, vuln(name, v, "GHSA-vuln-0000-0001", "1.2", "HIGH")))
        elif name != os.environ.get("FAKE_DROP"):
            pkgs.append(pkg(name, v))
    results.append({"source": {"path": path, "type": "sbom"}, "packages": pkgs})
else:
    root = args[args.index("-r") + 1]
    for d, _, files in os.walk(root):
        for f in files:
            p = os.path.join(d, f)
            pkgs = [pkg("guessed:" + f.split("-")[0], "1.0")]
            if "fat-runtime" in f:
                pkgs.append(pkg("shaded:copy", "0.9", vuln("shaded:copy", "0.9", "GHSA-copy-0000-0002", "1.0", "MODERATE")))
            results.append({"source": {"path": p, "type": "artifact"}, "packages": pkgs})
print(json.dumps({"results": results}))
sys.exit(1 if any(p.get("vulnerabilities") for r in results for p in r["packages"]) else 0)
'''


class EndToEnd(unittest.TestCase):
    """scan() with sbt's dumps given and a fake OSV-Scanner: collection, coverage checks, baseline and exit codes."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        mod = self.root / "adapter"
        (mod / "project").mkdir(parents=True)
        (mod / "build.sbt").write_text('libraryDependencies += "lib" % "vuln" % "1.0"\n'
                                       'libraryDependencies += "x" % "fat-runtime" % "2.0" % "test"\n')
        (self.root / "modules.json").write_text(json.dumps({"modules": [{"name": "adapter"}]}))
        cache = self.root / "cache"
        vuln_jar = make_jar(cache / "vuln-1.0.jar", ["lib/V.class"])
        fat_jar = make_jar(cache / "fat-runtime-2.0.jar", ["x/F.class"])
        plug_jar = make_jar(cache / "plug-1.jar", ["p/P.class"])
        self.main_dump = self.root / "main.tsv"
        self.main_dump.write_text(
            f"compile\tlib\tvuln\t1.0\tfalse\t={vuln_jar}\tc:adapter:1\n"
            f"runtime\tlib\tvuln\t1.0\tfalse\t={vuln_jar}\tc:adapter:1\n"
            f"test\tx\tfat-runtime\t2.0\tfalse\t={fat_jar}\tc:adapter:1\n")
        self.meta_dump = self.root / "meta.tsv"
        self.meta_dump.write_text(f"compile\tp\tplug\t1\tfalse\t={plug_jar}\tdefault:project:0.1\n")
        self.shipped = make_jar(self.root / "shipped.jar", ["lib/V.class", "com/invaract/Own.class"])
        self.scanner = self.root / "fake-osv-scanner"
        self.scanner.write_text(FAKE_SCANNER.replace("#!/usr/bin/env python3", "#!" + sys.executable))
        self.scanner.chmod(0o755)
        self.env = dict(os.environ)
        for k in ("FAKE_FAIL", "FAKE_CANARY", "FAKE_DROP", "GITHUB_STEP_SUMMARY"):
            os.environ.pop(k, None)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self.env)
        self.tmp.cleanup()

    def run_scan(self, *extra):
        args = ["adapter", "--osv-scanner", str(self.scanner), "--root", str(self.root), "--dump", str(self.main_dump),
                "--meta-dump", str(self.meta_dump), "--db", str(self.root / "db"), "--shipped-jar", self.shipped, *extra]
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = fs.main(args)
        report_path = self.root / "adapter" / "target" / "foss" / "report.json"
        report = json.loads(report_path.read_text()) if report_path.is_file() else None
        return code, out.getvalue() + err.getvalue(), report

    def test_without_baseline_everything_is_new(self):
        code, text, report = self.run_scan()
        self.assertEqual(code, 1, text)
        keys = sorted(f["key"] for f in report["findings"])
        self.assertEqual(keys, ["GHSA-copy-0000-0002 shaded:copy@0.9 in:x:fat-runtime@2.0",
                                "GHSA-vuln-0000-0001 lib:vuln@1.0 resolved"])
        by_key = {f["key"]: f for f in report["findings"]}
        resolved = by_key["GHSA-vuln-0000-0001 lib:vuln@1.0 resolved"]
        self.assertEqual((resolved["reach"], resolved["severity"], resolved["first_fix"]), (fs.SHIPPED, "High", "1.2"))
        self.assertIn("Bump it where it is declared, `adapter/build.sbt:1`, to `1.2` or later", resolved["advice"])
        bundled = by_key["GHSA-copy-0000-0002 shaded:copy@0.9 in:x:fat-runtime@2.0"]
        self.assertEqual((bundled["reach"], bundled["severity"]), (fs.TEST, "Medium"))
        cov = report["coverage"]
        self.assertEqual((cov["components"], cov["jars"], cov["problems"]), (3, 3, []))
        self.assertEqual(cov["byReach"], {fs.SHIPPED: 1, fs.TEST: 1, fs.BUILD: 1})
        self.assertIn("all 2 classes", cov["shippedJar"])
        self.assertEqual(len(report["fixPlan"]), 2)
        self.assertTrue((self.root / "adapter" / "target" / "foss" / "report.md").is_file())
        comment = (self.root / "adapter" / "target" / "foss" / "comment.md").read_text()
        self.assertTrue(comment.startswith("<!-- invaract-foss-scan:adapter -->\n## ❌ FOSS scan: adapter"))
        self.assertIn("**2 new findings**", comment)

    def test_provided_libraries_and_listed_jars_in_the_shipped_jar(self):
        cache = self.root / "cache"
        prov = make_jar(cache / "prov-1.0.jar", ["pv/P.class"])
        listed = make_jar(self.root / "sibling" / "out.jar", ["u/U.class"])
        with open(self.main_dump, "a") as f:
            f.write(f"provided\tx\tprov\t1.0\tfalse\t={prov}\tc:adapter:1\n")
            f.write(f"compile\tunmanaged\tout.jar\t0\tfalse\t=../sibling/out.jar\t\n")
        self.shipped = make_jar(self.root / "shipped.jar", ["lib/V.class", "pv/P.class", "u/U.class", "com/invaract/Own.class"])
        (self.root / "modules.json").write_text(json.dumps({"modules": [{"name": "adapter", "engine": "Beam"}]}))
        code, text, report = self.run_scan()
        cov = report["coverage"]
        self.assertEqual(cov["problems"], [], text)
        self.assertEqual(cov["byReach"], {fs.SHIPPED: 2, fs.TEST: 1, fs.BUILD: 1})
        self.assertIn("all 4 classes", cov["shippedJar"])
        self.assertIn("bundles 1 component the library jar leaves to the job's own Beam (`provided`)", cov["shippedJar"])
        self.assertIn("includes 1 jar built in this repository (out.jar), scanned as its own module", cov["shippedJar"])
        fs.set_engine("Spark")

    def test_a_listed_jar_outside_the_repository_fails(self):
        with open(self.main_dump, "a") as f:
            f.write("compile\tunmanaged\tout.jar\t0\tfalse\t=/elsewhere/out.jar\t\n")
        code, text, report = self.run_scan()
        self.assertEqual(code, 1)
        self.assertTrue(any("outside the repository" in p for p in report["coverage"]["problems"]))

    def test_comment_links_the_run(self):
        self.run_scan("--run-url", "https://github.com/o/r/actions/runs/1")
        comment = (self.root / "adapter" / "target" / "foss" / "comment.md").read_text()
        self.assertIn("(https://github.com/o/r/actions/runs/1)", comment)

    def test_update_baseline_then_clean_then_stale(self):
        code, text, _ = self.run_scan("--update-baseline")
        self.assertEqual(code, 0, text)
        baseline = (self.root / "adapter" / "foss-baseline.txt").read_text()
        self.assertIn("GHSA-vuln-0000-0001 lib:vuln@1.0 resolved | untriaged", baseline)
        # keep a disposition, and add an entry that no longer matches
        baseline = baseline.replace("resolved | untriaged", "resolved | accepted: a reason")
        (self.root / "adapter" / "foss-baseline.txt").write_text(baseline + "GHSA-gone-0000-0003 lib:old@0.1 resolved | untriaged\n")
        code, text, report = self.run_scan()
        self.assertEqual(code, 1, text)
        self.assertEqual(report["stale"], ["GHSA-gone-0000-0003 lib:old@0.1 resolved"])
        self.assertIn("STALE (remove from baseline)", text)
        code, text, _ = self.run_scan("--update-baseline")
        self.assertEqual(code, 0, text)
        rewritten = (self.root / "adapter" / "foss-baseline.txt").read_text()
        self.assertIn("lib:vuln@1.0 resolved | accepted: a reason", rewritten)
        self.assertNotIn("lib:old", rewritten)

    def test_pull_request_without_build_changes_only_warns(self):
        git(self.root, "init", "-q")
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "base")
        base = subprocess.run(["git", "rev-parse", "HEAD"], cwd=self.root, capture_output=True, text=True).stdout.strip()
        code, text, report = self.run_scan("--pr-base", base)
        self.assertEqual(code, 0, text)
        self.assertFalse(report["enforced"])
        self.assertIn("not enforced on this pull request", text)
        (self.root / "adapter" / "build.sbt").write_text("changed\n")
        git(self.root, "commit", "-qam", "change")
        code, text, report = self.run_scan("--pr-base", base)
        self.assertEqual(code, 1, text)
        self.assertTrue(report["enforced"])

    def test_canary_miss_fails_even_with_a_baseline(self):
        self.run_scan("--update-baseline")
        os.environ["FAKE_CANARY"] = "miss"
        code, text, report = self.run_scan()
        self.assertEqual(code, 1, text)
        self.assertEqual(report["coverage"]["canary"], "FAILED")

    def test_component_the_scanner_did_not_read_fails(self):
        self.run_scan("--update-baseline")
        os.environ["FAKE_DROP"] = "p:plug"
        code, text, report = self.run_scan()
        self.assertEqual(code, 1, text)
        self.assertIn("did not read 1 of the 3 components: p:plug@1", report["coverage"]["problems"][0])

    def test_unscanned_class_in_shipped_jar_fails(self):
        self.run_scan("--update-baseline")
        self.shipped = make_jar(self.root / "shipped2.jar", ["lib/V.class", "org/unknown/U.class"])
        code, text, report = self.run_scan()
        self.assertEqual(code, 1, text)
        self.assertIn("come from no scanned component", report["coverage"]["problems"][0])

    def test_scanner_failure_is_exit_2(self):
        os.environ["FAKE_FAIL"] = "1"
        code, text, _ = self.run_scan()
        self.assertEqual(code, 2)
        self.assertIn("osv-scanner failed (exit 127): boom", text)

    def test_step_summary_written(self):
        summary = self.root / "summary.md"
        os.environ["GITHUB_STEP_SUMMARY"] = str(summary)
        self.run_scan()
        self.assertIn("# FOSS scan: adapter — FAILED", summary.read_text())

    def test_module_without_build_is_exit_2(self):
        code, text, _ = self.run_scan()
        args = ["nope", "--osv-scanner", str(self.scanner), "--root", str(self.root)]
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as err:
            self.assertEqual(fs.main(args), 2)
        self.assertIn("has no build.sbt", err.getvalue())


if __name__ == "__main__":
    unittest.main()
