import json
import os
import shutil
import tempfile
import unittest

import check_modules as c

REAL_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))

MODULES = [
    {"name": "core", "role": "engine", "published": True, "mutation": False},
    {"name": "kit", "role": "kit", "published": True, "mutation": True},
    {"name": "eng-adapter", "role": "adapter", "published": True, "mutation": True, "capabilities": "invaract-capabilities-eng.yaml"},
    {"name": "harness", "role": "harness", "published": False, "mutation": False},
    {"name": "ext", "role": "extension", "published": False, "mutation": False, "built": False},
]
PUBLISHED = ["core", "kit", "eng-adapter"]
WATCHED = ["core", "kit"]
EVERYTHING = [m["name"] for m in MODULES]
BUILT = ["core", "kit", "eng-adapter", "harness"]


class Loops(unittest.TestCase):
    def test_matching_loop_is_clean(self):
        self.assertEqual(c.check_for_loops("t.yml", "run: |\n  for module in core kit eng-adapter; do\n", PUBLISHED), [])

    def test_missing_module_is_named_with_its_line(self):
        found = c.check_for_loops("t.yml", "a\nb\n  for module in core kit; do\n", PUBLISHED)
        self.assertEqual(len(found), 1)
        self.assertIn("t.yml:3", found[0])
        self.assertIn("missing eng-adapter", found[0])

    def test_unknown_module_is_named(self):
        found = c.check_for_loops("t.yml", "for module in core kit eng-adapter other; do", PUBLISHED)
        self.assertIn("unknown other", found[0])

    def test_wrong_order_is_reported_as_order(self):
        found = c.check_for_loops("t.yml", "for module in kit core eng-adapter; do", PUBLISHED)
        self.assertIn("order differs", found[0])

    def test_every_loop_in_the_file_is_checked(self):
        text = "for module in core kit eng-adapter; do\nfor module in core; do\n"
        self.assertEqual(len(c.check_for_loops("t.yml", text, PUBLISHED)), 1)

    def test_a_file_with_no_loop_is_reported(self):
        self.assertEqual(len(c.check_for_loops("t.yml", "nothing here", PUBLISHED)), 1)


class Filters(unittest.TestCase):
    JOB = "  other:\n    x: 1\n  changes:\n    steps:\n      run: git diff --name-only \"$BASE\" HEAD -- core kit .github/workflows/test.yml\n  next:\n    y: 2\n"

    def test_watching_exactly_the_spark_matrix_modules_is_clean(self):
        self.assertEqual(c.check_changes_filter("t.yml", self.JOB, WATCHED, EVERYTHING), [])

    def test_a_module_the_filter_does_not_watch_is_named(self):
        found = c.check_changes_filter("t.yml", self.JOB.replace("kit ", ""), WATCHED, EVERYTHING)
        self.assertIn("does not watch kit", found[0])

    def test_another_engines_adapter_in_the_filter_is_named(self):
        found = c.check_changes_filter("t.yml", self.JOB.replace("kit ", "kit eng-adapter "), WATCHED, EVERYTHING)
        self.assertEqual(len(found), 1)
        self.assertIn("watches eng-adapter", found[0])

    def test_a_path_that_is_not_a_module_is_ignored(self):
        self.assertEqual(c.check_changes_filter("t.yml", self.JOB, WATCHED, EVERYTHING), [])

    def test_a_diff_in_another_job_is_not_mistaken_for_the_filter(self):
        text = "  mutation:\n    run: git diff --name-only a HEAD -- core kit eng-adapter\n  changes:\n    run: git diff --name-only a HEAD -- core\n"
        self.assertIn("does not watch kit", c.check_changes_filter("t.yml", text, WATCHED, EVERYTHING)[0])

    def test_a_file_with_no_filter_is_reported(self):
        self.assertIn("found none", c.check_changes_filter("t.yml", "nothing", WATCHED, EVERYTHING)[0])


class SbomAndUnbuilt(unittest.TestCase):
    def test_sbom_loop_must_list_every_module(self):
        ok = "for m in core kit eng-adapter harness ext; do\n"
        self.assertEqual(c.check_sbom_loop("t.yml", ok, EVERYTHING), [])
        self.assertIn("missing ext", c.check_sbom_loop("t.yml", ok.replace(" ext", ""), EVERYTHING)[0])
        self.assertIn("found none", c.check_sbom_loop("t.yml", "nothing", EVERYTHING)[0])

    def test_an_unbuilt_module_needs_a_ci_job(self):
        self.assertEqual(c.check_unbuilt_have_ci("t.yml", "run: cd ext && sbt test", ["ext"]), [])
        self.assertEqual(c.check_unbuilt_have_ci("t.yml", "working-directory: ext", ["ext"]), [])
        found = c.check_unbuilt_have_ci("t.yml", "run: cd extra && sbt test", ["ext"])
        self.assertIn("no CI job builds it", found[0])

    def test_a_module_whose_name_merely_starts_like_another_does_not_count(self):
        self.assertEqual(len(c.check_unbuilt_have_ci("t.yml", "cd ext-other && sbt", ["ext"])), 1)


class Releases(unittest.TestCase):
    def test_steps_in_order_are_clean(self):
        text = "- name: Publish core\n- name: Publish kit\n- name: Publish eng-adapter\n"
        self.assertEqual(c.check_release_steps("r.yml", text, PUBLISHED), [])

    def test_a_missing_publish_step_is_reported(self):
        found = c.check_release_steps("r.yml", "- name: Publish core\n- name: Publish kit\n", PUBLISHED)
        self.assertIn("missing eng-adapter", found[0])


class Lists(unittest.TestCase):
    def test_build_order_accepts_a_module_started_on_two_branches(self):
        text = "  start_module core \"x\"\nstart_module core \"x\"\nstart_module kit \"x\"\nstart_module eng-adapter \"x\"\n  start_module harness \"y\"\n"
        self.assertEqual(c.check_build_order("dev/build", text, BUILT), [])

    def test_build_order_names_a_module_never_started(self):
        found = c.check_build_order("dev/build", "start_module core \"x\"\n", BUILT)
        self.assertIn("missing kit, eng-adapter, harness", found[0])

    def test_function_definitions_are_not_modules(self):
        text = 'start_module() {\n}\nstart_module core "x"\n'
        self.assertIn("missing", c.check_build_order("dev/build", text, ["core", "kit"])[0])

    def test_warm_list_matches_built_modules_only(self):
        text = 'warm_module() {\n}\nwarm_module "core" "x"\nwarm_module "kit" "x"\nwarm_module "eng-adapter" "x"\nwarm_module "harness" "x"\n'
        self.assertEqual(c.check_warm_list("s.sh", text, BUILT), [])
        self.assertIn("unknown ext", c.check_warm_list("s.sh", text + 'warm_module "ext" "x"\n', BUILT)[0])

    def test_matrix_must_list_every_module(self):
        ok = "matrix:\n  module: [core, kit, eng-adapter, harness, ext]\n"
        self.assertEqual(c.check_matrix("g.yml", ok, EVERYTHING), [])
        self.assertIn("missing ext", c.check_matrix("g.yml", ok.replace(", ext", ""), EVERYTHING)[0])
        self.assertEqual(len(c.check_matrix("g.yml", "nothing", EVERYTHING)), 1)


class MutationJobs(unittest.TestCase):
    JOB = "  mutation-testing-{0}:\n    needs: plan\n    if: contains(fromJSON(needs.plan.outputs.modules), '{0}')\n    x: 1\n"
    TEXT = "jobs:\n" + JOB.format("kit") + JOB.format("eng-adapter") + "  other:\n    x: 1\n"

    def test_a_planned_job_for_each_is_clean(self):
        self.assertEqual(c.check_mutation_jobs("m.yml", self.TEXT, ["kit", "eng-adapter"]), [])

    def test_a_module_with_no_job_is_reported(self):
        found = c.check_mutation_jobs("m.yml", self.TEXT, ["kit", "eng-adapter", "core"])
        self.assertEqual(len(found), 1)
        self.assertIn("no `mutation-testing-core` job", found[0])

    def test_a_job_the_plan_does_not_start_is_reported_with_its_line(self):
        for wrong in ("'other'", "'kit-adapter'"):
            found = c.check_mutation_jobs("m.yml", self.TEXT.replace("'eng-adapter'", wrong), ["kit", "eng-adapter"])
            self.assertEqual(found, ["m.yml:6: `mutation-testing-eng-adapter` does not run when the plan names eng-adapter"])


class Tree(unittest.TestCase):
    """Checks that read the module directories."""

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)

    def write(self, path, text):
        full = os.path.join(self.root, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w") as f:
            f.write(text)

    def sbt(self, name, version="1.0.0", deps=()):
        self.write(f"{name}/build.sbt", f'ThisBuild / version := "{version}"\n' + "\n".join(deps) + "\n")

    def test_a_directory_with_a_build_but_no_registration_is_reported(self):
        self.sbt("core")
        self.sbt("newcomer")
        found = c.check_unregistered(self.root, [{"name": "core"}])
        self.assertEqual(len(found), 1)
        self.assertIn("newcomer/", found[0])

    def test_a_registered_module_with_no_directory_is_reported(self):
        self.sbt("core")
        found = c.check_unregistered(self.root, [{"name": "core"}, {"name": "ghost"}])
        self.assertIn("ghost", found[0])

    def test_sibling_pin_must_match_current_version(self):
        self.sbt("core", "2.0.0")
        self.sbt("user", deps=['libraryDependencies += "com.invaract" %% "invaract-core" % "1.0.0"'])
        found = c.check_sibling_pins(self.root, [{"name": "core"}, {"name": "user"}])
        self.assertEqual(len(found), 1)
        self.assertIn("user/build.sbt:2", found[0])
        self.assertIn("core 1.0.0, but core is 2.0.0", found[0])

    def test_matching_pin_and_foreign_dependency_are_clean(self):
        self.sbt("core", "2.0.0")
        self.sbt("user", deps=['"com.invaract" %% "invaract-core" % "2.0.0"', '"com.invaract" %% "invaract-elsewhere" % "9.9.9"'])
        self.assertEqual(c.check_sibling_pins(self.root, [{"name": "core"}, {"name": "user"}]), [])

    def test_a_comparison_baseline_is_not_a_pin(self):
        self.sbt("core", "2.0.0")
        self.sbt("user", deps=['mimaPreviousArtifacts := Set("com.invaract" %% "invaract-core" % "1.0.0")'])
        self.assertEqual(c.check_sibling_pins(self.root, [{"name": "core"}, {"name": "user"}]), [])

    def test_adapter_needs_the_kit_as_a_test_dependency(self):
        self.sbt("eng-adapter", deps=['"com.invaract" %% "invaract-adapter-testkit" % "1.0.0" % "test"'])
        self.assertEqual(c.check_adapter_uses_kit(self.root, [{"name": "eng-adapter"}]), [])
        self.sbt("eng-adapter")
        self.assertEqual(len(c.check_adapter_uses_kit(self.root, [{"name": "eng-adapter"}])), 1)

    TMP_BLOCK = (
        'Test / javaOptions += s"-Djava.io.tmpdir=${testTmpDir.value.getAbsolutePath}"\n'
        'Test / envVars += "TMPDIR" -> testTmpDir.value.getAbsolutePath\n'
        "  Seq(Tests.Setup(() => empty()), Tests.Cleanup(() => empty()))\n"
    )

    def test_forked_tests_with_their_own_tmp_are_clean(self):
        self.sbt("forked", deps=["Test / fork := true", self.TMP_BLOCK])
        self.sbt("inline", deps=["Test / fork := false"])
        self.sbt("plain")
        found = c.check_forked_tests_use_their_own_tmp(self.root, [{"name": "forked"}, {"name": "inline"}, {"name": "plain"}])
        self.assertEqual(found, [])

    def test_forked_tests_without_their_own_tmp_are_named_with_what_is_missing(self):
        self.sbt("forked", deps=["Test / fork := true"])
        found = c.check_forked_tests_use_their_own_tmp(self.root, [{"name": "forked"}])
        self.assertEqual(len(found), 4)
        self.assertTrue(all(f.startswith("forked/build.sbt: its tests fork") for f in found))
        self.assertIn("java.io.tmpdir", found[0])
        self.assertIn("TMPDIR", found[1])
        self.assertIn("before", found[2])
        self.assertIn("after", found[3])

    def test_one_missing_piece_is_named_alone(self):
        self.sbt("forked", deps=["Test / fork := true", self.TMP_BLOCK.replace("Tests.Cleanup(() => empty())", "")])
        found = c.check_forked_tests_use_their_own_tmp(self.root, [{"name": "forked"}])
        self.assertEqual(len(found), 1)
        self.assertIn("emptied after the tests", found[0])

    def scala213(self, a=None, b=None, c_=None):
        ok = 'scalaVersion := "2.12.18"\ncrossScalaVersions := Seq("2.12.18", "2.13.17")\n'
        self.write("a/build.sbt", ok if a is None else a)
        self.write("b/build.sbt", ok if b is None else b)
        self.write("c/build.sbt", 'scalaVersion := "2.12.18"\n' if c_ is None else c_)
        modules = [{"name": "a", "scala213": True}, {"name": "b", "scala213": True}, {"name": "c"}]
        return c.check_scala213(self.root, modules)

    def test_scala213_modules_that_agree_are_clean(self):
        self.assertEqual(self.scala213(), [])

    def test_a_scala213_module_without_both_versions_in_order_is_named(self):
        for versions in ("", 'crossScalaVersions := Seq("2.12.18")\n', 'crossScalaVersions := Seq("2.13.17", "2.12.18")\n'):
            found = self.scala213(b='scalaVersion := "2.12.18"\n' + versions)
            self.assertEqual(len(found), 1)
            self.assertTrue(found[0].startswith("b/build.sbt: a scala213 module sets"))

    def test_scala213_modules_with_different_versions_are_named(self):
        found = self.scala213(b='scalaVersion := "2.12.18"\ncrossScalaVersions := Seq("2.12.18", "2.13.18")\n')
        self.assertEqual(found, ["b/build.sbt: crossScalaVersions is 2.12.18, 2.13.18, but a/build.sbt has 2.12.18, 2.13.17"])

    def test_a_scala213_module_that_defaults_to_2_13_is_named(self):
        found = self.scala213(a='scalaVersion := "2.13.17"\ncrossScalaVersions := Seq("2.12.18", "2.13.17")\n')
        self.assertEqual(len(found), 1)
        self.assertIn("scalaVersion is not 2.12.18", found[0])

    def test_a_cross_built_module_the_registry_does_not_mark_is_named(self):
        found = self.scala213(c_='scalaVersion := "2.12.18"\ncrossScalaVersions := Seq("2.12.18", "2.13.17")\n')
        self.assertEqual(len(found), 1)
        self.assertIn("does not mark c scala213", found[0])

    def test_a_module_that_names_another_2_13_for_spark_4_is_named(self):
        named = 'scalaVersion := "2.12.18"\nscalaVersion := (if (onSpark4) "{}" else scalaVersion.value)\n'
        self.assertEqual(self.scala213(c_=named.format("2.13.17")), [])
        self.assertEqual(self.scala213(c_=named.format("2.13.16")), ["c/build.sbt: scalaVersion is 2.13.16 for Spark 4, but a/build.sbt has 2.13.17"])

    def test_the_spark_4_build_order(self):
        modules = [{"name": "a", "scala213": True}, {"name": "b", "scala213": True}, {"name": "s", "scala213": True, "spark4": True}, {"name": "c"}]
        script = "    for module in {}; do\n      build_for_spark4 \"$module\" x\n    done\n"
        self.assertEqual(c.check_spark4_build("dev/build", script.format("a b"), modules), [])
        for wrong in ("a", "b a", "a b c"):
            self.assertEqual(len(c.check_spark4_build("dev/build", script.format(wrong), modules)), 1, wrong)
        self.assertEqual(len(c.check_spark4_build("dev/build", "", modules)), 1)

    def test_a_module_without_a_foss_baseline_is_named(self):
        self.write("a/foss-baseline.txt", "# none\n")
        found = c.check_foss_baselines(self.root, [{"name": "a"}, {"name": "b"}])
        self.assertEqual(len(found), 1)
        self.assertTrue(found[0].startswith("b/foss-baseline.txt: missing"))
        self.assertIn("./dev/foss-scan b --update-baseline", found[0])

    def test_a_spark4_build_has_a_foss_baseline_too(self):
        self.write("a/foss-baseline.txt", "")
        found = c.check_foss_baselines(self.root, [{"name": "a", "spark4": True}])
        self.assertEqual(len(found), 1)
        self.assertTrue(found[0].startswith("a/foss-baseline-spark4.txt: missing"))
        self.assertIn("./dev/foss-scan a@spark4 --update-baseline", found[0])
        self.write("a/foss-baseline-spark4.txt", "")
        self.assertEqual(c.check_foss_baselines(self.root, [{"name": "a", "spark4": True}]), [])

    def test_modules_with_foss_baselines_are_clean(self):
        self.write("a/foss-baseline.txt", "")
        self.assertEqual(c.check_foss_baselines(self.root, [{"name": "a"}]), [])

    def adapter(self, declaration=True, conformance=True, attested=True):
        if declaration:
            self.write("eng-adapter/src/main/resources/invaract-capabilities-eng.yaml", "adapter: eng\n")
        if conformance:
            self.write("eng-adapter/src/test/scala/A.scala", "class EngConformanceSpec extends AdapterConformanceSpec {}\n")
        if attested:
            self.write("eng-adapter/src/test/scala/B.scala", "class EngAttestedClaimsSpec extends AttestedClaimsSpec {}\n")

    def test_a_complete_adapter_is_clean(self):
        self.adapter()
        self.assertEqual(c.check_adapter(self.root, MODULES[2]), [])

    def test_each_missing_part_of_an_adapter_is_reported(self):
        self.adapter(declaration=False, conformance=False, attested=False)
        found = c.check_adapter(self.root, MODULES[2])
        self.assertEqual(len(found), 3)
        self.assertTrue(any("capability declaration" in f for f in found))
        self.assertTrue(any("AdapterConformanceSpec" in f for f in found))
        self.assertTrue(any("AttestedClaimsSpec" in f for f in found))

    def test_an_adapter_with_no_declared_file_name_is_reported(self):
        self.adapter()
        found = c.check_adapter(self.root, {"name": "eng-adapter", "role": "adapter"})
        self.assertEqual(len(found), 1)


class AdapterDoc(unittest.TestCase):
    """The design write-up every adapter keeps."""

    SYNC = "src: 'docs/ENG_ADAPTER.md',"
    MODULE = {"name": "eng-adapter", "role": "adapter", "capabilities": "invaract-capabilities-eng.yaml", "doc": "docs/ENG_ADAPTER.md"}

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.write("eng-adapter/src/main/resources/invaract-capabilities-eng.yaml",
                   "adapter: eng\ncapabilities:\n  alpha:\n    status: supported\n  beta.gamma:\n    status: unsupported\n")

    def write(self, path, text):
        full = os.path.join(self.root, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w") as f:
            f.write(text)

    def doc(self, ledger="| `alpha` | supported | s1 |\n| `beta.gamma` | unsupported | n |\n", headings=c.DOC_HEADINGS, extra=""):
        parts = [f"{h}\n\n{ledger if h == '## Capability ledger' else 'x'}\n" for h in headings]
        self.write("docs/ENG_ADAPTER.md", "# Eng\n\n" + "\n".join(parts) + extra)

    def standard(self, **more):
        return dict(self.MODULE, docStandard=True, **more)

    def test_capability_ids_are_read_from_a_declaration(self):
        self.assertEqual(c.capability_ids_in("adapter: x\ncapabilities:\n  a.b:\n    status: s\n  c:\n    status: s\n"), ["a.b", "c"])

    def test_an_adapter_without_a_write_up_is_reported(self):
        self.assertIn("no design write-up", c.check_adapter_doc(self.root, {"name": "eng-adapter"}, self.SYNC)[0])
        self.assertIn("no design write-up", c.check_adapter_doc(self.root, self.MODULE, self.SYNC)[0])

    def test_a_write_up_the_contributor_docs_do_not_render_is_reported(self):
        self.doc()
        found = c.check_adapter_doc(self.root, self.MODULE, "src: 'docs/OTHER.md',")
        self.assertEqual(len(found), 1)
        self.assertIn("does not render docs/ENG_ADAPTER.md", found[0])

    def test_a_hand_written_write_up_is_only_required_to_exist_and_be_rendered(self):
        self.write("docs/ENG_ADAPTER.md", "anything\n")
        self.assertEqual(c.check_adapter_doc(self.root, self.MODULE, self.SYNC), [])

    def test_a_standard_write_up_with_every_part_is_clean(self):
        self.doc()
        self.assertEqual(c.check_adapter_doc(self.root, self.standard(), self.SYNC), [])

    def test_a_missing_heading_is_named(self):
        self.doc(headings=[h for h in c.DOC_HEADINGS if h != "## Friction log"])
        found = c.check_adapter_doc(self.root, self.standard(), self.SYNC)
        self.assertEqual(found, ["docs/ENG_ADAPTER.md: missing the section '## Friction log'"])

    def test_a_capability_with_no_ledger_row_is_named(self):
        self.doc(ledger="| `alpha` | supported | s1 |\n")
        found = c.check_adapter_doc(self.root, self.standard(), self.SYNC)
        self.assertEqual(found, ["docs/ENG_ADAPTER.md: the capability ledger has no row for `beta.gamma`"])

    def test_a_capability_named_only_outside_the_ledger_does_not_count(self):
        self.doc(ledger="| `alpha` | supported | s1 |\n", extra="\n## Elsewhere\n\n`beta.gamma`\n")
        self.assertEqual(len(c.check_adapter_doc(self.root, self.standard(), self.SYNC)), 1)

    def test_a_complete_adapter_may_not_keep_open_items(self):
        self.doc(extra="\n- TODO write this\n")
        self.assertEqual(c.check_adapter_doc(self.root, self.standard(status="in-progress"), self.SYNC), [])
        found = c.check_adapter_doc(self.root, self.standard(status="complete"), self.SYNC)
        self.assertEqual(len(found), 1)
        self.assertIn("'TODO' at line", found[0])
        self.doc(extra="\n| \u2753 | x |\n")
        found = c.check_adapter_doc(self.root, self.standard(status="complete"), self.SYNC)
        self.assertEqual(len(found), 1)
        self.assertIn("\u2753", found[0])

    def test_a_complete_adapter_with_nothing_open_is_clean(self):
        self.doc()
        self.assertEqual(c.check_adapter_doc(self.root, self.standard(status="complete"), self.SYNC), [])


class RealRepository(unittest.TestCase):
    def test_the_registry_agrees_with_every_file_that_lists_modules(self):
        self.assertEqual(c.check_all(REAL_ROOT), [])

    def test_the_registry_is_well_formed(self):
        with open(os.path.join(REAL_ROOT, "modules.json")) as f:
            modules = json.load(f)["modules"]
        names = [m["name"] for m in modules]
        self.assertEqual(len(names), len(set(names)))
        for m in modules:
            self.assertIn(m["role"], {"engine", "kit", "adapter", "harness", "extension", "crosscheck"})
            self.assertIn("published", m)
            self.assertIn("mutation", m)
        self.assertEqual([m["role"] for m in modules if m["role"] == "kit"], ["kit"])
        # published modules come first, in dependency order: the loops that read this list rely on it
        flags = [m["published"] for m in modules]
        self.assertEqual(flags, sorted(flags, reverse=True))


if __name__ == "__main__":
    unittest.main()
