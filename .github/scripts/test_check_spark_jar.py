import tempfile
import unittest
import zipfile
from pathlib import Path

import check_spark_jar

GOOD = ["com/invaract/sparkadapter/A.class", "com/invaract/shaded/snakeyaml/Yaml.class", "META-INF/MANIFEST.MF"]


class CheckSparkJarTest(unittest.TestCase):
    def test_a_jar_with_neither_and_a_renamed_snakeyaml_passes(self):
        self.assertEqual(check_spark_jar.problems(GOOD), [])

    def test_bundled_scala_is_reported_with_its_count(self):
        found = check_spark_jar.problems(GOOD + ["scala/Option.class", "scala/collection/Seq.class"])
        self.assertEqual(len(found), 1)
        self.assertTrue(found[0].startswith("2 classes under scala/"), found)

    def test_snakeyaml_under_its_own_name_is_reported(self):
        found = check_spark_jar.problems(GOOD + ["org/yaml/snakeyaml/Yaml.class"])
        self.assertEqual(len(found), 1)
        self.assertIn("org/yaml/", found[0])

    def test_a_dropped_snakeyaml_is_reported(self):
        found = check_spark_jar.problems(["com/invaract/sparkadapter/A.class"])
        self.assertEqual(len(found), 1)
        self.assertIn("com/invaract/shaded/snakeyaml/", found[0])

    def test_files_that_are_not_classes_do_not_count(self):
        self.assertEqual(check_spark_jar.problems(GOOD + ["scala/", "org/yaml/notes.txt"]), [])

    def test_main_reads_the_jar_and_returns_a_status(self):
        with tempfile.TemporaryDirectory() as folder:
            good, bad = Path(folder, "good.jar"), Path(folder, "bad.jar")
            for path, entries in ((good, GOOD), (bad, GOOD + ["scala/Option.class"])):
                with zipfile.ZipFile(path, "w") as jar:
                    for entry in entries:
                        jar.writestr(entry, "")
            self.assertEqual(check_spark_jar.main(["check", str(good)]), 0)
            self.assertEqual(check_spark_jar.main(["check", str(bad)]), 1)
            self.assertEqual(check_spark_jar.main(["check"]), 2)


if __name__ == "__main__":
    unittest.main()
