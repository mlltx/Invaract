import unittest

import check_wrong_spark as c


class Problems(unittest.TestCase):
    def test_a_wrong_jar_that_stops_the_job_and_says_so_is_fine(self):
        self.assertEqual(c.problems(True, 1, c.REFUSAL + " 3.5", False), [])

    def test_a_wrong_jar_spark_only_warns_about_is_not(self):
        self.assertEqual(len(c.problems(True, 0, "WARN Cannot use ... to configure session extensions", True)), 3)

    def test_a_job_that_stops_without_a_reason_is_not_fine(self):
        self.assertEqual(len(c.problems(True, 1, "NoClassDefFoundError: scala/Serializable", False)), 1)

    def test_the_right_jar_has_to_write(self):
        self.assertEqual(c.problems(False, 0, "", True), [])
        self.assertEqual(len(c.problems(False, 1, "", False)), 1)
        self.assertEqual(len(c.problems(False, 0, "", False)), 1)


if __name__ == "__main__":
    unittest.main()
