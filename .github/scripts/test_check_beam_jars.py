import unittest

import check_beam_jars

LINE = "   com.invaract.beamadapter.BeamCheck$  -> {}      not found\n"


class CheckBeamJarsTest(unittest.TestCase):
    def test_nothing_missing(self):
        self.assertEqual(check_beam_jars.missing_classes(""), [])

    def test_what_beam_brings_is_not_missing(self):
        output = LINE.format("org.apache.beam.sdk.Pipeline") + LINE.format("org.slf4j.Logger")
        self.assertEqual(check_beam_jars.missing_classes(output), [])

    def test_a_scala_class_is_missing_and_named_once(self):
        output = LINE.format("scala.MatchError") + LINE.format("org.slf4j.Logger") + LINE.format("scala.MatchError")
        self.assertEqual(check_beam_jars.missing_classes(output), ["scala.MatchError"])

    def test_the_jar_header_line_is_not_a_class(self):
        self.assertEqual(check_beam_jars.missing_classes("invaract-beam-adapter.jar -> not found\n"), [])

    def test_the_checker_must_pass_one_pipeline_and_refuse_the_other(self):
        self.assertEqual(check_beam_jars.verdict_problems(0, 1), [])
        self.assertEqual(len(check_beam_jars.verdict_problems(1, 1)), 1)
        self.assertEqual(len(check_beam_jars.verdict_problems(0, 0)), 1)
        self.assertEqual(len(check_beam_jars.verdict_problems(0, 2)), 1, "2 is a check that could not be made")
        self.assertEqual(len(check_beam_jars.verdict_problems(2, 2)), 2)

    def test_usage(self):
        self.assertEqual(check_beam_jars.main(["check"]), 2)


if __name__ == "__main__":
    unittest.main()
