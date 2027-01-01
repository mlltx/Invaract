# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""runtimeDataQuality: each constraint's meaning on real Arrow data, and a run that holds the rows it writes to them."""
import datetime
import decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import invaract
from invaract import _checks
from conftest import write_contract


def broken(check, **columns):
    """Which rows of the batch made of ``columns`` break ``check`` (a null in the mask, as for a null value, is not broken)."""
    batch = pa.RecordBatch.from_pydict(columns)
    mask = _checks.failing(check, batch.column(batch.schema.get_field_index(check["field"])), batch)
    return [bool(b) for b in pa.array(mask).to_pylist()]


def rng(**bounds):
    return {"field": "v", "type": "range", **bounds}


# what each check means


def test_equals_and_one_of_compare_numbers_by_value_and_anything_else_by_equality():
    assert broken({"field": "v", "type": "equals", "value": 1}, v=pa.array([1, 2, None], pa.int64())) == [False, True, False]
    assert broken({"field": "v", "type": "equals", "value": 1}, v=pa.array([1.0, 1.5], pa.float64())) == [False, True]
    assert broken({"field": "v", "type": "equals", "value": 1},
                  v=pa.array([decimal.Decimal("1.00"), decimal.Decimal("2.00")], pa.decimal128(5, 2))) == [False, True]
    assert broken({"field": "v", "type": "oneOf", "values": [1.5, 1.234, 123456]},
                  v=pa.array([decimal.Decimal("1.50"), decimal.Decimal("1.23")], pa.decimal128(5, 2))) == [False, True]
    assert broken({"field": "v", "type": "oneOf", "values": [1, 3]}, v=pa.array([1, 2, 3], pa.int64())) == [False, True, False]
    assert broken({"field": "v", "type": "equals", "value": "EU"}, v=pa.array(["EU", "eu", None])) == [False, True, False]
    assert broken({"field": "v", "type": "equals", "value": True}, v=pa.array([True, False])) == [False, True]


def test_a_value_of_another_kind_never_equals_one_of_the_columns():
    # the text "1" is not the number 1, True is not 1, and 1.5 is no integer
    assert broken({"field": "v", "type": "equals", "value": "1"}, v=pa.array([1], pa.int64())) == [True]
    assert broken({"field": "v", "type": "equals", "value": 1}, v=pa.array(["1"])) == [True]
    assert broken({"field": "v", "type": "equals", "value": True}, v=pa.array([1], pa.int64())) == [True]
    assert broken({"field": "v", "type": "equals", "value": 1}, v=pa.array([True])) == [True]
    assert broken({"field": "v", "type": "oneOf", "values": [1.5, 2]}, v=pa.array([1, 2], pa.int64())) == [True, False]


def test_a_column_of_another_type_is_compared_row_by_row():
    day = datetime.date(2026, 1, 1)
    assert broken({"field": "v", "type": "equals", "value": 1}, v=pa.array([day, None], pa.date32())) == [True, False]


@pytest.mark.parametrize("bounds, at, inside, outside", [
    ({"gte": 0}, 0, 1, -1),
    ({"gt": 0}, None, 1, 0),
    ({"lte": 10}, 10, 9, 11),
    ({"lt": 10}, None, 9, 10),
])
def test_range_holds_at_and_inside_each_bound_and_only_there(bounds, at, inside, outside):
    values = [v for v in (at, inside, outside) if v is not None]
    expected = ([False] if at is not None else []) + [False, True]
    assert broken(rng(**bounds), v=pa.array(values, pa.int64())) == expected


def test_range_compares_integers_floats_and_decimals_with_each_other():
    both = rng(gte=0, lt=0.5)
    assert broken(both, v=pa.array([0, -1, 1], pa.int64())) == [False, True, True]
    assert broken(both, v=pa.array([0.25, 0.5, -0.0], pa.float64())) == [False, True, False]
    assert broken(both, v=pa.array([decimal.Decimal("0.49"), decimal.Decimal("0.50")], pa.decimal128(5, 2))) == [False, True]


def test_range_is_broken_by_anything_that_is_not_a_number():
    assert broken(rng(gte=0), v=pa.array(["5", None])) == [True, False]
    assert broken(rng(gte=0), v=pa.array([True])) == [True]
    assert broken(rng(gte=0), v=pa.array([float("nan"), 1.0])) == [True, False]


def test_length_counts_characters_and_holds_at_each_bound():
    assert broken({"field": "v", "type": "length", "exact": 3}, v=pa.array(["abc", "ab", "abcd", "éü😀", None])) == [False, True, True, False, False]
    assert broken({"field": "v", "type": "length", "min": 2}, v=pa.array(["ab", "abc", "a"])) == [False, False, True]
    assert broken({"field": "v", "type": "length", "max": 2}, v=pa.array(["ab", "a", "abc"])) == [False, False, True]
    assert broken({"field": "v", "type": "length", "min": 1, "max": 2}, v=pa.array(["", "a", "abc"])) == [True, False, True]
    # a value that is not text is measured as its text
    assert broken({"field": "v", "type": "length", "exact": 3}, v=pa.array([12, 123, None], pa.int64())) == [True, False, False]


def test_field_range_compares_with_the_other_column_of_the_same_row():
    at_least = {"field": "end", "type": "fieldRange", "gte": "start"}
    assert broken(at_least, end=pa.array([5, 6, 4, 4], pa.int64()), start=pa.array([5, 5, 5, None], pa.int64())) == [False, False, True, False]
    after = {"field": "end", "type": "fieldRange", "gt": "start"}
    assert broken(after, end=pa.array([5, 6], pa.int64()), start=pa.array([5, 5], pa.int64())) == [True, False]
    at_most = {"field": "v", "type": "fieldRange", "lte": "hi"}
    assert broken(at_most, v=pa.array([3, 4], pa.int64()), hi=pa.array([3, 3], pa.int64())) == [False, True]
    below = {"field": "v", "type": "fieldRange", "lt": "hi"}
    assert broken(below, v=pa.array([3, 2], pa.int64()), hi=pa.array([3, 3], pa.float64())) == [True, False]


def test_a_field_range_bound_that_is_missing_or_not_a_number_is_no_bound():
    check = {"field": "v", "type": "fieldRange", "gte": "lo", "lte": "hi"}
    assert broken(check, v=pa.array([9], pa.int64()), lo=pa.array([1], pa.int64())) == [False]
    assert broken(check, v=pa.array([9], pa.int64()), lo=pa.array([1], pa.int64()), hi=pa.array(["3"])) == [False]
    assert broken(check, v=pa.array([9], pa.int64()), lo=pa.array([1], pa.int64()), hi=pa.array([3], pa.int64())) == [True]
    assert broken(check, v=pa.array(["x"]), lo=pa.array([1], pa.int64())) == [True]


def days(*texts, type=pa.date32()):
    return pa.array([None if t is None else datetime.date.fromisoformat(t) for t in texts], type)


def test_none_of_is_broken_by_each_of_its_values_numbers_by_value():
    assert broken({"field": "v", "type": "noneOf", "values": ["N/A", ""]}, v=pa.array(["N/A", "n/a", "", None])) == [True, False, True, False]
    assert broken({"field": "v", "type": "noneOf", "values": [0, 1.5]}, v=pa.array([0, 1], pa.int64())) == [True, False]
    assert broken({"field": "v", "type": "noneOf", "values": [0]}, v=pa.array([0.0, 0.5, None], pa.float64())) == [True, False, False]
    assert broken({"field": "v", "type": "noneOf", "values": [0]}, v=pa.array([decimal.Decimal("0.00")], pa.decimal128(5, 2))) == [True]
    assert broken({"field": "v", "type": "noneOf", "values": ["0"]}, v=pa.array([0], pa.int64())) == [False]
    assert broken({"field": "v", "type": "noneOf", "values": [1]}, v=days("2026-01-01", None)) == [False, False]


@pytest.mark.parametrize("type", [pa.date32(), pa.date64()])
def test_dates_are_listed_as_the_texts_a_contract_writes_them_as(type):
    column = days("1900-01-01", "2026-01-31", None, type=type)
    placeholder = ["1900-01-01", "1900-1-1", "19000101", "2026-02-30", "never", 5]
    assert broken({"field": "v", "type": "noneOf", "values": placeholder}, v=column) == [True, False, False]
    assert broken({"field": "v", "type": "oneOf", "values": ["2026-01-31"]}, v=column) == [True, False, False]
    assert broken({"field": "v", "type": "equals", "value": "1900-01-01"}, v=column) == [False, True, False]
    assert broken({"field": "v", "type": "equals", "value": "1900-01-01"}, v=pa.array(["1900-01-01", "x"])) == [False, True]


@pytest.mark.parametrize("type", [pa.date32(), pa.date64()])
@pytest.mark.parametrize("bounds, expected", [
    ({"gte": "2024-02-29"}, [True, False, False]),
    ({"gt": "2024-02-29"}, [True, True, False]),
    ({"lte": "2024-02-29"}, [False, False, True]),
    ({"lt": "2024-02-29"}, [False, True, True]),
])
def test_a_range_of_dates_holds_at_and_inside_each_bound_and_only_there(type, bounds, expected):
    assert broken(rng(**bounds), v=days("2024-02-28", "2024-02-29", "2024-03-01", None, type=type)) == expected + [False]


def test_a_range_of_dates_is_broken_by_anything_that_is_not_a_date_and_one_of_numbers_by_a_date():
    assert broken(rng(gte="2024-01-01"), v=pa.array(["2024-02-01", None])) == [True, False]
    assert broken(rng(gte="2024-01-01"), v=pa.array([datetime.datetime(2024, 2, 1)])) == [True]
    assert broken(rng(gte=0), v=days("2024-01-01")) == [True]


def test_a_pattern_is_looked_for_anywhere_in_the_text():
    def check(regex):
        return {"field": "v", "type": "pattern", "regex": regex}
    assert broken(check("[0-9]{2}"), v=pa.array(["a12b", "a1b2", "", None, "a1b2"])) == [False, True, True, False, True]
    assert broken(check("^[A-Z]{3}$"), v=pa.array(["ABC", "ABCD", "abc"])) == [False, True, True]
    assert broken(check("^12"), v=pa.array([123, 312], pa.int64())) == [False, True]
    # as Java reads them: digits are 0 to 9
    assert broken(check("^\\d$"), v=pa.array(["5", "\u0665"])) == [False, True]


def test_a_pattern_python_does_not_read_is_left_to_arrow_and_one_neither_reads_is_refused_before_anything_is_written():
    letters = {"field": "v", "type": "pattern", "regex": "^\\p{L}+$"}
    assert broken(letters, v=pa.array(["été", "a1", None])) == [False, True, False]
    assert broken({**letters, "regex": "^\\p{N}$"}, v=pa.array([7, 12, None], pa.int64())) == [False, True, False]
    _checks.Evaluation([letters])
    # a class Java takes as "a to z but b", and Python and RE2 as something else
    for regex in ("\\p{L}(", "[a-z&&[^b]]"):
        with pytest.raises(ValueError, match="cannot check the pattern"):
            _checks.Evaluation([{"field": "v", "type": "pattern", "regex": regex}])


def test_field_range_compares_two_dates_and_two_timestamps():
    after = {"field": "end", "type": "fieldRange", "gt": "start"}
    assert broken(after, end=days("2024-01-02", "2024-01-01", None), start=days("2024-01-01", "2024-01-01", "2024-01-01")) == [False, True, False]
    noon = datetime.datetime(2024, 1, 1, 12)
    second = datetime.timedelta(seconds=1)
    for zone in (None, "UTC"):
        t = pa.timestamp("us", tz=zone)
        assert broken(after, end=pa.array([noon + second, noon], t), start=pa.array([noon, noon], t)) == [False, True]
    # of different kinds: no bound at all
    assert broken(after, end=days("2024-01-01"), start=pa.array([noon])) == [False]
    assert broken(after, end=pa.array([noon], pa.timestamp("us", tz="UTC")), start=pa.array([noon + second])) == [False]
    assert broken(after, end=pa.array([1]), start=days("2024-01-01")) == [False]


def test_a_constraint_of_another_type_is_not_evaluated_silently():
    with pytest.raises(ValueError, match="myOwnCheck"):
        broken({"field": "v", "type": "myOwnCheck"}, v=pa.array([1]))


# counting over a whole write


def test_an_evaluation_counts_failing_rows_across_batches_and_keeps_five_distinct_examples_in_order():
    checks = [rng(gte=0), {"field": "v", "type": "range", "lt": 100}, {"field": "absent", "type": "range", "gte": 0}]
    evaluation = _checks.Evaluation(checks)
    batches = [pa.RecordBatch.from_pydict({"v": pa.array(values, pa.int64())}) for values in ([-1, -2, -1, 5], [-3, -4, None], [-5, -6, 7])]
    assert list(evaluation.observe(batches)) == batches, "every batch goes by unchanged"
    assert evaluation.results() == [
        {"failed": 7, "examples": ["-1", "-2", "-3", "-4", "-5"]},
        {"failed": 0, "examples": []},
        {"failed": 0, "examples": []},
    ]
    assert _checks.Evaluation([]).results() == []


def repeated(*batches, **more):
    """What a ``unique`` check finds in the ``batches``, each a dict of columns."""
    evaluation = _checks.Evaluation([{"field": "v", "type": "unique", **more}])
    for batch in batches:
        evaluation.evaluate(pa.RecordBatch.from_pydict(batch))
    [result] = evaluation.results()
    return result["failed"], result["examples"]


def test_unique_counts_each_row_an_earlier_one_equals_across_batches():
    assert repeated({"v": [1, 2, 1]}, {"v": [1, 3, 2]}) == (3, ["1", "2"])
    assert repeated({"v": [1, 2]}, {"v": [3]}) == (0, []) and repeated() == (0, [])
    assert repeated({"v": ["a", None, None, "A"]}) == (0, []), "a null is like no other, and case counts"
    assert repeated({"v": [[1], [2], [1]]}) == (1, ["[1]"]), "a list, which Arrow does not group by"
    assert repeated({"v": list(range(10)) * 2}) == (10, ["0", "1", "2", "3", "4"])
    assert repeated({"w": [1, 1]}) == (0, []), "a column that is not there"


def test_unique_over_several_fields_compares_all_of_them():
    assert repeated({"v": [1, 1, 2], "w": ["a", "b", "a"]}, **{"with": ["w"]}) == (0, [])
    assert repeated({"v": [1, 1], "w": ["a", "b"]}, {"v": [1, 1], "w": ["a", None]}, **{"with": ["w"]}) == (1, ["1"])
    assert repeated({"v": [1, 1], "w": [None, None]}, **{"with": ["w"]}) == (0, [])
    assert repeated({"v": [1, 1]}, **{"with": ["w"]}) == (0, [])
    assert repeated({"v": [1], "w": [2]}, {"v": [2], "w": [1]}, **{"with": ["w"]}) == (0, [])


def test_unique_batches_whose_types_differ_are_compared_as_the_wider():
    assert repeated({"v": pa.array([1], pa.int32())}, {"v": pa.array([1], pa.int64())}) == (1, ["1"])


def test_the_columns_the_checks_look_at():
    checks = [rng(gte=0), {"field": "end", "type": "fieldRange", "gte": "start", "lt": "limit"}, {"field": "id", "type": "unique", "with": ["line"]}, {"field": "k", "type": "unique"}]
    assert _checks.Evaluation(checks).columns() == {"v", "end", "start", "limit", "id", "line", "k"}


# a run


def constrained_contract(total_constraint="{ type: range, gte: 0 }", extra_fields=""):
    return write_contract(outputs=(
        "  - name: report\n    location: data/out/report\n    format: parquet\n    saveMode: overwrite\n    schema:\n      fields:\n"
        "        - { name: region, type: string, required: true }\n"
        f"        - name: total\n          type: long\n          constraints:\n            - {total_constraint}\n{extra_fields}"))


def test_rows_that_all_meet_their_constraints_are_published(monkeypatch):
    monkeypatch.setenv("INVARACT_RUNTIME_DATA_QUALITY", "true")
    constrained_contract()
    with invaract.run("contract.yaml"):
        invaract.write(pa.table({"region": ["n", "s", "e"], "total": pa.array([0, 7, None], pa.int64())}), "report")
    assert pq.read_table("data/out/report").column("total").to_pylist() == [0, 7, None]


def test_a_row_that_breaks_a_constraint_refuses_the_run_and_nothing_is_published(monkeypatch):
    monkeypatch.setenv("INVARACT_RUNTIME_DATA_QUALITY", "true")
    constrained_contract()
    with pytest.raises(invaract.ContractViolation) as refused:
        with invaract.run("contract.yaml"):
            invaract.write(pa.table({"region": ["n", "s", "e"], "total": pa.array([3, -2, -9], pa.int64())}), "report")
    assert refused.value.violations == ["RUNTIME_DATA_QUALITY_VIOLATION"]
    assert "2 row(s), for example -2, -9" in str(refused.value)
    assert "range gte 0" in str(refused.value)
    assert not os.path.exists("data/out/report")


def test_a_comparison_with_another_column_is_checked_row_by_row(monkeypatch):
    monkeypatch.setenv("INVARACT_RUNTIME_DATA_QUALITY", "true")
    constrained_contract("{ type: fieldRange, lte: budget }", "        - { name: budget, type: long }\n")
    table = pa.table({"region": ["n", "s"], "total": pa.array([5, 9], pa.int64()), "budget": pa.array([5, 8], pa.int64())})
    with pytest.raises(invaract.ContractViolation) as refused:
        with invaract.run("contract.yaml"):
            invaract.write(table, "report")
    assert "1 row(s), for example 9" in str(refused.value)


def test_a_pattern_and_a_key_are_checked_over_the_whole_write(monkeypatch):
    monkeypatch.setenv("INVARACT_RUNTIME_DATA_QUALITY", "true")
    constrained_contract("{ type: unique, with: [region] }", "        - { name: code, type: string, constraints: [ { type: pattern, regex: \"^[A-Z]+$\" } ] }\n")
    table = pa.table({"region": ["n", "n", "s"], "total": pa.array([1, 1, 1], pa.int64()), "code": ["A", "b", "C"]})
    with pytest.raises(invaract.ContractViolation) as refused:
        with invaract.run("contract.yaml"):
            invaract.write(table, "report")
    assert "unique with region" in str(refused.value) and "pattern '^[A-Z]+$'" in str(refused.value)
    assert not os.path.exists("data/out/report")
    with invaract.run("contract.yaml"):
        invaract.write(table.slice(1).set_column(2, "code", pa.array(["B", "C"])), "report")
    assert pq.read_table("data/out/report").num_rows == 2


def test_by_default_a_contract_with_constraints_is_refused_unless_they_are_checked():
    constrained_contract()
    with pytest.raises(invaract.ContractViolation) as refused:
        with invaract.run("contract.yaml"):
            invaract.write(pa.table({"region": ["n"], "total": pa.array([-1], pa.int64())}), "report")
    assert "requireProvenConstraints" in str(refused.value)
    assert not os.path.exists("data/out/report")


def test_without_the_setting_the_constraints_are_not_checked_at_run_time(monkeypatch):
    monkeypatch.setenv("INVARACT_REQUIRE_PROVEN_CONSTRAINTS", "false")
    constrained_contract()
    with invaract.run("contract.yaml"):
        invaract.write(pa.table({"region": ["n"], "total": pa.array([-1], pa.int64())}), "report")
    assert pq.read_table("data/out/report").column("total").to_pylist() == [-1]
