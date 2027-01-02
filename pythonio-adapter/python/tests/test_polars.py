# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Polars frames: written as the contract declares where no value changes, written by Polars' own sink, and read lazily.

What Polars writes and scans for itself is held to what the package's own way (through pyarrow) tells the checker and leaves
in the output: ``by_hand`` turns Polars' way off, and each test compares the two."""
import datetime as dt
import decimal
import glob
import inspect
import json
import os
import threading
import time

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

import invaract
from invaract import _datasets, _polars, _run
from conftest import output, write_contract

pl = pytest.importorskip("polars")

D = decimal.Decimal
FRAMES = ["DataFrame", "LazyFrame"]
#: Whether this Polars release can write what a contract requires by itself (CI also runs the oldest, which cannot).
SINKS = "arrow_schema" in inspect.signature(pl.LazyFrame.sink_parquet).parameters
sinks = pytest.mark.skipif(not SINKS, reason="this Polars release cannot sink not-null columns")


@pytest.fixture
def requests(monkeypatch):
    """Every request the run sends its checker."""
    sent, ask = [], _run.Run._ask

    def recorded(self, request):
        sent.append(json.loads(json.dumps(request)))
        return ask(self, request)

    monkeypatch.setattr(_run.Run, "_ask", recorded)
    return sent


def by_hand(monkeypatch):
    monkeypatch.setattr(_polars.Frame, "can_sink", lambda self, keys: False)
    monkeypatch.setattr(_datasets, "scan", lambda *a: None)


def as_kind(frame, kind):
    return frame.lazy() if kind == "LazyFrame" else frame


def write(frame, name="report"):
    with invaract.run("contract.yaml"):
        invaract.write(frame, name)


def nothing_left():
    return not os.path.exists("data/out/report") and glob.glob("data/out/.*") == []


# types: converted where no value can change

CONVERTED = [
    ("UInt32", "long", [1, None], pa.int64()), ("UInt32", "int", [1, None], pa.int32()), ("UInt8", "short", [255], pa.int16()),
    ("UInt64", "long", [7], pa.int64()), ("Int8", "int", [-1], pa.int32()), ("Int32", "long", [-1], pa.int64()),
    ("Int64", "int", [2**31 - 1], pa.int32()), ("Float32", "double", [0.5, None], pa.float64()), ("Int32", "double", [3], pa.float64()),
    ("Int16", "float", [3], pa.float32()), ("Null", "string", [None], pa.string()), ("Null", "array<long>", [None], pa.list_(pa.int64())),
    ("Decimal(38,2)", "decimal(10,2)", [D("99999999.99")], pa.decimal128(10, 2)), ("Decimal(5,1)", "decimal(10,2)", [D("1.5")], pa.decimal128(10, 2)),
    ("Int64", "decimal(10,2)", [3], pa.decimal128(10, 2)), ("List(UInt32)", "array<long>", [[1, None], None], pa.list_(pa.int64())),
    ("Struct(UInt32)", "struct<n:long>", [{"n": 1}], pa.struct([("n", pa.int64())])),
]
#: Of those, the ones that depend on the values: the declared type does not hold all the column's type can.
CHECKED_BY_VALUE = {("UInt32", "int"), ("UInt64", "long"), ("Int64", "int"), ("Decimal(38,2)", "decimal(10,2)"), ("Int64", "decimal(10,2)")}
LEFT = [
    ("Float64", "long", [1.0]), ("Float64", "float", [0.1]), ("Int64", "double", [1]), ("Int32", "float", [1]), ("String", "long", ["1"]),
    ("Int64", "string", [1]), ("Datetime", "timestamp", [dt.datetime(2026, 1, 1)]), ("Duration", "long", [dt.timedelta(1)]),
    ("Decimal(38,2)", "decimal(10,1)", [D("1.50")]), ("Datetime", "date", [dt.datetime(2026, 1, 1)]), ("Boolean", "int", [True]),
]
DTYPES = {
    "Decimal(38,2)": pl.Decimal(38, 2), "Decimal(5,1)": pl.Decimal(5, 1), "List(UInt32)": pl.List(pl.UInt32),
    "Struct(UInt32)": pl.Struct([pl.Field("n", pl.UInt32)]), "Datetime": pl.Datetime("us"), "Duration": pl.Duration("us"),
}


def column(dtype, values):
    return pl.DataFrame({"c": pl.Series("c", values, dtype=DTYPES.get(dtype) or getattr(pl, dtype))})


@pytest.mark.parametrize("kind", FRAMES)
@pytest.mark.parametrize("dtype,declared,values,arrow", CONVERTED, ids=[f"{c[0]}-{c[1]}" for c in CONVERTED])
def test_a_column_is_written_as_declared_where_no_value_can_change(dtype, declared, values, arrow, kind):
    if not SINKS and (dtype, declared) in CHECKED_BY_VALUE:
        pytest.skip("an older Polars does not check every value for certain, so the column is left as it is")
    write_contract(outputs=output(fields=[("c", f'"{declared}"', False)]))
    write(as_kind(column(dtype, values), kind))
    table = pq.read_table("data/out/report")
    assert table.column("c").to_pylist() == values
    assert table.cast(pa.schema([("c", arrow)])).schema.field("c").type == arrow
    if not pa.types.is_nested(arrow) and arrow != pa.string():
        assert table.schema.field("c").type == arrow


@pytest.mark.parametrize("kind", FRAMES)
@pytest.mark.parametrize("dtype,declared,values", LEFT, ids=[f"{c[0]}-{c[1]}" for c in LEFT])
def test_a_column_whose_values_could_change_is_refused_with_what_to_do(dtype, declared, values, kind):
    write_contract(outputs=output(fields=[("c", f'"{declared}"', False)]))
    with pytest.raises(invaract.ContractViolation) as refused:
        write(as_kind(column(dtype, values), kind))
    assert refused.value.violations == ["OUTPUT_FIELD_TYPE_MISMATCH"]
    assert "In Polars:" in str(refused.value) and "pl.col('c')" in str(refused.value)
    assert nothing_left()


@pytest.mark.parametrize("kind", FRAMES)
@pytest.mark.parametrize("dtype,declared,values", [
    ("UInt32", "int", [1, 2**31]), ("UInt64", "long", [2**63]), ("Decimal(38,2)", "decimal(10,2)", [D("100000000.00")]),
    ("List(UInt32)", "array<int>", [[1], [2**31]]), ("Int64", "decimal(4,2)", [100]),
])
def test_a_value_the_declared_type_cannot_hold_is_refused(dtype, declared, values, kind):
    write_contract(outputs=output(fields=[("c", f'"{declared}"', False)]))
    with pytest.raises(invaract.ContractViolation) as refused:
        write(as_kind(column(dtype, values), kind))
    assert refused.value.violations == ["OUTPUT_FIELD_TYPE_MISMATCH"]
    # releases before the newer sink do not check every value for certain, so there nothing is converted that would need it
    assert ("holds a value that does not fit" if SINKS else "a value could change" if "array" not in declared else "convert it") in str(refused.value)
    assert nothing_left()


def test_a_query_that_fails_by_itself_raises_its_own_error():
    write_contract(outputs=output(fields=[("n", "long", False), ("c", "long", False)]))
    frame = pl.LazyFrame({"n": pl.Series([1], dtype=pl.UInt32), "c": ["x"]}).with_columns(pl.col("c").cast(pl.Int64))
    with pytest.raises(pl.exceptions.InvalidOperationError):
        write(frame)
    assert nothing_left()


def test_categoricals_and_datetimes_of_another_precision_are_written_as_they_are():
    write_contract(outputs=output(fields=[("c", "string", True), ("t", "timestamp", False)]))
    write(pl.DataFrame({"c": pl.Series(["a", "b"], dtype=pl.Categorical),
                        "t": pl.Series([dt.datetime(2026, 1, 1)] * 2, dtype=pl.Datetime("ns")).dt.replace_time_zone("UTC")}))
    assert pq.read_schema(glob.glob("data/out/report/*.parquet")[0]).field("t").type == pa.timestamp("ns", "UTC")
    assert pl.read_parquet("data/out/report/*.parquet")["c"].to_list() == ["a", "b"]


@pytest.mark.parametrize("kind", FRAMES)
def test_a_dry_run_drafts_a_count_as_a_type_every_engine_has(kind, monkeypatch, requests):
    monkeypatch.setenv("INVARACT_DRY_RUN", "true")
    counts = pl.DataFrame({"r": ["a", "a", "b"]}).group_by("r", maintain_order=True).len()
    with invaract.run():
        invaract.write(as_kind(counts, kind), "report", location="data/out/report")
    (described,) = [r for r in requests if r["op"] == "write"]
    assert [c["type"] for c in described["schema"]][1] == "int64"
    assert pq.read_table("data/out/report").column("len").to_pylist() == [2, 1]


# written by Polars itself

EVERY = pl.DataFrame({
    "k": ["a", "b", None, "a/b é%"], "day": [dt.date(2026, 1, 1)] * 3 + [dt.date(2026, 1, 2)], "n": [1, None, 3, 4], "x": [1.5, None, None, 0.0],
    "flag": [True, None, False, None], "bin": [b"a", None, b"", b"c"], "when": pl.Series([dt.datetime(2026, 1, 1, 5)] * 4).dt.replace_time_zone("UTC"),
    "price": pl.Series([D("1.20"), None, D("3.10"), None], dtype=pl.Decimal(10, 2)), "tags": [["a"], None, [], [None]],
    "at": [{"lat": 1.0}, {"lat": None}, None, {"lat": 2.0}],
})
EVERY_FIELDS = {"k": "string", "day": "date", "n": "long", "x": "double", "flag": "boolean", "bin": "binary", "when": "timestamp",
                "price": '"decimal(10,2)"', "tags": '"array<string>"', "at": '"struct<lat:double>"'}


def every_contract(keys=(), fmt="parquet", required=("when",), mode="overwrite"):
    fields = "".join(f"        - {{ name: {n}, type: {t}, required: {str(n in required).lower()}"
                     + (f", partitioned: true, partitionKeyPosition: {list(keys).index(n) + 1}" if n in keys else "") + " }\n"
                     for n, t in EVERY_FIELDS.items())
    write_contract(outputs=f"  - name: report\n    location: data/out/report\n    format: {fmt}\n    saveMode: {mode}\n    schema:\n      fields:\n{fields}")


def published(fmt="parquet"):
    """The output's rows, its columns' nullability, and its partition folders."""
    if fmt == "delta":
        table = pytest.importorskip("deltalake").DeltaTable("data/out/report")
        files = table.file_uris()
        rows = table.to_pyarrow_dataset().to_table()
    else:
        files = glob.glob("data/out/report/**/*.parquet", recursive=True)
        rows = ds.dataset("data/out/report", partitioning=ds.partitioning(pa.schema([("k", pa.string()), ("day", pa.date32())]), flavor="hive")
                          if any("=" in f for f in files) else None).to_table()
    folders = sorted(os.path.relpath(os.path.dirname(f), os.path.abspath("data/out/report")) for f in map(os.path.abspath, files))
    in_order = rows.select(sorted(rows.column_names)).to_pylist()
    return sorted(in_order, key=repr), {f.name: f.nullable for f in pq.read_schema(files[0])}, sorted(set(folders))


@pytest.mark.parametrize("kind", FRAMES)
@pytest.mark.parametrize("fmt", ["parquet", "delta"])
@pytest.mark.parametrize("keys", [(), ("k",), ("k", "day")], ids=["flat", "one-key", "two-keys"])
def test_polars_writes_what_the_package_would_and_the_checker_is_told_the_same(kind, fmt, keys, monkeypatch, requests):
    if fmt == "delta":
        pytest.importorskip("deltalake")
    found = []
    for hand in (False, True):
        if hand:
            by_hand(monkeypatch)
        every_contract(keys, fmt)
        write(as_kind(EVERY, kind))
        found.append((published(fmt), [r for r in requests if r["op"] in ("write", "written")],
                      [{k: o[k] for k in ("name", "rows", "files")} for r in requests if r["op"] == "published" for o in r["outputs"]]))
        os.rename("data/out/report", f"data/kept-{hand}")
        requests.clear()
    assert found[0] == found[1]
    nulls = found[0][1][-1]["nulls"]
    assert nulls.pop("at") in ((1,) if SINKS else (0, 1))  # Polars 1.0 has no empty struct, only one whose members are
    assert nulls == {"k": 1, "day": 0, "n": 1, "x": 2, "flag": 2, "bin": 1, "when": 0, "price": 2, "tags": 1}
    assert found[0][2] == [{"name": "report", "rows": 4, "files": {0: 1, 1: 4, 2: 4}[len(keys)]}]


@sinks
def test_polars_writes_the_file_itself(monkeypatch):
    monkeypatch.setattr(_polars.Frame, "batches", lambda self: iter(()))
    every_contract()
    write(EVERY.lazy())
    assert "polars" in pq.read_metadata(glob.glob("data/out/report/*.parquet")[0]).created_by.lower()
    assert len(published()[0]) == 4


@pytest.mark.parametrize("hand", [False, True], ids=["by-polars", "by-hand"])
def test_a_query_is_run_once(hand, monkeypatch):
    if hand:
        by_hand(monkeypatch)
    ran = []

    def seen(value):
        ran.append(value)
        return value

    write_contract(outputs=output(fields=[("n", "long", False)]))
    write(pl.LazyFrame({"n": [1, 2, 3]}).with_columns(pl.col("n").map_elements(seen, return_dtype=pl.Int64)))
    assert sorted(ran) == [1, 2, 3]


@pytest.mark.parametrize("kind", FRAMES)
@pytest.mark.parametrize("keys", [(), ("k",)], ids=["flat", "partitioned"])
@pytest.mark.parametrize("required", ["n", "k", "tags"])
def test_a_required_columns_empty_value_is_refused_and_leaves_nothing(kind, keys, required):
    every_contract(keys, required=(required,))
    with pytest.raises(invaract.ContractViolation) as refused:
        write(as_kind(EVERY, kind))
    assert any("NULL" in v for v in refused.value.violations), refused.value.violations
    assert nothing_left()


@pytest.mark.parametrize("hand", [False, True], ids=["by-polars", "by-hand"])
@pytest.mark.parametrize("fmt", ["parquet", "delta"])
@pytest.mark.parametrize("keys", [(), ("k",)], ids=["flat", "partitioned"])
def test_a_query_that_fails_part_way_leaves_nothing(fmt, keys, hand, monkeypatch):
    if fmt == "delta":
        pytest.importorskip("deltalake")
    if hand:
        by_hand(monkeypatch)
    every_contract(keys, fmt)

    def broken(value):
        raise RuntimeError("the job's own mistake")

    with pytest.raises(BaseException, match="the job's own mistake"):
        write(EVERY.lazy().with_columns(pl.col("n").map_elements(broken, return_dtype=pl.Int64)))
    assert glob.glob("data/out/**/*.parquet", recursive=True) == [] and glob.glob("data/out/.*") == []


def test_two_writes_of_one_output_and_an_append_add_up():
    every_contract(("k",), mode="append")
    with invaract.run("contract.yaml"):
        invaract.write(EVERY, "report")
        invaract.write(EVERY.lazy(), "report")
    write(EVERY)
    assert len(published()[0]) == 12


def test_a_frame_with_no_rows_is_written_with_its_columns():
    every_contract()
    write(EVERY.lazy().filter(pl.col("n") > 99))
    assert pq.read_table("data/out/report").num_rows == 0
    assert pq.read_schema(glob.glob("data/out/report/*.parquet")[0]).names == EVERY.columns


@pytest.mark.parametrize("kind", FRAMES)
@pytest.mark.parametrize("keys,checked", [((), "n"), (("k",), "n"), (("k",), "k")], ids=["flat", "partitioned", "on-the-key"])
def test_data_checks_look_at_what_polars_wrote(kind, keys, checked, monkeypatch, requests):
    monkeypatch.setenv("INVARACT_RUNTIME_DATA_QUALITY", "true")
    rule = "{ type: range, lt: 3 }" if checked == "n" else "{ type: oneOf, values: [a, b] }"
    key = ", partitioned: true, partitionKeyPosition: 1" if keys else ""
    write_contract(outputs="  - name: report\n    location: data/out/report\n    format: parquet\n    schema:\n      fields:\n"
                           f"        - {{ name: k, type: string{key}{', constraints: [' + rule + ']' if checked == 'k' else ''} }}\n"
                           f"        - {{ name: n, type: long{', constraints: [' + rule + ']' if checked == 'n' else ''} }}\n")
    with pytest.raises(invaract.ContractViolation) as refused:
        write(as_kind(EVERY.select("k", "n"), kind))
    assert refused.value.violations == ["RUNTIME_DATA_QUALITY_VIOLATION"]
    (told,) = [r["checks"] for r in requests if r["op"] == "written"]
    assert told[0]["failed"] == {"n": 2, "k": 1}[checked]
    assert sorted(told[0]["examples"]) == {"n": ["3", "4"], "k": ["a/b é%"]}[checked]


# read lazily

READ = pa.table({
    "k": ["a", None, "c"], "n": pa.array([1, None, 3], pa.int64()), "x": pa.array([None, None, 0.5], pa.float64()),
    "tags": pa.array([["a"], None, [None]], pa.list_(pa.string())), "u": pa.array([1, 2, 3], pa.uint16()),
    "ms": pa.array([1, None, 2], pa.timestamp("ms", "UTC")),
})


def _one_file(path):
    pq.write_table(READ, path)


def _folder(path):
    os.makedirs(path)
    pq.write_table(READ, f"{path}/part [1].parquet", row_group_size=1)
    pq.write_table(READ, f"{path}/part*.parquet")
    with open(f"{path}/_SUCCESS", "w"):
        pass


def _no_statistics(path):
    pq.write_table(READ, path, write_statistics=False)


def _never_null(path):
    pq.write_table(READ.select(["n"]).slice(0, 1).cast(pa.schema([pa.field("n", pa.int64(), False)])), path, write_statistics=False)


def _different_schemas(path):
    os.makedirs(path)
    pq.write_table(READ, f"{path}/a.parquet")
    pq.write_table(READ.drop_columns(["x"]).append_column("extra", pa.array([1, 2, 3])), f"{path}/b.parquet")


def _hive(path):
    table = READ.append_column("region", pa.array(["n/w", None, "s é%"])).append_column("year", pa.array([2025, 2026, 2026], pa.int32()))
    ds.write_dataset(table, path, format="parquet", partitioning=ds.partitioning(pa.schema([("region", pa.string()), ("year", pa.int32())]), flavor="hive"))


def _under_a_folder_named_like_a_key(path):
    _hive(os.path.join(path, "env=prod"))


def _files_at_two_depths(path):
    _hive(path)
    pq.write_table(READ, f"{path}/top.parquet")


def _categorical(path):
    pq.write_table(READ.set_column(0, "k", READ.column("k").dictionary_encode()), path)


SHAPES = [_one_file, _folder, _no_statistics, _never_null, _different_schemas, _hive, _under_a_folder_named_like_a_key, _files_at_two_depths,
          _categorical]


def _delta(path):
    pytest.importorskip("deltalake").write_deltalake(path, READ.drop_columns(["u"]))
    pytest.importorskip("deltalake").write_deltalake(path, READ.drop_columns(["u"]).slice(1), mode="append")


def _delta_partitioned(path):
    table = READ.drop_columns(["u"]).append_column("region", pa.array(["n/w", None, "s é%"]))
    pytest.importorskip("deltalake").write_deltalake(path, table, partition_by=["region"])


def _delta_with_a_column_added(path):
    deltalake = pytest.importorskip("deltalake")
    deltalake.write_deltalake(path, READ.select(["k"]))
    deltalake.write_deltalake(path, READ.select(["k", "n"]), mode="append", schema_mode="merge")


DELTA_SHAPES = [_delta, _delta_partitioned, _delta_with_a_column_added]


@pytest.mark.parametrize("make,fmt", [(s, "parquet") for s in SHAPES] + [(s, "delta") for s in DELTA_SHAPES],
                         ids=[s.__name__.strip("_") for s in SHAPES + DELTA_SHAPES])
def test_a_lazy_read_gives_the_same_frame_and_tells_the_checker_the_same(make, fmt, monkeypatch, requests):
    os.makedirs("in")
    make("in/orders")
    location = "in/orders/env=prod" if make is _under_a_folder_named_like_a_key else "in/orders"
    monkeypatch.setenv("INVARACT_DRY_RUN", "true")
    with invaract.run():
        lazy = invaract.read("orders", as_="polars-lazy", location=location, format=fmt).collect()
        by_hand(monkeypatch)
        eager = invaract.read("orders", as_="polars", location=location, format=fmt)
    assert dict(lazy.schema) == dict(eager.schema)
    assert lazy.rows() == eager.rows() and lazy.height > 0
    first, second = [r for r in requests if r["op"] == "read"]
    assert first == second


def test_a_lazy_read_reads_only_what_the_contract_lists_and_the_job_uses(monkeypatch):
    os.makedirs("in")
    _folder("in/orders")
    write_contract(inputs="  - name: orders\n    location: in/orders\n    format: parquet\n    schema:\n      fields:\n"
                          "        - { name: n, type: long }\n        - { name: k, type: string }\n", outputs=output(fields=[("n", "long", False)]))
    monkeypatch.setattr(_datasets, "read_table", lambda *a: pytest.fail("the input was read whole"))
    with invaract.run("contract.yaml"):
        frame = invaract.read("orders", as_="polars-lazy")
        assert frame.collect_schema().names() == ["n", "k"]
        query = frame.filter(pl.col("n") > 1).select("n")
        assert not SINKS or "PROJECT 1/" in query.explain() and "SCAN" in query.explain().upper()
        assert query.collect()["n"].to_list() == [3, 3]
        invaract.write(query, "report")


def test_files_polars_does_not_read_itself_are_read_through_pyarrow_by_polars_own_filters(monkeypatch):
    os.makedirs("in")
    _folder("in/orders")
    dataset = ds.dataset("in/orders", format="parquet")
    scanned = _polars.scan(dataset, ["k", "n"])
    assert scanned.nulls == {"k": 2, "n": 2}
    assert scanned.frame.filter(pl.col("n") != 1).collect()["n"].to_list() == [3, 3]
    assert scanned.frame.filter(pl.col("n").is_null() | (pl.col("n") == 1)).select("k").collect()["k"].to_list() == ["a", None] * 2


def test_a_lazy_read_of_an_input_and_an_overwrite_of_it_in_one_run():
    os.makedirs("in")
    pq.write_table(READ.select(["k", "n"]), "in/orders")
    fields = "    schema:\n      fields:\n        - { name: k, type: string }\n        - { name: n, type: long }\n"
    write_contract(inputs=f"  - name: orders\n    location: in/orders\n    format: parquet\n{fields}",
                   outputs=f"  - name: report\n    location: in/orders\n    format: parquet\n    saveMode: overwrite\n{fields}")
    with invaract.run("contract.yaml"):
        invaract.write(invaract.read("orders", as_="polars-lazy").filter(pl.col("n") > 0), "report")
    assert pq.read_table("in/orders").to_pylist() == [{"k": "a", "n": 1}, {"k": "c", "n": 3}]


@pytest.mark.parametrize("fmt", ["csv", "json"])
def test_a_format_polars_is_not_given_is_read_whole_and_handed_over_lazily(fmt):
    os.makedirs("in")
    with open(f"in/orders.{fmt}", "w") as f:
        f.write("k,n\na,1\n" if fmt == "csv" else '{"k": "a", "n": 1}\n')
    write_contract(inputs=f"  - name: orders\n    location: in/orders.{fmt}\n    format: {fmt}\n    schema:\n      fields:\n"
                          "        - { name: k, type: string }\n        - { name: n, type: long }\n",
                   outputs=output(fields=[("n", "long", False)]))
    with invaract.run("contract.yaml"):
        orders = invaract.read("orders", as_="polars-lazy")
        assert orders.collect().rows() == [("a", 1)]
        invaract.write(orders.select("n"), "report")


def test_a_file_polars_opens_after_its_sink_failed_is_deleted_too(tmp_path):
    """Its other threads are not done when the call raises."""
    there, late, never = (str(tmp_path / name) for name in ("there", "late", "never"))
    open(there, "w").close()
    timer = threading.Timer(0.1, lambda: open(late, "w").close())
    timer.start()
    started = time.monotonic()
    _polars._remove_late([there, late])
    timer.join()
    assert os.listdir(tmp_path) == [] and time.monotonic() - started < 0.9, "it waited for longer than the files took"
    _polars._remove_late([never], wait=0.05)
    _polars._remove_late([])


def test_lists_that_are_all_empty_that_day_take_the_declared_type(environment):
    write_contract(outputs=output(fields=[("tags", "array<string>", False), ("note", "string", False)]))
    with invaract.run("contract.yaml"):
        invaract.write(pl.DataFrame({"tags": [[], []], "note": [None, None]}), "report")
    [path] = glob.glob("data/out/report/*.parquet")
    assert pl.read_parquet(path).schema == {"tags": pl.List(pl.String), "note": pl.String}
