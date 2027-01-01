# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""The values a job writes, checked against its output's declared constraints (``runtimeDataQuality``).

With the setting on, the checker sends each output's checks with its reply to ``open``: the field, the contract's constraint
type (``equals``, ``oneOf``, ``noneOf``, ``range``, ``length``, ``pattern``, ``fieldRange``, ``unique``) and its properties. Every batch the run stages for that
output is evaluated here as it goes by, and the ``written`` request carries, for each check in order, how many rows broke it
and a few of the values they held. The checker judges them (verification-core's ``RuntimeDataQuality``, whose meaning this
module follows):

- a null value never breaks a check (whether a column may hold nulls is its ``required``/``nullable`` declaration);
- numbers compare by value whatever their type (``1``, ``1.0``, ``Decimal("1")``), a date with the ISO text a contract writes it as,
  anything else by equality: the text ``"1"`` is not the number ``1``, and ``True`` is not ``1``;
- a ``range`` value that is not a number (text, a boolean, NaN) breaks it; a range of dates (its bounds are ISO texts) is broken by
  any value that is not a date;
- a ``length`` counts characters, not bytes, of the value's text;
- a ``pattern`` is looked for anywhere in the value's text;
- a ``fieldRange`` compares two numbers, two dates or two timestamps: a value of another kind breaks it, and a bound whose field
  is null, missing or not of the value's kind is no bound at all;
- ``unique`` is over all the rows of one write: each row whose value (with those of its ``with`` fields) an earlier row has breaks
  it, and a row with a null among them is like no other. It keeps those columns' values in memory until the write's end.
"""
import datetime
import decimal
import re
import warnings

import pyarrow as pa
import pyarrow.compute as pc

#: How many of the values that broke a check are reported, at most.
MAX_EXAMPLES = 5

_BOUNDS = (("gte", pc.less), ("gt", pc.less_equal), ("lte", pc.greater), ("lt", pc.greater_equal))


class Evaluation:
    """The checks of one output, evaluated over every batch handed to ``observe``."""

    def __init__(self, checks):
        self._checks = list(checks)
        self._failed = [0] * len(self._checks)
        self._examples = [[] for _ in self._checks]
        #: what each ``unique`` check has to compare at the end: its columns of every batch
        self._keys = {i: [] for i, c in enumerate(self._checks) if c["type"] == "unique"}
        for check in self._checks:
            if check["type"] == "pattern":
                _search(check["regex"])  # one that cannot be used says so before anything is written

    def observe(self, batches):
        """``batches``, each evaluated as it goes by."""
        for batch in batches:
            self.evaluate(batch)
            yield batch

    def evaluate(self, batch):
        for i, check in enumerate(self._checks):
            column = _column(batch, check["field"])
            if column is None:
                continue
            if i in self._keys:
                self._keys[i].append([column, *(_column(batch, name) for name in check.get("with", []))])
                continue
            mask = pc.fill_null(failing(check, column, batch), False)
            n = pc.sum(mask).as_py() or 0
            if n:
                self._failed[i] += n
                self._example(i, pc.filter(column, mask).to_pylist())

    def _example(self, i, values):
        examples = self._examples[i]
        for value in values:
            if len(examples) >= MAX_EXAMPLES:
                break
            text = _text(value)
            if text not in examples:
                examples.append(text)

    def columns(self):
        """The columns the checks look at."""
        others = [c[k] for c in self._checks if c["type"] == "fieldRange" for k, _ in _BOUNDS if k in c]
        return {c["field"] for c in self._checks}.union(others, *(c.get("with", []) for c in self._checks))

    def evaluate_file(self, path):
        """Every batch of the Parquet file at ``path``, reading only the columns the checks look at."""
        import pyarrow.parquet as pq

        with pq.ParquetFile(path) as file:
            columns = [name for name in file.schema_arrow.names if name in self.columns()]
            for batch in file.iter_batches(columns=columns) if columns else ():
                self.evaluate(batch)

    def results(self):
        for i, batches in self._keys.items():
            self._failed[i], repeated = _repeated(batches)
            self._example(i, repeated)
        return [{"failed": failed, "examples": examples} for failed, examples in zip(self._failed, self._examples)]


def failing(check, column, batch):
    """A boolean array: which rows of ``column`` break ``check`` (null where the value is null)."""
    kind = check["type"]
    if kind in ("equals", "oneOf"):
        return pc.invert(_one_of(column, [check["value"]] if kind == "equals" else check["values"]))
    if kind == "noneOf":
        return _one_of(column, check["values"])
    if kind == "range":
        bounds = {k: check[k] for k, _ in _BOUNDS if k in check}
        if any(isinstance(b, str) for b in bounds.values()):
            if _kind(column.type) != "date":
                return pc.is_valid(column)
            bounds = {k: pa.scalar(datetime.date.fromisoformat(b), type=column.type) for k, b in bounds.items()}
        elif not _numeric(column.type):
            return pc.is_valid(column)
        return _outside(column, bounds)
    if kind == "pattern":
        return _unlike(column, check["regex"])
    if kind == "length":
        return _wrong_length(column, check.get("exact"), check.get("min"), check.get("max"))
    if kind == "fieldRange":
        bounds = {}
        for key, _ in _BOUNDS:
            other = _column(batch, check[key]) if key in check else None
            if other is not None and _kind(other.type) == _kind(column.type):
                bounds[key] = other
        return pc.is_valid(column) if _kind(column.type) is None else _outside(column, bounds)
    raise ValueError(f"Invaract cannot check a constraint of type '{kind}'")


def _column(batch, name):
    index = batch.schema.get_field_index(name)
    return batch.column(index) if index >= 0 else None


def _numeric(t):
    return pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t)


def _is_text(t):
    return pa.types.is_string(t) or pa.types.is_large_string(t)


def _is_number(value):
    return isinstance(value, (int, float, decimal.Decimal)) and not isinstance(value, bool)


def _kind(t):
    """What a ``fieldRange`` compares values of type ``t`` with: ones of the same kind only (those verification-core's
    ``DataCheck.ordered`` has). ``None`` where they have no order here."""
    if _numeric(t):
        return "number"
    if pa.types.is_date(t):
        return "date"
    if pa.types.is_timestamp(t):
        # Arrow does not compare a time that says its zone with one that does not
        return "instant" if t.tz else "local time"
    return None


def _one_of(column, values):
    """A boolean array: which rows of ``column`` hold one of ``values`` (null where the value is null)."""
    t = column.type
    if _numeric(t):
        listed = [v for v in values if _is_number(v)]
    elif _is_text(t):
        listed = [v for v in values if isinstance(v, str)]
    elif pa.types.is_boolean(t):
        listed = [v for v in values if isinstance(v, bool)]
    elif pa.types.is_date(t):
        listed = [day for v in values if isinstance(v, str) and (day := _day(v)) is not None]
    else:
        return _per_row(column, lambda v: any(_same(v, a) for a in values))
    kept = []
    for v in listed:
        try:
            # a decimal column's value is made at its scale (Arrow casts an integer to a decimal only at full precision)
            scalar = pa.scalar(decimal.Decimal(str(v)), type=t) if pa.types.is_decimal(t) else pa.scalar(v).cast(t, safe=True)
            kept.append(scalar.as_py())
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, OverflowError):
            pass  # a value the column's type cannot hold (1.5 in an integer column, 1.234 at scale 2) matches no row of it
    return pc.if_else(pc.is_valid(column), pc.is_in(column, value_set=pa.array(kept, type=t)), pa.scalar(None, pa.bool_()))


def _outside(column, bounds):
    """Rows of ``column`` outside ``bounds`` (``gte``/``gt``/``lte``/``lt`` to a value of its kind or a column of it). pyarrow compares
    integers, floats and decimals with each other directly (from 15 on)."""
    mask = pc.is_nan(column) if pa.types.is_floating(column.type) else pa.array([False] * len(column))
    for key, broken_by in _BOUNDS:
        if key in bounds:
            bound = bounds[key] if isinstance(bounds[key], (pa.Array, pa.ChunkedArray, pa.Scalar)) else pa.scalar(bounds[key])
            mask = pc.or_(mask, pc.fill_null(broken_by(column, bound), False))
    return pc.and_(pc.is_valid(column), mask)


def _day(text):
    """The day ``text`` is as a contract writes one (``2024-01-31``), or ``None``."""
    try:
        return datetime.date.fromisoformat(text) if re.fullmatch("[0-9]{4}-[0-9]{2}-[0-9]{2}", text) else None
    except ValueError:
        return None


def _search(regex):
    """What looks for ``regex`` in a text, or ``None`` where that is Arrow. The contract's expressions are Java's, as Spark's ``rlike``
    reads them: Python's own reads nearly all of them the same, and Arrow's (RE2) some of the others, such as ``\\p{L}``."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", FutureWarning)  # `[a-z&&[^b]]`, which means something else in Java
            return re.compile(regex, re.ASCII).search
    except FutureWarning as python:
        why = python
    except re.error as python:
        why = python
        try:
            pc.match_substring_regex(pa.array([""]), regex)
            return None
        except pa.ArrowInvalid:
            pass
    raise ValueError(f"Invaract cannot check the pattern '{regex}' in Python: {why}. Write it so that Python's re module reads it too.")


def _unlike(column, regex):
    """Rows of ``column`` whose text has no match of ``regex``; each different text is looked at once."""
    found = _search(regex)
    if found is None:
        return pc.invert(pc.match_substring_regex(_texts(column), regex))
    texts = {}

    def unlike(value):
        text = _text(value)
        if text not in texts:
            texts[text] = not found(text)
        return texts[text]

    return _per_row(column, unlike)


def _repeated(batches):
    """Of ``batches`` of key columns (the constrained one first; ``None`` for one the data does not have), how many rows an earlier one
    equals, and the constrained column's values in some of those."""
    if not batches or any(c is None for c in batches[0]):
        return 0, []  # a column that is not there is null in every row
    names = [str(i) for i in range(len(batches[0]))]
    # batches of one write whose types differ (an integer, then a decimal) are compared as the wider one
    table = pa.concat_tables([pa.table(columns, names=names) for columns in batches], promote_options="permissive")
    for name in names:
        table = table.filter(pc.is_valid(table[name]))
    try:
        groups = table.group_by(names, use_threads=False).aggregate([([], "count_all")])
    except (pa.ArrowNotImplementedError, pa.ArrowKeyError):  # a list or a struct, which Arrow does not group by
        seen, again = set(), []
        for row in zip(*(table[name].to_pylist() for name in names)):
            key = repr(row)
            if key in seen:
                again.append(row[0])
            seen.add(key)
        return len(again), again
    repeated = groups.filter(pc.greater(groups["count_all"], 1))
    return table.num_rows - groups.num_rows, repeated["0"].slice(0, 1000).to_pylist()


def _wrong_length(column, exact, least, most):
    n = pc.utf8_length(_texts(column))
    mask = pa.array([False] * len(column))
    if exact is not None:
        mask = pc.or_(mask, pc.not_equal(n, exact))
    if least is not None:
        mask = pc.or_(mask, pc.less(n, least))
    if most is not None:
        mask = pc.or_(mask, pc.greater(n, most))
    return mask


def _texts(column):
    return column if _is_text(column.type) else pa.array([None if v is None else _text(v) for v in column.to_pylist()], pa.string())


def _per_row(column, breaks):
    return pa.array([None if v is None else breaks(v) for v in column.to_pylist()], pa.bool_())


def _same(a, b):
    if _is_number(a) and _is_number(b):
        try:
            return decimal.Decimal(str(a)) == decimal.Decimal(str(b))
        except decimal.InvalidOperation:
            return False
    return a == b


def _text(value):
    """A value as the checker shows it: ``-3``, ``1.5``, ``EU``."""
    return str(value)
