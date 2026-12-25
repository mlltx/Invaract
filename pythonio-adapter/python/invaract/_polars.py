# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Polars frames, in and out, by Polars' own streaming engine (decided 2026-12-25, docs/PYTHONIO_ADAPTER.md).

- **Types.** Polars gives some results a type no contract declares (a count is ``UInt32``, a column with no values ``Null``),
  or a wider or narrower one than declared (a sum of ``Decimal(10,2)`` is ``Decimal(38,2)``). A column is converted to the
  declared type where the conversion cannot change a value unnoticed: the type holds every value (``_holds_all``), or each
  value is checked as it is converted (a strict cast). A float is never made an integer, a scale never cut, a time zone never added: those are the job's.
- **Reading** (``as_="polars-lazy"``): Parquet files and Delta tables are handed over as a scan, so that the job's own filters
  and columns decide what is read. The checker is told the empty values the files' footers record (``scan``).
- **Writing**: a Parquet file is written by Polars' own sink into staging, and what the checker is told of it (rows, empty
  values, data checks) is read from the staged files themselves (``Frame.sink``).

Where Polars cannot do one of these exactly as the package otherwise would (files on object storage or of different schemas),
the package's own way is taken instead. So it is for every release before the one whose sink writes not-null columns
(``_current``): older ones misread some partition folders (``region=n%2Fw`` as ``n``) and miss values a strict cast should
refuse, silently.
"""
import collections
import concurrent.futures
import inspect
import os
import threading
import time

import pyarrow as pa

from . import _outputs, _types

#: How many files' footers are read at once.
_FOOTERS_AT_ONCE = 16


def is_frame(frame):
    return type(frame).__module__.split(".")[0] == "polars" and type(frame).__name__ in ("DataFrame", "LazyFrame")


def _current():
    """Whether the installed Polars is one whose own scans, sinks and strict casts are relied on (module docstring): from 1.38."""
    import polars as pl

    return "arrow_schema" in inspect.signature(pl.LazyFrame.sink_parquet).parameters


# ---- a frame a job writes -----------------------------------------------------------------------------------------------

#: One staged file: its path under the staging folder (``/``-separated), its rows, the empty values of the columns its footer
#: says them of, and the text of each partition key's value (``None`` for a null).
File = collections.namedtuple("File", ["path", "rows", "nulls", "partition"])
#: What a sink staged: its files, and the empty values each column held.
Sunk = collections.namedtuple("Sunk", ["files", "nulls"])


class Frame:
    """A Polars frame about to be written, its columns converted to the types ``fields`` (the output's declared columns)
    declare. In a dry run (no contract yet) an unsigned integer becomes the signed one that holds it, so that the draft
    contract declares a type every engine has."""

    def __init__(self, frame, fields=(), dry_run=False):
        self._given = frame.lazy()
        self._lazy = type(frame).__name__ == "LazyFrame"
        schema = frame.collect_schema()
        self.notes, casts = [], {}
        self._types = {f["name"]: f["type"] for f in fields}
        if dry_run:
            casts = {name: _signed(dtype) for name, dtype in schema.items() if _signed(dtype) != dtype}
        for field in fields:
            name, dtype = field["name"], schema.get(field["name"])
            wanted = _declared(field["type"]) if dtype is not None else None
            if wanted is None:
                continue
            target = _as_declared(dtype, wanted)
            if target is not None and not _holds_all(target, dtype) and not _current():
                target = None
            if target is None:
                self.notes.append(_unwritten(name, dtype, field["type"], _advice(name, dtype, wanted)))
            elif target != dtype:
                casts[name] = target
        #: the frame as it is written, a DataFrame or a LazyFrame, and the columns converted in it
        self.frame, self._casts = (frame.cast(casts) if casts else frame, casts) if self._lazy else self._cast_now(frame, casts)
        self._arrives = {**schema, **self._casts}
        self.schema = _arrow_schema(self._arrives)

    def _cast_now(self, frame, casts):
        """``(frame, casts)`` of a DataFrame converted here and now: a column with a value its declared type cannot hold is
        left as it is, with a note."""
        from polars.exceptions import PolarsError

        try:
            return frame.cast(casts) if casts else frame, casts  # all at once, which Polars does in parallel
        except PolarsError:
            done = {}  # one by one, to find which
        for name, target in casts.items():
            try:
                frame, done[name] = frame.with_columns(frame.get_column(name).cast(target)), target
            except PolarsError as e:
                self.notes.append(_unheld(name, frame.schema[name], self._types.get(name, target), e))
        return frame, done

    def batches(self):
        """The frame's Arrow record batches, of ``schema``: a LazyFrame's as its query produces them, from Polars 1.34 on
        (an older one collects the whole result first). The query starts only when the first is asked for."""
        import polars as pl

        if not self._lazy:
            parts = [self.frame]
        elif hasattr(self.frame, "collect_batches"):
            parts = self.frame.collect_batches()
        else:
            parts = [self.frame.collect()]
        structs = any(_has_struct(dtype) for dtype in self._arrives.values())
        for part in parts:
            if structs:  # until 1.44 Polars exports a struct with an empty value as invalid Arrow, unless its rows are gathered anew
                part = part.select(pl.all().gather(pl.int_range(pl.len())))
            yield from part.to_arrow().cast(self.schema).to_batches()

    def unconverted(self, error):
        """When ``error``, raised as a LazyFrame ran, is a value its column's declared type cannot hold: ``(schema, notes)``,
        the types the job gave the columns and what to say of it. ``None`` for any other failure, which is the job's own."""
        from polars.exceptions import InvalidOperationError

        if not self._casts or not self._lazy or not isinstance(error, InvalidOperationError):
            return None
        try:
            self._given.null_count().collect()
        except Exception:  # noqa: BLE001 - whatever it is, the query fails without the conversions too
            return None
        given = self._given.collect_schema()
        return _arrow_schema(given), [_unheld(n, given[n], self._types.get(n, t), error if len(self._casts) == 1 else None)
                                      for n, t in self._casts.items()]

    # written by Polars itself

    def can_sink(self, keys):
        """Whether this Polars release writes Parquet with the not-null columns a contract requires, and there is a column to
        write beside the partition ``keys``."""
        return _current() and any(name not in keys for name in self.schema.names)

    def sink(self, folder, prefix, required, keys=()):
        """Writes the frame as Parquet under the local ``folder``: ``<prefix>.parquet``, or, with partition ``keys``, files
        named ``<prefix>-<n>.parquet`` in Hive-style folders, the keys kept out of them. Each column in ``required`` is
        written not-null; one that holds an empty value ends the write, with nothing staged and the empty values counted. A
        write that fails leaves no file."""
        import polars as pl
        from polars.exceptions import SchemaError

        nulls = None if self._lazy else _counts(self.frame.null_count())
        if nulls is not None and any(nulls[name] for name in required if name in nulls):
            return Sunk([], nulls)
        data = pa.schema([f.with_nullable(f.name not in required) for f in self.schema if f.name not in keys])
        partitions, given, failed = {}, threading.Lock(), []

        def place(file):
            values = {k: _outputs.partition_text(file.partition_keys.get_column(k).to_arrow()[0]) for k in keys}
            path = f"{_outputs.partition_folder(values)}/{prefix}-{file.index_in_partition:05d}.parquet"
            with given:
                if failed:
                    raise RuntimeError("the write has ended")
                partitions[path] = values
            return path

        if keys:
            target = pl.PartitionBy(folder, key=list(keys), include_key=False, file_path_provider=place)
        else:
            target = os.path.join(folder, f"{prefix}.parquet")
            partitions[f"{prefix}.parquet"] = {}
        try:
            # Polars' own method, not strict mode's wrapper around it: that would account for whatever runs on this thread
            # until it returns, and a function of the job's inside the query may write on its own account
            _original(pl.LazyFrame.sink_parquet)(self.frame.lazy(), target, arrow_schema=data, mkdir=bool(keys))
            return self._sunk(folder, partitions, keys, nulls)
        except BaseException as e:
            with given:
                failed.append(e)
            _remove_late([_local(folder, path) for path in partitions])
            held = [n for n in self.schema.names if n in required]
            if isinstance(e, SchemaError) and held:
                # a required column's empty value, which Polars will not write: counted, for the checker to refuse
                found = _counts(self.frame.lazy().select(held).null_count().collect())
                if any(found.values()):
                    return Sunk([], {**dict.fromkeys(self.schema.names, 0), **found})
            raise

    def _sunk(self, folder, partitions, keys, nulls):
        """What was staged, from the files' own footers; ``nulls``, each column's empty values where they are known."""
        import polars as pl
        import pyarrow.parquet as pq

        files, found, unsaid = [], collections.Counter(), set()
        for path, values in sorted(partitions.items()):
            footer = pq.read_metadata(_local(folder, path))
            counted, missing = _footer_nulls(footer, [n for n in self.schema.names if n not in keys])
            files.append(File(path, footer.num_rows, counted, values))
            unsaid.update(missing)
            found.update(counted)
            found.update({k: footer.num_rows for k in keys if values[k] is None})
        if nulls is None:
            if unsaid:
                staged = pl.scan_parquet([_local(folder, f.path) for f in files], glob=False, hive_partitioning=False)
                found.update(_uncounted(staged, unsaid, found))
            nulls = {name: found[name] for name in self.schema.names}
        return Sunk(files, nulls)


def _remove_late(paths, wait=1.0):
    """Deletes the files of a sink that failed. Polars raises while its other threads may still be about to open a file they
    were given the path of, so each is waited for, up to ``wait`` seconds in all: one never opened does not come."""
    until, left = time.monotonic() + wait, list(paths)
    while left:
        left = [path for path in left if not _remove(path)]
        if not left or time.monotonic() >= until:
            return
        time.sleep(0.01)


def _original(method):
    """``method`` itself, when strict mode has wrapped it."""
    from ._strict import wrapping

    return wrapping.original_of(method) or method


def _local(folder, path):
    return os.path.join(folder, *path.split("/"))


def _remove(path):
    """Whether there was a file at ``path`` to delete, and it is deleted (Windows deletes none that is still open)."""
    try:
        os.remove(path)
        return True
    except (FileNotFoundError, PermissionError):
        return False


def _arrow_schema(schema):
    import polars as pl

    return pl.DataFrame(schema=schema).to_arrow().schema


def _counts(frame):
    """The one row of a Polars ``null_count()``, by column."""
    return frame.row(0, named=True)


def _uncounted(frame, columns, counted):
    """The empty values in ``columns`` of a LazyFrame, beyond those already ``counted`` (some files' footers say it, others not)."""
    return {n: c - counted[n] for n, c in _counts(frame.select(sorted(columns)).null_count().collect()).items()}


# ---- what a column can become -------------------------------------------------------------------------------------------

def _declared(contract_type):
    """The Polars type of a contract type, or ``None`` for one Polars has no such type for (a map, an interval)."""
    arrow = _types.of(contract_type)
    return _polars_types(pa.schema([("c", arrow)]))["c"] if arrow is not None and not _holds_map(arrow) else None


def _polars_types(schema):
    import polars as pl

    return pl.from_arrow(schema.empty_table()).schema


def _holds_map(t):
    if pa.types.is_map(t):
        return True
    return pa.types.is_nested(t) and any(_holds_map(t.field(i).type) for i in range(t.num_fields))


def _as_declared(source, wanted):
    """The type a column of type ``source`` is written as where ``wanted`` is declared: ``source`` itself where the checker takes
    it for the declared type (a categorical for text, a datetime of another precision), ``wanted`` where a strict cast gives
    every value as it was or fails, and ``None`` where a value could change, or is of another kind."""
    import polars as pl

    if source == wanted or source == pl.Null:
        return wanted
    if wanted == pl.String and source in (pl.Categorical, pl.Enum):
        return source
    if isinstance(source, pl.Datetime) and isinstance(wanted, pl.Datetime):
        return source if (source.time_zone is None) == (wanted.time_zone is None) else None
    if source.is_integer() and wanted.is_integer():
        return wanted
    if source.is_integer() and wanted.is_float():
        # every integer of so many bits is a float exactly
        return wanted if _bits(source) <= (16 if wanted == pl.Float32 else 32) else None
    if source.is_integer() and wanted.is_decimal():
        return wanted
    if source == pl.Float32 and wanted == pl.Float64:
        return wanted
    if source.is_decimal() and wanted.is_decimal():
        return wanted if wanted.scale >= source.scale else None
    if isinstance(wanted, pl.List) and isinstance(source, (pl.List, pl.Array)):
        inner = _as_declared(source.inner, wanted.inner)
        return None if inner is None else pl.List(inner) if isinstance(source, pl.List) else pl.Array(inner, source.size)
    if isinstance(wanted, pl.Struct) and isinstance(source, pl.Struct) and [f.name for f in source.fields] == [f.name for f in wanted.fields]:
        members = [(s.name, _as_declared(s.dtype, w.dtype)) for s, w in zip(source.fields, wanted.fields)]
        return None if any(m is None for _, m in members) else pl.Struct([pl.Field(n, m) for n, m in members])
    return None


def _holds_all(wanted, source):
    """Whether a column of type ``wanted`` holds every value one of type ``source`` can, where ``_as_declared`` converts one to
    the other: a wider integer or decimal, and any type for a column with no values."""
    import polars as pl

    if source == wanted or source == pl.Null:
        return True
    if isinstance(wanted, (pl.List, pl.Array)):
        return _holds_all(wanted.inner, source.inner)
    if isinstance(wanted, pl.Struct):
        return all(_holds_all(w.dtype, s.dtype) for w, s in zip(wanted.fields, source.fields))
    if source.is_integer() and wanted.is_integer():
        return (_bits(source) < _bits(wanted) if source.is_unsigned_integer() and wanted.is_signed_integer()
                else source.is_signed_integer() == wanted.is_signed_integer() and _bits(source) <= _bits(wanted))
    if source.is_integer() and wanted.is_decimal():
        return len(str(2 ** (_bits(source) - source.is_signed_integer()))) <= wanted.precision - wanted.scale
    if source.is_decimal() and wanted.is_decimal():
        return (source.precision or 38) - source.scale <= wanted.precision - wanted.scale
    return True  # an integer as a float with room for all its bits, a narrower float, text of another kind


def _has_struct(dtype):
    import polars as pl

    return isinstance(dtype, pl.Struct) or isinstance(dtype, (pl.List, pl.Array)) and _has_struct(dtype.inner)


def _bits(dtype):
    return int("".join(c for c in str(dtype) if c.isdigit()))


def _signed(dtype):
    """``dtype`` with each unsigned integer the signed one that holds all its values (a ``UInt64`` has none)."""
    import polars as pl

    if isinstance(dtype, pl.List):
        return pl.List(_signed(dtype.inner))
    if isinstance(dtype, pl.Array):
        return pl.Array(_signed(dtype.inner), dtype.size)
    if isinstance(dtype, pl.Struct):
        return pl.Struct([pl.Field(f.name, _signed(f.dtype)) for f in dtype.fields])
    for unsigned, signed in ((pl.UInt8, pl.Int16), (pl.UInt16, pl.Int32), (pl.UInt32, pl.Int64)):
        if dtype == unsigned:
            return signed()
    return dtype


def _advice(name, source, wanted):
    import polars as pl

    column = f"pl.col('{name}')"
    if isinstance(source, pl.Datetime) and isinstance(wanted, pl.Datetime):
        if source.time_zone is None:
            return ("its datetimes have no time zone, and the contract's type is a moment in UTC: say which zone they are in, for "
                    f"example {column}.dt.replace_time_zone('UTC'), or declare the field timestamp_ntz")
        return (f"its datetimes have a time zone, and the contract's type has none: {column}.dt.convert_time_zone('UTC')"
                ".dt.replace_time_zone(None) gives them in UTC without it, or declare the field timestamp")
    if source.is_decimal() and wanted.is_decimal() and wanted.scale < source.scale:
        return f"it has more decimal places than declared; round it in the job if that is intended ({column}.round({wanted.scale}))"
    if source == pl.Duration:
        return f"no contract type holds a length of time: store it as a number, for example {column}.dt.total_seconds()"
    if wanted.is_nested():
        return f"convert it in the job, for example {column}.cast(...)"
    return f"a value could change; convert it in the job if that is intended ({column}.cast(pl.{_name(wanted)}))"


def _name(dtype):
    return repr(dtype) if dtype.is_decimal() or dtype.is_temporal() else str(dtype)


def _unwritten(name, source, declared, why):
    return f"'{name}' ({source} in Polars) is not written as {declared}: {why}"


def _unheld(name, source, declared, error=None):
    said = f" ({str(error).splitlines()[0]})" if error is not None else ""
    return _unwritten(name, source, declared, f"it holds a value that does not fit{said}")


# ---- a dataset a job reads lazily -----------------------------------------------------------------------------------------

#: What a lazy read hands over: the columns as Arrow describes them, how many empty values each holds, and the LazyFrame.
Scanned = collections.namedtuple("Scanned", ["schema", "nulls", "frame"])


def scan(dataset, columns, root=None, delta=None):
    """The ``columns`` of a pyarrow ``dataset`` of Parquet files as a LazyFrame nothing has been read of yet but the files'
    footers, which say how many empty values each column holds (a column they do not say it of, a nested one, is counted).

    Polars reads local files itself: those under ``root``, or the open Delta table ``delta``. Files
    anywhere else, or that Polars would not read as pyarrow does, are read through ``dataset``, a batch at a time. Either way
    the frame's types are the ones reading the dataset whole gives; ``None`` when they cannot be."""
    schema = dataset.scanner(columns=columns).projected_schema
    if not columns:
        return None
    with concurrent.futures.ThreadPoolExecutor(_FOOTERS_AT_ONCE) as pool:
        footers = list(pool.map(_footer, dataset.get_fragments()))
    if not footers:
        return None
    physical = footers[0][0]
    same = all(s.equals(physical) for s, _, _ in footers)
    expected = _polars_types(schema)
    frame = _of_types(expected, lambda: _native(dataset, physical, root, delta)) if same else None
    if frame is None and not any(pa.types.is_dictionary(f.type) for f in schema):
        frame = _of_types(expected, lambda: _through_pyarrow(dataset))
    if frame is None:
        return None
    nulls, unsaid = collections.Counter(), set()
    for of_file, footer, keys in footers:
        counted, missing = _footer_nulls(footer, [n for n in columns if n in of_file.names])
        nulls.update(counted)
        unsaid.update(missing)
        # a column the file does not hold has one value in all its rows: its partition's, or none
        nulls.update({n: footer.num_rows for n in columns if n not in of_file.names and keys.get(n) is None})
    if unsaid:
        nulls.update(_uncounted(frame, unsaid, nulls))
    return Scanned(schema, {n: nulls[n] for n in columns}, frame)


def _footer(fragment):
    """A file's schema, its footer, and the value of each partition key it is under."""
    import pyarrow.dataset as ds

    return fragment.physical_schema.remove_metadata(), fragment.metadata, ds.get_partition_keys(fragment.partition_expression)


def _of_types(expected, make):
    """The LazyFrame ``make`` gives, with the ``expected`` columns; ``None`` if it gives none, or of other types."""
    try:
        frame = make()
        return frame.select(list(expected)) if frame is not None and _same_types(frame.collect_schema(), expected) else None
    except Exception:  # noqa: BLE001 - Polars does not read these files as pyarrow does: they are read another way
        return None


def _same_types(found, expected):
    return all(found.get(name) == dtype for name, dtype in expected.items())


def _native(dataset, physical, root, delta):
    import polars as pl

    if not _current():
        return None
    if delta is not None:
        return pl.scan_delta(delta)
    if root is None:
        return None
    files = dataset.files
    keys = {tuple(part.partition("=")[0] for part in _folders(root, f)) for f in files}
    if len(keys) != 1:
        return None  # files at different depths, whose missing keys pyarrow gives as nulls
    keys = keys.pop()
    if not keys:
        return pl.scan_parquet(files, glob=False, hive_partitioning=False)
    if "=" in root or set(keys) & set(physical.names):
        return None  # Polars would take a folder above the dataset for a key, or a key for the files' own column
    types = dict(_polars_types(pa.schema([dataset.schema.field(k) for k in keys])))
    return pl.scan_parquet(files, glob=False, hive_partitioning=True, hive_schema=types)


def _folders(root, file):
    """The partition folders of ``file`` under ``root`` (``/``-separated, as pyarrow gives them)."""
    return [part for part in os.path.relpath(file, root).replace(os.sep, "/").split("/")[:-1] if "=" in part]


def _through_pyarrow(dataset):
    import polars as pl

    # Polars applies the filters itself: pyarrow compares a null otherwise than Polars does
    return pl.scan_pyarrow_dataset(dataset, allow_pyarrow_filter=False)


def _footer_nulls(footer, columns):
    """``(nulls, unsaid)``: the empty values a Parquet file's footer records of each of ``columns``, all of which it holds, and
    the columns it does not say it of: a nested one (whose parts' empty values it records, not its own), or one written
    without statistics."""
    leaves = {}
    for i in range(footer.num_columns):
        leaf = footer.schema.column(i)
        leaves[leaf.path] = None if leaf.max_repetition_level or leaf.path in leaves else (i, leaf.max_definition_level)
    groups = [footer.row_group(g) for g in range(footer.num_row_groups)]
    nulls, unsaid = {}, []
    for name in columns:
        index, optional = leaves.get(name) or (None, None)
        found = [group.column(index).statistics for group in groups] if optional else []
        if index is None or not all(s is not None and s.has_null_count for s in found):
            unsaid.append(name)
        else:
            nulls[name] = sum(s.null_count for s in found)  # none in a column the file marks not-null
    return nulls, unsaid
