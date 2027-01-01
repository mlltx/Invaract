# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Tables in and out: what a job hands ``invaract.write`` as an Arrow stream, what a read returns in the frame library the job
asked for, and how many empty values each column holds (which ``_protocol.columns`` tells the checker)."""
import collections

import pyarrow as pa

from . import _pandas, _polars

#: What ``invaract.read`` can return.
FRAME_KINDS = ("pandas", "polars", "polars-lazy", "arrow")
#: A frame library's own conversion to Arrow, for a release older than the Arrow stream (DuckDB 1.0).
_OWN_CONVERSION = {"duckdb": "arrow"}
#: The rows, or the bytes, gathered into one row group (one file, of a partition) of an output written a batch at a time.
GATHERED_ROWS = 1 << 20
GATHERED_BYTES = 128 << 20


class Described(collections.namedtuple("Described", ["schema", "batches", "notes", "polars"], defaults=(None,))):
    """A frame about to be written: its Arrow ``schema``, known before any of its ``batches`` is produced; ``notes`` on the
    columns that could not be made the type the contract declares, said on a refusal; and, for a Polars frame, the
    ``_polars.Frame`` that can also write itself."""

    __slots__ = ()

    @property
    def library(self):
        return "Polars" if self.polars is not None else "pandas"


def stream(frame, fields=(), dry_run=False):
    """The frame, ``Described``; ``None`` for an object that offers no Arrow stream, whose contents cannot be described. A
    pandas or Polars frame's columns are converted to the types ``fields`` (the output's declared columns) declare, where no
    value changes (``_pandas``, ``_polars``); every other frame is written with the types it holds. A Polars LazyFrame runs
    only as its batches are taken, or as it writes itself."""
    if _pandas.is_frame(frame):
        # pandas' own stream carries the row index as a column (__index_level_0__) once a filter or sort has made it anything
        # but 0, 1, 2, ...; the index is pandas' bookkeeping, not data the contract declares, so it is left out (_pandas)
        table, notes = _pandas.to_arrow(frame, fields, dry_run=dry_run)
        return Described(table.schema, iter(table.to_batches()), notes)
    if _polars.is_frame(frame):
        polars = _polars.Frame(frame, fields, dry_run)
        return Described(polars.schema, polars.batches(), polars.notes, polars)
    if hasattr(frame, "__arrow_c_stream__"):
        reader = pa.RecordBatchReader.from_stream(frame)
        return Described(reader.schema, iter(reader), [])
    convert = _OWN_CONVERSION.get(type(frame).__module__.split(".")[0])
    if convert is not None and callable(getattr(frame, convert, None)):
        converted = getattr(frame, convert)()
        if isinstance(converted, pa.Table):
            return Described(converted.schema, iter(converted.to_batches()), [])
        return Described(converted.schema, iter(converted), [])
    return None


def null_counts(batch):
    """How many empty values each column of ``batch`` (a record batch or a table) holds."""
    return {name: batch.column(i).null_count for i, name in enumerate(batch.schema.names)}


def with_required(schema, required):
    """``schema`` with each column in ``required`` made not-null: what an output is written as, so readers see the contract's
    schema (decision 3)."""
    return pa.schema([f.with_nullable(False) if f.name in required else f for f in schema], metadata=schema.metadata)


def take(schema, target, batches, required, write, gather=False):
    """Hands each batch, as ``target``, to ``write`` and returns the empty values each column held. A required column's first
    empty value ends it: the checker refuses that write, so nothing more is written. With ``gather``, small batches are
    joined first (``GATHERED_ROWS``), for a format that makes a row group or a file of each it is handed."""
    nulls = dict.fromkeys(schema.names, 0)
    write = _Gathered(write) if gather else write
    for batch in batches:
        counts = null_counts(batch)
        for column, n in counts.items():
            nulls[column] += n
        if any(counts.get(column) for column in required):
            return nulls
        write(pa.RecordBatch.from_arrays(batch.columns, schema=target))
    if gather:
        write.rest()
    return nulls


class _Gathered:
    """Batches held until there are enough of them for one ``write``."""

    def __init__(self, write):
        self._write = write
        self._held, self._rows, self._bytes = [], 0, 0

    def __call__(self, batch):
        self._held.append(batch)
        self._rows += batch.num_rows
        self._bytes += batch.nbytes
        if self._rows >= GATHERED_ROWS or self._bytes >= GATHERED_BYTES:
            self.rest()

    def rest(self):
        held, self._held, self._rows, self._bytes = self._held, [], 0, 0
        for batch in held if len(held) < 2 else pa.Table.from_batches(held).combine_chunks().to_batches():
            self._write(batch)


def as_frame(table, kind, dtype_backend=None):
    """The table read, as the frame library ``kind`` names (a pandas frame in the dtypes ``dtype_backend`` names)."""
    if kind == "arrow":
        return table
    if kind == "pandas":
        return _pandas.as_pandas(table, dtype_backend)
    if kind in ("polars", "polars-lazy"):
        import polars as pl

        frame = pl.from_arrow(table)
        return frame.lazy() if kind == "polars-lazy" else frame
    raise ValueError(f"invaract.read cannot return as_={kind!r}: give one of {', '.join(FRAME_KINDS)}")


def chunks(schema, batches, size):
    """``batches`` as tables of ``size`` rows each, the last one shorter (as pandas' ``chunksize`` gives them)."""
    pending = schema.empty_table()
    for batch in batches:
        pending = pa.concat_tables([pending, pa.Table.from_batches([batch]).cast(schema)])
        while pending.num_rows >= size:
            yield pending.slice(0, size)
            pending = pending.slice(size)
    if pending.num_rows:
        yield pending


def count_nulls(schema, batches):
    """How many empty values each column of ``schema`` holds, from one pass over ``batches()``."""
    nulls = dict.fromkeys(schema.names, 0)
    for batch in batches(schema.names):
        for name, n in null_counts(batch).items():
            nulls[name] += n
    return nulls
