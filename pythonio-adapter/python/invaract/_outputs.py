# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""What a run writes to: an output, staged while the job runs and published only when the whole run passed.

Every kind of output (plain files, ``_files``; Delta and Iceberg tables, ``_tables``; database tables, ``_postgres`` and
``_sqlite``) is an ``Output``, and a run (``_run``) knows them only as that.
"""
import collections
import urllib.parse

import pyarrow as pa

from .errors import CheckNotRun

#: How a null partition value is spelt in a folder name, as Hive, Spark and pyarrow spell it.
NULL_PARTITION = "__HIVE_DEFAULT_PARTITION__"


class Layout(collections.namedtuple("Layout", ["keys", "overwrite"])):
    """How an output lays out its data: the columns it is partitioned by, in order (none: not partitioned), and what an
    ``overwrite`` replaces, ``static`` (every partition) or ``dynamic`` (only those written)."""

    __slots__ = ()

    def describe(self):
        return f"partitioned by {', '.join(self.keys)}" if self.keys else "not partitioned"

    @property
    def dynamic(self):
        """Whether an ``overwrite`` replaces only the partitions written."""
        return bool(self.keys) and self.overwrite == "dynamic"


#: Not partitioned.
FLAT = Layout((), "static")


def require_columns(schema, keys):
    """``CheckNotRun`` unless ``schema`` has every partition column in ``keys``."""
    missing = [k for k in keys if k not in schema.names]
    if missing:
        raise CheckNotRun(f"Invaract cannot partition by {', '.join(missing)}: the table has no such column")


def partition_text(value):
    """A partition value (an Arrow scalar) as folder names and Delta record it: its text (``2026-11-04``, ``true``), or
    ``None`` for a null."""
    return value.cast(pa.string()).as_py() if value.is_valid else None


def partition_folder(values):
    """The Hive-style folder of a partition: ``region=north/day=2026-11-04`` for the text of each key's value."""
    return "/".join(f"{k}={NULL_PARTITION if v is None else urllib.parse.quote(v, safe='')}" for k, v in values.items())


class Published(collections.namedtuple("Published", ["files", "bytes", "delta_version", "iceberg_snapshot_id"],
                                       defaults=(None, None, None, None))):
    """What one output's publish put in place, as far as its storage says: how many files and bytes, and the Delta version or
    Iceberg snapshot its commit made (``None`` for what does not apply). The rows are the run's own count."""

    __slots__ = ()


class Output:
    """One output of a run: where it is (``target``, as the job's messages name it), its save mode and its layout."""

    def __init__(self, target, mode, layout):
        self.target = target
        self.mode = mode
        self.layout = layout

    def has_data(self):
        """Whether the output already holds data (what an ``error`` save mode refuses, and ``ignore`` leaves alone)."""
        raise NotImplementedError

    def stage(self, schema, batches, required):
        """Stages ``batches`` (of ``schema``) where no reader sees them, each column in ``required`` written not-null, and
        returns the empty values each column held (``_frames.take``)."""
        raise NotImplementedError

    def sink(self, frame, required):
        """``stage`` for a Polars frame (``_polars.Frame``) that writes its own files, where this output is staged as such files:
        what it staged (``_polars.Sunk``), or ``None``, with nothing staged, for an output it cannot write."""
        return None

    def staged_path(self, path):
        """The local path of a file ``sink`` staged."""
        raise NotImplementedError

    def publish(self):
        """Makes what is staged the output's data, as its save mode says, and returns what it put in place (``Published``),
        or ``None`` when it put nothing there (nothing staged, or ``ignore`` on an output that holds data)."""
        raise NotImplementedError

    def restore(self):
        """After a later output of the run failed to publish: puts back what ``publish`` replaced, and returns whether the
        output is now as it was before the run. An output whose storage cannot undo a publish (a table's commit, files copied
        to object storage, a database's transaction) stays published, and returns ``False``."""
        return False

    def forget_previous(self):
        """Once every output of the run is published: deletes what a publish kept to put back if a later one failed."""

    def discard(self):
        """Deletes what is staged and not published."""
        raise NotImplementedError
