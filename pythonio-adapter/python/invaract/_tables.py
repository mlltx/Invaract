# SPDX-License-Identifier: Apache-2.0
# Copyright 2024 Invaract Contributors
"""Delta Lake and Iceberg tables: reading them, and outputs whose data is staged during the run and committed, in one atomic
commit per output, only when the whole run passed (docs/PYTHONIO_ADAPTER.md, milestone 6).

- **Delta** (``deltalake``, ``pip install "invaract[delta]"``): a write's Parquet files are written into the table's folder,
  where no reader sees them until a commit names them. Publishing commits them (creating the table if it does not exist);
  discarding deletes them. The location is the table's path or URI.
- **Iceberg** (``pyiceberg``, ``pip install "invaract[iceberg]"``): a write's data is held until publishing, which writes and
  commits it in one transaction (creating the table, and its namespace, if they do not exist). The location is
  ``<catalog>.<namespace>.<table>``; the catalog is configured as pyiceberg configures any (``PYICEBERG_CATALOG__<NAME>__*``
  or ``.pyiceberg.yaml``).

Save modes: ``overwrite`` replaces the table's rows, ``append`` adds to them, ``error`` refuses a table that holds rows, and
``ignore`` publishes nothing to one that does.

**Partitioned tables** (a ``_outputs.Layout`` with keys): a new table is created partitioned by the keys (Delta's partition
columns; an Iceberg identity partition spec), and a table that exists must already be partitioned so, or the write is not
checked. An ``overwrite`` replaces every partition (``static``) or only those written (``dynamic``), in the same one commit:
for Delta, the new files added and the old files of the written partitions removed (deltalake's ``RemoveAction``, absent from
older releases, which then refuse a dynamic overwrite rather than do it in pieces); for Iceberg,
``dynamic_partition_overwrite``.
"""
import contextlib
import json
import os
import shutil
import tempfile
import time

import pyarrow as pa

from . import _frames, _optional, _outputs, _polars, _storage
from .errors import CheckNotRun

TABLE_FORMATS = ("delta", "iceberg")


def _require(module, extra):
    return _optional.require(module, extra, f"{extra} tables")


# ---- Delta -----------------------------------------------------------------------------------------------------------

def _delta_table(location):
    """The Delta table at ``location``, or ``None`` if there is none."""
    deltalake = _require("deltalake", "delta")
    from deltalake.exceptions import TableNotFoundError

    try:
        return deltalake.DeltaTable(_storage.uri(location))
    except TableNotFoundError:
        return None


def delta_dataset(location):
    """The Delta table at ``location`` as a pyarrow dataset of its current version."""
    table = _delta_table(location)
    if table is None:
        raise FileNotFoundError(f"there is no Delta table at {location}")
    return _dataset_of(table)


def scan_delta(location, columns):
    """The Delta table at ``location`` read lazily by Polars (``_polars.scan``): the ``columns`` it has, or all of them."""
    table = _delta_table(location)
    if table is None:
        raise FileNotFoundError(f"there is no Delta table at {location}")
    dataset = _dataset_of(table)
    local = _storage.scheme(location) in (None, "file")
    return _polars.scan(dataset, [c for c in columns if c in dataset.schema.names] or dataset.schema.names,
                        delta=(_storage.uri(location), table.version()) if local else None)


def _dataset_of(table):
    # to_pyarrow_dataset, not to_pyarrow_table: the latter leaves a process using S3 unable to exit (deltalake 1.6)
    return table.to_pyarrow_dataset()


class DeltaOutput(_outputs.Output):
    """A Delta table output. Its Parquet files are staged where no reader sees them: in the table's own folder when it is local
    (no commit names them yet), on local disk when the table is anywhere else, object storage or HDFS (uploaded at publish,
    so a refused run never touches the store: deleting there leaves "folder" markers behind). Publishing commits them, once."""

    def __init__(self, location, mode, run_id, layout=_outputs.FLAT):
        super().__init__(_storage.uri(location), mode, layout)
        self.run_id = run_id
        existing = _delta_table(location)
        if existing is not None:
            columns = tuple(existing.metadata().partition_columns)
            if columns != tuple(layout.keys):
                raise CheckNotRun(f"the Delta table at {location} is {_outputs.Layout(columns, 'static').describe()}, "
                                  f"but the write is {layout.describe()}")
            if layout.dynamic and mode == "overwrite":
                import deltalake.transaction as transaction

                if not hasattr(transaction, "RemoveAction"):
                    raise CheckNotRun("Invaract overwrites a Delta table's partitions dynamically in one commit, which needs a "
                                      "deltalake release with deltalake.transaction.RemoveAction: upgrade deltalake")
        self._fs, self._root = _storage.filesystem(location)
        # anywhere but the local file system (object storage, HDFS): staged on local disk, copied up at publish
        self._remote = _storage.scheme(self.target) not in (None, "file")
        self._staging = tempfile.mkdtemp(prefix=f"invaract-{run_id}-") if self._remote else self._root
        self._actions = []
        self._schema = None

    def has_data(self):
        table = _delta_table(self.target)
        return table is not None and len(table.file_uris()) > 0

    def stage(self, schema, batches, required):
        _require("deltalake", "delta")
        import pyarrow.fs as fs
        import pyarrow.parquet as pq

        target = _frames.with_required(schema, required)
        os.makedirs(self._staging, exist_ok=True)
        self._schema = target
        if self.layout.keys:
            return self._stage_partitioned(schema, target, batches, required)
        name = self._file_name()
        rows = 0
        writer = pq.ParquetWriter(self._staged_path(name), target, filesystem=fs.LocalFileSystem())
        try:
            def write(batch):
                nonlocal rows
                rows += batch.num_rows
                writer.write_batch(batch)

            nulls = _frames.take(schema, target, batches, required, write, gather=True)
        except BaseException:
            writer.close()
            with contextlib.suppress(OSError):  # it is no action of the run's yet, so ``discard`` would not know of it
                os.remove(self._staged_path(name))
            raise
        writer.close()
        self._add(name, {}, rows, nulls)
        return nulls

    def sink(self, frame, required):
        _require("deltalake", "delta")
        _outputs.require_columns(frame.schema, self.layout.keys)
        if not frame.can_sink(self.layout.keys):
            return None
        os.makedirs(self._staging, exist_ok=True)
        self._schema = _frames.with_required(frame.schema, required)
        sunk = frame.sink(self._staging, self._file_name()[:-len(".parquet")], required, self.layout.keys)
        for file in sunk.files:
            self._add(file.path, file.partition, file.rows, file.nulls)
        return sunk

    def staged_path(self, path):
        return self._staged_path(path)

    def _stage_partitioned(self, schema, target, batches, required):
        """Each gathered batch split by the partition keys' values, each part written to its own Hive-style folder as a file whose
        Add action carries those values (the keys stay out of the file, as Delta keeps them)."""
        import pyarrow.parquet as pq

        keys = list(self.layout.keys)
        _outputs.require_columns(schema, keys)
        data_schema = pa.schema([f for f in target if f.name not in keys], metadata=target.metadata)

        def write(batch):
            table = pa.Table.from_batches([batch])
            for values in table.select(keys).group_by(keys).aggregate([]).to_pylist():
                data = table.filter(_rows_with(table, values)).drop_columns(keys).cast(data_schema)
                text = {k: _partition_text(values[k], table.schema.field(k).type) for k in keys}
                name = f"{_polars.partition_folder(text)}/{self._file_name()}"
                os.makedirs(os.path.dirname(self._staged_path(name)), exist_ok=True)
                pq.write_table(data, self._staged_path(name))
                self._add(name, text, data.num_rows, {c: data[c].null_count for c in data.column_names})

        return _frames.take(schema, target, batches, required, write, gather=True)

    def _file_name(self):
        return f"part-{self.run_id}-{len(self._actions) + 1:05d}.parquet"

    def _staged_path(self, name):
        """The local path of the staged file ``name`` (relative to the table, ``/``-separated)."""
        return os.path.join(self._staging, *name.split("/"))

    def _add(self, name, partition_values, rows, nulls):
        """Records the staged file ``name`` as the Add action that commits it, with the statistics Delta keeps of it."""
        from deltalake.transaction import AddAction

        # a nested column's empty values are recorded by its members, not as one count, which readers of the table refuse
        flat = {n: c for n, c in nulls.items() if not pa.types.is_nested(self._schema.field(n).type)}
        stats = {"numRecords": rows, "minValues": {}, "maxValues": {}, "nullCount": flat}
        self._actions.append(AddAction(name, os.path.getsize(self._staged_path(name)), partition_values, int(time.time() * 1000),
                                       True, json.dumps(stats)))

    def publish(self):
        if not self._actions:
            return None
        table = _delta_table(self.target)
        if table is not None and self.mode == "ignore" and len(table.file_uris()) > 0:
            self.discard()
            return None
        added = _outputs.Published(files=len(self._actions), bytes=sum(a.size for a in self._actions))
        if self._remote:
            import pyarrow.fs as fs

            for action in self._actions:
                fs.copy_files(self._staged_path(action.path), f"{self._root}/{action.path}",
                              source_filesystem=fs.LocalFileSystem(), destination_filesystem=self._fs)
        keys = list(self.layout.keys) or None
        if table is None:
            from deltalake.schema import Schema
            from deltalake.transaction import create_table_with_add_actions

            create_table_with_add_actions(self.target, Schema.from_arrow(self._schema), self._actions, mode="error", partition_by=keys)
        elif self.layout.dynamic and self.mode == "overwrite":
            # one commit: the new files, and the old files of the partitions written removed
            written = {json.dumps(a.partition_values, sort_keys=True) for a in self._actions}
            removals = [_remove_action(row) for row in _delta_files(table) if json.dumps(row["partition_values"], sort_keys=True) in written]
            table.create_write_transaction(self._actions + removals, "append", self._schema, partition_by=keys)
        else:
            table.create_write_transaction(self._actions, "overwrite" if self.mode == "overwrite" else "append", self._schema, partition_by=keys)
        self._actions = []
        self.discard()
        return added._replace(delta_version=_delta_table(self.target).version())

    def discard(self):
        """Deletes what is staged and not committed: the local staging folder, or the files in the table's own folder (a
        partition folder made only for them is left, empty, as Delta leaves them)."""
        if self._remote:
            shutil.rmtree(self._staging, ignore_errors=True)
        else:
            for action in self._actions:
                with contextlib.suppress(OSError):
                    os.remove(self._staged_path(action.path))
        self._actions = []


def _rows_with(table, values):
    """Which rows of ``table`` hold ``values`` (a partition's value of each key; ``None`` for null)."""
    import pyarrow.compute as pc

    mask = None
    for key, value in values.items():
        column = table[key]
        match = pc.is_null(column) if value is None else pc.equal(column, pa.scalar(value, column.type))
        mask = match if mask is None else pc.and_(mask, match)
    return mask


def _partition_text(value, arrow_type):
    """A partition value as Delta records it: its text (``2026-11-04``, ``true``), or ``None`` for a null."""
    if value is None:
        return None
    return pa.scalar(value, arrow_type).cast(pa.string()).as_py()


def _delta_files(table):
    """The table's current data files, each as ``{"path", "size", "partition_values"}`` with the values as text."""
    actions = pa.table(table.get_add_actions(flatten=False))
    partition = actions.column("partition")
    types = {f.name: f.type for f in partition.type}
    return [
        {"path": path, "size": size, "partition_values": {k: _partition_text(v, types[k]) for k, v in (values or {}).items()}}
        for path, size, values in zip(actions.column("path").to_pylist(), actions.column("size_bytes").to_pylist(), partition.to_pylist())
    ]


def _remove_action(row):
    from deltalake.transaction import RemoveAction

    return RemoveAction(row["path"], True, int(time.time() * 1000), row["size"], row["partition_values"])


# ---- Iceberg ---------------------------------------------------------------------------------------------------------

def _iceberg_parts(location):
    """``(catalog, namespace, table)`` from ``<catalog>.<namespace>.<table>`` (the namespace may itself hold dots), or
    ``None`` for any other location."""
    catalog, _, identifier = str(location).partition(".")
    namespace, _, table = identifier.rpartition(".")
    return (catalog, namespace, table) if catalog and namespace and table else None


def _iceberg_identifier(location):
    """``(catalog, identifier)`` from ``<catalog>.<namespace>.<table>``, the identifier as pyiceberg takes it."""
    parts = _iceberg_parts(location)
    if parts is None:
        raise CheckNotRun(f"an Iceberg location is <catalog>.<namespace>.<table>, not {location!r}")
    catalog, namespace, table = parts
    return catalog, f"{namespace}.{table}"


def catalog_of(location):
    """The catalog registration the checker is told an Iceberg table has, as the protocol's ``catalog``: its catalog,
    namespace and table, as its location names them; ``None`` for a location that is not an Iceberg table's, whose reading
    or writing is then refused with the reason. The catalog service's own address is not sent: a catalog URI can hold
    credentials."""
    parts = _iceberg_parts(location) if location else None
    if parts is None:
        return None
    catalog, namespace, table = parts
    return {"technology": "iceberg", "catalogName": catalog, "namespace": namespace.split("."), "table": table}


def _iceberg_table(location):
    """``(catalog, identifier, table)``, the table ``None`` if it does not exist."""
    _require("pyiceberg", "iceberg")
    from pyiceberg.catalog import load_catalog
    from pyiceberg.exceptions import NoSuchTableError

    name, identifier = _iceberg_identifier(location)
    catalog = load_catalog(name)
    try:
        return catalog, identifier, catalog.load_table(identifier)
    except NoSuchTableError:
        return catalog, identifier, None


def _iceberg_has_rows(table):
    snapshot = table.current_snapshot() if table is not None else None
    return snapshot is not None and int((snapshot.summary or {}).get("total-records", 0) or 0) > 0


def read_iceberg(location, columns):
    _, _, table = _iceberg_table(location)
    if table is None:
        raise FileNotFoundError(f"there is no Iceberg table {location}")
    present = [c for c in columns if c in table.schema().column_names] if columns else []
    return table.scan(selected_fields=tuple(present) or ("*",)).to_arrow()


def iceberg_batches(location, columns):
    """``(schema, batches)`` of the Iceberg table at ``location``, as ``_datasets.read_batches`` gives them."""
    _, _, table = _iceberg_table(location)
    if table is None:
        raise FileNotFoundError(f"there is no Iceberg table {location}")
    present = tuple(c for c in columns if c in table.schema().column_names) if columns else tuple(table.schema().column_names)

    def batches(only=None):
        return iter(table.scan(selected_fields=tuple(only if only is not None else present)).to_arrow_batch_reader())

    return table.scan(selected_fields=present).to_arrow_batch_reader().schema, batches


def _iceberg_keys(table):
    """The columns an Iceberg table is partitioned by, in order, as identity partitions; a field with another transform
    (``bucket``, ``day``, ...) is named with it, so it never equals a layout's plain column."""
    from pyiceberg.transforms import IdentityTransform

    schema = table.schema()
    return tuple(schema.find_column_name(f.source_id) if isinstance(f.transform, IdentityTransform)
                 else f"{f.transform}({schema.find_column_name(f.source_id)})" for f in table.spec().fields)


def _iceberg_published(snapshot):
    """What an Iceberg commit put in place, as its snapshot says: the data files and bytes it added, and its id."""
    summary = (snapshot.summary or {}) if snapshot is not None else {}

    def count(key):
        value = summary.get(key)
        return int(value) if value is not None else None

    return _outputs.Published(files=count("added-data-files"), bytes=count("added-files-size"),
                              iceberg_snapshot_id=snapshot.snapshot_id if snapshot is not None else None)


class IcebergOutput(_outputs.Output):
    """An Iceberg table output: its batches held until publishing, which writes and commits them in one transaction."""

    def __init__(self, location, mode, run_id, layout=_outputs.FLAT):
        _iceberg_identifier(location)
        super().__init__(str(location), mode, layout)
        # a table that exists keeps its partitioning: a write laid out otherwise is not checked rather than mis-written
        table = _iceberg_table(location)[2]
        if table is not None and _iceberg_keys(table) != tuple(layout.keys):
            raise CheckNotRun(f"the Iceberg table {location} is {_outputs.Layout(_iceberg_keys(table), 'static').describe()}, "
                              f"but the write is {layout.describe()}")
        self._batches = []
        self._schema = None

    def has_data(self):
        return _iceberg_has_rows(_iceberg_table(self.target)[2])

    def stage(self, schema, batches, required):
        """Holds the batches until publishing: pyiceberg writes a whole table at once, inside the transaction it commits."""
        _require("pyiceberg", "iceberg")
        target = _frames.with_required(schema, required)
        self._schema = target
        return _frames.take(schema, target, batches, required, self._batches.append)

    def publish(self):
        if self._schema is None:
            return None
        data = pa.Table.from_batches(self._batches, schema=self._schema)
        catalog, identifier, table = _iceberg_table(self.target)
        if table is None:
            catalog.create_namespace_if_not_exists(identifier.rsplit(".", 1)[0])
            transaction = catalog.create_table_transaction(identifier, schema=self._schema)
            if self.layout.keys:
                with transaction.update_spec() as spec:
                    for key in self.layout.keys:
                        spec.add_identity(key)
            transaction.append(data)
            transaction.commit_transaction()
        elif self.mode == "ignore" and _iceberg_has_rows(table):
            self.discard()
            return None
        else:
            with table.transaction() as transaction:
                if self.mode != "overwrite":
                    transaction.append(data)
                elif self.layout.dynamic:
                    transaction.dynamic_partition_overwrite(data)
                else:
                    transaction.overwrite(data)
        self.discard()
        return _iceberg_published(_iceberg_table(self.target)[2].current_snapshot())

    def discard(self):
        self._batches = []
        self._schema = None
