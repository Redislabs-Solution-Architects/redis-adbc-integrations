"""Read-only Ray Data ingestion using Redis ADBC partition descriptors."""

from functools import partial

import pyarrow as pa
import ray.data
from ray.data.block import BlockMetadata
from ray.data.datasource import Datasource, ReadTask

from adbc_driver_redis import dbapi

from .modes import LIVE, UNMANAGED, driver_options, resolve_mode

# Managed mode keeps the driver's default source: managed row-ID ranges.
_PARTITION_SOURCES = {LIVE: "live_hash", UNMANAGED: "unmanaged"}


def _positive_int(name, value, maximum=None):
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be at most {maximum}")


def _read_partition(descriptor, *, uri, schema, db_kwargs, conn_kwargs):
    try:
        yield from _stream_partition(
            descriptor, uri=uri, schema=schema,
            db_kwargs=db_kwargs, conn_kwargs=conn_kwargs,
        )
    except (dbapi.Error, OSError) as exc:
        # ADBC exception constructors require keyword-only status arguments and
        # cannot currently round-trip through Ray's exception serializer.
        raise RuntimeError(f"Redis partition read failed: {exc}") from None


def _stream_partition(descriptor, *, uri, schema, db_kwargs, conn_kwargs):
    # Only configuration, schema and opaque bytes cross the process boundary.
    # The generator owns all handles until exhausted, closed or unwound.
    with dbapi.connect(uri, db_kwargs=db_kwargs, conn_kwargs=conn_kwargs) as conn:
        with conn.cursor() as cur:
            cur.adbc_read_partition(descriptor)
            with cur.fetch_record_batch() as reader:
                if not reader.schema.equals(schema, check_metadata=True):
                    raise ValueError("Redis partition schema differs from planned schema")
                emitted = False
                for batch in reader:
                    emitted = True
                    yield pa.Table.from_batches([batch], schema=schema)
                if not emitted:
                    yield schema.empty_table()


class RedisDatasource(Datasource):
    """A planned Redis read; also usable as a context manager.

    Planning opens and closes a connection immediately. Rows are fetched only
    by Ray workers. Call ``close()`` after all reads/retries finish to release
    its partition group promptly, or use a context covering the complete Ray
    computation.

    ``mode`` defaults to ``"live"``: the query reads one live HASH table in
    ``redis_live`` through hash-bucket partitions of its original keys. Only
    row-local projections and filters are supported. Each worker scans the
    current HASHes, so partitions share no point-in-time view and a retried
    partition can return different rows. ``mode="managed"`` reads managed
    tables instead: all descriptors retain one shared generation and replay it
    until their admission lifetime expires or the partition group is released.
    Construct a new datasource to observe later writes. ``mode="unmanaged"``
    reads one existing unmanaged registration (application-owned HASHes and
    Search index) through hash buckets of its raw keys, with the same
    row-local query subset and live-source semantics as live mode.
    """

    def __init__(
        self, uri, query, *, parameters=None, partition_count=8,
        batch_rows=65536, partition_scan_cap=0, db_kwargs=None, conn_kwargs=None,
        mode=None,
    ):
        super().__init__()
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query must be a nonempty SQL string")
        _positive_int("partition_count", partition_count, 1024)
        _positive_int("batch_rows", batch_rows)
        if (isinstance(partition_scan_cap, bool)
                or not isinstance(partition_scan_cap, int)
                or not 0 <= partition_scan_cap <= 2147483648):
            raise ValueError("partition_scan_cap must be an integer in 0..2147483648")
        self._uri = uri
        self.mode = resolve_mode("ray", mode, db_kwargs)
        self._db_kwargs = driver_options(self.mode, db_kwargs, integration="ray")
        self._db_kwargs["adbc.redis.stream_batch_rows"] = str(batch_rows)
        self._conn_kwargs = dict(conn_kwargs or {})
        with dbapi.connect(
            uri, db_kwargs=self._db_kwargs, conn_kwargs=self._conn_kwargs
        ) as conn, conn.cursor() as cur:
            options = {
                "adbc.redis.partition_count": str(partition_count),
                "adbc.redis.partition_scan_cap": str(partition_scan_cap),
                "adbc.redis.partition_result_mode": "live",
            }
            if self.mode in _PARTITION_SOURCES:
                options["adbc.redis.partition_source_mode"] = _PARTITION_SOURCES[self.mode]
            cur.adbc_statement.set_options(**options)
            partitions, self._schema = cur.adbc_execute_partitions(query, parameters)
            self._snapshot_id = cur.adbc_statement.get_option(
                "adbc.redis.partition_snapshot_id"
            )
            if (not isinstance(self._snapshot_id, str)
                    or len(self._snapshot_id) != 32
                    or any(c not in "0123456789abcdef" for c in self._snapshot_id)):
                raise ValueError("driver did not return a valid partition snapshot ID")
            self._partitions = tuple(bytes(p) for p in partitions)

    def close(self):
        """Release this plan; already acquired readers keep their own pins.

        Finish lazy computations and any desired retries before closing.
        Closing twice is harmless. A failed release leaves the plan open so
        the caller can explicitly retry cleanup.
        """
        snapshot_id = self._snapshot_id
        if snapshot_id is None:
            return
        with dbapi.connect(
            self._uri, db_kwargs=self._db_kwargs, conn_kwargs=self._conn_kwargs
        ) as conn, conn.cursor() as cur:
            cur.execute(f"DROP PARTITION SNAPSHOT '{snapshot_id}'")
        self._snapshot_id = None

    def __enter__(self):
        if self._snapshot_id is None:
            raise ValueError("Redis datasource is closed")
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def estimate_inmemory_data_size(self):
        return None

    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        if self._snapshot_id is None:
            raise ValueError("Redis datasource is closed")
        # The driver's complete, nonoverlapping split set controls task count.
        # Ray's parallelism and row-limit hints never change query membership.
        return [
            ReadTask(
                partial(
                    _read_partition, descriptor, uri=self._uri,
                    schema=self._schema, db_kwargs=self._db_kwargs,
                    conn_kwargs=self._conn_kwargs,
                ),
                BlockMetadata(num_rows=None, size_bytes=None, exec_stats=None),
                schema=self._schema,
            )
            for descriptor in self._partitions
        ]


def read_query(
    uri, query, *, parameters=None, partition_count=8, batch_rows=65536,
    concurrency=None, partition_scan_cap=0, db_kwargs=None, conn_kwargs=None,
    mode=None,
):
    """Plan a supported SELECT and stream its partitions on Ray workers.

    Requires the ``ray`` extra and a partition-capable native driver on the
    caller and every worker. Query planning is eager; row consumption is lazy.
    ``partition_count`` (1..1024) requests splits, not equally sized results;
    ``concurrency`` caps simultaneous Ray read tasks. ``batch_rows`` bounds each
    driver Arrow batch, not total Ray object-store or pipeline memory.

    ``mode`` defaults to ``"live"``, reading one ``redis_live`` table with
    row-local projections/filters; partitions and retries then observe current
    HASHes, with no shared snapshot. With ``mode="managed"``, workers and
    retries share the planned snapshot while descriptors remain valid (five
    minutes by default); expiry or explicit release requires replanning. With
    ``mode="unmanaged"``, the query reads one unmanaged registration's
    application-owned HASHes, again with no shared snapshot.
    Reads are unordered. This does not provide CDC or exactly-once
    processing. Unsupported SQL fails during planning, without a
    materializing fallback. Worker-local TLS CA paths must exist on all nodes.
    Configuration may contain credentials; use a trusted Ray cluster.
    For explicit early release, use ``RedisDatasource`` as a context manager
    around ``ray.data.read_datasource`` and the complete computation instead.
    """
    if concurrency is not None:
        _positive_int("concurrency", concurrency)
    source = RedisDatasource(
        uri, query, parameters=parameters, partition_count=partition_count,
        batch_rows=batch_rows, partition_scan_cap=partition_scan_cap,
        db_kwargs=db_kwargs, conn_kwargs=conn_kwargs, mode=mode,
    )
    return ray.data.read_datasource(source, concurrency=concurrency)
