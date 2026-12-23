"""Worker-local append, partial failure and Dask recomputation contracts."""

import datetime as dt
import os
import pickle
import uuid
from contextlib import contextmanager
from decimal import Decimal

import dask.dataframe as dd
import pandas as pd
import pyarrow as pa
import pytest
from dask import delayed
from distributed import Client, LocalCluster

from adbc_driver_redis import dbapi
from redis_adbc_integrations.dask import PartitionWriteError, write_dataframe
from redis_adbc_integrations.modes import connect as mode_connect

from conftest import client_identity_options

SCHEMA = pa.schema([("id", pa.int64()), ("label", pa.string())])
SOURCE = pa.table({"id": [1, None, 3], "label": ["雪", None, "last"]}, schema=SCHEMA)


def frame_from_parts(parts):
    return dd.from_delayed(
        [delayed(lambda value: value, pure=False)(part) for part in parts],
        meta=SCHEMA.empty_table().to_pandas(types_mapper=pd.ArrowDtype),
        verify_meta=False,
    )


def source_frame():
    return frame_from_parts(
        [SOURCE.slice(0, 2).to_pandas(types_mapper=pd.ArrowDtype),
         SCHEMA.empty_table().to_pandas(types_mapper=pd.ArrowDtype),
         SOURCE.slice(2).to_pandas(types_mapper=pd.ArrowDtype)]
    )


@pytest.mark.parametrize("write_mode,target_schema,options", [
    (None, "redis_live", {"adbc.redis.live_tables": "true", "adbc.redis.schema_ownership": "live"}),
    ("live", "analytics", {"adbc.redis.live_tables": "true", "adbc.redis.schema_ownership": "live"}),
    ("managed", "public", {"adbc.redis.live_tables": "false"}),
])
@pytest.mark.parametrize("failure", [None, "convert", "ingest", "count", "close"])
def test_lazy_append_counts_and_cleanup(monkeypatch, failure, write_mode, target_schema, options):
    events, written = [], []

    class Cursor:
        def adbc_ingest(self, table, data, *, mode, db_schema_name):
            assert (table, mode, db_schema_name) == ("target", "append", target_schema)
            index = len(written)
            written.append(data)
            events.append(("write", index, data.num_rows))
            if index == 1 and failure == "ingest":
                raise RuntimeError("lost reply")
            if index == 1 and failure == "count":
                return -1
            return data.num_rows

    class Connection:
        @contextmanager
        def cursor(self):
            try:
                yield Cursor()
            finally:
                events.append("cursor closed")

    @contextmanager
    def connect(uri, *, db_kwargs, conn_kwargs):
        assert uri == "unused"
        assert db_kwargs == {"x": "y", **options, **client_identity_options("dask")}
        assert conn_kwargs == {}
        events.append("connected")
        try:
            yield Connection()
        finally:
            events.append("connection closed")
            if failure == "close" and len(written) == 2:
                raise RuntimeError("close failed")

    monkeypatch.setattr(dbapi, "connect", connect)
    first = SOURCE.slice(0, 2).to_pandas(types_mapper=pd.ArrowDtype)
    second = SOURCE.slice(2).to_pandas(types_mapper=pd.ArrowDtype)
    if failure == "convert":
        second = pd.DataFrame({"id": ["not an integer"], "label": ["bad"]})
    frame = frame_from_parts([first, second])
    job = write_dataframe(
        frame, "unused", "target", schema=SCHEMA,
        db_schema_name=None if write_mode is None else target_schema,
        allow_duplicate_writes=True, db_kwargs={"x": "y"}, mode=write_mode,
    )
    assert events == []
    layers = job.__dask_graph__().layers
    writes = [layer for name, layer in layers.items() if name.startswith("_append_partition-")]
    assert len(writes) == 2
    assert all(layer.annotations == {"retries": 0} for layer in writes)
    if failure:
        with pytest.raises(PartitionWriteError) as caught:
            job.compute(scheduler="synchronous")
        error = caught.value
        assert error.partition_index == 1
        assert error.acknowledged_rows == 2
        assert error.write_attempted == (failure != "convert")
        assert error.__cause__ is not None
        restored = pickle.loads(pickle.dumps(error))
        assert str(restored) == str(error)
        assert restored.args == error.args
        assert len(written) == (1 if failure == "convert" else 2)
    else:
        assert job.compute(scheduler="synchronous") == 3
        assert pa.concat_tables(written).equals(SOURCE)
        # A second compute really appends again: consent must not imply idempotency.
        assert job.compute(scheduler="synchronous") == 3
        assert pa.concat_tables(written).equals(pa.concat_tables([SOURCE, SOURCE]))
    assert events.count("cursor closed") == events.count("connected")
    assert events.count("connection closed") == events.count("connected")


def test_empty_partition_is_validated_on_target(monkeypatch):
    calls = []

    class Cursor:
        def adbc_ingest(self, table, data, **kwargs):
            calls.append(data)
            return 0

    class Connection:
        @contextmanager
        def cursor(self):
            yield Cursor()

    @contextmanager
    def connect(*args, **kwargs):
        yield Connection()

    monkeypatch.setattr(dbapi, "connect", connect)
    frame = frame_from_parts([SCHEMA.empty_table().to_pandas(types_mapper=pd.ArrowDtype)])
    assert write_dataframe(frame, "unused", "target", schema=SCHEMA,
                           allow_duplicate_writes=True).compute(scheduler="synchronous") == 0
    assert len(calls) == 1
    assert calls[0].schema.equals(SCHEMA)


@pytest.mark.parametrize("overrides,error", [
    ({"allow_duplicate_writes": False}, ValueError),
    ({"allow_duplicate_writes": 1}, ValueError),
    ({"frame": pd.DataFrame()}, TypeError),
    ({"schema": None}, TypeError),
    ({"schema": pa.schema([("id", pa.int64()), ("id", pa.string())])}, ValueError),
    ({"schema": pa.schema([("label", pa.string()), ("id", pa.int64())])}, ValueError),
    ({"table": None}, ValueError),
    ({"table": ""}, ValueError),
    ({"table": "bad" + chr(0)}, ValueError),
    ({"db_schema_name": ""}, ValueError),
    ({"mode": "snapshot"}, ValueError),
    ({"mode": "managed", "db_kwargs": {"adbc.redis.live_tables": "true"}}, ValueError),
])
def test_writer_refuses_invalid_inputs(overrides, error):
    options = dict(frame=source_frame(), uri="unused", table="target", schema=SCHEMA,
                   allow_duplicate_writes=True)
    options.update(overrides)
    with pytest.raises(error):
        write_dataframe(**options)


def test_writer_requires_explicit_replay_consent():
    with pytest.raises(ValueError, match="allow_duplicate_writes=True"):
        write_dataframe(source_frame(), "unused", "target", schema=SCHEMA)


@pytest.mark.parametrize("values,schema", [
    ([128], pa.schema([pa.field("id", pa.int8())])),
    ([None], pa.schema([pa.field("id", pa.int64(), nullable=False)])),
    ([1.25], pa.schema([pa.field("id", pa.int64())])),
])
def test_safe_conversion_refuses_loss_and_nulls(monkeypatch, values, schema):
    def forbidden_connect(*args, **kwargs):
        pytest.fail("conversion refusal must precede opening a connection")

    monkeypatch.setattr(dbapi, "connect", forbidden_connect)
    frame = dd.from_pandas(pd.DataFrame({"id": values}), npartitions=1)
    with pytest.raises(PartitionWriteError) as caught:
        write_dataframe(frame, "unused", "target", schema=schema,
                        allow_duplicate_writes=True).compute(scheduler="synchronous")
    assert caught.value.acknowledged_rows == 0
    assert not caught.value.write_attempted


def _pid():
    return os.getpid()


def test_distributed_managed_arrow_appends_and_failure(uri):
    # This test includes an all-NULL row, which live HASHes cannot represent.
    table = "it_dask_write_" + uuid.uuid4().hex
    with mode_connect(uri, "dask", mode="managed") as conn, conn.cursor() as cur:
        cur.adbc_ingest(table, SCHEMA.empty_table(), mode="create")
        try:
            with LocalCluster(n_workers=2, threads_per_worker=1, processes=True,
                              dashboard_address=None) as cluster, Client(cluster) as client:
                workers = sorted(client.scheduler_info()["workers"])
                pids = client.run(_pid)
                assert len(set(pids.values())) == 2
                assert os.getpid() not in pids.values()
                # Pin consecutive evaluations to different worker processes.
                for worker in workers:
                    job = write_dataframe(source_frame(), uri, table, schema=SCHEMA,
                                          allow_duplicate_writes=True, mode="managed")
                    future = client.compute(job, workers=[worker], allow_other_workers=False)
                    assert future.result() == 3
                    assert client.run_on_scheduler(
                        lambda key, dask_scheduler: dask_scheduler.tasks[key].retries,
                        key=future.key,
                    ) == 0
                cur.execute(f'SELECT id, label FROM "{table}" ORDER BY id NULLS LAST, label')
                expected = pa.concat_tables([SOURCE, SOURCE]).sort_by([("id", "ascending"), ("label", "ascending")])
                assert cur.fetch_arrow_table().equals(expected)

                good = SOURCE.slice(0, 1).to_pandas(types_mapper=pd.ArrowDtype)
                bad = pd.DataFrame({"id": ["not an integer"], "label": ["bad"]})
                never = SOURCE.slice(2).to_pandas(types_mapper=pd.ArrowDtype)
                job = write_dataframe(frame_from_parts([good, bad, never]), uri, table,
                                      schema=SCHEMA, allow_duplicate_writes=True, mode="managed")
                with pytest.raises(PartitionWriteError) as caught:
                    client.compute(job, workers=[workers[0]], allow_other_workers=False).result()
                assert caught.value.partition_index == 1
                assert caught.value.acknowledged_rows == 1
                assert not caught.value.write_attempted
                cur.execute(f'SELECT id, label FROM "{table}" ORDER BY id NULLS LAST, label')
                expected = pa.concat_tables([SOURCE, SOURCE, SOURCE.slice(0, 1)]).sort_by(
                    [("id", "ascending"), ("label", "ascending")])
                assert cur.fetch_arrow_table().equals(expected)
                # A real native append refusal must not consume later partitions or delete prior data.
                missing = "missing_" + uuid.uuid4().hex
                job = write_dataframe(source_frame(), uri, missing, schema=SCHEMA,
                                      allow_duplicate_writes=True, mode="managed")
                with pytest.raises(PartitionWriteError) as caught:
                    client.compute(job, workers=[workers[1]], allow_other_workers=False).result()
                assert caught.value.partition_index == 0
                assert caught.value.acknowledged_rows == 0
                assert caught.value.write_attempted
                cur.execute(f'SELECT COUNT(*) FROM "{table}"')
                assert cur.fetchone()[0] == 7

                typed_name = table + "_typed"
                typed = pa.table({
                    "id": pa.array([2**53 + 1, 2, 3], type=pa.int64()),
                    "amount": pa.array([Decimal("1234567890.12"), None, Decimal("-0.01")],
                                       type=pa.decimal128(12, 2)),
                    "flag": pa.array([True, None, False], type=pa.bool_()),
                    "instant": pa.array([dt.datetime(2024, 2, 29, 1, 2, 3, 456789),
                                         None, dt.datetime(1970, 1, 1)], type=pa.timestamp("us")),
                    "day": pa.array([dt.date(2024, 2, 29), None, dt.date(1970, 1, 1)],
                                    type=pa.date32()),
                    "payload": pa.array([bytes([0, 255]), None, b""], type=pa.binary()),
                })
                assert 0 in typed["payload"][0].as_py()
                cur.adbc_ingest(typed_name, typed.schema.empty_table(), mode="create")
                try:
                    meta = typed.schema.empty_table().to_pandas(types_mapper=pd.ArrowDtype)
                    parts = [delayed(lambda value: value, pure=False)(
                        part.to_pandas(types_mapper=pd.ArrowDtype))
                        for part in [typed.slice(0, 1), typed.slice(0, 0), typed.slice(1)]]
                    frame = dd.from_delayed(parts, meta=meta)
                    job = write_dataframe(frame, uri, typed_name, schema=typed.schema,
                                          allow_duplicate_writes=True, mode="managed")
                    assert client.compute(job, workers=[workers[1]],
                                          allow_other_workers=False).result() == 3
                    with mode_connect(uri, "dask", mode="managed") as fresh, fresh.cursor() as check:
                        check.execute(f'SELECT * FROM "{typed_name}" ORDER BY id')
                        actual = check.fetch_arrow_table()
                    assert actual.equals(typed.sort_by([("id", "ascending")])), actual.schema
                finally:
                    cur.execute(f'DROP TABLE "{typed_name}"')
        finally:
            cur.execute(f'DROP TABLE "{table}"')


def test_live_append_default(uri, live_table):
    rows = pa.table({"id": [1, 2, 3], "label": ["雪", None, "last"]}, schema=SCHEMA)
    name = live_table(SCHEMA.empty_table())
    frame = frame_from_parts([
        rows.slice(0, 2).to_pandas(types_mapper=pd.ArrowDtype),
        SCHEMA.empty_table().to_pandas(types_mapper=pd.ArrowDtype),
        rows.slice(2).to_pandas(types_mapper=pd.ArrowDtype),
    ])
    job = write_dataframe(frame, uri, name, schema=SCHEMA, allow_duplicate_writes=True)
    assert job.compute(scheduler="synchronous") == 3
    with mode_connect(uri, "dask") as conn, conn.cursor() as cur:
        cur.execute(f'SELECT id, label FROM redis_live."{name}" ORDER BY id')
        assert cur.fetch_arrow_table().equals(rows)
    # A HASH needs at least one field, so an all-NULL row is refused after the
    # write was attempted; earlier rows stay.
    empty = pa.table({"id": [None], "label": [None]}, schema=SCHEMA)
    job = write_dataframe(frame_from_parts([empty.to_pandas(types_mapper=pd.ArrowDtype)]),
                          uri, name, schema=SCHEMA, allow_duplicate_writes=True)
    with pytest.raises(PartitionWriteError) as caught:
        job.compute(scheduler="synchronous")
    assert caught.value.write_attempted
    with mode_connect(uri, "dask") as conn, conn.cursor() as cur:
        cur.execute(f'SELECT count(*) FROM redis_live."{name}"')
        assert cur.fetchone() == (3,)


KEYED = pa.schema([("__key", pa.string()), ("id", pa.int64()), ("label", pa.string())])


def typed_frame(table):
    """One-partition Dask frame whose metadata follows ``table``'s own schema."""
    return dd.from_delayed(
        [delayed(lambda value: value, pure=False)(table.to_pandas(types_mapper=pd.ArrowDtype))],
        meta=table.schema.empty_table().to_pandas(types_mapper=pd.ArrowDtype),
        verify_meta=False,
    )


def keyed_frame(rows):
    return typed_frame(pa.Table.from_pylist(rows, schema=KEYED))


@pytest.mark.parametrize("schema", [
    SCHEMA,
    pa.schema([("__key", pa.int64()), ("id", pa.int64()), ("label", pa.string())]),
])
def test_unmanaged_requires_string_key(monkeypatch, schema):
    monkeypatch.setattr(dbapi, "connect", lambda *a, **k: pytest.fail("must not connect"))
    frame = typed_frame(schema.empty_table())
    with pytest.raises(ValueError, match="requires a string __key column"):
        write_dataframe(frame, "unused", "target", schema=schema,
                        allow_duplicate_writes=True, mode="unmanaged")


def test_unmanaged_options_and_default_schema(monkeypatch):
    seen = []

    class Cursor:
        def adbc_ingest(self, table, data, *, mode, db_schema_name):
            seen.append((table, mode, db_schema_name, data.column_names))
            return data.num_rows

    class Connection:
        @contextmanager
        def cursor(self):
            yield Cursor()

    @contextmanager
    def connect(uri, *, db_kwargs, conn_kwargs):
        seen.append(db_kwargs)
        yield Connection()

    monkeypatch.setattr(dbapi, "connect", connect)
    job = write_dataframe(keyed_frame([{"__key": "app:1", "id": 1, "label": "a"}]),
                          "unused", "target", schema=KEYED, allow_duplicate_writes=True,
                          mode="unmanaged")
    assert job.compute(scheduler="synchronous") == 1
    assert seen == [
        {
            "adbc.redis.live_tables": "false",
            "adbc.redis.foreign_indexes_mode": "unmanaged",
            **client_identity_options("dask"),
        },
        ("target", "append", None, ["__key", "id", "label"]),
    ]


def test_unmanaged_append(uri, unmanaged_table, redis_client):
    name, prefix = unmanaged_table(SCHEMA.empty_table())
    rows = [{"__key": f"{prefix}{i}", "id": i, "label": label}
            for i, label in enumerate(["雪", None, "last"])]
    job = write_dataframe(
        keyed_frame(rows), uri, name, schema=KEYED, db_schema_name="public",
        allow_duplicate_writes=True, mode="unmanaged",
    )
    assert job.compute(scheduler="synchronous") == 3
    # Each row is an application-owned HASH under the registered prefix.
    assert redis_client.hgetall(f"{prefix}0")[b"label"] == "雪".encode()
    assert b"label" not in redis_client.hgetall(f"{prefix}1")
    with mode_connect(uri, "dask", mode="unmanaged") as conn, conn.cursor() as cur:
        cur.execute(f'SELECT __key, id, label FROM public."{name}" ORDER BY id')
        assert cur.fetchall() == [(r["__key"], r["id"], r["label"]) for r in rows]
    # Keys must be new: replaying the same rows is refused after the write was
    # attempted, and the rows already written stay.
    with pytest.raises(PartitionWriteError) as caught:
        job.compute(scheduler="synchronous")
    assert caught.value.write_attempted
    with mode_connect(uri, "dask", mode="unmanaged") as conn, conn.cursor() as cur:
        cur.execute(f'SELECT count(*) FROM public."{name}"')
        assert cur.fetchone() == (3,)


def test_unmanaged_refuses_managed_target(uri):
    table = f"it_python_dask_write_{uuid.uuid4().hex}"
    with mode_connect(uri, "dask", mode="managed") as conn, conn.cursor() as cur:
        cur.adbc_ingest(table, SCHEMA.empty_table(), mode="create", db_schema_name="public")
        try:
            job = write_dataframe(
                keyed_frame([{"__key": "app:1", "id": 1, "label": "a"}]),
                uri, table, schema=KEYED, db_schema_name="public",
                allow_duplicate_writes=True, mode="unmanaged",
            )
            with pytest.raises(PartitionWriteError) as caught:
                job.compute(scheduler="synchronous")
            assert caught.value.write_attempted
            assert caught.value.__cause__.sqlstate != "42P01"
            cur.execute(f'SELECT count(*) FROM public."{table}"')
            assert cur.fetchone() == (0,)
        finally:
            cur.execute(f'DROP TABLE public."{table}"')
