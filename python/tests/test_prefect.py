"""Real Prefect orchestration with task-local Redis ADBC connections."""

from uuid import uuid4

import pyarrow as pa
import pytest
from adbc_driver_redis import dbapi
from redis_adbc_integrations.modes import LIVE_SCHEMA, connect as mode_connect

from conftest import delete_and_drop, ingest_live

pytest.importorskip("prefect")
from prefect import flow, task
from prefect.cache_policies import NO_CACHE
from prefect.context import get_run_context
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.testing.utilities import prefect_test_harness


@pytest.fixture(scope="module")
def prefect_backend():
    with prefect_test_harness():
        yield


@pytest.fixture
def table_name(uri, prefect_backend):
    name = "it_prefect_" + uuid4().hex
    yield name
    with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
        delete_and_drop(cur, LIVE_SCHEMA, name)


@task(cache_policy=NO_CACHE, persist_result=False)
def load_rows(uri, name):
    data = pa.table({"id": [1, 2, 3], "label": ["a", None, "雪"], "n": [10, 20, 30]})
    with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
        ingest_live(cur, name, data)
    return name


@task(cache_policy=NO_CACHE, persist_result=False)
def read_rows(uri, name):
    with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
        cur.execute(f"SELECT id, label, n FROM redis_live.{name} ORDER BY id")
        return cur.fetch_arrow_table()


def test_flow_arrow_roundtrip(uri, table_name):
    @flow(persist_result=False)
    def pipeline():
        return read_rows.submit(uri, load_rows.submit(uri, table_name)).result()

    result = pipeline()
    assert result.to_pylist() == [
        {"id": 1, "label": "a", "n": 10},
        {"id": 2, "label": None, "n": 20},
        {"id": 3, "label": "雪", "n": 30},
    ]
    assert result.schema == pa.schema(
        [("id", pa.int64()), ("label", pa.string()), ("n", pa.int64())]
    )


def test_concurrent_queries(uri, table_name):
    @task(cache_policy=NO_CACHE, persist_result=False)
    def total(name):
        with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
            cur.execute(f"SELECT sum(n) FROM redis_live.{name}")
            return cur.fetchone()[0]

    @flow(task_runner=ThreadPoolTaskRunner(max_workers=4), persist_result=False)
    def pipeline():
        loaded = load_rows.submit(uri, table_name)
        futures = [total.submit(loaded) for _ in range(4)]
        return [future.result() for future in futures]

    assert pipeline() == [60] * 4


def test_retry_after_committed_write(uri, prefect_backend, live_table):
    table_name = live_table(pa.table({"id": [1, 2], "n": [0, 0]}))
    attempts = []

    @task(retries=1, retry_delay_seconds=0, cache_policy=NO_CACHE, persist_result=False)
    def update_rows():
        attempt = get_run_context().task_run.run_count
        attempts.append(attempt)
        with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
            # Assigning a fixed value to existing rows is safe to replay.
            cur.execute(f"UPDATE redis_live.{table_name} SET n = 10 WHERE id = 1")
        if attempt == 1:
            raise RuntimeError("injected failure after committed write")
        with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
            cur.execute(f"SELECT id, n FROM redis_live.{table_name} ORDER BY id")
            return cur.fetchall()

    @flow(persist_result=False)
    def pipeline():
        return update_rows()

    assert pipeline() == [(1, 10), (2, 0)]
    assert attempts == [1, 2]


def test_driver_error_fails_flow(uri, table_name):
    @task(cache_policy=NO_CACHE, persist_result=False)
    def missing_table():
        with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
            cur.execute(f"SELECT * FROM redis_live.{table_name}")

    @flow(persist_result=False)
    def pipeline():
        missing_table()

    state = pipeline(return_state=True)
    assert state.is_failed()
    with pytest.raises(dbapi.Error) as error:
        state.result()
    assert error.value.sqlstate == "42P01"
    # A failed task must release its connection and leave the driver usable.
    with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
        cur.execute("SELECT 1")
        assert cur.fetchall() == [(1,)]


def test_live_flow_roundtrip(uri, prefect_backend, live_table):
    data = pa.table({"id": [1, 2, 3], "label": ["a", None, "雪"]})
    name = live_table(data.schema.empty_table())

    @task(cache_policy=NO_CACHE, persist_result=False)
    def load():
        # Prefect's default mode is live: rows become application-owned HASHes.
        with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
            return cur.adbc_ingest(name, data, mode="append", db_schema_name="redis_live")

    @task(cache_policy=NO_CACHE, persist_result=False)
    def read(count):
        with mode_connect(uri, "prefect") as conn, conn.cursor() as cur:
            cur.execute(f'SELECT id, label FROM redis_live."{name}" ORDER BY id')
            return count, cur.fetch_arrow_table()

    @flow(persist_result=False)
    def pipeline():
        return read.submit(load.submit()).result()

    count, result = pipeline()
    assert count == 3
    assert result.to_pylist() == data.to_pylist()


def test_unmanaged_flow_roundtrip(uri, prefect_backend, unmanaged_table, redis_client):
    data = pa.table({"id": [1, 2, 3], "label": ["a", None, "雪"]})
    name, prefix = unmanaged_table(data.schema.empty_table())

    @task(cache_policy=NO_CACHE, persist_result=False)
    def load():
        # SQL INSERT into an unmanaged table generates <prefix><uuid> keys.
        with mode_connect(uri, "prefect", mode="unmanaged") as conn, conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{name}" (id, label) VALUES (?, ?), (?, ?), (?, ?) '
                "RETURNING __key",
                [value for row in data.to_pylist() for value in row.values()],
            )
            return [key for (key,) in cur.fetchall()]

    @task(cache_policy=NO_CACHE, persist_result=False)
    def read(keys):
        with mode_connect(uri, "prefect", mode="unmanaged") as conn, conn.cursor() as cur:
            cur.execute(f'SELECT id, label FROM public."{name}" ORDER BY id')
            return keys, cur.fetch_arrow_table()

    @flow(persist_result=False)
    def pipeline():
        return read.submit(load.submit()).result()

    keys, result = pipeline()
    assert result.to_pylist() == data.to_pylist()
    assert len(keys) == 3 and all(key.startswith(prefix) for key in keys)
    # The rows are the application's own HASHes.
    assert {redis_client.hgetall(key).get(b"id") for key in keys} == {b"1", b"2", b"3"}
