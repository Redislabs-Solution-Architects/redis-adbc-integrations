"""Airflow checks run in a separate environment with the airflow extra."""

import json
from importlib.metadata import entry_points
import re
import uuid
from unittest.mock import Mock
from urllib.parse import unquote, urlsplit

import pytest

pytest.importorskip("airflow.providers.apache.arrow.hooks.adbc")

from airflow.models.connection import Connection
from conftest import client_identity_options
from redis_adbc_integrations.airflow import RedisAdbcHook


def connection_fields(uri, conn_type="redis_adbc", **extra):
    endpoint = urlsplit(uri)
    return dict(
        conn_type=conn_type, host=endpoint.hostname, port=endpoint.port,
        schema=endpoint.path.lstrip("/"), login=unquote(endpoint.username or ""),
        password=unquote(endpoint.password or ""), extra={"scheme": endpoint.scheme, **extra},
    )


def make_hook(uri, conn_type="redis_adbc", **extra):
    fields = connection_fields(uri, conn_type, **extra)
    fields["extra"] = json.dumps(fields["extra"])
    connection = Connection(conn_id="redis_test", **fields)
    return RedisAdbcHook(adbc_conn_id="redis_test", connection=connection)


def test_provider_discovery():
    from airflow.providers_manager import ProvidersManager
    from airflow.providers.apache.arrow.hooks.adbc import AdbcHook

    entry, = [
        ep for ep in entry_points(group="apache_airflow_provider")
        if ep.dist.name == "redis-adbc-integrations"
    ]
    assert entry.load()()["package-name"] == "redis-adbc-integrations"
    providers = ProvidersManager()
    assert "redis-adbc-integrations" in providers.providers
    assert providers.hooks["redis_adbc"].hook_class_name == (
        "redis_adbc_integrations.airflow.RedisAdbcHook"
    )
    connection = Connection(conn_id="redis_analytics", conn_type="redis_adbc")
    hook = connection.get_hook()
    assert isinstance(hook, RedisAdbcHook)
    assert hook.get_conn_id() == "redis_analytics"
    from airflow.sdk import Connection as TaskConnection

    runtime_hook = TaskConnection(conn_id="redis_runtime", conn_type="redis_adbc").get_hook()
    assert isinstance(runtime_hook, RedisAdbcHook)
    assert runtime_hook.get_conn_id() == "redis_runtime"
    assert RedisAdbcHook().get_conn_id() == "redis_adbc_default"
    # The Redis provider must not take over generic ADBC connections.
    assert type(Connection(conn_type="adbc").get_hook()) is AdbcHook


def test_sql_operator(uri, monkeypatch):
    from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

    monkeypatch.setenv("AIRFLOW_CONN_REDIS_ANALYTICS", json.dumps(connection_fields(uri)))
    operator = SQLExecuteQueryOperator(
        task_id="redis_query", conn_id="redis_analytics",
        sql="SELECT $1 AS answer", parameters=(42,), autocommit=True,
    )
    hook = operator.get_db_hook()
    assert isinstance(hook, RedisAdbcHook)
    assert hook.get_conn_id() == "redis_analytics"
    assert operator.execute(context={}) == [(42,)]


def test_sql_operator_rejects_transactions(monkeypatch):
    from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
    from adbc_driver_redis import dbapi

    monkeypatch.setenv(
        "AIRFLOW_CONN_REDIS_ANALYTICS", json.dumps(connection_fields("redis://localhost:1/0")),
    )
    operator = SQLExecuteQueryOperator(
        task_id="redis_query", conn_id="redis_analytics", sql="SELECT 1",
    )
    connect = Mock(side_effect=AssertionError("must reject before connecting"))
    monkeypatch.setattr(dbapi, "connect", connect)
    with pytest.raises(dbapi.NotSupportedError, match="autocommit=True"):
        operator.execute(context={})
    connect.assert_not_called()


@pytest.mark.parametrize("conn_type", ["redis_adbc", "adbc"])
def test_get_records(uri, conn_type):
    hook = make_hook(uri, conn_type)
    assert hook.get_records("SELECT 1 AS one") == [(1,)]
    assert hook.get_records("SELECT $1 AS value", parameters=(42,)) == [(42,)]
    assert hook.get_records("SELECT 1 WHERE FALSE") == []
    assert hook.get_records(["SELECT 1", "SELECT 2"]) == [[(1,)], [(2,)]]
    assert hook.get_first("SELECT 3") == (3,)


@pytest.mark.parametrize("conn_type", ["redis_adbc", "adbc"])
def test_get_records_after_writes(uri, conn_type):
    hook = make_hook(uri, conn_type)
    table = "it_airflow_" + uuid.uuid4().hex
    hook.run(f"CREATE TABLE {table} (id integer, name text)")
    try:
        hook.insert_rows(
            table,
            [(1, "Alice"), (2, None)],
            target_fields=["id", "name"],
            autocommit=True,
        )
        assert hook.get_records(f"SELECT id, name FROM {table} ORDER BY id") == [
            (1, "Alice"),
            (2, None),
        ]
    finally:
        hook.run(f"DROP TABLE {table}")


def test_reject_transaction_before_connect(monkeypatch):
    import adbc_driver_manager.dbapi as manager

    hook = make_hook("redis://localhost:1/0")
    connect = Mock(side_effect=AssertionError("must reject before connecting"))
    monkeypatch.setattr(hook, "get_conn", connect)
    with pytest.raises(manager.NotSupportedError, match="autocommit=True"):
        hook.run("SELECT 1", autocommit=False)
    connect.assert_not_called()


def test_reject_transaction_setting():
    import adbc_driver_manager.dbapi as manager

    conn = Mock()
    with pytest.raises(manager.NotSupportedError, match="autocommit=True"):
        make_hook("redis://localhost:1/0").set_autocommit(conn, False)
    conn.adbc_connection.set_autocommit.assert_not_called()


def test_connection_options(monkeypatch):
    from types import SimpleNamespace
    from adbc_driver_redis import dbapi
    from redis_adbc_integrations import modes

    monkeypatch.setattr(
        modes, "DatabaseOptions",
        SimpleNamespace(CLIENT_INTEGRATION=SimpleNamespace(value="adbc.redis.client_integration")),
    )

    hook = make_hook("rediss://localhost:1/0")
    hook.db_kwargs["adbc.redis.time_zone"] = "UTC"
    hook.conn_kwargs["adbc.connection.autocommit"] = "true"
    connect = Mock()
    monkeypatch.setattr(dbapi, "connect", connect)
    assert hook.get_conn() is connect.return_value
    connect.assert_called_once_with(
        "rediss://localhost:1/0",
        db_kwargs={
            "adbc.redis.time_zone": "UTC",
            "adbc.redis.client_integration": "airflow",
            "adbc.redis.live_tables": "true",
            "adbc.redis.schema_ownership": "live",
        },
        conn_kwargs={"adbc.connection.autocommit": "true"},
        entrypoint=None,
    )
    assert hook.db_kwargs["uri"] == "rediss://localhost:1/0"
    assert "adbc.redis.live_tables" not in hook.db_kwargs


def test_connection_password_is_masked_and_uri_is_encoded():
    from airflow.api_fastapi.core_api.datamodels.connections import (
        ConnectionCollectionResponse, ConnectionResponse,
    )

    hook = make_hook("rediss://acl%40user:s%40fe%3Afixture@localhost:6379/0")
    assert hook.uri == "rediss://acl%40user:s%40fe%3Afixture@localhost:6379/0"
    connection = hook.connection
    detail = ConnectionResponse.model_validate(connection)
    collection = ConnectionCollectionResponse(connections=[connection], total_entries=1)
    assert detail.password == "***"
    assert "s@fe:fixture" not in detail.model_dump_json()
    assert "s@fe:fixture" not in collection.model_dump_json()


def test_legacy_nested_credentials_are_masked_and_refused():
    from airflow.api_fastapi.core_api.datamodels.connections import ConnectionResponse

    old = make_hook("rediss://localhost:6379/0", db_kwargs={
        "uri": "rediss://default:synthetic-fixture-credential@localhost:6379/0",
    })
    detail = ConnectionResponse.model_validate(old.connection)
    assert json.loads(detail.extra)["db_kwargs"] == "***"
    with pytest.raises(ValueError, match="Login and Password"):
        old.get_conn()
    endpoint = "rediss://localhost:6379/0"
    assert make_hook(endpoint, db_kwargs={"uri": endpoint}).db_kwargs["uri"] == endpoint


LIVE_OPTIONS = {"adbc.redis.live_tables": "true", "adbc.redis.schema_ownership": "live"}
MANAGED_OPTIONS = {"adbc.redis.live_tables": "false"}
UNMANAGED_OPTIONS = {"adbc.redis.live_tables": "false",
                     "adbc.redis.foreign_indexes_mode": "unmanaged"}


@pytest.mark.parametrize("extra,db_kwargs,expected", [
    ({}, {}, LIVE_OPTIONS),
    ({"mode": "live"}, {}, LIVE_OPTIONS),
    ({"mode": "managed"}, {}, MANAGED_OPTIONS),
    ({"mode": "unmanaged"}, {}, UNMANAGED_OPTIONS),
    ({"mode": "unmanaged"}, {"adbc.redis.foreign_indexes": "true"}, UNMANAGED_OPTIONS),
    ({}, {"adbc.redis.live_tables": "false"}, MANAGED_OPTIONS),
    ({"mode": "managed"}, {"adbc.redis.flex": "true"}, MANAGED_OPTIONS),
])
def test_connection_mode(monkeypatch, extra, db_kwargs, expected):
    from adbc_driver_redis import dbapi

    hook = make_hook("rediss://localhost:1/0", **extra)
    hook.db_kwargs.update(db_kwargs)
    connect = Mock()
    monkeypatch.setattr(dbapi, "connect", connect)
    hook.get_conn()
    assert connect.call_args.kwargs["db_kwargs"] == {
        **db_kwargs, **expected, **client_identity_options("airflow"),
    }


@pytest.mark.parametrize("extra,db_kwargs", [
    ({"mode": "snapshot"}, {}),
    ({}, {"adbc.redis.flex": "true"}),
    ({"mode": "managed"}, {"adbc.redis.live_tables": "true"}),
    ({"mode": "unmanaged"}, {"adbc.redis.live_tables": "true"}),
    ({"mode": "unmanaged"}, {"adbc.redis.foreign_indexes_mode": "managed"}),
])
def test_invalid_connection_mode(monkeypatch, extra, db_kwargs):
    from adbc_driver_redis import dbapi

    hook = make_hook("rediss://localhost:1/0", **extra)
    hook.db_kwargs.update(db_kwargs)
    monkeypatch.setattr(dbapi, "connect", Mock(side_effect=AssertionError("connected")))
    with pytest.raises(ValueError, match="mode|live_tables"):
        hook.get_conn()


def test_live_table_writes(uri):
    hook = make_hook(uri)
    name = "it_airflow_live_" + uuid.uuid4().hex
    table = f"redis_live.{name}"
    hook.run(f"CREATE TABLE {table} (id BIGINT, name TEXT)")
    try:
        hook.insert_rows(table, [(1, "Alice"), (2, None)],
                         target_fields=["id", "name"], autocommit=True)
        assert hook.get_records(f"SELECT id, name FROM {table} ORDER BY id") == [
            (1, "Alice"), (2, None),
        ]
        keys = [key for (key,) in hook.get_records(f"SELECT __key FROM {table}")]
        assert len(keys) == 2
        # Since driver v0.0.33 each SQL-created live table gets its own default
        # prefix, <schema>:<table>-<id>: with eight random hex characters.
        [(prefix,)] = hook.get_records(
            "SELECT key_prefix FROM information_schema.tables "
            "WHERE table_schema = 'redis_live' AND table_name = $1",
            parameters=(name,),
        )
        assert re.fullmatch(rf"redis_live:{re.escape(name)}-[0-9a-f]{{8}}:", prefix)
        assert all(key.startswith(prefix) for key in keys)
    finally:
        hook.run(f"DELETE FROM {table}")
        hook.run(f"DROP TABLE IF EXISTS {table}")
