import json
import os
from uuid import uuid4

import pytest
from adbc_driver_redis import DatabaseOptions
from redis_adbc_integrations.modes import LIVE_SCHEMA, connect as mode_connect


def client_identity_options(integration):
    if hasattr(DatabaseOptions, "CLIENT_INTEGRATION"):
        return {"adbc.redis.client_integration": integration}
    return {}


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def live_connect(uri, *, integration="dagster"):
    """A connection that can see and modify live and managed tables."""
    # The Ray TLS candidate run trusts its private CA only through this option.
    ca = os.environ.get("REDIS_TLS_CA_FILE")
    options = {"adbc.redis.tls_ca_file": ca} if ca else None
    return mode_connect(uri, integration, mode="live", db_kwargs=options)


def delete_and_drop(cur, schema, table):
    """Remove a live table's HASHes, then unregister it (DROP TABLE keeps HASHes)."""
    target = f"{quote(schema)}.{quote(table)}"
    cur.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        (schema, table),
    )
    if cur.fetchall():
        cur.execute(f"DELETE FROM {target}")
        cur.execute(f"DROP TABLE {target}")


def drop_schema(uri, schema):
    """Drop a live or managed schema without leaving live HASHes behind."""
    with live_connect(uri) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = ?",
            (schema,),
        )
        for (table,) in cur.fetchall():
            delete_and_drop(cur, schema, table)
        if schema != LIVE_SCHEMA:
            cur.execute(f"DROP SCHEMA IF EXISTS {quote(schema)} CASCADE")


@pytest.fixture
def uri():
    value = os.environ.get("REDIS_URI")
    if not value:
        pytest.skip("REDIS_URI must name a disposable Redis instance with Search")
    return value


@pytest.fixture
def connection(uri):
    with live_connect(uri) as conn:
        yield conn


@pytest.fixture
def workflow_rows(connection):
    from uuid import uuid4

    import pyarrow as pa

    name = "it_workflow_" + uuid4().hex
    expected = pa.table(
        {
            "id": [1, 2, 3],
            "label": ["alpha", None, "雪"],
            "amount": [2.5, None, 7.5],
            "active": [True, None, False],
        }
    )
    try:
        with connection.cursor() as cur:
            ingest_live(cur, name, expected)
        yield name, expected
    finally:
        with connection.cursor() as cur:
            delete_and_drop(cur, LIVE_SCHEMA, name)


@pytest.fixture
def schema_cleanup(uri):
    """Register schemas to drop (rows first) when the test finishes."""
    schemas = []
    yield schemas.append
    for schema in reversed(schemas):
        drop_schema(uri, schema)


def ingest_live(cur, name, data, *, schema=LIVE_SCHEMA, index_columns="*"):
    prefix = f"it:{name}:" if schema == LIVE_SCHEMA else f"it:{schema}:{name}:"
    cur.adbc_statement.set_options(**{
        "adbc.redis.ingest.index_columns": index_columns,
        "adbc.redis.ingest.live_source": json.dumps({"prefix": prefix}),
    })
    return cur.adbc_ingest(name, data, mode="create", db_schema_name=schema)


@pytest.fixture
def live_table(uri):
    """Create live tables with Arrow; delete their rows and unregister them afterwards."""
    created = []

    def create(data, *, schema=LIVE_SCHEMA, name=None, index_columns="*"):
        name = name or "it_live_" + uuid4().hex
        created.append((schema, name))
        with live_connect(uri) as conn, conn.cursor() as cur:
            ingest_live(cur, name, data, schema=schema, index_columns=index_columns)
        return name

    yield create
    with live_connect(uri) as conn, conn.cursor() as cur:
        for schema, name in reversed(created):
            delete_and_drop(cur, schema, name)


def unmanaged_connect(uri):
    """A connection in unmanaged mode; it also sees managed tables."""
    ca = os.environ.get("REDIS_TLS_CA_FILE")
    options = {"adbc.redis.tls_ca_file": ca} if ca else None
    return mode_connect(uri, "prefect", mode="unmanaged", db_kwargs=options)


@pytest.fixture
def unmanaged_table(uri, redis_client):
    """Create unmanaged collections; remove their HASHes, registrations and indexes.

    The driver builds each collection's Search index, which the application then
    owns: DROP TABLE keeps both the HASHes and that index. Rows without a
    ``__key`` get ``<prefix><row number>`` keys.
    """
    created = []

    def create(data, *, schema="public", name=None):
        import pyarrow as pa

        name = name or "it_unmanaged_" + uuid4().hex
        prefix, index = f"it:{name}:", f"it_{name}_idx"
        created.append((schema, name, prefix, index))
        if "__key" not in data.column_names:
            keys = [f"{prefix}{i}" for i in range(data.num_rows)]
            data = data.add_column(0, "__key", pa.array(keys, pa.string()))
        with unmanaged_connect(uri) as conn, conn.cursor() as cur:
            cur.adbc_statement.set_options(**{
                "adbc.redis.ingest.unmanaged_source": json.dumps(
                    {"prefix": prefix, "index": index}
                ),
            })
            cur.adbc_ingest(name, data, mode="create", db_schema_name=schema)
        return name, prefix

    yield create
    for schema, name, prefix, index in reversed(created):
        for key in redis_client.scan_iter(match=prefix + "*"):
            redis_client.delete(key)
        with unmanaged_connect(uri) as conn, conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {quote(schema)}.{quote(name)}")
        if index.encode() in redis_client.execute_command("FT._LIST"):
            redis_client.execute_command("FT.DROPINDEX", index)


@pytest.fixture
def redis_client(uri):
    """A raw Redis client for checking application-owned HASHes directly."""
    redis = pytest.importorskip("redis")
    options = {"decode_responses": False}
    ca = os.environ.get("REDIS_TLS_CA_FILE") or os.environ.get("SSL_CERT_FILE")
    if uri.startswith("rediss://") and ca:
        options["ssl_ca_certs"] = ca
    client = redis.Redis.from_url(uri, **options)
    try:
        yield client
    finally:
        client.close()


def pytest_sessionstart(session):
    from urllib.parse import parse_qs, urlsplit

    for name in ("REDIS_URI", "REDIS_ADMIN_URI", "REDIS_FLEX_URI"):
        value = os.environ.get(name)
        if not value:
            continue
        try:
            uri = urlsplit(value)
            valid = (uri.scheme == "rediss" and uri.hostname and uri.username and uri.password
                     and not {"skip_verify", "ssl_cert_reqs", "ssl_check_hostname"}.intersection(parse_qs(uri.query)))
        except ValueError:
            valid = False
        if not valid:
            raise pytest.UsageError(
                f"{name} must use rediss:// with a username and password on Redis Enterprise; trust its TLS CA"
            )
