"""Append-only dlt destination using Arrow ingestion through Redis ADBC."""

import json
import uuid
from typing import Dict, Optional

import dlt
import pyarrow as pa
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.json import json as dlt_json
from dlt.common.schema.typing import TTableSchema

from adbc_driver_redis import dbapi

from .modes import KEY_COLUMN, LIVE, LIVE_SCHEMA, UNMANAGED, driver_options, resolve_mode


# Extraction and normalization can encode object rows before the load callback.
if dlt_json.__name__ != "dlt.common.json._simplejson":
    raise RuntimeError(
        "Redis ADBC requires dlt's simplejson backend. Start the process with "
        "DLT_USE_JSON=simplejson before importing dlt."
    )


def _quote(name: str) -> str:
    if not isinstance(name, str) or not name or "\x00" in name:
        raise DestinationTerminalException(
            "SQL names must be nonempty strings without NUL"
        )
    return '"' + name.replace('"', '""') + '"'


def _append_unmanaged(cur, schema_name: str, table_name: str, data: pa.Table) -> None:
    """Append rows under the registration's prefix; never create the target."""
    cur.execute(
        "SELECT key_prefix FROM information_schema.tables "
        "WHERE table_schema = ? AND table_name = ?",
        (schema_name, table_name),
    )
    rows = cur.fetchall()
    if not rows or not rows[0][0]:
        raise DestinationTerminalException(
            f"Unmanaged mode appends to an existing unmanaged table, and "
            f"{schema_name}.{table_name} does not exist. Register the application's "
            "HASHes and Search index with the driver first, or pass mode='live' to "
            "let the destination create a live table."
        )
    if KEY_COLUMN not in data.column_names:
        prefix = rows[0][0]
        keys = pa.array([f"{prefix}{uuid.uuid4()}" for _ in range(data.num_rows)], pa.string())
        data = data.add_column(0, KEY_COLUMN, keys)
    try:
        # A managed target refuses the __key column, and an unmanaged-mode
        # connection cannot write live tables, before any row is written.
        cur.adbc_ingest(table_name, data, mode="append", db_schema_name=schema_name)
    except (dbapi.ProgrammingError, dbapi.IntegrityError) as exc:
        # A refused or partial unmanaged write cannot safely be retried.
        raise DestinationTerminalException(
            f"Redis refused the unmanaged load into {schema_name}.{table_name}: "
            f"{exc}. Unmanaged mode needs an existing unmanaged table; pass "
            "mode='live' or mode='managed' to load tables the destination creates."
        ) from exc


@dlt.destination(
    name="redis_adbc",
    batch_size=1000,
    loader_file_format="parquet",
    naming_convention="snake_case",
    skip_dlt_columns_and_tables=True,
    loader_parallelism_strategy="sequential",
)
def redis_adbc(
    items: pa.RecordBatch,
    table: TTableSchema,
    uri: str = dlt.secrets.value,
    schema_name: Optional[str] = None,
    db_kwargs: Optional[Dict[str, str]] = None,
    index_columns: str = "*",
    mode: Optional[str] = None,
    key_prefix: str = "dlt:",
) -> None:
    """Load dlt resources into ``schema_name`` with ADBC create/append ingestion.

    Install ``redis-adbc-integrations[dlt]``. Pass ``uri`` explicitly or configure
    ``destination.redis_adbc.uri`` as a dlt secret. ``schema_name`` is the Redis
    SQL schema, independent of dlt's dataset_name. Existing tables must accept
    the incoming columns and types; migrations are managed by the caller.

    ``mode`` defaults to ``"live"``: ``schema_name`` (default ``redis_live``) is a
    live schema, created if needed, and each new table stores its rows as
    application-owned HASHes under ``<key_prefix><schema>:<table>:``. A row whose
    values are all NULL is refused. ``index_columns`` applies when a table is
    created. A ``schema_name`` that names a managed schema fails in live mode
    rather than loading managed tables. ``mode="managed"`` loads managed tables
    (``schema_name`` defaults to ``public``).

    ``mode="unmanaged"`` appends to an existing unmanaged table (``schema_name``
    defaults to ``public``), whose HASHes and Search index belong to the
    application; the destination never creates one, and ``index_columns`` and
    ``key_prefix`` do not apply. dlt's naming turns ``__key`` into ``_key``, so
    each row gets a generated key, ``<registered prefix><uuid4>``: the driver's
    own rule for SQL INSERT into unmanaged tables. A missing, managed or live
    target fails without writing.

    Only append is supported. No primary-key upsert, rollback or exactly-once
    delivery is provided. Keep dlt's local pipeline state for checkpoints and
    incremental sources. A failed batch may partially apply; retrying it can
    duplicate rows. Serialize independent pipelines writing to the same table.
    """
    if table.get("write_disposition", "append") != "append":
        raise DestinationTerminalException(
            "Redis ADBC dlt destination supports write_disposition='append' only"
        )
    mode = resolve_mode("dlt", mode, db_kwargs)
    if schema_name is None:
        schema_name = LIVE_SCHEMA if mode == LIVE else "public"
    schema = _quote(schema_name)
    _quote(table["name"])
    if not isinstance(items, pa.RecordBatch):
        raise DestinationTerminalException(
            "Redis ADBC dlt destination requires Parquet Arrow batches; "
            "keep loader_file_format='parquet' and batch_size > 0"
        )
    if items.num_rows == 0:
        return
    data = pa.Table.from_batches([items])
    options = driver_options(mode, db_kwargs, integration="dlt")
    with dbapi.connect(uri, db_kwargs=options) as conn, conn.cursor() as cur:
        if mode == UNMANAGED:
            _append_unmanaged(cur, schema_name, table["name"], data)
            return
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        if mode != LIVE:
            cur.adbc_statement.set_options(
                **{"adbc.redis.ingest.index_columns": index_columns}
            )
            cur.adbc_ingest(
                table["name"], data, mode="create_append", db_schema_name=schema_name
            )
            return
        cur.execute(
            "SELECT key_prefix FROM information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?",
            (schema_name, table["name"]),
        )
        rows = cur.fetchall()
        try:
            if rows:
                # Naming the registered prefix makes the driver refuse a managed
                # table; the registration keeps its own index policy.
                ingest_mode, prefix = "append", rows[0][0]
            else:
                ingest_mode = "create"
                prefix = f"{key_prefix}{schema_name}:{table['name']}:"
                cur.adbc_statement.set_options(
                    **{"adbc.redis.ingest.index_columns": index_columns}
                )
            cur.adbc_statement.set_options(
                **{"adbc.redis.ingest.live_source": json.dumps({"prefix": prefix})}
            )
            cur.adbc_ingest(
                table["name"], data, mode=ingest_mode, db_schema_name=schema_name
            )
        except (dbapi.ProgrammingError, dbapi.IntegrityError) as exc:
            # A refused live write (wrong target, all-NULL row) cannot succeed on
            # retry, and a retry after a partial write could duplicate rows.
            raise DestinationTerminalException(
                f"Redis refused the live load into {schema_name}.{table['name']}: "
                f"{exc}. Live mode needs a live schema and table; pass "
                "mode='managed' to load managed tables."
            ) from exc
