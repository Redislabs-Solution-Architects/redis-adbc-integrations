> This guide is maintained in redis-adbc-integrations. See [the repository README](../../README.md) for installation, migration and test commands.

# Redis integration guide for dlt

Redis must run separately with the Query Engine (Search). See
[installation and driver discovery](https://github.com/redis/redis-adbc-driver/blob/main/docs/python-integrations.md#install-and-discover-the-driver)
for Python/native setup, supported wheel platforms, TLS and source builds.
Tables must be created, ingested or adopted through the driver; arbitrary Redis
keys do not automatically become SQL tables. Writes autocommit without rollback.

**Default mode: live.** The dlt integration sets `adbc.redis.live_tables=true` and
`adbc.redis.schema_ownership=live`: tables in `redis_live` and other live schemas
store each row as an application-owned HASH that Redis clients can read and
write directly. Live reads have no statement snapshot, writes apply per row,
and a row whose values are all NULL is refused. `DROP TABLE` only unregisters a
live table and keeps its HASHes, so delete the rows first. `redis_adbc(mode="managed")` loads managed tables instead. `redis_adbc(mode="unmanaged")` appends to an existing unmanaged table (in `public` by default), whose HASHes and Search index your application owns and has registered with the driver; it never creates one. dlt's naming turns `__key` into `_key`, so each row gets a generated `<registered prefix><uuid4>` key, as SQL `INSERT` generates for unmanaged tables. Use
managed mode for statement snapshots, and on Redis Flex, which does not support
live tables. See [driver modes](../../README.md#driver-modes).

Install the integration from PyPI; its version matches the driver release it
requires, so pip also installs that `adbc-driver-redis` wheel:

```sh
python -m pip install --only-binary adbc-driver-redis 'redis-adbc-integrations[dlt]'
```

This guide describes the current repository. A helper added after the latest
release is available only from a source install of this checkout
(`./python`); do not assume an older release contains every helper documented
here.

## dlt

Install `python -m pip install 'redis-adbc-integrations[dlt]'`. This repository ships
`redis_adbc_integrations.dlt.redis_adbc`, an append-only custom destination
that sends normalized Parquet Arrow batches to the native driver's `adbc_ingest`
API. Redis Search must be running separately.

Start the pipeline process with `DLT_USE_JSON=simplejson` before importing
dlt. The destination checks the active backend because dlt may encode object
records during extraction or normalization, before Redis receives Arrow batches.
Set the same environment variable for worker processes that run those stages.

```python
import os
from uuid import uuid4
import dlt
from redis_adbc_integrations.dlt import redis_adbc
from redis_adbc_integrations.modes import connect
from integration_guide_data import example_table, read_rows

@dlt.resource(name="orders")
def redis_source(name):
    # Custom finite source, not CDC or a packaged incremental source connector.
    yield read_rows(name).select(["id", "amount"])

schema = "dlt_guide_" + uuid4().hex
pipeline = dlt.pipeline(
    pipeline_name=schema,
    destination=redis_adbc(uri=os.environ["REDIS_URI"], schema_name=schema, batch_size=1000),
)
with connect(os.environ["REDIS_URI"], "dlt") as conn, conn.cursor() as cur:
    try:
        with example_table() as name:
            info = pipeline.run(redis_source(name), write_disposition="append")
        info.raise_on_failed_jobs()
        # The new live schema's rows are HASHes under dlt:<schema>:orders:.
        cur.execute(f'SELECT id, amount FROM "{schema}".orders ORDER BY id')
        assert cur.fetchall() == [(1, 2.5), (2, None), (3, 7.5)]
        print("REDIS_ADBC_READ_WRITE_OK")
    finally:
        # DROP SCHEMA ... CASCADE keeps live HASHes; delete the rows first.
        cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = ?",
                    (schema,))
        for (table,) in cur.fetchall():
            cur.execute(f'DELETE FROM "{schema}"."{table}"')
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
```

The example queries its unique schema, checks both rows and removes that schema.
The runnable [example](https://github.com/Redislabs-Solution-Architects/redis-adbc-integrations/blob/main/python/examples/dlt_pipeline.py) loads and reads back
orders. Every invocation appends its input again.

`uri` can instead come from `DESTINATION__REDIS_ADBC__URI` or dlt's secrets file:

```toml
[destination.redis_adbc]
uri = "rediss://user:password@host:port/0"
```

In that case construct `redis_adbc(schema_name="analytics")` without `uri`.
TLS verification follows the driver's `rediss://` behavior. `schema_name`
defaults to `redis_live` in live mode (`public` in managed mode) and is
independent of dlt's `dataset_name`. The schema and missing tables are created
automatically; in live mode a new schema is a live schema and a new table stores
its rows under `<key_prefix><schema>:<table>:` (`key_prefix` defaults to `dlt:`).
`index_columns` applies when a live table is created. dlt normalizes table/column names with
`snake_case`; its internal tables and columns are omitted. Configure `db_kwargs`
for native database options and `index_columns` for ingestion indexing (`*` by
default). Batches default to 1,000 rows, and load jobs run sequentially. Keep
`loader_file_format="parquet"` and a positive `batch_size`.

Only `append` is implemented. `replace` and `merge` fail as terminal load errors
before opening a Redis connection. Primary-key hints do not create constraints
or upsert rows. Existing tables must accept the incoming columns and types;
apply SQL schema migrations yourself before loading changed resource schemas.
Empty resources do not create tables. Nested objects follow dlt's default custom
destination normalization (`max_table_nesting=0`, JSON serialized by its Parquet
writer); this integration does not add Redis JSON storage.

Writes autocommit without rollback. A failed batch can partially apply, and a
retry can duplicate those rows. A process failure after ingestion but before
dlt saves its checkpoint can also replay the batch. Successful checkpointed
batches are skipped on a resumed load. Serialize independent pipelines writing
to the same table. Keep or back up the local pipeline directory: custom
destinations do not restore incremental source state from Redis. See dlt's
[custom destination contract](https://dlthub.com/docs/dlt-ecosystem/destinations/destination)
for checkpoint, retry and state limitations.

## Read source and write destination

The custom resource fetches a finite Redis Arrow query into dlt, then the existing
append destination writes those rows to another owned schema. This adds a source
example, not CDC, watermarks, merge/replace, or exactly-once ingestion. A retry
can duplicate partially written rows. Complete the [shared setup](https://github.com/redis/redis-adbc-driver/blob/main/docs/integrations/example-setup.md)
for the example helper.

## Rerun this guide

From the repository root, with the guide's dependencies and native driver
installed, set `REDIS_URI` to the dedicated local Software fixture and run:

```sh
python python/scripts/check_integration_guide.py dlt
```

This executes the guide's code blocks or its linked runnable example. For
Superset it exercises the documented backend workflow in an isolated application;
it does not automate the browser UI. See the
[per-guide results](https://github.com/redis/redis-adbc-driver/blob/main/docs/sdlc/changes/integration-guides-262/validation.md).

[All integration guides](../../README.md)
