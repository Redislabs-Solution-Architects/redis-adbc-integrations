> This guide is maintained in redis-adbc-integrations. See [the repository README](../../README.md) for installation, migration and test commands.

# Redis integration guide for Dask

Redis must run separately with the Query Engine (Search). See
[installation and driver discovery](https://github.com/redis/redis-adbc-driver/blob/main/docs/python-integrations.md#install-and-discover-the-driver)
for Python/native setup, supported wheel platforms, TLS and source builds.
Tables must be created, ingested or adopted through the driver; arbitrary Redis
keys do not automatically become SQL tables. Writes autocommit without rollback.

**Default mode: live.** The Dask integration sets `adbc.redis.live_tables=true` and
`adbc.redis.schema_ownership=live`: tables in `redis_live` and other live schemas
store each row as an application-owned HASH that Redis clients can read and
write directly. Live reads have no statement snapshot, writes apply per row,
and a row whose values are all NULL is refused. `DROP TABLE` only unregisters a
live table and keeps its HASHes, so delete the rows first. Pass `mode="managed"` to `read_query` or `write_dataframe` for managed tables. Pass `mode="unmanaged"` for tables whose HASHes and Search index your application owns and has registered with the driver: `read_query` reads them in any mode, and `write_dataframe` appends to an existing one when the schema has a string `__key` column naming each row's new key under the registered prefix. Use
managed mode for statement snapshots, and on Redis Flex, which does not support
live tables. See [driver modes](../../README.md#driver-modes).

Install the integration from PyPI; its version matches the driver release it
requires, so pip also installs that `adbc-driver-redis` wheel:

```sh
python -m pip install --only-binary adbc-driver-redis 'redis-adbc-integrations[dask]'
```

This guide describes the current repository. A helper added after the latest
release is available only from a source install of this checkout
(`./python`); do not assume an older release contains every helper documented
here.

## Dask

Install `redis-adbc-integrations[dask]` in the client and every worker environment. This
extra includes Dask DataFrame, Distributed, pandas and PyArrow. Platform wheels
bundle the native driver; source installs require `REDIS_ADBC_LIBRARY` set to a
local library path **on every worker before starting it**. Workers need network
access to the Redis endpoint; `localhost` refers to each worker's machine. Keep
package versions consistent across client, scheduler and workers. Use `rediss://`
and `db_kwargs`/`conn_kwargs` just as with `dbapi.connect`.

`redis_adbc_integrations.dask.read_query` uses
[`dd.from_map`](https://docs.dask.org/en/stable/generated/dask.dataframe.from_map.html)
to run one bound SELECT for each supplied parameter tuple:

```python
import pyarrow as pa
from redis_adbc_integrations.dask import read_query

# Existing live table, with non-NULL ids in [0, 3000).
frame = read_query(
    "redis://localhost:6379/0",
    "SELECT id, amount FROM redis_live.orders WHERE id >= ? AND id < ?",
    [(0, 1000), (1000, 2000), (2000, 3000)],
    schema=pa.schema([("id", pa.int64()), ("amount", pa.float64())]),
    db_kwargs={"adbc.redis.query_workers": "1"},
)
result = frame.groupby("id").amount.sum().compute().reset_index()
print(result)
from integration_guide_data import write_result
write_result(pa.Table.from_pandas(result, preserve_index=False))
```

The driver supports these bound half-open range predicates. This helper does
not rely on ADBC partition descriptors, SQLAlchemy, OFFSET pagination, automatic
MIN/MAX probes, or fetching sample rows. The supplied Arrow schema describes
the SELECT result exactly (column names, order, types and nullability; schema
metadata is ignored). A mismatch fails the task, rather than coercing data.
The result uses pandas Arrow dtypes, so nullable integers and empty partitions
retain their types. Pass `[()]` for one unparameterized query. Parameters are
bound through DB-API; identifiers belong in your SQL, not parameter values.
The helper uses SQLGlot's PostgreSQL dialect to check the submitted SELECT
before building any tasks. Use read-only Redis credentials and trusted catalog
objects when applications accept caller-supplied SQL.

Choose disjoint predicates that cover your intended dataset. Numeric ranges
exclude NULLs; add a separate NULL query partition when needed, as shown in
the runnable example. Rows outside your bounds are excluded. Dask index
divisions are unknown, indexes restart per partition, and row order is not
guaranteed. There is no automatic inference or validation of partition coverage.
Redis provides no shared snapshot across tasks: concurrent updates, key changes,
and retried or repeated computations can yield different, missing, or duplicate
rows. Read an immutable source or pause writers when exact coverage is required.

Each task opens and closes a connection and cursor on its worker, including on
execution/fetch failures. Only query configuration, schema and parameters are
sent to workers. Connection credentials are part of the task configuration;
use a trusted Dask cluster and protect its scheduler and diagnostics.

A whole query partition is fetched into an Arrow table and converted to pandas
in worker memory. Choose bounds using your data distribution, allow space for
Arrow and pandas plus concurrent tasks, and split skewed ranges further.
Streaming batch options do not cap this materialization. Limit active tasks and
`adbc.redis.query_workers` to avoid multiplying driver concurrency across worker
processes. This adapter does not push later Dask filters/projections into SQL;
select only the required columns and predicates in the query. For large results,
write partitions to Parquet or compute reductions instead of gathering the full
DataFrame into the client.

Run the self-contained example against a disposable Redis with Search:

```sh
python -m pip install --only-binary adbc-driver-redis adbc-driver-redis -e './python[dask]'
REDIS_URI=redis://localhost:6379/0 python python/examples/dask_read.py
```

The example creates a unique table, starts two Distributed worker processes,
checks five partitions (including an empty range and a NULL partition), compares
all rows and dtypes with the source, and drops its table. Its `__main__` guard is
required when spawning worker processes. To use an existing cluster, replace
`LocalCluster(...)` with `Client("tcp://scheduler:8786")`.

Dask's built-in `read_sql_table`/`read_sql_query` APIs require SQLAlchemy URIs,
not direct ADBC connections. This package also provides a SQLAlchemy dialect
(`redis+adbc://`); that is a separate route with Dask's SQLAlchemy query and
partitioning requirements. The helper here directly uses ADBC with explicit
partitions and schema.

## Verify the Redis client label

Each partition closes its Redis connection when it finishes. Run `CLIENT LIST`
while a partition is active, or use the following diagnostic task to hold a
worker connection open for 30 seconds. The worker needs a build of the driver
that supports `adbc.redis.client_integration`.

```python
import os
import time

from distributed import Client
from redis_adbc_integrations.modes import connect


def hold_connection():
    with connect(os.environ["REDIS_URI"], "dask") as conn, conn.cursor() as cur:
        cur.execute("SELECT 1")
        time.sleep(30)


if __name__ == "__main__":
    with Client(n_workers=1, threads_per_worker=1) as client:
        client.submit(hold_connection, pure=False).result()
```

In another terminal, query the same endpoint with an account permitted to run
`CLIENT LIST`. For a TLS endpoint, run:

```sh
redis-cli --tls --cacert "$SSL_CERT_FILE" -h "$REDIS_HOST" -p "$REDIS_PORT" \
  --user "$REDIS_USER" --askpass CLIENT LIST | grep -F ',dask)'
```

A live go-redis connection reports `lib-name=adbc-redis(go-redis,live,dask)`.
Direct Arrow sockets report `lib-name=adbc-redis(arrow,live,dask)`. The
`lib-ver` field shows the driver build version. The worker's Redis account
needs permission to run `CLIENT SETINFO` for the server to record these fields.

## Write computed results

For a small materialized result, the example uses the shared
[example setup](https://github.com/redis/redis-adbc-driver/blob/main/docs/integrations/example-setup.md) sink. For partitioned outputs, use
`redis_adbc_integrations.dask.write_dataframe`. It converts one pandas partition to
Arrow on a worker and appends it with a worker-local connection and cursor.
The complete output is never gathered into the caller.

```python
from redis_adbc_integrations.dask import write_dataframe

# output_frame is a Dask DataFrame with exactly these columns in this order.
# Create the destination live table first, for example with
# CREATE TABLE redis_live.computed_orders (id BIGINT, amount DOUBLE).
output_schema = pa.schema([("id", pa.int64()), ("amount", pa.float64())])
pending = write_dataframe(
    output_frame,
    "rediss://user:password@redis.example:12000/0",
    "computed_orders",
    schema=output_schema,
    allow_duplicate_writes=True,
)
acknowledged_rows = pending.compute()
```

The destination must already exist and accept the supplied Arrow schema.
The helper only appends; it never creates, replaces, renames or drops a table.
The caller owns destination setup, inspection after errors and cleanup, and must
serialize other writers targeting that table. Within one write graph, appends
run sequentially in partition order. Separate graphs are independent. Existing
driver permissions and live/managed/unmanaged append rules still apply. In live
mode `db_schema_name` defaults to `redis_live`; each row becomes a HASH under the
table's registered prefix, so every row needs a non-NULL value. Naming a managed
schema's table appends to that managed table.

Column names/order must match the explicit Arrow schema. Conversion uses
PyArrow's safe conversion with the pandas index excluded; unsupported values,
overflow and nullability violations fail the partition. Empty partitions also
perform a zero-row append to validate the destination. Partition data must fit
worker memory, but the complete DataFrame need not fit caller memory. Dask may
evaluate many upstream partitions concurrently; the append chain is no global
worker-memory bound. Configure scheduling, spilling and source partitions for
the available worker memory. Connections
and cursors close on success or error; no live handles are serialized to workers.

`allow_duplicate_writes=True` explicitly acknowledges task replay. Ordinary
task-error retries are annotated as zero, and the helper contains no retry loop.
Nevertheless, [Dask recomputes lost worker results](https://distributed.dask.org/en/stable/resilience.html),
and scheduler overrides, repeated compute calls or manual retries can append
duplicate rows. The helper provides no exactly-once delivery, rollback, automatic
resume or automatic deletion after failure. A successful returned count describes
acknowledged tasks in that evaluation; it cannot count earlier replayed attempts.

`PartitionWriteError` exposes `partition_index`, `acknowledged_rows` from
preceding completed tasks, and `write_attempted`. Its chained exception retains
the underlying conversion or native driver error. Once a write was attempted,
the failing partition may also have committed rows, including after a lost
reply or cleanup error. Later append tasks depend on its success and stop on an
ordinary failure. Already committed partitions remain in the destination.
Inspect the table and decide recovery explicitly before starting another graph.

The separate-process writer regression covers exact NULL/Unicode values, empty
partitions, two worker processes, acknowledged counts, native refusal, partial
failure and preserved destination rows; see [the change record](https://github.com/redis/redis-adbc-driver/blob/main/docs/sdlc/changes/issue-273-dask-write/validation.md).

## Rerun this guide

From the repository root, with the guide's dependencies and native driver
installed, set `REDIS_URI` to the dedicated local Software fixture and run:

```sh
python python/scripts/check_integration_guide.py dask
```

This executes the guide's code blocks or its linked runnable example. For
Superset it exercises the documented backend workflow in an isolated application;
it does not automate the browser UI. See the
[per-guide results](https://github.com/redis/redis-adbc-driver/blob/main/docs/sdlc/changes/integration-guides-262/validation.md).

[All integration guides](../../README.md)
