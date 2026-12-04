> This guide is maintained in redis-adbc-integrations. See [the repository README](../../README.md) for installation, migration and test commands.

# Redis integration guide for Ray Data

Redis must run separately with the Query Engine (Search). See
[installation and driver discovery](https://github.com/redis/redis-adbc-driver/blob/main/docs/python-integrations.md#install-and-discover-the-driver)
for Python/native setup, supported wheel platforms, TLS and source builds.
Tables must be created, ingested or adopted through the driver; arbitrary Redis
keys do not automatically become SQL tables. Writes autocommit without rollback.

**Default mode: live.** Ray is in the distributed compute group, so it defaults to the
driver's live mode; only read-heavy BI and visualization integrations default to
managed tables. Live mode sets `adbc.redis.live_tables=true` and
`adbc.redis.schema_ownership=live`: tables in `redis_live` and other live schemas
store each row as an application-owned HASH that Redis clients can read and
write directly. Live reads have no statement snapshot, writes apply per row,
and a row whose values are all NULL is refused. `DROP TABLE` only unregisters a
live table and keeps its HASHes, so delete the rows first. `read_query` and `RedisDatasource` plan live HASH partitions of one live table by default; pass `mode="managed"` to read managed tables instead, or `mode="unmanaged"` to partition one unmanaged table, whose HASHes and Search index your application owns and has registered with the driver, by hash buckets of its raw keys (`adbc.redis.partition_source_mode=unmanaged`). Use
managed mode for statement snapshots, and on Redis Flex, which does not support
live tables. See [driver modes](../../README.md#driver-modes).

Install the integration from PyPI; its version matches the driver release it
requires, so pip also installs that `adbc-driver-redis` wheel:

```sh
python -m pip install --only-binary adbc-driver-redis 'redis-adbc-integrations[ray]'
```

This guide describes the current repository. A helper added after the latest
release is available only from a source install of this checkout
(`./python`); do not assume an older release contains every helper documented
here.

## Ray Data

### Worker-side Arrow reader

Complete the [shared example setup](https://github.com/redis/redis-adbc-driver/blob/main/docs/integrations/example-setup.md) for the sample-data helper
before running the first block. It creates and removes a unique input table.

The `ray` extra pins Ray 2.60.0. Install it on the caller and every worker
(Python 3.14+); the driver wheel carries the matching native library:

```sh
python -m pip install --only-binary adbc-driver-redis 'redis-adbc-integrations[ray]'
```

```python
import os
import ray
from integration_guide_data import example_table
from redis_adbc_integrations.ray import RedisDatasource

ray.init(num_cpus=2, include_dashboard=False)
try:
    with example_table() as name, RedisDatasource(
        os.environ["REDIS_URI"], f'SELECT id, label FROM redis_live."{name}" WHERE id >= ?',
        parameters=(1,), partition_count=2, batch_rows=65536,
    ) as source:
        ds = ray.data.read_datasource(source, concurrency=2)
        rows = sorted(ds.take_all(), key=lambda row: row["id"])
        assert rows == [{"id": 1, "label": "alpha"}, {"id": 2, "label": None}, {"id": 3, "label": "雪"}]
        print(rows)

        # Persist the tool's computed output, then read it through a fresh connection.
        from integration_guide_data import write_result
        import pyarrow as pa
        write_result(pa.Table.from_pylist(rows))
finally:
    ray.shutdown()
```

`read_query` and `RedisDatasource` eagerly plan a supported SELECT through `ExecutePartitions` and
closes the planning handles. Ray read tasks open independent connections and
consume `ReadPartition` Arrow batches incrementally. Neither Python rows nor the
complete result are materialized on the caller. Empty reads retain the planned
Dataset schema; Ray may omit zero-row blocks from `to_arrow_refs()`.

The [live partition SQL subset](https://github.com/redis/redis-adbc-driver/blob/main/docs/partitioned-reads.md#supported-queries) applies.
Unsupported queries fail at planning; there is no automatic materializing
fallback. The adapter selects the driver's `live` partition result mode (not to be
confused with live tables). In live mode it also sets
`adbc.redis.partition_source_mode=live_hash`: one live table, row-local
projections and filters only, with each descriptor scanning one hash bucket of
the original keys. Retained results, manual SQL
splits, writes and Flight SQL are outside this adapter's scope. Existing Ray SQL
read/write paths below are separate integrations.

`partition_count` requests 1..1024 splits; sparse or empty ranges can make them
uneven. `concurrency` caps simultaneous Ray read tasks independently of split
count. `batch_rows` controls native Arrow batch rows, not total pipeline memory;
Ray can combine or split blocks and buffer data in its object store. Output is
unordered. In live mode each partition reads the current HASHes: application
writes, expiry and Search lag can interleave, partitions share no point-in-time
view, and a retried partition can return different rows. With
`mode="managed"`, reads and retries share the planned managed-table snapshot
until its partition group expires (five minutes by default) or is explicitly
released; updates, TRUNCATE and DROP preserve that generation. Construct a new
datasource to observe later writes. Expired or released descriptors require a
new plan; there is no exactly-once processing guarantee.

`read_query` leaves the group available for lazy execution and retries until
expiry. For explicit early release, use the datasource as a context manager and
finish the complete computation inside it, as in the example above.

`source.close()` also releases the group and is idempotent. Already acquired
readers retain their own pins, while new task attempts using released descriptors
fail. Finish computations and desired retries before closing. Explicit release
avoids retaining completed plans and their old generations until expiry.

`db_kwargs` and `conn_kwargs` are passed to caller and worker connections.
For private TLS CAs, use a verified `rediss://` URI and
`db_kwargs={"adbc.redis.tls_ca_file": "/worker/local/ca.crt"}`; the file must
exist at that path on every node. Use a worker-reachable endpoint, matching
native builds and a trusted Ray cluster: connection configuration can contain
credentials, and descriptors can contain SQL literals and bound values.
Named ACL users may need a positive, deployment-guaranteed
`partition_scan_cap`; the [partition permission contract](https://github.com/redis/redis-adbc-driver/blob/main/docs/partitioned-reads.md)
also describes Search readiness and metadata permissions.

Reader, cursor and connection contexts close on completion, errors and
cooperative cancellation/unwinding. Abrupt worker termination cannot guarantee
Python cleanup; Redis cursor expiry remains the fallback. A failed attempt can
have consumed batches before its failure; follow Ray's task retry behavior and
avoid side effects in downstream processing that assumes exactly-once delivery.

See the [worker validation record](https://github.com/redis/redis-adbc-driver/blob/main/docs/sdlc/changes/ray-worker-164/validation.md).
This is a repository adapter, not an upstream Ray integration or endorsement.
The `ray` extra and helper require a build containing this change; an older
published wheel will not supply them.

### Existing SQL reader and writer

Install `ray[data]` alongside `redis-adbc-integrations[dbapi]`. Ray's
[`read_sql`](https://docs.ray.io/en/latest/data/api/doc/ray.data.read_sql.html)
accepts a factory that opens a fresh DB-API connection for each task:

```python
import os
from uuid import uuid4
from functools import partial
import ray
from redis_adbc_integrations.modes import connect as redis_connect

ray.init(num_cpus=2, include_dashboard=False)
# Ray's default live mode; the table's rows are HASHes under redis_live:<table>:.
connect = partial(redis_connect, os.environ["REDIS_URI"], "ray")
name = "guide_ray_sql_" + uuid4().hex
try:
    ds = ray.data.read_sql("SELECT 1 AS one", connect, override_num_blocks=1)
    with connect() as conn, conn.cursor() as cur:
        try:
            cur.execute(f'CREATE TABLE redis_live."{name}" (one bigint)')
            ds.write_sql(f'INSERT INTO redis_live."{name}" (one) VALUES (?)', connect)
            cur.execute(f'SELECT one FROM redis_live."{name}"')
            assert cur.fetchall() == [(1,)]
            print("REDIS_ADBC_READ_WRITE_OK")
        finally:
            # DROP TABLE keeps live HASHes; delete the rows first.
            cur.execute(f'DELETE FROM redis_live."{name}"')
            cur.execute(f'DROP TABLE IF EXISTS redis_live."{name}"')
finally:
    ray.shutdown()
```

`Dataset.write_sql("INSERT INTO existing_table (id) VALUES (?)", connect)`
also works through the driver's `executemany`. Create the destination table
first. Writes autocommit; failed or retried tasks can leave partial writes or
duplicates. This integration does not provide transactional or exactly-once writes.

To retain the driver's Arrow types and avoid Ray's SQL reader converting rows
through Python objects, fetch with `cur.fetch_arrow_table()` and pass the table
to `ray.data.from_arrow(table)`. This materializes the query result on the
calling process before Ray distributes it; it is not a distributed database read.

On 2026-10-29, local Ray 2.59.0 with Python 3.12.14, PyArrow 26.0.0 and
ADBC driver manager 1.13.0 passed all three opt-in checks against Redis Software 8.6.2 with verified
active 4x QPF:
parameterized SQL reads with filters, NULLs and aggregates; a 300-row SQL write
round trip; and Arrow ingestion, fetch and Ray batch transformation. SQL reads
used one read task. Multiple input write blocks do not guarantee concurrent
write tasks because Ray may combine them. Multi-node execution, SQL read sharding
and performance were not validated. On a remote cluster, install the driver
and its native library on every worker and use a Redis endpoint reachable by
all workers; a client-local library path or `localhost` URI will not suffice.

## Rerun this guide

From the repository root, with the guide's dependencies and native driver
installed, set `REDIS_URI` to the dedicated local Software fixture and run:

```sh
python python/scripts/check_integration_guide.py ray
```

This executes the guide's code blocks or its linked runnable example. For
Superset it exercises the documented backend workflow in an isolated application;
it does not automate the browser UI. See the
[per-guide results](https://github.com/redis/redis-adbc-driver/blob/main/docs/sdlc/changes/integration-guides-262/validation.md).


## Write results back to Redis

The runnable example writes the tool's computed output through the shared
`write_result` Arrow sink and checks exact rows and types on a fresh connection.
This is custom application code and fully materializes the output; it does not
add a native connector, distributed sink, model/artifact store, or transactions.
The helper creates a unique output table and drops it after verification. In a
production workflow, choose an owned destination and explicit retry policy;
failed autocommit writes can partially apply and blind append retries duplicate rows.

[All integration guides](../../README.md)
