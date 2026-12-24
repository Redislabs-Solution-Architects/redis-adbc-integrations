> This guide is maintained in redis-adbc-integrations. See [the repository README](../../README.md) for installation, migration and test commands.

# Redis integration guide for Apache Airflow

Redis must run separately with the Query Engine (Search). See
[installation and driver discovery](https://github.com/redis/redis-adbc-driver/blob/main/docs/python-integrations.md#install-and-discover-the-driver)
for Python/native setup, supported wheel platforms, TLS and source builds.
Tables must be created, ingested or adopted through the driver; arbitrary Redis
keys do not automatically become SQL tables. Writes autocommit without rollback.

**Default mode: live.** The Airflow integration sets `adbc.redis.live_tables=true` and
`adbc.redis.schema_ownership=live`: tables in `redis_live` and other live schemas
store each row as an application-owned HASH that Redis clients can read and
write directly. Live reads have no statement snapshot, writes apply per row,
and a row whose values are all NULL is refused. `DROP TABLE` only unregisters a
live table and keeps its HASHes, so delete the rows first. `RedisAdbcHook` connections enable live tables by default; set connection extras `"mode": "managed"` for managed-only connections. Unmanaged tables, whose HASHes and Search index your application owns and has registered with the driver, work over any connection; extras `"mode": "unmanaged"` turns live tables off and, with `adbc.redis.foreign_indexes=true` in `db_kwargs`, exposes your Search indexes as unmanaged tables in `redis_foreign`. SQL you write still chooses its tables: `CREATE TABLE redis_live.t (...)` creates a live table, while an unqualified name stays in the managed `public` schema. Use
managed mode for statement snapshots, and on Redis Flex, which does not support
live tables. See [driver modes](../../README.md#driver-modes).

Install the integration from PyPI; its version matches the driver release it
requires, so pip also installs that `adbc-driver-redis` wheel:

```sh
python -m pip install --only-binary adbc-driver-redis 'redis-adbc-integrations[airflow]'
```

This guide describes the current repository. A helper added after the latest
release is available only from a source install of this checkout
(`./python`); do not assume an older release contains every helper documented
here.

## Apache Airflow

The runnable [TaskFlow smoke DAG](https://github.com/Redislabs-Solution-Architects/redis-adbc-integrations/blob/main/python/examples/airflow_redis_smoke.py) uses
Airflow 3's public `airflow.sdk` API and the driver's DB-API wrapper. It bulk
loads four Arrow rows, then opens a fresh connection in a downstream task to
validate grouped SQL totals and a bound filter. Only table names and small
summaries pass through XCom. Connections and cursors open inside tasks; install
the driver and PyArrow on every worker.

The DAG uses a table name derived from its run ID, replaces that run's fixture
on load retries, and drops it in an `all_done` cleanup task. Run it only against
a disposable Redis database. This smoke test uses
[`dag.test()`](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/debug.html)
with local task execution; it does not validate a scheduler, remote executor,
web UI, or distributed worker deployment.

Reproduce from the repository root using a separate **Python 3.14** environment
(Airflow and Superset have different dependency requirements):

```sh
python3.14 -m venv /tmp/redis-airflow-tests
source /tmp/redis-airflow-tests/bin/activate
python -m pip install --only-binary adbc-driver-redis adbc-driver-redis './python[airflow-tests]'
git submodule update --init --depth 1 driver  # Redis Software fixture
make -C driver/go redis-up
source driver/go/build/test.env
RUN_AIRFLOW_TESTS=1 \
  python -m pytest -q python/tests/test_airflow.py
```

The `airflow-tests` extra pins Airflow 3.4.0 and Arrow provider 0.2.0, and
uses the driver's PyArrow requirement.
The test creates an isolated SQLite Airflow metadata database, runs the whole
DAG twice, and checks every task state so successful cleanup cannot mask a
failed upstream task. It also exercises the official Arrow provider's
[`AdbcHook`](https://airflow.apache.org/docs/apache-airflow-providers-apache-arrow/0.2.0/_api/airflow/providers/apache/arrow/hooks/adbc/index.html):
table creation, batched Arrow inserts, parameterized aggregation, and cleanup.
Ordinary Python test runs skip these tests unless `RUN_AIRFLOW_TESTS=1`.

### Redis hook for get_records()

Install `redis-adbc-integrations[airflow]` in each Airflow task environment. Use the
package's registered Redis ADBC provider and `RedisAdbcHook` for Redis queries:

```python
from redis_adbc_integrations.airflow import RedisAdbcHook

from uuid import uuid4
hook = RedisAdbcHook(adbc_conn_id="redis_analytics")
name = "guide_airflow_" + uuid4().hex
table = f"redis_live.{name}"  # a live table: rows are HASHes under redis_live:<name>-<id>:
try:
    hook.run(f"CREATE TABLE {table} (id integer, label text)")
    hook.insert_rows(table, [(1, "雪"), (2, None)], autocommit=True)
    records = hook.get_records(f"SELECT * FROM {table} WHERE id >= $1 ORDER BY id", parameters=(1,))
    assert records == [(1, "雪"), (2, None)]
    print("REDIS_ADBC_READ_WRITE_OK")
finally:
    # DROP TABLE keeps live HASHes; delete the rows first.
    hook.run(f"DELETE FROM {table}")
    hook.run(f"DROP TABLE IF EXISTS {table}")
```

Create an Airflow connection named `redis_analytics` with type `redis_adbc`
(display name **Redis ADBC**). Set Host, Port, Redis database number, Login,
and Password in Airflow's standard connection fields. Use Airflow's secrets
backend for production credentials where available.

TLS defaults to `rediss`. An explicit `{"scheme": "redis"}` in Extra selects a
plaintext Redis endpoint. Put native options in `db_kwargs` in Extra.
For older connections, move credentials out of `extra.db_kwargs.uri` and into
the standard fields, remove the old URI from Extra, and rotate any credentials
that were visible to connection readers. The hook still accepts a legacy URI
containing only the endpoint. On Airflow instances that lack provider-driven
redaction, restrict connection reads until old credentials have been removed.
The hook resolves the Redis library bundled in the wheel, including macOS, and
honors `REDIS_ADBC_LIBRARY` for development. It always loads the Redis driver;
the generic Arrow hook's `driver` extra is unnecessary.

The generic `AdbcHook` in Arrow provider 0.2.0 opens connections with
`autocommit=False`; its `get_records()` also requests transaction mode. Redis
rejects that mode even for a SELECT. `RedisAdbcHook` opens connections in
autocommit mode and defaults `run()`, `get_records()` and `get_first()` to it.
Explicit `run(..., autocommit=False)` and disabling autocommit are rejected.
For inherited `insert_rows()`, pass `autocommit=True`; each write takes effect
immediately and a later failure cannot roll it back. Use native `$1`, `$2`, …
placeholders for bound queries.

The package registers a custom Airflow provider through the
`apache_airflow_provider` entry point. A `redis_adbc` connection automatically
selects `RedisAdbcHook`, including from the standard SQL operator:

```python
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

query = SQLExecuteQueryOperator(
    task_id="redis_query",
    conn_id="redis_analytics",
    sql="SELECT $1 AS answer",
    parameters=(42,),
    autocommit=True,
)
```

Set `autocommit=True`: the SQL operator defaults to transaction mode, which
Redis rejects before connecting. This operator belongs inside your DAG.
`RedisAdbcHook(adbc_conn_id="redis_analytics")` remains supported for explicit
Python tasks; its default connection ID is `redis_adbc_default`.

Existing connections of type `adbc` still select the generic Arrow hook; change
the type to `redis_adbc` to enable automatic Redis hook selection. Explicit
Redis hook imports can continue using existing `adbc` connections. The native
Redis provider's `redis` connection type is unaffected. Check registration with
`airflow providers list` after installing `redis-adbc-integrations[airflow]` in the
Airflow services and workers that need it. Airflow remains an optional extra;
other driver integrations do not require it. This is a provider shipped by this
project, not an Apache-maintained provider package.

The earlier focused run used Airflow 3.3.2, Arrow provider 0.1.1 and common-sql
2.1.1. Run the current pinned integration in a separate Python 3.14 environment:

```sh
python -m pip install --only-binary adbc-driver-redis adbc-driver-redis './python[airflow-tests]'
make -C driver/go redis-up
source driver/go/build/test.env
python -m pytest -q python/tests/test_airflow_hook.py
```

## Rerun this guide

From the repository root, with the guide's dependencies and native driver
installed, set `REDIS_URI` to the dedicated local Software fixture and run:

```sh
python python/scripts/check_integration_guide.py airflow
```

This executes the guide's code blocks or its linked runnable example. For
Superset it exercises the documented backend workflow in an isolated application;
it does not automate the browser UI. See the
[per-guide results](https://github.com/redis/redis-adbc-driver/blob/main/docs/sdlc/changes/integration-guides-262/validation.md).

[All integration guides](../../README.md)
