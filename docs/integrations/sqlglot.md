# Query Redis with SQLGlot and ADBC

Translate SQL from another dialect, execute it against Redis live HASH tables,
and fetch a typed Apache Arrow table. The translation runs in SQLGlot; SQL
execution, Search pushdown and Arrow conversion belong to the Redis ADBC driver.

## Install and connect

Use Python 3.14 or later on a platform supported by the driver wheel, and a
Redis database with Search enabled. Follow the driver
[server requirements](https://github.com/redis/redis-adbc-driver/blob/main/docs/driver-reference.md#server-requirements)
for credentials, TLS and noeviction. Keep credentials in `REDIS_URI`, outside
source code. For development, use disposable Redis Software with verified 4x QPF.

The adapter is introduced in [PR #10](https://github.com/Redislabs-Solution-Architects/redis-adbc-integrations/pull/10).
Until a release includes it, install from that checkout:

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install --only-binary adbc-driver-redis './python[sqlglot]'
```

Install `redis-adbc-integrations[sqlglot]` (or `./python[sqlglot]` from source).
The adapter supports regular `sqlglot` and compiled `sqlglot[c]`, version 30.x
(30.40 or later). To enable the compiled version, install
`python -m pip install 'sqlglot[c]>=30.40,<31'` in the same environment.

## How it works

SQLGlot parses and generates SQL; Redis ADBC executes it and returns Arrow.
The adapter uses SQLGlot's built-in PostgreSQL dialect and transforms anonymous
parameter expressions to generate the driver's `?` placeholders. It defines no
custom dialect or generator subclasses, so the same API works with both builds.
Use `read="postgres"` / `write="postgres"` with SQLGlot directly; importing this
adapter does not register a `redis` dialect.
The adapter does not register Redis automatically in SQLMesh or other tools
that happen to use SQLGlot; those tools need their own engine integration.

## Query an existing live table

```python
import os
from adbc_driver_redis import dbapi
from redis_adbc_integrations.sqlglot import transpile, query_arrow

sql = transpile('SELECT TOP 10 [id] FROM [redis_live].[orders]', read='tsql')
# SELECT "id" FROM "redis_live"."orders" LIMIT 10

with dbapi.connect(
    os.environ['REDIS_URI'],
    db_kwargs={
        'adbc.redis.live_tables': 'true',
        'adbc.redis.schema_ownership': 'live',
    },
) as connection:
    table = query_arrow(
        connection,
        'SELECT `id`, `label` FROM `redis_live`.`orders` WHERE `id` > ? ORDER BY `id`',
        (10,),
        read='mysql',
    )
    print(table)
```

The example explicitly selects live mode and reads an existing live table in
`redis_live`. Live tables use application-owned HASHes and per-row consistency;
they do not provide statement snapshots or rollback. The caller owns the
connection options; this helper opens no connections and changes no mode
defaults. Both helpers also accept SQLGlot
expression trees without modifying them. `transpile` defaults input text to
Redis/PostgreSQL syntax and requires exactly one statement. For DDL or DML
without a result, pass its generated SQL to your own DBAPI cursor.

## Run a complete disposable example

[`python/examples/sqlglot_live.py`](../../python/examples/sqlglot_live.py) creates
three live rows, translates a SQL Server query, binds a filter value and returns
NULL and Unicode values as Arrow data. It uses a unique table and HASH prefix.
Its `finally` block deletes the demo rows before unregistering the live table;
plain `DROP TABLE` would preserve those application-owned HASHes.

With `REDIS_URI` configured for a disposable database:

```sh
python python/examples/sqlglot_live.py
```

The final output is:

```python
[{'id': 2, 'label': None}, {'id': 3, 'label': '雪'}]
```

For the repository's verified local fixture:

```sh
git submodule update --init --depth 1 driver
make -C driver/go redis-up
bash driver/go/software-setup.sh --exec python "$PWD/python/examples/sqlglot_live.py"
```

## Build a query with expressions

```python
from sqlglot import exp
from redis_adbc_integrations.sqlglot import transpile

query = (
    exp.select('id', 'label')
    .from_('redis_live.orders')
    .where(exp.GT(this=exp.column('id'), expression=exp.Placeholder()))
    .order_by('id')
)
sql = transpile(query)
# SELECT id, label FROM redis_live.orders WHERE id > ? ORDER BY id NULLS FIRST
# With an existing live connection: query_arrow(connection, query, (10,))
```

The original expression tree is preserved. Identifiers above are fixed example
names; pass user-provided filter values through parameters.

## Parameters and resource ownership

Positional `?` and PostgreSQL `$1`, `$2` parameters are supported. Numbered
parameters retain their order and repetitions; anonymous PostgreSQL `%s`
placeholders generate `?`. Named placeholders are rejected. Bind values through
DBAPI, never interpolate them into SQL. Source dialect parameter conventions
and types still need to be compatible with the driver.

`query_arrow` owns and closes its cursor on success or failure, leaves the
connection open, and fully materializes the Arrow table before returning.
Driver exceptions propagate without retries. SQL with side effects, including
DML RETURNING and modifying CTEs, executes under the driver's autocommit rules;
this helper is not a read-only enforcement layer or a transaction wrapper.

## Compatibility and troubleshooting

Successful translation establishes syntax, not full feature compatibility.
SQLGlot raises on unsupported conversions it detects, but the driver remains
the authority on supported SQL, functions and types. Transpilation cannot add
missing database capabilities. No full PostgreSQL compatibility is claimed.

| Symptom | What to check |
|---|---|
| Unknown dialect `redis` | Use this adapter's `transpile()` or SQLGlot's built-in `postgres` dialect. |
| Table not found | Confirm the table exists and qualify live tables with `redis_live` or their actual live schema. |
| Named parameter rejected | Use `?` and a positional sequence, or PostgreSQL `$1`, `$2` placeholders. |
| SQL translates but execution fails | Check the driver's supported SQL; generation is not a capability check. |
| HASHes remain after DROP | Live DROP unregisters metadata; explicitly delete only rows your application owns. |

## Validation

The analytics CI suite tests both regular and compiled SQLGlot. It exercises source translation, expression ownership,
parameters, cursor cleanup, and native Arrow results with NULL and Unicode
values against disposable Redis Software with verified active 4x QPF:

```sh
python -m pip install --only-binary adbc-driver-redis './python[sqlglot]' pytest
make -C driver/go redis-up
bash driver/go/software-setup.sh --exec python -m pytest -q "$PWD/python/tests/test_sqlglot.py"
```

To repeat with the compiled build, use a separate environment with the same
Redis driver release, install `sqlglot[c]` at the same SQLGlot version, and run
the same verified test command. CI checks that the generator is actually compiled
before running the compiled suite. Both builds exercise live tables, NULLs,
Unicode, HASH key ownership and bound parameters.

## Upstream dialect listing

SQLGlot's [supported dialects](https://sqlglot.com/sqlglot.html#supported-dialects)
list contains built-in dialects and registered external dialect plugins. This
adapter uses the existing PostgreSQL dialect; it is an external execution
integration and does not register `read="redis"` or `write="redis"`. A proposed
upstream documentation entry should describe **Redis ADBC via PostgreSQL** and
link to this guide, without claiming official SQLGlot support or plugin status.

SQLGlot currently accepts pull requests only from maintainers. Its
[contribution guide](https://github.com/tobymao/sqlglot/blob/main/CONTRIBUTING.md)
directs external contributors to request changes through issues. Inclusion and
placement of a Redis integration link are therefore a maintainer decision.
