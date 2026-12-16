# SQLGlot

Install `redis-adbc-integrations[sqlglot]` (or `./python[sqlglot]` from source).
The adapter supports regular `sqlglot` and compiled `sqlglot[c]`, version 30.x
(30.40 or later). To enable the compiled version, install
`python -m pip install 'sqlglot[c]>=30.40,<31'` in the same environment.

SQLGlot parses and generates SQL; Redis ADBC executes it and returns Arrow.
The adapter uses SQLGlot's built-in PostgreSQL dialect and transforms anonymous
parameter expressions to generate the driver's `?` placeholders. It defines no
custom dialect or generator subclasses, so the same API works with both builds.
Use `read="postgres"` / `write="postgres"` with SQLGlot directly; importing this
adapter does not register a `redis` dialect.
The adapter does not register Redis automatically in SQLMesh or other tools
that happen to use SQLGlot; those tools need their own engine integration.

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

Successful translation establishes syntax, not full feature compatibility.
SQLGlot raises on unsupported conversions it detects, but the driver remains
the authority on supported SQL, functions and types. Transpilation cannot add
missing database capabilities. No full PostgreSQL compatibility is claimed.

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
