"""Create disposable live rows, translate a query, fetch Arrow, and clean up.

Run from the repository root with REDIS_URI set to a disposable Search-enabled
Redis Software database; see docs/integrations/sqlglot.md.
"""

import json
import os
from uuid import uuid4

import pyarrow as pa
from adbc_driver_redis import dbapi
from redis_adbc_integrations.sqlglot import query_arrow, transpile


def main():
    name = 'sqlglot_demo_' + uuid4().hex
    target = f'redis_live."{name}"'
    rows = pa.table({'id': [1, 2, 3], 'label': ['alpha', None, '雪']})
    with dbapi.connect(
        os.environ['REDIS_URI'],
        db_kwargs={
            'adbc.redis.live_tables': 'true',
            'adbc.redis.schema_ownership': 'live',
        },
    ) as connection:
        try:
            with connection.cursor() as cursor:
                cursor.adbc_statement.set_options(**{
                    'adbc.redis.ingest.live_source': json.dumps({
                        'prefix': f'sqlglot-demo:{name}:'
                    }),
                })
                cursor.adbc_ingest(name, rows, mode='create', db_schema_name='redis_live')
            source = (
                f'SELECT TOP 2 [id], [label] FROM [redis_live].[{name}] '
                'WHERE [id] >= ? ORDER BY [id]'
            )
            print(transpile(source, read='tsql'))
            print(query_arrow(connection, source, (2,), read='tsql').to_pylist())
        finally:
            # Live DROP unregisters the table and keeps application HASHes.
            # Delete this demo's rows first, including after an ingestion failure.
            with connection.cursor() as cursor:
                cursor.execute(
                    'SELECT 1 FROM information_schema.tables '
                    'WHERE table_schema = ? AND table_name = ?',
                    ('redis_live', name),
                )
                if cursor.fetchall():
                    cursor.execute(f'DELETE FROM {target}')
                    cursor.execute(f'DROP TABLE {target}')


if __name__ == '__main__':
    main()
