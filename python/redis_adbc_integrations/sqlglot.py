"""SQLGlot SQL generation and Arrow results through a caller-owned ADBC connection."""

import sqlglot
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel, UnsupportedError


class Redis(Postgres):
    """PostgreSQL-style SQL for Redis ADBC, registered after importing this module.

    This dialect describes syntax, not the driver's supported feature set.
    Use pure Python SQLGlot; compiled sqlglot[c] does not support subclassing.
    """

    class Generator(Postgres.Generator):
        def placeholder_sql(self, expression):
            if expression.this:
                raise UnsupportedError("Use positional ? or $1 parameters, not named parameters")
            return "?"


def _expression(query, read):
    if isinstance(query, exp.Expression):
        return query.copy()
    if not isinstance(query, str) or not query.strip():
        raise ValueError("query must be a nonempty SQL string or SQLGlot expression")
    statements = [e for e in sqlglot.parse(query, read=read or Redis) if e is not None]
    if len(statements) != 1:
        raise ValueError("exactly one SQL statement is required")
    return statements[0]


def transpile(query, *, read=None):
    """Generate one Redis SQL statement from SQL text or a SQLGlot expression.

    ``read`` specifies the input dialect for text (default: Redis/PostgreSQL).
    Unsupported SQLGlot conversions raise; successful generation does not imply
    Redis supports every resulting function or statement. Values remain bound
    separately; numbered $n parameters retain their numbers and repetitions.
    """
    expression = _expression(query, read)
    if expression.find(exp.Command):
        raise UnsupportedError("SQLGlot could not parse this statement structurally")
    return expression.sql(dialect=Redis, unsupported_level=ErrorLevel.RAISE)


def query_arrow(connection, query, parameters=None, *, read=None):
    """Execute one statement returning Arrow data; close only the owned cursor.

    The caller owns the connection and its managed/live mode. Results are fully
    materialized before closing the cursor. Parameters go directly to DBAPI;
    there is no string interpolation, retry or transaction emulation. Statements
    with side effects (including DML RETURNING) follow driver autocommit rules.
    """
    sql = transpile(query, read=read)
    with connection.cursor() as cursor:
        cursor.execute(sql, parameters)
        return cursor.fetch_arrow_table()
