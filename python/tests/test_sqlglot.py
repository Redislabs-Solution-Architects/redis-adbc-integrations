"""SQL generation, parameter binding, ownership and live Arrow execution."""
from unittest.mock import MagicMock

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.errors import UnsupportedError

from redis_adbc_integrations.sqlglot import query_arrow, transpile
from conftest import live_connect


def test_dialect_and_source_translation():
    assert transpile('SELECT TOP 2 [雪] FROM [orders]', read="tsql") == 'SELECT "雪" FROM "orders" LIMIT 2'
    assert transpile('SELECT `id` FROM `orders`', read="mysql") == 'SELECT "id" FROM "orders"'


def test_placeholder_expression_is_not_mutated():
    query = sqlglot.parse_one('SELECT %s', read='postgres')
    original = query.copy()
    assert transpile(query) == 'SELECT ?'
    assert query == original


def test_expression_is_not_mutated():
    query = exp.select('id').from_('orders').where(exp.column('id').eq(exp.Placeholder()))
    original = query.copy()
    assert transpile(query) == 'SELECT id FROM orders WHERE id = ?'
    assert query == original


def test_parameters_are_not_interpolated_or_renumbered():
    assert transpile("SELECT $2, $1, $2, '?'") == "SELECT $2, $1, $2, '?'"
    assert transpile('SELECT %s', read='postgres') == 'SELECT ?'
    with pytest.raises(UnsupportedError, match="positional"):
        transpile('SELECT :name')


@pytest.mark.parametrize('query', ['', '  ', 'SELECT 1; SELECT 2', '-- comment only', None])
def test_rejects_invalid_input(query):
    with pytest.raises(ValueError):
        transpile(query)


def test_cursor_ownership_and_bound_values():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    values = ("雪'; DROP TABLE orders; --",)
    result = query_arrow(connection, 'SELECT ? AS label', values)
    cursor.execute.assert_called_once_with('SELECT ? AS label', values)
    assert result is cursor.fetch_arrow_table.return_value
    connection.cursor.return_value.__exit__.assert_called_once()
    connection.close.assert_not_called()


@pytest.mark.parametrize('operation', ['execute', 'fetch_arrow_table'])
def test_failure_closes_cursor_without_retry(operation):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    getattr(cursor, operation).side_effect = RuntimeError('injected')
    with pytest.raises(RuntimeError, match='injected'):
        query_arrow(connection, 'SELECT 1')
    connection.cursor.return_value.__exit__.assert_called_once()
    cursor.execute.assert_called_once()
    connection.close.assert_not_called()


def test_invalid_query_never_opens_cursor():
    connection = MagicMock()
    with pytest.raises(ValueError):
        query_arrow(connection, 'SELECT 1; SELECT 2')
    connection.cursor.assert_not_called()


def test_arrow_query_on_redis(uri, live_table):
    import pyarrow as pa

    expected = pa.table({'id': [1, 2, 3], 'label': ['alpha', None, '雪']})
    name = live_table(expected)
    with live_connect(uri, integration="sqlglot") as connection:
        result = query_arrow(
            connection,
            f'SELECT TOP 2 [id], [label] FROM [redis_live].[{name}] '
            'WHERE [id] >= ? ORDER BY [id]',
            (2,), read='tsql',
        )
        assert result.to_pylist() == expected.slice(1).to_pylist()
        # Check the live table's application-owned HASH keys.
        keys = query_arrow(
            connection, f'SELECT __key FROM redis_live."{name}" ORDER BY id'
        ).column(0).to_pylist()
        assert len(set(keys)) == 3
        assert all(key.startswith(f'it:{name}:') for key in keys)
        # The connection remains usable after closing the helper's cursor.
        assert query_arrow(
            connection, 'SELECT $2::INTEGER AS b, $1::INTEGER AS a', (7, 9)
        ).to_pylist() == [{'b': 9, 'a': 7}]


def test_unparsed_command_is_rejected():
    with pytest.raises(UnsupportedError, match="structurally"):
        transpile('VACUUM orders')
