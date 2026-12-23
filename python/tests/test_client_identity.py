"""Check integration names and ownership modes reported by the native driver."""

import json

import pytest
from adbc_driver_redis import DatabaseOptions

from redis_adbc_integrations.modes import connect


@pytest.mark.skipif(
    not hasattr(DatabaseOptions, "CLIENT_INTEGRATION"),
    reason="installed driver predates the client integration option",
)
@pytest.mark.parametrize(("integration", "mode"), [
    ("airflow", None),
    ("dagster", None),
    ("dask", None),
    ("dlt", None),
    ("prefect", None),
    ("ray", None),
    ("sqlglot", None),
    ("superset", None),
    ("prefect", "managed"),
    ("prefect", "unmanaged"),
])
def test_client_setinfo(uri, redis_client, integration, mode):
    with connect(
        uri, integration, mode=mode, db_kwargs={"adbc.redis.backend": "native"},
    ) as conn:
        identity = json.loads(conn.adbc_connection.get_option("adbc.redis.client_setinfo"))
        assert identity == {
            "lib_name": f"adbc-redis(go-redis,{mode or 'live'},{integration})",
            "lib_version": conn.adbc_get_info()["driver_version"],
        }
        assert any(
            client.get("lib-name") == identity["lib_name"]
            and client.get("lib-ver") == identity["lib_version"]
            for client in redis_client.client_list()
        )
