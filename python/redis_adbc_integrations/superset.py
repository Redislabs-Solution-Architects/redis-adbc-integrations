"""Optional Superset plugin. Install inside the Superset environment."""

from typing import ClassVar

from sqlglot.dialects.dialect import Dialects
from superset.db_engine_specs.postgres import PostgresBaseEngineSpec
from superset.sql.parse import SQLGLOT_DIALECTS

from .modes import driver_options, resolve_mode

# Superset 6 resolves parsing by backend name, not an engine-spec attribute.
SQLGLOT_DIALECTS.update(redis=Dialects.POSTGRES, rediss=Dialects.POSTGRES)


class RedisEngineSpec(PostgresBaseEngineSpec):
    engine = "redis"
    engine_name = "Redis (ADBC, autocommit only)"
    drivers: ClassVar[dict[str, str]] = {"adbc": "ADBC"}
    default_driver = "adbc"
    sqlalchemy_uri_placeholder = "redis+adbc://localhost:6379/0"
    supports_dynamic_schema = False
    allows_sql_comments = True
    sqlglot_dialect = "postgres"

    @classmethod
    def adjust_engine_params(cls, uri, connect_args, catalog=None, schema=None):
        uri, connect_args = super().adjust_engine_params(
            uri=uri, connect_args=connect_args, catalog=catalog, schema=schema,
        )
        db_kwargs = connect_args.get("db_kwargs")
        mode = resolve_mode("superset", db_kwargs=db_kwargs)
        return uri, {
            **connect_args,
            "db_kwargs": driver_options(mode, db_kwargs, integration="superset"),
        }


class RedisTLSEngineSpec(RedisEngineSpec):
    engine = "rediss"
    sqlalchemy_uri_placeholder = "rediss+adbc://localhost:6379/0"
