"""Airflow's Arrow hook adapted to Redis's autocommit-only connections."""

from functools import cached_property
from urllib.parse import quote, urlsplit, urlunsplit

try:
    from airflow.providers.apache.arrow.hooks.adbc import AdbcHook
except ModuleNotFoundError as exc:
    if exc.name not in {"airflow.providers.apache", "airflow.providers.apache.arrow", "pyarrow"}:
        raise
    from airflow.exceptions import AirflowOptionalProviderFeatureException

    raise AirflowOptionalProviderFeatureException(
        "Install redis-adbc-integrations[airflow] to use the Redis ADBC provider."
    ) from exc

from adbc_driver_redis import dbapi

from .modes import driver_options, resolve_mode


def _require_autocommit(autocommit):
    if not autocommit:
        raise dbapi.NotSupportedError(
            "Redis ADBC supports autocommit=True only; transactions are not implemented"
        )


class RedisAdbcHook(AdbcHook):
    """Use Airflow's standard connection fields for the Redis endpoint and password.

    Connections default to live mode, so SQL can read and write the
    application-owned HASH tables registered in ``redis_live`` as well as managed
    tables. Set extras ``"mode": "managed"`` to open managed-only connections, for
    example on Redis Flex, which does not support live tables. Unmanaged
    registrations, whose HASHes and Search index belong to the application, are
    readable and writable in either mode; extras ``"mode": "unmanaged"`` hides
    live tables and, with ``adbc.redis.foreign_indexes`` enabled, exposes the
    application's Search indexes as unmanaged tables rather than managed copies.

    Inherited ``get_records`` and ``get_first`` use ``run`` with autocommit
    enabled. Explicit transaction requests are rejected. For inherited
    ``insert_rows``, pass ``autocommit=True``.
    """

    conn_type = "redis_adbc"
    default_conn_name = "redis_adbc_default"
    hook_name = "Redis ADBC"
    # Keep adbc_conn_id for existing explicit hook users and provider discovery.
    conn_name_attr = "adbc_conn_id"

    @classmethod
    def get_ui_field_behaviour(cls):
        return {
            "hidden_fields": [],
            "relabeling": {"schema": "Redis database number"},
            "placeholders": {
                "host": "localhost",
                "port": "6379",
                "schema": "0",
                "extra": '{"scheme": "rediss"}',
            },
        }

    @cached_property
    def uri(self):
        connection = self.connection
        host = connection.host or ""
        # Airflow's host field is readable. Never interpret it as a secret URI.
        if any(char in host for char in "/@?#\\") or any(char.isspace() for char in host):
            raise ValueError("Redis host must be a hostname or IP address")
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        scheme = self.connection_extra_lower.get("scheme", "rediss")
        if scheme not in ("redis", "rediss"):
            raise ValueError("Redis scheme must be redis or rediss")
        login = connection.login
        password = connection.password
        auth = ""
        if login or password:
            auth = quote(login or "default", safe="")
            if password:
                auth += ":" + quote(password, safe="")
            auth += "@"
        authority = auth + host
        if connection.port is not None:
            authority += f":{connection.port}"
        database = quote(connection.schema or "0", safe="")
        return urlunsplit((scheme, authority, f"/{database}", "", ""))

    @cached_property
    def db_kwargs(self):
        options = dict(self.connection_extra_lower.get("db_kwargs", {}))
        if "uri" not in options:
            return {"uri": self.uri, **options}
        # Legacy credential-free endpoints remain valid. Keep authentication
        # in the standard password field, including on older Airflow versions.
        endpoint = urlsplit(options["uri"])
        if endpoint.username is not None or endpoint.password is not None or endpoint.query:
            raise ValueError(
                "Move Redis credentials to Airflow's Login and Password fields "
                "and put the endpoint in Host, Port and Redis database number"
            )
        if self.connection.login or self.connection.password:
            raise ValueError("Remove db_kwargs.uri when using standard Redis connection fields")
        return options

    @cached_property
    def dialect_name(self):
        return self.connection_extra_lower.get("dialect", "redis")

    @cached_property
    def mode(self):
        """``live`` unless connection extras select ``managed`` or ``unmanaged``."""
        return resolve_mode(
            "airflow", self.connection_extra_lower.get("mode"), self.db_kwargs
        )

    def get_conn(self):
        options = driver_options(self.mode, self.db_kwargs, integration="airflow")
        uri = options.pop("uri")
        return dbapi.connect(
            uri,
            db_kwargs=options,
            conn_kwargs=self.conn_kwargs,
            entrypoint=self.entrypoint,
        )

    def set_autocommit(self, conn, autocommit):
        _require_autocommit(autocommit)
        super().set_autocommit(conn, True)

    def run(
        self,
        sql,
        autocommit=True,
        parameters=None,
        handler=None,
        split_statements=False,
        return_last=True,
    ):
        """Execute using autocommit, including calls from inherited fetch helpers."""
        _require_autocommit(autocommit)
        return super().run(
            sql,
            autocommit=True,
            parameters=parameters,
            handler=handler,
            split_statements=split_statements,
            return_last=return_last,
        )
