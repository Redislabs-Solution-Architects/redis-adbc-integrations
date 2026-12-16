# Project instructions

Read README.md. Python code uses `redis_adbc_integrations`; the native driver
and DBAPI belong upstream (`adbc-driver-redis`). CI tests its latest PyPI
release, and nightly its `main` through the `driver/` submodule, which also
supplies the Redis Software fixtures. Preserve task-local resource
ownership and acknowledged write/retry semantics. Test on disposable Redis
Software with active, verified 4x QPF via `make -C driver/go redis-up` and the
verified setup runner. Never test Valkey, ElastiCache or Memorystore. Keep TLS
private keys, credentials, operational artifacts and license files private.
Superset 6.1 remains unsupported on Python 3.14+; do not hide its blocker.

## Driver mode rule

Use **live mode** by default for every integration in this project, including
new adapters, examples and integration tests. The standalone driver's managed
mode default must not determine an integration's behavior. When opening a
connection, use the shared `redis_adbc_integrations.modes` helpers with live
mode, or explicitly set `adbc.redis.live_tables=true` and
`adbc.redis.schema_ownership=live`. Helpers that accept a caller-owned connection
must preserve that connection's options; show live mode in their examples and
exercise live mode in their integration tests.

Managed and unmanaged modes require an explicit caller choice or a test that
specifically verifies that mode. Do not introduce implicit managed defaults
for BI, visualization or other integration groups. Existing managed defaults
are migration work, not a precedent for new integrations. If a driver feature
cannot run in live mode, surface that limitation instead of silently switching
to managed mode. Preserve live mode's application-owned HASHes and per-row
write semantics; do not imply statement snapshots or rollback guarantees.
