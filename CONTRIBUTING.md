## Introduction

Thank you for contributing! Before opening a PR:

1. Check formatting: `cargo fmt --all --check` and `cargo fmt --all --check --manifest-path tests/rust/Cargo.toml`.
2. Run Clippy with the CI feature sets:
   - `cargo clippy --features test-plugins,datafusion --all-targets -- -Dwarnings`
   - `cargo clippy --features test-plugins,datafusion,wasm --all-targets -- -Dwarnings`
3. Run the Rust unit tests and Python integration suite below.
4. Performance is important; make sure there are no regressions in your branch vs. `main`.

## Running the tests

CI runs on Rust `1.97.1`, Python `3.12`, and Go `1.21.3` (see `.github/workflows/tests.yml`). The `wasm` unit tests also require the `wasm32-unknown-unknown` target:

```sh
rustup toolchain install 1.97.1 --component rustfmt,clippy --target wasm32-unknown-unknown
rustup default 1.97.1
```

### Rust unit tests

Build the server binaries and test plugin examples (used by the Python suite), then run the Rust unit tests. Keep all three features enabled when building `target/debug/pgcat` so a narrower build does not overwrite it:

```sh
cargo build --features test-plugins,datafusion,wasm --bins --examples
cargo test --features test-plugins,datafusion,wasm
```

CI also runs `bash tests/check_allocator_build.sh` (before the full build so its `--features test-plugins` build does not overwrite `target/debug/pgcat`) and a default-feature `cargo build` + `cargo test --lib` check.

### Postgres setup for the Python suite

The Python suite expects a Postgres 14 instance on `127.0.0.1:5432` with MD5 authentication, `pg_stat_statements` preloaded, and `max_prepared_transactions` / `max_connections` raised for two-phase commit and sharding tests:

```sh
docker run -d --name postgres -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_INITDB_ARGS="--auth-local=md5 --auth-host=md5" \
  postgres:14 \
  -c shared_preload_libraries=pg_stat_statements \
  -c pg_stat_statements.track=all \
  -c max_prepared_transactions=400 \
  -c max_connections=400
```

Load the base databases and roles once the server is ready:

```sh
PGPASSWORD=postgres psql -q -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres \
  < tests/sharding/query_routing_setup.sql
```

Additional local requirements:

- **`en_US.UTF-8` collation**: `test_sharded_pushdown_aggregates.py` uses the `en_US` collation. The official `postgres:14` image includes it; on a bare Linux install, generate `en_US.UTF-8` and run `SELECT pg_import_system_collations('pg_catalog')` in `template1` before creating databases.
- **Local Postgres server binaries (`PG_BIN`)**: `test_reshard_triggers.py` and `test_reshard_cutover.py` spawn temporary local Postgres clusters with `wal_level = logical` (`max_replication_slots = 10`, `max_wal_senders = 10`; `test_reshard_cutover.py` also sets `max_prepared_transactions = 10`), and `test_sharded_crash_recovery.py` spawns an isolated temporary Postgres cluster with `max_prepared_transactions = 10`. Install Postgres 14 server binaries (`initdb`, `pg_ctl`, `postgres`) locally and point `PG_BIN` at their `bin` directory (e.g. `/usr/lib/postgresql/14/bin`).
- **`psql` 18+ (`PGCAT_TEST_PSQL`)**: `test_psql_scenarios.py` needs `psql` 18 or newer for pipeline and prepared-statement meta-commands. Point `PGCAT_TEST_PSQL` at the `psql` 18 binary (e.g. `/usr/lib/postgresql/18/bin/psql`).

### Running the Python suite

Install the Python dependencies (a virtualenv is recommended):

```sh
pip install -r tests/python/requirements.txt
```

Run the full suite from the repository root:

```sh
PGCAT_TEST_PLUGINS=1 \
PGCAT_TEST_PSQL=/usr/lib/postgresql/18/bin/psql \
PG_BIN=/usr/lib/postgresql/14/bin \
pytest -q tests/python
```

To run a single test file or test case while iterating:

```sh
PGCAT_TEST_PLUGINS=1 PG_BIN=/usr/lib/postgresql/14/bin \
  pytest -q tests/python/test_readiness.py
pytest -q tests/python/test_sharded_two_phase.py -k test_name
```

Rebuild `pgcat` with `cargo build --features test-plugins,datafusion,wasm --bins --examples` whenever you change Rust code. Most test files start their own `pgcat` process on dynamically allocated ports; the inherited upstream tests (`test_pgcat.py`, `test_auth.py`, `test_asyncpg.py`) use `.circleci/pgcat.toml` on port `6432`.

### Python test environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `PGCAT_BINARY` | `target/debug/pgcat` | Path to the `pgcat` executable under test. |
| `PG_BIN` | auto-detected (`PATH`, `pg_config`, `/usr/lib/postgresql/*/bin`) | Directory containing `initdb`, `pg_ctl`, and `postgres` for temporary clusters. |
| `PGCAT_TEST_PLUGINS` | unset | Set to `1` to enable plugin tests (requires `--features test-plugins` and `--examples`). |
| `PGCAT_TEST_PSQL` | auto-detected | Path to `psql` (18+ required for `test_psql_scenarios.py`). |
| `PGCAT_TEST_PG_PORT` | `5432` | Port of the running Postgres 14 instance. |
| `PGCAT_TEST_PG_SUPERUSER` | `postgres` | Superuser role on the Postgres 14 instance. |
| `PGCAT_TEST_PG_SUPERUSER_PASSWORD` | `postgres` | Superuser password on the Postgres 14 instance. |
| `PGCAT_CORE_BINARY` | `PGCAT_BINARY` | Core `pgcat` binary used by `test_configured_plugins.py`. |
| `PGCAT_CONFIGURED_PLUGIN_BINARY` | `target/debug/examples/configured_plugin` | `configured_plugin` example binary. |
| `PGCAT_REGISTERED_PLUGIN_BINARY` | `target/debug/examples/registered_plugin` | `registered_plugin` example binary. |
| `PGCAT_PSQL_UPDATE` | unset | Set to `1` to update golden files in `tests/psql/`. |
| `PGCAT_TEST_SERVER_LOG` | auto-detected from Postgres | Path to the Postgres server log checked by `test_identity.py`. |

### Go cancellation tests

With Postgres 14 running, `target/debug/pgcat` built, and Go `1.21.3` installed (note that `tests/go/cancellation_test.go` reads `PGCAT_TEST_POSTGRES_PORT` and `PGCAT_TEST_POSTGRES_PASSWORD`, whereas the Python suite uses `PGCAT_TEST_PG_PORT` and `PGCAT_TEST_PG_SUPERUSER_PASSWORD`):

```sh
cd tests/go
go test -mod=readonly -count=1 -timeout=60s -v \
  -run '^(TestVerifiedTLSCancelStopsBackend|TestPlainCancelCompatibilityAndKeyValidation)$' .
```

## TODOs

See [Issues](https://github.com/levkk/pgcat/issues).
