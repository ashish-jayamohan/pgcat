# Sharded Benchmark Suite

Rerunnable benchmarks comparing ghostpepper (`pgcat`) against unsharded PostgreSQL 14, PgDog, and Citus on identical hardware and durable PostgreSQL 14 settings, plus slow-path query timing tools.

## Contents

- `compare.py` — 4-way `pgbench` comparison harness (`postgres`, `ghostpepper`, `pgdog`, `citus`), running one system at a time over both `simple` and `prepared` (`-M prepared`) protocols, with 3 repetitions per point (reporting median, min/max TPS, and p50/p95/p99 latency in ms).
- `workloads/` — `pgbench` custom SQL scripts:
  - `point_lookup.sql` — single-row `SELECT` by sharding key (`customer_id`)
  - `keyed_write.sql` — single-row `UPDATE` by sharding key
  - `all_shard_agg.sql` — all-shard `GROUP BY` aggregate (`COUNT`, `SUM`) over `orders`
  - `keyed_join.sql` — co-located `accounts JOIN orders` filtered by sharding key
  - `all_shard_join.sql` — all-shard co-located `accounts JOIN orders` grouped by `region`
  - `cross_shard_tx.sql` — 2-statement transfer between 64 disjoint `(src, dst)` pairs guaranteed to hash to different shards under both PostgreSQL hash partitioning (ghostpepper, PgDog) and Citus `hashint8` (3 shards), with 2PC enabled on all sharded systems. Each client (`:client_id % 64`) uses its own disjoint pair, measuring 2PC coordinator/protocol overhead without row-lock contention.
- `configs/` — reference `postgresql.conf`, `pgcat.toml`, `pgdog.toml`, and `users.toml` templates showing the exact settings applied by `compare.py`
- `load.py` and `slowpath.py` — 600k-row loader and single-query slow-path timing harness against an unsharded reference database
- `results/` — raw JSON and text/Markdown outputs from recorded runs

## Prerequisites

- PostgreSQL 14 binaries (`initdb`, `pg_ctl`, `postgres`)
- `pgbench` (tested with PostgreSQL 18.1 `pgbench`)
- Python 3 with `psycopg2`
- Release binaries for each system you want to compare:
  - ghostpepper: `cargo build --release --features datafusion`
  - PgDog: `cargo build --release --bin pgdog`
  - Citus: PostgreSQL 14 with the `citus` extension installed (`citus.shard_count = 3`)

## Running the 4-way comparison

```bash
python3 proof/bench/compare.py \
  --pg-bin /path/to/postgresql@14/bin \
  --citus-pg-bin /path/to/postgresql@14-with-citus/bin \
  --citus-lib-dir /path/to/postgresql@14-with-citus/lib/postgresql@14 \
  --pgcat-bin ./target/release/pgcat \
  --pgdog-bin /path/to/pgdog \
  --pgbench-bin /opt/homebrew/bin/pgbench \
  --scale 100000 \
  --workers 8 \
  --clients 1,8,32,64 \
  --protocols simple,prepared \
  --duration 15 \
  --warmup 5 \
  --reps 3 \
  --out proof/bench/results/compare_4way
```

Methodology and settings applied uniformly across systems:

- `fsync = on`, `synchronous_commit = on`
- `shared_buffers = 256MB`, `work_mem = 16MB`, `effective_cache_size = 1GB`
- `max_connections = 300`, `max_prepared_transactions = 400`
- `--encoding=UTF8 --locale=C`
- Both proxies (`ghostpepper` and `pgdog`) run with the same explicit worker thread count (`--workers 8`, `worker_threads = 8` / `workers = 8`) and connection pool size (`64` per shard)
- 3 shards / 3 Citus workers (`citus.shard_count = 3`; Citus 11+ automatically uses 2PC for multi-shard writes inside a transaction block)
- `ANALYZE` and `CHECKPOINT` run after data load on every node before benchmarking
- The load generator (`pgbench`) shares the same host over loopback (`127.0.0.1`)
- Correctness is enforced: all 4 read workloads are checked against deterministic ground truth before running, and every `keyed_write` and `cross_shard_tx` run verifies `sum(balance)` and updated row deltas directly on the underlying storage nodes; any mismatch marks that cell `ERR` instead of reporting numbers.

## Running the slow-path suite

```bash
python3 proof/bench/load.py --pg-port 5470 --prefix bench --rows 600000
PGCAT_BINARY=./target/release/pgcat python3 proof/bench/slowpath.py --pg-port 5470 --prefix bench --pgcat-port 6640
```
