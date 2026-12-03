# 4-Way Benchmark Results

- Date (UTC): 2026-12-03T14:08:55Z
- Tree: `c77636a` (uncommitted tree), profile=`release`
- Machine: Apple M4 Pro (14 cores, 48.0 GB RAM), Darwin 26.7.3 (arm64)
- PostgreSQL (--pg-bin): postgres (PostgreSQL) 14.24 (Homebrew)
- PostgreSQL (--citus-pg-bin): postgres (PostgreSQL) 14.24 (Homebrew)
- pgbench: pgbench (PostgreSQL) 18.1
- ghostpepper: pgcat 1.3.0 (worker_threads=8)
- PgDog: PgDog v0589e96 (workers=8)
- Citus: n/a
- Dataset: 100000 accounts, 300000 orders (3 shards/workers each; fsync=on, shared_buffers=256MB)
- Run: 3s warmup, 10s measured, 3 rep(s) (pgbench on same host)

## cross_shard_tx (prepared)

| Clients | ghostpepper TPS (p50/p95/p99 ms) |
|---:|---:|
| 1 | 1,895.2 [1,823.8..1,927.0] (0.51/0.63/0.78) |
| 8 | 7,564.4 [7,455.2..7,566.4] (1.04/1.20/1.30) |
| 32 | 8,632.8 [8,510.9..8,657.3] (3.69/4.00/4.24) |
| 64 | 8,549.7 [8,507.9..8,581.7] (7.45/7.94/8.34) |

## cross_shard_tx (simple)

| Clients | ghostpepper TPS (p50/p95/p99 ms) |
|---:|---:|
| 1 | 1,471.2 [1,455.0..1,555.6] (0.65/0.87/1.01) |
| 8 | 7,153.9 [7,137.6..7,163.1] (1.10/1.27/1.37) |
| 32 | 8,753.1 [8,548.5..8,773.8] (3.63/4.02/4.32) |
| 64 | 8,811.9 [8,807.6..8,821.9] (7.24/7.81/8.24) |

