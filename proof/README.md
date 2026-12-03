# Sharded Benchmark Results

Release-build measurements of ghostpepper (`pgcat`) against unsharded PostgreSQL 14, PgDog, and Citus on identical hardware and durable PostgreSQL 14 settings. Every number below comes from raw files in `proof/bench/results/2026-12-03/`.

## Environment and Method

- Machine: Apple M4 Pro (14 cores, 48.0 GB RAM), macOS Darwin 26.7.3 (arm64)
- ghostpepper binary: release build from `c77636a` + uncommitted tree (`sha256` prefix `0e27392bad976ead`, `pgcat 1.3.0`, `worker_threads = 8`, `pool_size = 64`)
- PgDog binary: `PgDog v0589e96` release build (`workers = 8`, `default_pool_size = 64`)
- Citus: `Citus 12.1.5` on PostgreSQL 14.24 (1 coordinator + 3 workers, `citus.shard_count = 3`; Citus 11+ automatically uses 2PC for multi-shard transaction blocks)
- PostgreSQL: `14.24 (Homebrew)` on every node (`--pg-bin` and `--citus-pg-bin` both 14.24), identical settings: `fsync = on`, `synchronous_commit = on`, `shared_buffers = 256MB`, `work_mem = 16MB`, `effective_cache_size = 1GB`, `max_connections = 300`, `max_prepared_transactions = 400`, `checkpoint_timeout = 15min`, `max_wal_size = 2GB`, `--encoding=UTF8 --locale=C`
- Load generator: `pgbench (PostgreSQL) 18.1`, one system running at a time, `ANALYZE` and `CHECKPOINT` after each load
- Correctness: all read workloads are checked against deterministic ground truth before timing; write workloads (`keyed_write`, `cross_shard_tx`) verify `sum(balance)` and per-account deltas directly on the storage nodes after every run, marking mismatches as `ERR`
- File descriptor limit note: the initial 4-way run hit macOS's default `RLIMIT_NOFILE = 256` on ghostpepper at `c=64` (64 client + 3x64 shard sockets = 256 FDs). `compare.py` was updated to raise `RLIMIT_NOFILE` to 4096 and ghostpepper was re-run immediately after (`compare_ghostpepper_nofile4096.json`, merged into `compare_4way.json`).
- Load averages (`uptime`, 1m / 5m / 15m, from `load_averages.txt`):
  - Part 2 slow-path: `3.80 5.55 7.84` before, `4.39 5.48 7.69` after
  - Focused latency: `4.31 5.41 7.62` before, `4.53 5.43 7.62` after
  - 4-way suite: `4.30 5.33 7.54` before, `33.54 44.06 37.45` after
  - ghostpepper `NOFILE=4096` re-run: `11.57 34.67 34.46` before, `22.02 41.68 38.73` after
  - `cross_shard_tx` quiet rerun, 4 systems: `4.45 15.35 23.42` before, `27.45 16.67 16.12` after
  - `cross_shard_tx` quiet rerun, ghostpepper only, prepared first: `5.70 11.80 14.24` before, `12.46 11.53 13.37` after
  - The "after" values mostly measure the benchmark itself (up to 64 `pgbench` clients plus proxy plus 3–4 Postgres instances on 14 cores). The machine was not otherwise idle: a desktop session ran throughout, and other work during the first 4-way run cannot be ruled out.

Single-machine caveat: `pgbench`, the proxy or coordinator, and all PostgreSQL instances share the same 14 cores over loopback (`127.0.0.1`). Absolute throughput is lower than on dedicated hosts, proxy/coordinator overhead is overstated relative to a real network because loopback RTT is ~0.03–0.05 ms (so every microsecond of proxy parsing/routing shows up directly in latency and TPS), and the parallel speedup of 3 shards over unsharded PostgreSQL is understated because all 3 shards contend with the proxy and clients for the same 14 cores. In `cross_shard_tx`, each client (`:client_id % 64`) updates its own disjoint `(src, dst)` cross-shard pair, isolating 2PC coordinator cost from row-lock contention.

## Where ghostpepper loses

- Unsharded PostgreSQL 14 beats ghostpepper (and PgDog and Citus) on all single-shard OLTP workloads (`point_lookup`, `keyed_write`, `keyed_join`) and `cross_shard_tx` because there is no proxy hop and no 2PC: e.g., at `c=32` prepared, Postgres reaches `137,278` TPS on `point_lookup` vs ghostpepper `70,950`, `104,448` vs `61,596` on `keyed_write`, `131,452` vs `67,547` on `keyed_join`, and `34,183` vs `5,993` (`8,796` simple) on `cross_shard_tx`.
- PgDog beats ghostpepper on single-shard latency and low-concurrency throughput (`c=1` and `c=8`): e.g., `point_lookup` simple `c=1` `16,497` vs `12,506` TPS (`0.06` vs `0.08 ms` p50); `keyed_write` simple `c=1` `12,263` vs `8,509` TPS; `keyed_join` simple `c=1` `11,696` vs `6,336` TPS. At `c=32–64`, PgDog still edges ghostpepper by 1–2% on `point_lookup`, 2–16% on `keyed_join`, and 1–4% on `all_shard_agg` and `all_shard_join` (while ghostpepper beats PgDog on `keyed_write` prepared at `c=32–64`, and on `cross_shard_tx`, where PgDog's numbers are probably distorted by this machine: see the note at that table).
- Citus beats ghostpepper on `cross_shard_tx` throughput at every client count in the first run (`2,010` vs `1,511` simple `c=1`; `9,352` vs `8,796` simple `c=32`; `9,408` vs `5,993` prepared `c=32`; `8,906` vs `6,902` prepared `c=64`), though ghostpepper has lower p99 latency on `simple` at `c=32–64` (`4.20` / `8.38 ms` vs Citus `8.92` / `28.36 ms`). Citus also beats ghostpepper on `keyed_write` at `c=1`, `c=8` prepared, and `c=64` simple, and on `keyed_join` simple at `c=1` and `c=8`. In the quiet rerun below Citus still had the higher best repetition in every cell and the higher median in 5 of 8, but its repetitions spread widely (e.g. simple `c=32` `[4,987..9,417]`), and ghostpepper had the higher median in the other 3.
- Prepared `cross_shard_tx` on ghostpepper showed a long tail in the first run (`5,993` TPS / `45.02 ms` p99 at `c=32` prepared vs `8,796` TPS / `4.20 ms` p99 simple). It did not reproduce: in two quiet reruns prepared is within 1–4% of simple at `c=32–64` with the same p99 (`8,577` / `4.20 ms` vs `8,937` / `4.28 ms`). The first-run tail is treated as noise from other work on the machine, not a property of the code. Both sets of numbers are kept; see the rerun table under `cross_shard_tx`.
- `keyed_write` simple at `c=64` had high run-to-run spread (`42,509` median, `[8,829..62,683]`) during WAL/checkpoint pressure; PgDog showed a similar spread (`[27,597..66,783]`).
- Part 2 (`slowpath_release.json`): `GROUP BY sharding key` misses the 2x target (`0.3 ms` vs `0.1 ms` reference; `3.48x` simple, `2.86x` extended) because a 0.1 ms index-only query is dominated by proxy parse/fan-out overhead. `ungrouped count(DISTINCT)` (`1.36x`) and `spill past scatter_memory_limit` (`1.71x` / `1.70x`) stay under 2x but are slower than unsharded Postgres.

## Part 2: All-Shard Query Shapes on 600k Rows

Source: `proof/bench/results/2026-12-03/slowpath_release.json` (median of 20 runs per query after 2 warmups, 600,000 `customers`, 1,200,000 `orders`, 3 shards vs unsharded reference; spill case uses `scatter_memory_limit = 4 MiB`). 11 of 12 target shapes meet <= 2x on both protocols.

| Query | Simple Ref / GP (ms) | Simple Ratio | Extended Ref / GP (ms) | Extended Ratio | <= 2x |
|---|---:|---:|---:|---:|:---:|
| `avg by group` | 24.3 / 11.9 | 0.49x | 18.8 / 12.1 | 0.64x | yes |
| `HAVING` | 20.4 / 11.1 | 0.55x | 17.7 / 11.3 | 0.63x | yes |
| `DISTINCT` | 38.1 / 10.3 | 0.27x | 37.2 / 10.5 | 0.28x | yes |
| `grouped count(DISTINCT)` | 111.2 / 75.4 | 0.68x | 112.1 / 76.1 | 0.68x | yes |
| `ungrouped count(DISTINCT)` | 51.5 / 69.8 | 1.36x | 52.2 / 70.8 | 1.36x | yes |
| `top-N by aggregate` | 17.5 / 11.2 | 0.64x | 17.2 / 11.1 | 0.65x | yes |
| `ORDER BY expression` | 15.4 / 9.6 | 0.62x | 15.4 / 9.9 | 0.65x | yes |
| `IN subquery on key` | 61.5 / 25.2 | 0.41x | 62.7 / 25.1 | 0.40x | yes |
| `EXISTS subquery on key` | 62.5 / 25.1 | 0.40x | 62.3 / 25.6 | 0.41x | yes |
| `GROUP BY sharding key` | 0.1 / 0.3 | 3.48x | 0.1 / 0.3 | 2.86x | no |
| `ORDER BY text COLLATE "C"` | 18.9 / 11.6 | 0.61x | 19.0 / 11.2 | 0.59x | yes |
| `spill past scatter_memory_limit` | 152.0 / 260.0 | 1.71x | 151.8 / 258.7 | 1.70x | yes |
| `ctrl: count/sum by group` | 20.0 / 11.9 | 0.59x | 19.8 / 11.7 | 0.59x | yes |
| `ctrl: ORDER BY col LIMIT` | 14.1 / 9.6 | 0.68x | 13.9 / 9.2 | 0.66x | yes |

## 4-Way Comparison: ghostpepper vs Postgres vs PgDog vs Citus

Source: `proof/bench/results/2026-12-03/compare_4way.json` and `compare_4way.md` (100,000 `accounts`, 300,000 `orders`, 2s warmup, 5s measured, median of 3 reps; cells show median TPS and `(p50/p99 ms)`; full `[min..max]` spreads and p95 are in `compare_4way.md`).

### point_lookup

| Proto | Clients | postgres | ghostpepper | PgDog | Citus |
|---|---:|---:|---:|---:|---:|
| simple | 1 | 31,155 (0.03/0.06) | 12,506 (0.08/0.12) | 16,497 (0.06/0.10) | 11,672 (0.08/0.13) |
| simple | 8 | 117,391 (0.07/0.10) | 52,545 (0.15/0.22) | 59,575 (0.13/0.19) | 53,018 (0.15/0.19) |
| simple | 32 | 130,636 (0.24/0.30) | 68,453 (0.46/0.61) | 70,404 (0.45/0.56) | 58,997 (0.52/0.64) |
| simple | 64 | 130,801 (0.48/0.58) | 68,737 (0.93/1.09) | 70,174 (0.91/1.06) | 56,384 (1.05/2.08) |
| prepared | 1 | 38,868 (0.03/0.04) | 17,166 (0.06/0.08) | 19,568 (0.05/0.09) | 12,030 (0.08/0.11) |
| prepared | 8 | 131,214 (0.06/0.09) | 61,375 (0.13/0.18) | 62,440 (0.13/0.18) | 54,888 (0.14/0.19) |
| prepared | 32 | 137,278 (0.23/0.30) | 70,950 (0.45/0.55) | 71,740 (0.44/0.56) | 59,083 (0.52/0.63) |
| prepared | 64 | 136,249 (0.46/0.58) | 70,486 (0.90/1.06) | 71,268 (0.88/1.07) | 56,986 (1.04/2.13) |

### keyed_write

| Proto | Clients | postgres | ghostpepper | PgDog | Citus |
|---|---:|---:|---:|---:|---:|
| simple | 1 | 18,029 (0.05/0.08) | 8,509 (0.12/0.17) | 12,263 (0.08/0.13) | 9,093 (0.10/0.18) |
| simple | 8 | 73,214 (0.11/0.16) | 44,760 (0.17/0.25) | 51,117 (0.15/0.23) | 43,155 (0.17/0.31) |
| simple | 32 | 101,602 (0.28/1.29) | 63,748 (0.49/0.72) | 65,824 (0.47/0.67) | 46,405 (0.38/5.31) |
| simple | 64 | 97,182 (0.47/4.12) | 42,509 (0.98/8.48) | 51,111 (0.95/8.15) | 48,601 (0.59/10.73) |
| prepared | 1 | 20,186 (0.05/0.08) | 8,881 (0.08/0.20) | 13,564 (0.07/0.11) | 9,699 (0.10/0.16) |
| prepared | 8 | 79,735 (0.10/0.15) | 32,780 (0.16/0.33) | 38,393 (0.15/0.27) | 43,259 (0.17/0.31) |
| prepared | 32 | 104,448 (0.28/0.95) | 61,596 (0.49/0.75) | 51,624 (0.46/0.91) | 47,304 (0.40/4.02) |
| prepared | 64 | 103,113 (0.54/2.62) | 65,546 (0.96/1.20) | 51,927 (0.93/8.21) | 45,049 (0.45/16.78) |

### all_shard_agg

| Proto | Clients | postgres | ghostpepper | PgDog | Citus |
|---|---:|---:|---:|---:|---:|
| simple | 1 | 70.4 (14.02/15.80) | 123.1 (7.98/10.23) | 130.6 (7.64/8.25) | 130.3 (7.64/7.98) |
| simple | 8 | 369.7 (20.76/36.36) | 450.5 (16.26/43.27) | 460.1 (16.45/35.69) | 361.5 (20.31/55.89) |
| simple | 32 | 394.8 (63.11/215.36) | 446.2 (63.63/184.66) | 457.9 (63.69/186.93) | 384.1 (75.06/256.06) |
| simple | 64 | 408.0 (140.91/391.29) | 448.2 (136.01/322.81) | 463.9 (132.17/323.09) | 376.7 (157.52/519.84) |
| prepared | 1 | 70.9 (13.93/15.47) | 125.4 (7.92/9.31) | 130.7 (7.63/8.59) | 130.5 (7.61/8.06) |
| prepared | 8 | 383.1 (20.05/35.06) | 472.3 (15.24/46.04) | 485.0 (15.39/35.25) | 449.1 (16.66/41.11) |
| prepared | 32 | 413.8 (59.73/200.02) | 466.9 (61.41/182.32) | 470.1 (60.22/189.71) | 426.8 (64.59/230.12) |
| prepared | 64 | 428.2 (129.63/371.98) | 460.7 (129.04/320.88) | 477.9 (126.34/311.12) | 404.7 (146.46/590.99) |

### keyed_join

| Proto | Clients | postgres | ghostpepper | PgDog | Citus |
|---|---:|---:|---:|---:|---:|
| simple | 1 | 19,699 (0.05/0.08) | 6,336 (0.15/0.24) | 11,696 (0.08/0.15) | 6,807 (0.14/0.26) |
| simple | 8 | 96,174 (0.08/0.12) | 35,414 (0.22/0.33) | 51,853 (0.15/0.21) | 37,325 (0.21/0.31) |
| simple | 32 | 127,150 (0.24/0.45) | 58,680 (0.52/1.02) | 68,209 (0.46/0.59) | 44,714 (0.30/4.10) |
| simple | 64 | 133,443 (0.42/1.93) | 59,918 (0.98/2.70) | 68,371 (0.93/1.12) | 40,266 (0.37/33.33) |
| prepared | 1 | 31,208 (0.03/0.05) | 12,811 (0.07/0.14) | 16,918 (0.06/0.10) | 7,533 (0.13/0.17) |
| prepared | 8 | 120,014 (0.07/0.09) | 56,959 (0.14/0.20) | 60,352 (0.13/0.19) | 39,421 (0.20/0.27) |
| prepared | 32 | 131,452 (0.24/0.30) | 67,547 (0.47/0.58) | 70,646 (0.45/0.56) | 49,861 (0.31/4.92) |
| prepared | 64 | 130,740 (0.48/0.58) | 68,358 (0.93/1.09) | 70,072 (0.90/1.07) | 43,712 (0.68/9.91) |

### all_shard_join

| Proto | Clients | postgres | ghostpepper | PgDog | Citus |
|---|---:|---:|---:|---:|---:|
| simple | 1 | 30.7 (32.40/35.13) | 67.2 (14.74/17.02) | 69.7 (14.27/16.89) | 66.8 (14.89/15.54) |
| simple | 8 | 138.2 (55.06/106.14) | 234.4 (31.75/85.74) | 242.3 (31.98/53.38) | 210.3 (36.73/67.55) |
| simple | 32 | 153.5 (166.58/448.85) | 229.8 (131.76/315.19) | 233.8 (137.14/243.48) | 199.7 (155.29/330.87) |
| simple | 64 | 158.7 (433.41/674.67) | 231.8 (273.43/440.88) | 234.4 (268.79/443.27) | 194.9 (314.01/752.42) |
| prepared | 1 | 30.6 (32.56/35.68) | 67.9 (14.58/17.19) | 70.8 (14.12/14.77) | 66.8 (14.83/16.71) |
| prepared | 8 | 138.9 (55.00/110.93) | 246.8 (30.27/68.72) | 252.3 (30.96/51.48) | 221.4 (34.76/63.98) |
| prepared | 32 | 150.4 (175.94/470.03) | 240.1 (126.85/291.81) | 241.8 (131.82/227.99) | 216.5 (144.33/312.72) |
| prepared | 64 | 159.2 (423.71/659.76) | 231.9 (269.66/465.11) | 241.3 (258.32/449.15) | 204.9 (295.15/736.79) |

### cross_shard_tx

Read the PgDog column with care. PgDog keeps its own two-phase-commit log (`two_phase_commit_wal_dir`), and its flat ~10 ms per transaction at 1 client looks like a full disk flush of that log on every commit. PostgreSQL on macOS does not force a full flush by default (`wal_sync_method = open_datasync`), so ghostpepper, Citus and unsharded Postgres do not pay that cost here. This was not verified in PgDog's source, and PgDog was not tuned. On Linux the gap is likely much smaller: do not quote ghostpepper's lead over PgDog on this workload from this machine.

| Proto | Clients | postgres | ghostpepper | PgDog | Citus |
|---|---:|---:|---:|---:|---:|
| simple | 1 | 8,581 (0.11/0.24) | 1,511 (0.67/0.93) | 100.8 (9.72/15.37) | 2,010 (0.50/0.74) |
| simple | 8 | 30,795 (0.25/0.38) | 7,119 (1.11/1.37) | 335.9 (23.50/36.23) | 8,858 (0.87/1.19) |
| simple | 32 | 33,739 (0.91/1.24) | 8,796 (3.61/4.20) | 1,195 (26.35/43.41) | 9,352 (3.12/8.92) |
| simple | 64 | 34,589 (1.80/2.35) | 8,713 (7.32/8.38) | 2,535 (25.06/34.35) | 8,881 (5.53/28.36) |
| prepared | 1 | 9,965 (0.10/0.21) | 1,379 (0.66/3.50) | 101.4 (9.68/15.17) | 2,087 (0.46/0.72) |
| prepared | 8 | 31,077 (0.25/0.39) | 5,130 (1.15/8.26) | 333.1 (23.31/36.70) | 9,126 (0.85/1.13) |
| prepared | 32 | 34,183 (0.89/1.24) | 5,993 (3.86/45.02) | 1,144 (27.50/42.77) | 9,408 (3.19/6.92) |
| prepared | 64 | 35,114 (1.76/2.41) | 6,902 (7.47/40.20) | 3,851 (15.43/33.86) | 8,906 (5.33/30.65) |

#### cross_shard_tx, quiet rerun

Why: the first run showed a long tail on ghostpepper's prepared cells only. Hypotheses checked on the same binary: repeated re-prepare on server connections (refuted: 14 `Parse` for 2,500 `Execute` in the shard log), a missing flush stall (no ~40 ms mode in per-transaction logs), pool waits (not seen). The whole workload was then rerun for all four systems with nothing else started on the machine, a longer window (3 s warmup, 10 s measured, 3 reps), and once more for ghostpepper with the protocol order swapped.

Source: `cross_shard_tx_quiet.json` / `.md` (cells: median TPS `[min..max]` `(p50/p99 ms)`).

| Proto | Clients | postgres | ghostpepper | PgDog | Citus |
|---|---:|---:|---:|---:|---:|
| simple | 1 | 8,673 [8,556..8,799] (0.11/0.21) | 1,708 [1,560..1,802] (0.58/0.88) | 93.6 [93.3..94.2] (10.15/17.56) | 1,905 [1,315..2,030] (0.47/0.77) |
| simple | 8 | 30,368 [30,327..30,433] (0.26/0.34) | 7,421 [7,383..7,434] (1.06/1.33) | 311.5 [210.1..341.2] (22.91/57.74) | 9,113 [9,080..9,120] (0.86/1.13) |
| simple | 32 | 35,011 [34,982..35,136] (0.89/1.13) | 8,937 [8,878..8,957] (3.55/4.28) | 1,539 [1,289..1,886] (19.04/34.12) | 6,690 [4,987..9,417] (3.21/32.23) |
| simple | 64 | 34,695 [34,600..34,700] (1.80/2.21) | 8,795 [8,756..8,862] (7.23/8.50) | 4,050 [3,381..4,612] (15.24/28.65) | 9,085 [7,080..9,114] (5.31/31.05) |
| prepared | 1 | 10,051 [9,893..10,410] (0.10/0.16) | 1,685 [1,594..1,691] (0.57/0.91) | 101.5 [99.7..102.6] (9.79/14.44) | 1,739 [1,655..1,925] (0.42/7.03) |
| prepared | 8 | 31,331 [31,280..31,360] (0.25/0.34) | 7,182 [6,859..7,259] (1.10/1.40) | 374.7 [351.1..419.0] (20.80/33.69) | 5,277 [4,499..9,113] (0.86/16.17) |
| prepared | 32 | 36,244 [36,080..36,254] (0.85/1.14) | 8,577 [8,487..8,592] (3.71/4.20) | 1,245 [1,218..1,615] (25.79/36.77) | 9,452 [9,409..9,489] (3.20/7.51) |
| prepared | 64 | 35,717 [35,536..35,842] (1.74/2.23) | 8,519 [8,471..8,538] (7.46/8.59) | 2,254 [2,207..2,440] (27.52/48.00) | 6,437 [5,250..9,105] (5.96/64.27) |

ghostpepper only, prepared measured before simple (`cross_shard_tx_quiet_prepared_first.json`): prepared `1,895` / `7,564` / `8,633` / `8,550` TPS at `c=1/8/32/64` (p99 `0.78` / `1.30` / `4.24` / `8.34 ms`); simple `1,471` / `7,154` / `8,753` / `8,812` TPS (p99 `1.01` / `1.37` / `4.32` / `8.24 ms`).

Reading: on ghostpepper the two protocols are equal within noise, and the tail is gone. Stalls of the same size now show up in some Citus repetitions instead, so they belong to the machine (short runs with `fsync = on` on a shared laptop), not to one system. Medians of three short repetitions move a lot when one repetition is hit; compare the `[min..max]` ranges before quoting any cell on this page.

## Focused Latency Measurements

Source: `proof/bench/results/2026-12-03/extra_latency.json` (10,000 `accounts`, 30,000 `orders`, 3 shards, 20 warmups).

### Cross-shard 2PC COMMIT vs single-shard COMMIT (500 runs)

| Protocol | Path | COMMIT p50 (ms) | COMMIT p95 (ms) | COMMIT p99 (ms) | Full tx p50 (ms) | Full tx p99 (ms) |
|---|---|---:|---:|---:|---:|---:|
| simple | single-shard | 0.073 | 0.167 | 0.347 | 0.256 | 0.594 |
| simple | cross-shard 2PC | 0.345 | 0.707 | 0.888 | 0.563 | 1.132 |
| prepared | single-shard | 0.068 | 0.179 | 0.285 | 0.209 | 0.451 |
| prepared | cross-shard 2PC | 0.385 | 0.740 | 0.990 | 0.570 | 1.187 |

### Simple-protocol all-shard describe overhead (200 runs)

| Query | Simple p50 (ms) | Prepared p50 (ms) | Simple - Prepared (ms) | Simple p99 (ms) | Prepared p99 (ms) |
|---|---:|---:|---:|---:|---:|
| `SELECT count(*) FROM orders` | 0.355 | 0.318 | +0.037 | 0.526 | 0.461 |
| `SELECT status, count(*), sum(amount) FROM orders GROUP BY status` | 1.084 | 0.981 | +0.103 | 1.346 | 1.228 |

## Exact Commands

```bash
# Part 2 slow-path (600k rows, 3 shards, release build, 20 runs)
proof/bench/slowpath.py \
  --pgcat-binary ~/pgcat-wt/release/pgcat-r2 \
  --port 5470 --prefix bench --pgcat-port 6640 \
  --warmup 2 --runs 20 --repo-dir ~/pgcat --build-profile release \
  --json proof/bench/results/2026-12-03/slowpath_release.json

# Focused latency (2PC COMMIT + simple-protocol describe overhead)
proof/bench/extra_latency.py \
  --pg-bin ~/pgcat-wt/pgroot/Cellar/postgresql@14/14.24_1/bin \
  --pg-lib-dir /opt/homebrew/opt/postgresql@14/lib/postgresql@14:/opt/homebrew/lib \
  --pgcat-bin ~/pgcat-wt/release/pgcat-r2 \
  --base-pg-port 5480 --pgcat-port 6660 --scale 10000 --workers 8 \
  --commit-runs 500 --agg-runs 200 --warmup 20 --work-dir /tmp/pgcat_extra_run \
  --repo-dir ~/pgcat --build-profile release \
  --out proof/bench/results/2026-12-03/extra_latency.json

# 4-way comparison (postgres, ghostpepper, pgdog, citus)
proof/bench/compare.py \
  --pg-bin ~/pgcat-wt/pgroot/Cellar/postgresql@14/14.24_1/bin \
  --pg-lib-dir /opt/homebrew/opt/postgresql@14/lib/postgresql@14:/opt/homebrew/lib \
  --citus-pg-bin ~/pgcat-wt/opt/pg14-citus/Cellar/postgresql@14/14.24_1/bin \
  --citus-lib-dir ~/pgcat-wt/opt/pg14-citus/lib/postgresql@14:/opt/homebrew/opt/postgresql@14/lib/postgresql@14:/opt/homebrew/lib \
  --pgcat-bin ~/pgcat-wt/release/pgcat-r2 \
  --pgdog-bin ~/pgcat-wt/opt/bin/pgdog \
  --pgbench-bin /opt/homebrew/bin/pgbench \
  --work-dir /tmp/pgcat_4way_final --scale 100000 --workers 8 \
  --clients 1,8,32,64 --protocols simple,prepared \
  --warmup 2 --duration 5 --reps 3 \
  --repo-dir ~/pgcat --build-profile release \
  --out proof/bench/results/2026-12-03/compare_4way

# cross_shard_tx quiet rerun: same flags as above, except
#   --workloads cross_shard_tx --warmup 3 --duration 10 --work-dir /tmp/pgcat_xshard_quiet
#   --out proof/bench/results/2026-12-03/cross_shard_tx_quiet
# and for ghostpepper with the protocol order swapped, additionally
#   --systems ghostpepper --protocols prepared,simple
#   --out proof/bench/results/2026-12-03/cross_shard_tx_quiet_prepared_first
```
