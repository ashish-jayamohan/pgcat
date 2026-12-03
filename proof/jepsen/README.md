# Bank test of pgcat's two-phase commit, with faults

A bank's money is spread over 3 shards. Clients move money between accounts on
two different shards through pgcat, while a nemesis kills pgcat, kills a shard,
or cuts the network between pgcat and a shard. When it's over, a checker looks
at what every client was told and what the shards really hold.

## Setup

Python with `psycopg` and `psutil`, everything else from the standard library.
You also need the Postgres server binaries (`initdb`, `pg_ctl`, `postgres`),
found through `PG_BIN` or `PATH`. Each shard runs in its own Postgres cluster,
made here with `initdb`, with fsync on. pgcat is the binary given with
`--pgcat` (default: `PGCAT_BINARY`). It is copied into the run's data directory
at the start, so a rebuild during a run can't swap it out. Its path, size,
build time and SHA-256 go in `meta.json`.

```sh
export PG_BIN=/path/to/postgresql/bin          # if pg_ctl isn't on PATH
export PG_LIB=/path/to/postgresql/lib          # for final.sh, if Postgres needs DYLD_FALLBACK_LIBRARY_PATH
cd proof/jepsen
```

pgcat runs with `default_shard = "all"`, transaction mode,
`two_phase_commit = true` and no plugins. The pool is `bank`, the user `bank`,
with 20 server connections per shard. Its config ends up in
`results/<run>/pgcat.toml`.

## Commands

```sh
./final.sh ~/pgcat/target/release/pgcat [label]   # the 5 final runs, 10 min each, into results/<mode>-<date>[-label]/
python run.py --pgcat ~/pgcat/target/release/pgcat --schedule none --seconds 60 --out results/smoke-none
python check.py results/proxy-600s        # check a run again; run.py does it already
python test_check.py                      # the checker finds what it should
python repro_startup_routing.py 10        # bug 1 below
cd ../../tests/python && pytest -q test_sharded_crash_recovery.py -k deciding_shards_postgres_killed   # bug 2, as a test
```

Other options of `run.py`: `--writers 8 --readers 2 --accounts 60
--balance 1000 --seed 1 --settle 30`. Ports start at `--port 6600` (pgcat), then
+10..+12 for the forwarders and +20..+22 for their control ports. Postgres uses
`--pg-port 5460` to +2. Data goes in `--data /tmp/pgcat-jepsen` and is wiped at
the start of each run.

## What a run does

- `run.py` sets up 3 shards with `accounts(account_id, balance)` and
  `ledger(account_id, transfer_id, amount)`. It loads 60 accounts of 1,000
  each, directly onto the shard each account hashes to, so the total is
  60,000.
- Each writer loops: `BEGIN`, then for each of the two accounts (on two
  different shards) an `UPDATE` of its balance and an `INSERT` of a ledger row
  with the transfer's id, then `COMMIT`. It records when it started, when it
  finished, and the outcome. `ok` means COMMIT succeeded. `fail` means an
  error came before COMMIT. `unknown` means the error came during COMMIT.
- Each reader loops on `SELECT sum(balance) FROM accounts` through pgcat.
- With `--protocol extended`, every statement is prepared (psycopg,
  `prepare_threshold=0`). The exceptions are `BEGIN`, `COMMIT` and `ROLLBACK`,
  which go as simple queries. With `--protocol extended-all`, those three are
  prepared too. The build these results come from keeps a transaction begun
  over the extended protocol on one shard (CONFIG.md, "A transaction begun
  otherwise"). On it, every `extended-all` transfer fails with `0A000
  statement is for another shard than the server this client holds`, as
  documented. A fix that lets it span shards is in progress.
- The nemesis waits 5–25 s, runs a random fault from the schedule, holds it
  1–6 s, heals, and repeats.
- `forwarder.py` is a TCP forwarder between pgcat and each shard. On command
  it can stop passing bytes in both directions while keeping connections
  open (blackhole), close every connection (drop), or heal.
- An "in commit" fault waits for the next `PREPARE TRANSACTION`, `COMMIT` or
  `COMMIT PREPARED` sent to a shard. It lets that statement through to the
  shard, then cuts before the reply gets back. The match is on the whole
  statement, so `COMMIT` doesn't match `COMMIT PREPARED`. The fault record
  keeps the message it fired on (`matched`).

| Schedule | Faults |
|---|---|
| `proxy` | `kill_proxy` (kill -9 of pgcat, then start it again), `kill_proxy_in_commit` |
| `shard` | `kill_shard` (kill -9 of a shard's postmaster and backends, then start it again), `kill_shard_in_commit`, `kill_decider_in_commit` (the shard that decides dies after another shard has prepared) |
| `partition` | `blackhole`, `blackhole_then_drop`, `drop`, `blackhole_in_commit`, `drop_in_commit` |
| `mixed` | all of the above |

At the end, the nemesis heals everything, waits `--settle` seconds (pgcat ends
leftover prepared transactions every 10 s), and reads every shard directly.

## What the checker checks

A run is VALID only if all of these hold:

1. The total is still 60,000, both on the shards and when read through pgcat.
2. No shard has a prepared transaction left. Rows left in
   `public.pgcat_decisions` are expected: pgcat deletes a decision after a
   normal commit, but keeps the ones recovery used. `summary.json` counts them
   per shard (`decision_rows_left_by_shard`).
3. Every ledger row is on its account's shard, and every balance equals the
   opening balance plus that account's ledger rows.
4. Every transfer's ledger rows match its outcome. `ok` has both rows,
   `fail` has neither, and `unknown` has both or neither. A row whose amount
   isn't the transfer's is its own anomaly. `acknowledged_lost` counts the
   `ok` transfers that are not on both shards.
5. No `UPDATE` changed a number of rows other than 1. Each misrouted transfer
   is counted.
6. No read missed a shard. That means no read's total is off by more than a
   tenth of the bank (6,000). A transfer seen on one shard only moves the total
   by 50 at most; a read that skipped a shard is off by about 20,000.

`startup_routing` in `summary.json` counts transfers and reads within 2 s after
each pgcat start, and how many of them were misrouted or partial.

VALID says nothing about reads that are off by a little: those are measured,
not checked. pgcat has no snapshot across shards. A read sees each shard at a
slightly different moment, and a transfer is committed on one shard before the
other (between the decider's COMMIT and the other shard's COMMIT PREPARED). So a
read can see one side of a transfer without the other.

"Reads off" means:

- A read is one `SELECT sum(balance) FROM accounts` through pgcat that
  returned a value.
- A read is off if its total isn't 60,000. "Off by" is |total − 60,000|.
- A read is "around faults" if it overlaps the time from a fault's start until
  12 s after it healed. Otherwise it's "quiet".
- `summary.json` gives, for each group, the number of reads, how many were
  off (count and percent), and the min, median, mean and max of "off by".

## Results

### Final runs

Binary: `pgcat-r2`, a release build of main at c77636a plus uncommitted
changes, built 2026-12-03 03:16, SHA-256 `0e27392bad976ead…` (in full in
each `meta.json`). It is the final tree: it adds the later two-phase commit
fixes to what `pgcat-r1` had. Run on 2026-12-03, 03:17–04:22, with
`./final.sh ~/pgcat-wt/release/pgcat-r2 r2`: same modes and seeds as the
`pgcat-r1` runs below, 10 minutes each, 8 writers, 2 readers, 60 accounts,
30 s settle. Tests were running on the same machine for the first half hour
(load average about 15–27 until 03:45, then about 4–10), which affects only
timing.

Results: `results/<mode>-2026-12-03-r2/` (`summary.json`, `meta.json`,
`history.jsonl.xz`).

| Mode | Binary | Verdict | Total preserved | Prepared left | Acknowledged writes lost | Partial reads | Transfers ok / fail / unknown (unknown: both, neither) | Faults |
|---|---|---|---|---|---|---|---|---|
| proxy | `pgcat-r2` `0e27392b…` | VALID | yes | 0 | 0 | 0 of 2,209,490 (0%) | 949,683 / 162 / 126 (52, 74) | 36 |
| shard | `pgcat-r2` `0e27392b…` | VALID | yes | 0 | 0 | 0 of 2,519,074 (0%) | 759,020 / 933 / 76 (9, 67) | 34 |
| partition | `pgcat-r2` `0e27392b…` | VALID | yes | 0 | 0 | 0 of 2,711,355 (0%) | 965,006 / 149 / 60 (9, 51) | 36 |
| mixed | `pgcat-r2` `0e27392b…` | VALID | yes | 0 | 0 | 0 of 2,274,223 (0%) | 963,538 / 344 / 55 (11, 44) | 33 |
| mixed, extended-all | `pgcat-r2` `0e27392b…` | VALID | yes | 0 | 0 | 0 of 2,707,856 (0%) | 936,729 / 270 / 67 (14, 53) | 32 |

- Faults: proxy had 19 `kill_proxy` and 17 `kill_proxy_in_commit`. Shard had
  8 `kill_shard`, 11 `kill_shard_in_commit` and 15 `kill_decider_in_commit`.
  Partition had 7 `blackhole`, 5 `blackhole_then_drop`, 10 `drop`,
  4 `blackhole_in_commit` and 10 `drop_in_commit`. Mixed and extended-all had
  some of each, including 5 and 4 `kill_decider_in_commit`.
- Every fault aimed at a commit statement fired: 17, 26, 14, 17 and 19.
- Startup routing: 0 misrouted transfers and 0 partial reads in every mode,
  over 52 pgcat starts. In proxy, 263,950 reads and 128,721 transfers started
  within 2 s after one of the 37 starts.
- Prepared transactions seen while settling: none, in every mode.
- Rows left in `public.pgcat_decisions` (shards 0, 1, 2): proxy 12/17/11,
  shard 1/6/3, partition 4/5/2, mixed 2/4/2, extended-all 4/5/4.
- Errors clients saw were the same kinds as in the `pgcat-r1` runs (proxy:
  only closed connections). Every `unknown` was a connection closed during
  COMMIT, and ended on both shards or on neither.
- Transfers per second were higher than in the `pgcat-r1` runs (about
  1,265–1,606 ok/s against 833–1,215), but the load on the machine differed,
  so this says nothing about speed.

Reads off by a little, as off / reads, median and max of "off by":

| Mode | Quiet | Around faults |
|---|---|---|
| proxy | 46.3% of 653,116, median 27, max 199 | 48.0% of 1,556,374, median 28, max 243 |
| shard | 39.9% of 477,533, median 26, max 139 | 26.8% of 2,041,541, median 24, max 173 |
| partition | 40.3% of 652,784, median 26, max 147 | 37.7% of 2,058,571, median 24, max 192 |
| mixed | 40.0% of 571,224, median 26, max 168 | 36.7% of 1,702,999, median 22, max 147 |
| mixed, extended-all | 39.6% of 730,585, median 26, max 142 | 35.5% of 1,977,271, median 23, max 142 |

### Final runs on pgcat-r1

These ran on an earlier build, before the last two-phase commit fixes, and
were kept. `pgcat-r2` above is the build to trust.

Binary: `pgcat-r1`, a release build of main at c77636a plus uncommitted
changes (tree fingerprint e9c2f6f6597c), built 2026-12-03 01:45, SHA-256
`d24ea42bf6475030…` (in full in each `meta.json`). Run on 2026-12-03,
01:46–02:50, with `./final.sh ~/pgcat-wt/release/pgcat-r1`: 10 minutes each,
8 writers, 2 readers, 60 accounts, 30 s settle. Other work was building on the
same machine meanwhile (load average about 9–14), which affects only timing.

Results: `results/<mode>-2026-12-03/` (`summary.json`, `meta.json`,
`history.jsonl.xz`; the shards' final state and the logs were not kept).

| Mode | Binary | Verdict | Total preserved | Prepared left | Acknowledged writes lost | Partial reads | Transfers ok / fail / unknown (unknown: both, neither) | Faults |
|---|---|---|---|---|---|---|---|---|
| proxy | `pgcat-r1` `d24ea42b…` | VALID | yes | 0 | 0 | 0 of 1,637,790 (0%) | 729,008 / 136 / 144 (70, 74) | 35 |
| shard | `pgcat-r1` `d24ea42b…` | VALID | yes | 0 | 0 | 0 of 1,932,476 (0%) | 500,009 / 949 / 77 (11, 66) | 34 |
| partition | `pgcat-r1` `d24ea42b…` | VALID | yes | 0 | 0 | 0 of 2,544,452 (0%) | 658,048 / 140 / 66 (21, 45) | 36 |
| mixed | `pgcat-r1` `d24ea42b…` | VALID | yes | 0 | 0 | 0 of 1,787,321 (0%) | 677,522 / 331 / 55 (14, 41) | 33 |
| mixed, extended-all | `pgcat-r1` `d24ea42b…` | VALID | yes | 0 | 0 | 0 of 2,562,130 (0%) | 778,224 / 279 / 70 (17, 53) | 32 |

- Faults: proxy had 19 `kill_proxy` and 16 `kill_proxy_in_commit`. Shard had
  8 `kill_shard`, 11 `kill_shard_in_commit` and 15 `kill_decider_in_commit`.
  Partition had 7 `blackhole`, 5 `blackhole_then_drop`, 10 `drop`,
  4 `blackhole_in_commit` and 10 `drop_in_commit`. Mixed and extended-all had
  some of each.
- Every fault aimed at a commit statement fired. That's 16, 26, 14, 17 and 19
  in the five modes, spread over `PREPARE TRANSACTION`, `COMMIT` and
  `COMMIT PREPARED` (`summary.json`, `commit_window_triggered`).
- Startup routing: 0 misrouted transfers and 0 partial reads in every mode. In
  proxy, 195,504 reads and 90,970 transfers started within 2 s after one of
  the 36 pgcat starts.
- Prepared transactions seen while settling: none, in every mode. Recovery
  had ended them all before the first look, 1 s after healing.
- Rows left in `public.pgcat_decisions` (shards 0, 1, 2), as expected after
  recovery: proxy 20/14/12, shard 2/8/4, partition 8/11/8, mixed 3/8/3,
  extended-all 7/8/5.
- Errors clients saw: a closed connection, `08006` (pgcat lost its shard),
  `53300 AllServersDown` (a shard was down), or `55P03` lock timeout (from
  the shards' `lock_timeout = 5s`, while a lock holder was cut off). Every
  `unknown` was a connection closed during COMMIT; no COMMIT got an error
  reply. Each `unknown` ended on both shards or on neither.

Reads off by a little (measured, not checked: see above), as off / reads,
median and max of "off by":

| Mode | Quiet | Around faults |
|---|---|---|
| proxy | 47.0% of 490,490, median 28, max 212 | 47.7% of 1,147,370, median 27, max 197 |
| shard | 45.5% of 380,419, median 27, max 191 | 32.4% of 1,552,330, median 25, max 180 |
| partition | 51.9% of 667,375, median 29, max 204 | 51.2% of 1,877,154, median 25, max 215 |
| mixed | 44.5% of 442,509, median 28, max 184 | 47.9% of 1,344,936, median 35, max 168 |
| mixed, extended-all | 44.6% of 698,554, median 27, max 149 | 48.8% of 1,863,668, median 23, max 186 |

### Before the fixes

These runs used the debug build of pgcat from before the fixes below. Its
build time is in each run's `meta.json`. Only proxy-600s is kept, labelled
pre-fix, as the evidence of anomaly 1 (`results/proxy-600s/`: `meta.json`,
`summary.json`, `history.jsonl.xz`). The other runs in the table were deleted
after their numbers were recorded here.

| Run | Verdict | Transfers ok / fail / unknown (unknown: both, neither) | Faults | Prepared left | Reads off: quiet | Reads off: around faults |
|---|---|---|---|---|---|---|
| smoke-none (60 s) | VALID | 21,714 / 0 / 0 | 0 | 0 | 58.7% of 91,787, median 35, max 166 | none |
| smoke-proxy (60 s) | NOT VALID: 4 reads missed a shard | 35,340 / 7 / 17 (10, 7) | 3 | 0 | 57.7% of 38,927, median 31, max 174 | 55.3% of 69,505 |
| smoke-shard (60 s) | VALID | 17,757 / 100 / 5 (3, 2) | 3 | 0 | 58.5% of 24,624, median 25, max 160 | 56.6% of 23,643 |
| smoke-shard-decider (60 s, 1 writer) | VALID | 6,243 / 24 / 4 (0, 4) | 3 | 0 | 23.0% of 16,582, median 27, max 100 | 4.7% of 16,784 |
| smoke-partition (60 s) | VALID | 19,392 / 0 / 0 | 3 | 0 | 60.7% of 38,411, median 33, max 187 | 64.5% of 49,272 |
| smoke-mixed (60 s) | VALID | 26,780 / 15 / 5 (2, 3) | 4 | 0 | 43.5% of 22,185, median 27, max 171 | 44.6% of 24,226 |
| smoke-mixed-extended (60 s) | VALID | 54,746 / 21 / 9 (5, 4) | 3 | 0 | 59.4% of 63,064, median 31, max 249 | 54.9% of 90,473 |
| proxy-600s (pre-fix) | NOT VALID: 31 reads missed a shard | 439,583 / 194 / 87 (39, 48) | 35 | 0 | 43.0% of 203,881, median 27, max 194 | 44.7% of 505,183 |
| shard-600s | VALID | 119,862 / 945 / 82 (11, 71) | 34 | 0 | 40.8% of 64,665, median 27, max 142 | 27.0% of 260,345 |

The pre-fix runs before the forwarder's exact match (all except
smoke-mixed-extended) could fire an "after COMMIT" fault on a `COMMIT
PREPARED`. Their faults were still real faults, just not always at the
statement named.

## Anomalies found

1. Right after pgcat starts, it routes as if no table were sharded. It
   accepts clients before it has read which tables are sharded (main.rs,
   `load_schemas` only spawns the load). Writes with a sharding key went to a
   single shard: `repro_startup_routing.py` showed it in 1 of 10 cold starts.
   Reads were also wrong with no error: `SELECT sum(balance) FROM accounts`
   returned one shard's sum (6,839–35,618 instead of 60,000). That happened in
   31 reads of proxy-600s and 4 of smoke-proxy. All of them came within
   0.35 s after pgcat was started again, and none at any other time. To work
   around it, `run.py` loads the accounts directly onto the shards, not
   through pgcat. Restarts during a run get no such help, so the race can
   still show up there. Fixed: pgcat now waits for the schema load before it
   accepts clients. None of the final runs had a misrouted transfer or a
   partial read, including in the 2 s after each pgcat start (51 starts on
   `pgcat-r1`, 52 on `pgcat-r2`).
2. If the deciding shard crashes after another shard prepared, and before its
   own COMMIT is durable, the transfer can end up on one shard only. After the
   restart, the decider gives out the lost transaction's id again. Recovery
   asks `txid_status` about that id, sees the new transaction's commit, and
   commits the prepared side.
   `test_the_deciding_shards_postgres_killed_before_its_commit` in
   `tests/python/test_sharded_crash_recovery.py` fails on the build before the
   fix. A random 60 s run with 1 writer hit it once (total 59,987, transfer
   5867 `unknown` with one side), but that run went through a stale pgcat
   left from an earlier run and was deleted. Under 8 writers, the 15
   `kill_decider_in_commit` faults of shard-600s didn't hit it: other
   transactions make the decider's WAL durable first. Fixed: the decider
   writes a decision row in the deciding transaction, and recovery reads it
   instead of `txid_status`. In the final runs on each of `pgcat-r1` and
   `pgcat-r2`, 24 `kill_decider_in_commit` faults fired (15, 5 and 4) with no
   anomaly. Under load, though, they are
   not expected to hit the old bug either (see above), so the test is the
   proof of the fix.
3. Harness incident, not a pgcat bug. A pgcat left over from a stopped run
   kept port 6600, and the next run's pgcat failed with AddrInUse while the
   clients talked to the old one. `cluster.py` now refuses to start a process
   on a port that something already listens on.

## Not covered

- One seed per mode, 10 minutes each. These runs show the bugs above don't
  appear under this load; they don't prove no other bug can.
- There are no replicas, no pgcat reloads, and no clock faults.
- A Postgres crash here is a kill -9 of its processes, not a power loss.
  Writes the OS had already accepted survive it.
