#!/usr/bin/env python3
"""4-way native benchmark harness: ghostpepper vs postgres vs PgDog vs Citus.

Runs one system at a time against identical durable PostgreSQL 14 instances
(fsync=on, synchronous_commit=on, shared_buffers=256MB, 3 shards/workers each)
using pgbench custom scripts in proof/bench/workloads/.

Each cluster is initialized in --work-dir, loaded with identical deterministic
data, analyzed, checkpointed, verified for correctness, benchmarked, and torn
down before the next system starts so systems never compete for CPU, RAM, or disk.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import platform
import re
import resource
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psycopg2

HERE = Path(__file__).resolve().parent
WORKLOADS_DIR = HERE / "workloads"

ALL_SYSTEMS = ["postgres", "ghostpepper", "pgdog", "citus"]
ALL_WORKLOADS = [
    "point_lookup",
    "keyed_write",
    "all_shard_agg",
    "keyed_join",
    "all_shard_join",
    "cross_shard_tx",
]

PG_SETTINGS = {
    "listen_addresses": "'127.0.0.1'",
    "max_connections": "300",
    "max_prepared_transactions": "400",
    "shared_buffers": "256MB",
    "work_mem": "16MB",
    "effective_cache_size": "1GB",
    "fsync": "on",
    "synchronous_commit": "on",
    "checkpoint_timeout": "15min",
    "max_wal_size": "2GB",
}

SCHEMA_SQL = """
CREATE TABLE accounts (
    customer_id BIGINT NOT NULL PRIMARY KEY,
    region      TEXT NOT NULL,
    balance     BIGINT NOT NULL
);
CREATE TABLE orders (
    customer_id BIGINT NOT NULL,
    order_id    BIGINT NOT NULL,
    status      TEXT NOT NULL,
    amount      BIGINT NOT NULL,
    PRIMARY KEY (customer_id, order_id)
);
CREATE INDEX orders_customer_idx ON orders (customer_id);
"""

USER = "sharding_user"
PASSWORD = "sharding_user"
DB_NAME = "bench"

# Client 0's (src, dst) pair in workloads/cross_shard_tx.sql
PAIR0_SRC = 2
PAIR0_DST = 3


def run_cmd(cmd, env=None, check=True, capture=True):
    return subprocess.run(
        cmd,
        env=env,
        check=check,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
        text=True,
    )


def wait_pg(port: int, db: str = "postgres", user: str = "postgres", password: str = "postgres", timeout: float = 15.0):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            conn = psycopg2.connect(host="127.0.0.1", port=port, dbname=db, user=user, password=password)
            conn.close()
            return
        except Exception as e:
            last_err = e
            time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for postgres on {port}/{db}: {last_err}")


def pg_exec(port: int, db: str, sql: str, user: str = USER, password: str = PASSWORD, autocommit: bool = True):
    conn = psycopg2.connect(host="127.0.0.1", port=port, dbname=db, user=user, password=password)
    conn.autocommit = autocommit
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            if cur.description:
                return cur.fetchall()
            return None
    finally:
        conn.close()


class PgNode:
    def __init__(self, name: str, data_dir: Path, port: int, pg_bin: Path, env: dict, extra_conf: dict | None = None):
        self.name = name
        self.data_dir = data_dir
        self.port = port
        self.pg_bin = pg_bin
        self.env = env
        self.extra_conf = extra_conf or {}
        self.log_path = data_dir.parent / f"{name}.log"

    def start(self):
        if self.data_dir.exists():
            shutil.rmtree(self.data_dir)
        self.data_dir.parent.mkdir(parents=True, exist_ok=True)
        run_cmd(
            [
                str(self.pg_bin / "initdb"),
                "-D", str(self.data_dir),
                "--username=postgres",
                "--auth=trust",
                "--encoding=UTF8",
                "--locale=C",
            ],
            env=self.env,
        )
        conf_lines = [
            f"port = {self.port}",
            f"unix_socket_directories = '{self.data_dir.parent}'",
        ]
        for k, v in PG_SETTINGS.items():
            conf_lines.append(f"{k} = {v}")
        for k, v in self.extra_conf.items():
            conf_lines.append(f"{k} = {v}")
        with open(self.data_dir / "postgresql.conf", "a") as f:
            f.write("\n" + "\n".join(conf_lines) + "\n")

        with open(self.data_dir / "pg_hba.conf", "w") as f:
            f.write(
                "local all all trust\n"
                "host all all 127.0.0.1/32 trust\n"
                "host all all ::1/128 trust\n"
            )

        run_cmd(
            [str(self.pg_bin / "pg_ctl"), "-D", str(self.data_dir), "-l", str(self.log_path), "-w", "start"],
            env=self.env,
        )
        wait_pg(self.port, db="postgres", user="postgres", password="")
        pg_exec(
            self.port,
            "postgres",
            f"ALTER USER postgres WITH PASSWORD 'postgres'; "
            f"CREATE USER {USER} WITH SUPERUSER PASSWORD '{PASSWORD}';",
            user="postgres",
            password="",
        )

    def stop_and_clean(self):
        if self.data_dir.exists():
            subprocess.run(
                [str(self.pg_bin / "pg_ctl"), "-D", str(self.data_dir), "-m", "immediate", "stop"],
                env=self.env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            shutil.rmtree(self.data_dir, ignore_errors=True)
        if self.log_path.exists():
            self.log_path.unlink(missing_ok=True)


def load_all_rows(port: int, db: str, scale: int):
    pg_exec(port, db, SCHEMA_SQL)
    pg_exec(
        port,
        db,
        f"""
        INSERT INTO accounts (customer_id, region, balance)
        SELECT g,
               (ARRAY['north','south','east','west'])[1 + (g % 4)],
               1000000
        FROM generate_series(1, {scale}) g;

        INSERT INTO orders (customer_id, order_id, status, amount)
        SELECT g,
               k,
               (ARRAY['new','paid','shipped','refunded'])[1 + ((g + k) % 4)],
               10 + ((g * 7 + k * 13) % 500)
        FROM generate_series(1, {scale}) g
        CROSS JOIN generate_series(1, 3) k;
        """,
    )
    pg_exec(port, db, "ANALYZE; CHECKPOINT;")


def load_shard_rows(port: int, db: str, shard_idx: int, num_shards: int, scale: int):
    pg_exec(port, db, SCHEMA_SQL)
    pg_exec(
        port,
        db,
        f"""
        CREATE TEMP TABLE _hp (id BIGINT) PARTITION BY HASH (id);

        INSERT INTO accounts (customer_id, region, balance)
        SELECT g,
               (ARRAY['north','south','east','west'])[1 + (g % 4)],
               1000000
        FROM generate_series(1, {scale}) g
        WHERE satisfies_hash_partition('_hp'::regclass, {num_shards}, {shard_idx}, g::bigint);

        INSERT INTO orders (customer_id, order_id, status, amount)
        SELECT g,
               k,
               (ARRAY['new','paid','shipped','refunded'])[1 + ((g + k) % 4)],
               10 + ((g * 7 + k * 13) % 500)
        FROM generate_series(1, {scale}) g
        CROSS JOIN generate_series(1, 3) k
        WHERE satisfies_hash_partition('_hp'::regclass, {num_shards}, {shard_idx}, g::bigint);
        """,
    )
    pg_exec(port, db, "ANALYZE; CHECKPOINT;")


def expected_read_results(scale: int) -> dict[str, list[list[str]]]:
    """Deterministic ground truth for the 4 read workloads at a given scale."""
    regions = ["north", "south", "east", "west"]
    statuses = ["new", "paid", "shipped", "refunded"]

    r42 = regions[42 % 4]
    o42_sum = sum(10 + ((42 * 7 + k * 13) % 500) for k in (1, 2, 3))

    agg_cnt = {s: 0 for s in statuses}
    agg_sum = {s: 0 for s in statuses}
    join_cnt = {r: 0 for r in regions}
    join_sum = {r: 0 for r in regions}

    for g in range(1, scale + 1):
        reg = regions[g % 4]
        for k in (1, 2, 3):
            st = statuses[(g + k) % 4]
            amt = 10 + ((g * 7 + k * 13) % 500)
            agg_cnt[st] += 1
            agg_sum[st] += amt
            join_cnt[reg] += 1
            join_sum[reg] += amt

    return {
        "point_lookup": [["42", r42, "1000000"]],
        "all_shard_agg": [[s, str(agg_cnt[s]), str(agg_sum[s])] for s in sorted(statuses)],
        "keyed_join": [["42", r42, "3", str(o42_sum)]],
        "all_shard_join": [[r, str(join_cnt[r]), str(join_sum[r])] for r in sorted(regions)],
    }


def start_proxy(cmd: list[str], log_path: Path, port: int, db: str) -> subprocess.Popen:
    log_f = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT)
    try:
        wait_pg(port, db=db, user=USER, password=PASSWORD, timeout=20.0)
    except Exception:
        proc.terminate()
        proc.wait(timeout=5)
        log_f.close()
        tail = log_path.read_text(errors="replace")[-1000:]
        raise RuntimeError(f"proxy failed to start on {port}:\n{tail}")
    return proc


def stop_proc(proc: subprocess.Popen | None):
    if proc is None:
        return
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def check_read_correctness(port: int, db: str, scale: int) -> dict:
    expected = expected_read_results(scale)
    queries = {
        "point_lookup": "SELECT customer_id, region, balance FROM accounts WHERE customer_id = 42",
        "all_shard_agg": "SELECT status, count(*)::bigint, sum(amount)::bigint FROM orders GROUP BY status ORDER BY status",
        "keyed_join": (
            "SELECT a.customer_id, a.region, count(o.order_id)::bigint, sum(o.amount)::bigint "
            "FROM accounts a JOIN orders o ON a.customer_id = o.customer_id "
            "WHERE a.customer_id = 42 GROUP BY a.customer_id, a.region"
        ),
        "all_shard_join": (
            "SELECT a.region, count(o.order_id)::bigint, sum(o.amount)::bigint "
            "FROM accounts a JOIN orders o ON a.customer_id = o.customer_id "
            "GROUP BY a.region ORDER BY a.region"
        ),
    }
    checks = {}
    for name, sql in queries.items():
        try:
            rows = [[str(c) for c in r] for r in pg_exec(port, db, sql)]
            ok = rows == expected[name]
            checks[name] = {"ok": ok, "rows": rows}
            if not ok:
                checks[name]["expected"] = expected[name]
                checks[name]["error"] = f"mismatch: got {rows}, expected {expected[name]}"
        except Exception as e:
            checks[name] = {"ok": False, "error": str(e).strip()}
    return checks


def query_balance_state(storage_targets: list[tuple[int, str]]) -> tuple[int, int, int]:
    """Query (sum(balance), balance[PAIR0_SRC], balance[PAIR0_DST]) directly from storage nodes."""
    total = 0
    src_bal = None
    dst_bal = None
    for port, db in storage_targets:
        rows = pg_exec(port, db, "SELECT coalesce(sum(balance), 0)::bigint FROM accounts")
        total += int(rows[0][0])
        r = pg_exec(port, db, f"SELECT customer_id, balance FROM accounts WHERE customer_id IN ({PAIR0_SRC}, {PAIR0_DST})")
        for cid, bal in r:
            if int(cid) == PAIR0_SRC:
                src_bal = int(bal)
            elif int(cid) == PAIR0_DST:
                dst_bal = int(bal)
    if src_bal is None or dst_bal is None:
        raise RuntimeError(f"missing pair0 rows ({PAIR0_SRC}, {PAIR0_DST}) in storage nodes")
    return total, src_bal, dst_bal


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = idx - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def run_pgbench_once(
    pgbench_bin: str,
    port: int,
    db: str,
    workload: str,
    protocol: str,
    clients: int,
    duration: int,
    warmup: int,
    scale: int,
    tmp_dir: Path,
    storage_targets: list[tuple[int, str]],
) -> dict:
    sql_file = WORKLOADS_DIR / f"{workload}.sql"
    jobs = min(clients, os.cpu_count() or 8)
    env = os.environ.copy()
    env["PGPASSWORD"] = PASSWORD

    base_cmd = [
        pgbench_bin,
        "-h", "127.0.0.1",
        "-p", str(port),
        "-U", USER,
        "-d", db,
        "-n",
        "-M", protocol,
        "-c", str(clients),
        "-j", str(jobs),
        "-D", f"scale={scale}",
        "-f", str(sql_file),
    ]

    if warmup > 0:
        w = subprocess.run(base_cmd + ["-T", str(warmup)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        if w.returncode != 0:
            return {
                "status": "error",
                "phase": "warmup",
                "error": (w.stderr or w.stdout).strip()[-500:],
            }

    before_state = None
    if workload in ("keyed_write", "cross_shard_tx"):
        before_state = query_balance_state(storage_targets)

    log_prefix = tmp_dir / f"pgb_{workload}_{protocol}_c{clients}"
    for old in glob.glob(f"{log_prefix}*"):
        os.unlink(old)

    res = subprocess.run(
        base_cmd + ["-T", str(duration), "-l", "--log-prefix", str(log_prefix)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    latencies_ms: list[float] = []
    for log_file in glob.glob(f"{log_prefix}*"):
        with open(log_file) as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 3:
                    try:
                        latencies_ms.append(int(parts[2]) / 1000.0)
                    except ValueError:
                        pass
        os.unlink(log_file)

    if res.returncode != 0:
        return {
            "status": "error",
            "phase": "run",
            "error": (res.stderr or res.stdout).strip()[-500:],
        }

    tps_m = re.search(r"tps = ([0-9.]+)", res.stdout)
    failed_m = re.search(r"number of failed transactions: (\d+)", res.stdout)
    tx_m = re.search(r"number of transactions actually processed: (\d+)", res.stdout)

    failed = int(failed_m.group(1)) if failed_m else 0
    if failed > 0 or not tps_m:
        return {
            "status": "error",
            "phase": "run",
            "failed_tx": failed,
            "error": (res.stderr or res.stdout).strip()[-500:],
        }

    tx_count = int(tx_m.group(1)) if tx_m else len(latencies_ms)

    # Post-workload write verification against underlying storage nodes.
    if workload == "keyed_write" and before_state is not None:
        after_total, _, _ = query_balance_state(storage_targets)
        delta = after_total - before_state[0]
        if delta != tx_count:
            return {
                "status": "error",
                "phase": "verify",
                "error": f"keyed_write sum(balance) delta={delta}, expected tx={tx_count}",
            }
    elif workload == "cross_shard_tx" and before_state is not None:
        after_total, after_src, after_dst = query_balance_state(storage_targets)
        before_total, before_src, before_dst = before_state
        src_drop = before_src - after_src
        dst_gain = after_dst - before_dst
        if after_total != before_total:
            return {
                "status": "error",
                "phase": "verify",
                "error": f"cross_shard_tx broke conservation: sum(balance) before={before_total}, after={after_total}",
            }
        if src_drop <= 0 or src_drop != dst_gain:
            return {
                "status": "error",
                "phase": "verify",
                "error": f"cross_shard_tx pair0 mismatch: src_drop={src_drop}, dst_gain={dst_gain}",
            }

    latencies_ms.sort()
    return {
        "status": "ok",
        "tps": round(float(tps_m.group(1)), 2),
        "tx": tx_count,
        "p50_ms": round(percentile(latencies_ms, 50.0), 3),
        "p95_ms": round(percentile(latencies_ms, 95.0), 3),
        "p99_ms": round(percentile(latencies_ms, 99.0), 3),
        "avg_ms": round(sum(latencies_ms) / len(latencies_ms), 3) if latencies_ms else 0.0,
    }


def run_pgbench(
    pgbench_bin: str,
    port: int,
    db: str,
    workload: str,
    protocol: str,
    clients: int,
    duration: int,
    warmup: int,
    scale: int,
    reps: int,
    tmp_dir: Path,
    storage_targets: list[tuple[int, str]],
) -> dict:
    rep_results = []
    for i in range(reps):
        r = run_pgbench_once(
            pgbench_bin,
            port,
            db,
            workload,
            protocol,
            clients,
            duration,
            warmup if i == 0 else 0,
            scale,
            tmp_dir,
            storage_targets,
        )
        rep_results.append(r)
        if r["status"] != "ok":
            return {**r, "reps": rep_results}

    if reps == 1:
        return rep_results[0]

    # Pick the median-TPS repetition as the representative row and record spread.
    ordered = sorted(rep_results, key=lambda x: x["tps"])
    med = ordered[len(ordered) // 2]
    tps_vals = [x["tps"] for x in rep_results]
    return {
        **med,
        "tps_min": min(tps_vals),
        "tps_max": max(tps_vals),
        "tps_stdev": round(statistics.stdev(tps_vals), 2) if len(tps_vals) > 1 else 0.0,
        "reps": rep_results,
    }


def collect_metadata(args) -> dict:
    def try_out(cmd, env=None):
        try:
            r = subprocess.run(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5)
            return r.stdout.strip().splitlines()[0] if r.stdout.strip() else ""
        except Exception:
            return ""

    pg_env = os.environ.copy()
    if args.pg_lib_dir:
        pg_env["DYLD_FALLBACK_LIBRARY_PATH"] = args.pg_lib_dir

    citus_env = os.environ.copy()
    if args.citus_lib_dir:
        citus_env["DYLD_FALLBACK_LIBRARY_PATH"] = args.citus_lib_dir
    citus_pg_bin = args.citus_pg_bin or args.pg_bin

    cpu_model = try_out(["sysctl", "-n", "machdep.cpu.brand_string"]) or platform.processor()
    mem_bytes = try_out(["sysctl", "-n", "hw.memsize"])
    mem_gb = round(int(mem_bytes) / (1024**3), 1) if mem_bytes.isdigit() else None

    repo_dir = args.repo_dir or str(HERE.parent.parent)
    git_commit = try_out(["git", "-C", repo_dir, "rev-parse", "--short", "HEAD"])
    git_dirty = bool(try_out(["git", "-C", repo_dir, "status", "--porcelain"]))
    build_profile = args.build_profile
    if not build_profile:
        if "/release/" in args.pgcat_bin:
            build_profile = "release"
        elif "/debug/" in args.pgcat_bin:
            build_profile = "debug"
        else:
            build_profile = "unknown"

    return {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "command": " ".join(sys.argv),
        "git_commit": git_commit,
        "uncommitted_tree": git_dirty,
        "build_profile": build_profile,
        "os": f"{platform.system()} {platform.mac_ver()[0] or platform.release()} ({platform.machine()})",
        "cpu": cpu_model,
        "cpu_cores": os.cpu_count(),
        "ram_gb": mem_gb,
        "pg_version": try_out([str(Path(args.pg_bin) / "postgres"), "--version"], env=pg_env),
        "citus_pg_version": try_out([str(Path(citus_pg_bin) / "postgres"), "--version"], env=citus_env),
        "pgbench_version": try_out([args.pgbench_bin, "--version"]),
        "pgcat_version": try_out([args.pgcat_bin, "--version"]),
        "pgdog_version": try_out([args.pgdog_bin, "--version"]),
        "proxy_workers": args.workers,
        "pg_settings": PG_SETTINGS,
        "scale_accounts": args.scale,
        "scale_orders": args.scale * 3,
        "clients": [int(c.strip()) for c in args.clients.split(",") if c.strip()],
        "protocols": [p.strip() for p in args.protocols.split(",") if p.strip()],
        "duration_s": args.duration,
        "warmup_s": args.warmup,
        "reps": args.reps,
    }


def run_system(
    system: str,
    args,
    work_dir: Path,
    workloads: list[str],
    protocols: list[str],
    clients_list: list[int],
) -> dict:
    print(f"\n=== [{system}] setting up cluster ===", flush=True)
    nodes: list[PgNode] = []
    proxy_proc: subprocess.Popen | None = None
    sys_dir = work_dir / system
    if sys_dir.exists():
        shutil.rmtree(sys_dir)
    sys_dir.mkdir(parents=True, exist_ok=True)

    pg_bin = Path(args.pg_bin)
    pg_env = os.environ.copy()
    if args.pg_lib_dir:
        pg_env["DYLD_FALLBACK_LIBRARY_PATH"] = args.pg_lib_dir

    citus_bin = Path(args.citus_pg_bin or args.pg_bin)
    citus_env = os.environ.copy()
    if args.citus_lib_dir:
        citus_env["DYLD_FALLBACK_LIBRARY_PATH"] = args.citus_lib_dir

    citus_ver = ""
    storage_targets: list[tuple[int, str]] = []
    try:
        if system == "postgres":
            target_port = args.base_pg_port
            n = PgNode("pg", sys_dir / "pg", target_port, pg_bin, pg_env)
            n.start()
            nodes.append(n)
            pg_exec(target_port, "postgres", f"CREATE DATABASE {DB_NAME} OWNER {USER};")
            load_all_rows(target_port, DB_NAME, args.scale)
            storage_targets = [(target_port, DB_NAME)]

        elif system in ("ghostpepper", "pgdog"):
            shard_ports = [args.base_pg_port + 1 + i for i in range(3)]
            for i, sp in enumerate(shard_ports):
                n = PgNode(f"shard{i}", sys_dir / f"shard{i}", sp, pg_bin, pg_env)
                n.start()
                nodes.append(n)
                db = f"{DB_NAME}_shard{i}"
                pg_exec(sp, "postgres", f"CREATE DATABASE {db} OWNER {USER};")
                load_shard_rows(sp, db, i, 3, args.scale)
                storage_targets.append((sp, db))

            if system == "ghostpepper":
                target_port = args.pgcat_port
                cfg = sys_dir / "pgcat.toml"
                shards_toml = "\n".join(
                    f'[pools.{DB_NAME}.shards.{i}]\n'
                    f'servers = [["127.0.0.1", {sp}, "primary"]]\n'
                    f'database = "{DB_NAME}_shard{i}"\n'
                    for i, sp in enumerate(shard_ports)
                )
                cfg.write_text(
                    f'[general]\n'
                    f'host = "127.0.0.1"\n'
                    f'port = {target_port}\n'
                    f'worker_threads = {args.workers}\n'
                    f'admin_username = "admin_user"\n'
                    f'admin_password = "admin_pass"\n\n'
                    f'[pools.{DB_NAME}]\n'
                    f'pool_mode = "transaction"\n'
                    f'default_shard = "all"\n'
                    f'sharding_function = "pg_bigint_hash"\n'
                    f'automatic_sharding_key = "*.customer_id"\n'
                    f'query_parser_enabled = true\n'
                    f'query_parser_read_write_splitting = true\n'
                    f'primary_reads_enabled = true\n'
                    f'prepared_statements_cache_size = 500\n'
                    f'two_phase_commit = true\n\n'
                    f'[pools.{DB_NAME}.users.0]\n'
                    f'username = "{USER}"\n'
                    f'password = "{PASSWORD}"\n'
                    f'pool_size = 64\n'
                    f'statement_timeout = 0\n\n'
                    f'{shards_toml}'
                )
                proxy_proc = start_proxy([args.pgcat_bin, str(cfg)], sys_dir / "pgcat.log", target_port, DB_NAME)

            else:  # pgdog
                target_port = args.pgdog_port
                wal_dir = sys_dir / "pgdog_wal"
                wal_dir.mkdir(parents=True, exist_ok=True)
                cfg = sys_dir / "pgdog.toml"
                users_cfg = sys_dir / "users.toml"
                dbs_toml = "\n".join(
                    f'[[databases]]\n'
                    f'name = "{DB_NAME}"\n'
                    f'host = "127.0.0.1"\n'
                    f'port = {sp}\n'
                    f'database_name = "{DB_NAME}_shard{i}"\n'
                    f'shard = {i}\n'
                    f'role = "primary"\n'
                    for i, sp in enumerate(shard_ports)
                )
                cfg.write_text(
                    f'[general]\n'
                    f'host = "127.0.0.1"\n'
                    f'port = {target_port}\n'
                    f'workers = {args.workers}\n'
                    f'default_pool_size = 64\n'
                    f'min_pool_size = 8\n'
                    f'pooler_mode = "transaction"\n'
                    f'auth_type = "trust"\n'
                    f'prepared_statements = "extended"\n'
                    f'query_parser = "on"\n'
                    f'two_phase_commit = true\n'
                    f'two_phase_commit_auto = true\n'
                    f'two_phase_commit_wal_dir = "{wal_dir}"\n\n'
                    f'{dbs_toml}\n'
                    f'[[sharded_tables]]\n'
                    f'database = "{DB_NAME}"\n'
                    f'name = "accounts"\n'
                    f'column = "customer_id"\n'
                    f'data_type = "bigint"\n\n'
                    f'[[sharded_tables]]\n'
                    f'database = "{DB_NAME}"\n'
                    f'name = "orders"\n'
                    f'column = "customer_id"\n'
                    f'data_type = "bigint"\n'
                )
                users_cfg.write_text(
                    f'[[users]]\n'
                    f'name = "{USER}"\n'
                    f'database = "{DB_NAME}"\n'
                    f'password = "{PASSWORD}"\n'
                )
                proxy_proc = start_proxy(
                    [args.pgdog_bin, "-c", str(cfg), "-u", str(users_cfg), "run"],
                    sys_dir / "pgdog.log",
                    target_port,
                    DB_NAME,
                )

        elif system == "citus":
            coord_port = args.base_pg_port + 4
            worker_ports = [args.base_pg_port + 5 + i for i in range(3)]
            citus_conf = {
                "shared_preload_libraries": "'citus'",
                "citus.shard_count": "3",
                "citus.shard_replication_factor": "1",
            }
            for name, p in [("coord", coord_port)] + [(f"worker{i}", wp) for i, wp in enumerate(worker_ports)]:
                n = PgNode(name, sys_dir / name, p, citus_bin, citus_env, extra_conf=citus_conf)
                n.start()
                nodes.append(n)
                pg_exec(p, "postgres", f"CREATE DATABASE {DB_NAME} OWNER {USER};")
                pg_exec(p, DB_NAME, "CREATE EXTENSION citus;", user="postgres", password="postgres")

            pg_exec(coord_port, DB_NAME, f"SELECT citus_set_coordinator_host('127.0.0.1', {coord_port});", user="postgres", password="postgres")
            citus_ver_rows = pg_exec(coord_port, DB_NAME, "SELECT citus_version();", user="postgres", password="postgres")
            citus_ver = citus_ver_rows[0][0] if citus_ver_rows else ""
            for wp in worker_ports:
                pg_exec(coord_port, DB_NAME, f"SELECT citus_add_node('127.0.0.1', {wp});", user="postgres", password="postgres")

            pg_exec(coord_port, DB_NAME, SCHEMA_SQL)
            pg_exec(coord_port, DB_NAME, "SELECT create_distributed_table('accounts', 'customer_id');")
            pg_exec(coord_port, DB_NAME, "SELECT create_distributed_table('orders', 'customer_id', colocate_with => 'accounts');")
            pg_exec(
                coord_port,
                DB_NAME,
                f"""
                INSERT INTO accounts (customer_id, region, balance)
                SELECT g,
                       (ARRAY['north','south','east','west'])[1 + (g % 4)],
                       1000000
                FROM generate_series(1, {args.scale}) g;

                INSERT INTO orders (customer_id, order_id, status, amount)
                SELECT g,
                       k,
                       (ARRAY['new','paid','shipped','refunded'])[1 + ((g + k) % 4)],
                       10 + ((g * 7 + k * 13) % 500)
                FROM generate_series(1, {args.scale}) g
                CROSS JOIN generate_series(1, 3) k;
                """,
            )
            for p in [coord_port] + worker_ports:
                pg_exec(p, DB_NAME, "ANALYZE; CHECKPOINT;")
            target_port = coord_port
            storage_targets = [(coord_port, DB_NAME)]

        else:
            raise ValueError(f"unknown system: {system}")

        checks = check_read_correctness(target_port, DB_NAME, args.scale)
        for cname, cres in checks.items():
            status = "OK" if cres["ok"] else f"ERR: {cres['error']}"
            print(f"  check {cname:16s}: {status}", flush=True)

        results = []
        for workload in workloads:
            for protocol in protocols:
                for clients in clients_list:
                    # Do not publish numbers for a read workload that failed correctness.
                    if workload in checks and not checks[workload]["ok"]:
                        r = {
                            "status": "error",
                            "phase": "check",
                            "error": checks[workload]["error"],
                        }
                    else:
                        r = run_pgbench(
                            args.pgbench_bin,
                            target_port,
                            DB_NAME,
                            workload,
                            protocol,
                            clients,
                            args.duration,
                            args.warmup,
                            args.scale,
                            args.reps,
                            sys_dir,
                            storage_targets,
                        )
                    entry = {
                        "system": system,
                        "workload": workload,
                        "protocol": protocol,
                        "clients": clients,
                        **r,
                    }
                    results.append(entry)
                    if r["status"] == "ok":
                        spread = ""
                        if "tps_min" in r:
                            spread = f"  [{r['tps_min']:.1f}..{r['tps_max']:.1f}]"
                        print(
                            f"  {workload:16s} {protocol:8s} c={clients:2d}  "
                            f"tps={r['tps']:9.1f}{spread}  p50={r['p50_ms']:7.2f}ms  "
                            f"p95={r['p95_ms']:7.2f}ms  p99={r['p99_ms']:7.2f}ms",
                            flush=True,
                        )
                    else:
                        print(
                            f"  {workload:16s} {protocol:8s} c={clients:2d}  "
                            f"ERROR ({r.get('phase')}): {r.get('error', '')[:120]}",
                            flush=True,
                        )

        out = {"checks": checks, "results": results}
        if citus_ver:
            out["citus_version"] = citus_ver
        return out

    finally:
        stop_proc(proxy_proc)
        for n in reversed(nodes):
            n.stop_and_clean()
        shutil.rmtree(sys_dir, ignore_errors=True)


def render_markdown(data: dict) -> str:
    meta = data["metadata"]
    tree_note = " (uncommitted tree)" if meta.get("uncommitted_tree") else ""
    lines = [
        "# 4-Way Benchmark Results",
        "",
        f"- Date (UTC): {meta['timestamp_utc']}",
        f"- Tree: `{meta.get('git_commit', '')}`{tree_note}, profile=`{meta.get('build_profile', '')}`",
        f"- Machine: {meta['cpu']} ({meta['cpu_cores']} cores, {meta['ram_gb']} GB RAM), {meta['os']}",
        f"- PostgreSQL (--pg-bin): {meta['pg_version']}",
        f"- PostgreSQL (--citus-pg-bin): {meta['citus_pg_version']}",
        f"- pgbench: {meta['pgbench_version']}",
        f"- ghostpepper: {meta['pgcat_version']} (worker_threads={meta['proxy_workers']})",
        f"- PgDog: {meta['pgdog_version']} (workers={meta['proxy_workers']})",
        f"- Citus: {data['systems'].get('citus', {}).get('citus_version', 'n/a')}",
        f"- Dataset: {meta['scale_accounts']} accounts, {meta['scale_orders']} orders (3 shards/workers each; fsync=on, shared_buffers=256MB)",
        f"- Run: {meta['warmup_s']}s warmup, {meta['duration_s']}s measured, {meta['reps']} rep(s) (pgbench on same host)",
        "",
    ]

    all_rows = []
    for sys_name, sys_data in data["systems"].items():
        all_rows.extend(sys_data["results"])

    workloads = list(dict.fromkeys(r["workload"] for r in all_rows))
    protocols = list(dict.fromkeys(r["protocol"] for r in all_rows))
    systems = list(data["systems"].keys())

    for wl in workloads:
        for proto in protocols:
            lines.append(f"## {wl} ({proto})")
            lines.append("")
            lines.append("| Clients | " + " | ".join(f"{s} TPS (p50/p95/p99 ms)" for s in systems) + " |")
            lines.append("|---:|" + "|".join("---:" for _ in systems) + "|")
            clients_seen = sorted({r["clients"] for r in all_rows if r["workload"] == wl and r["protocol"] == proto})
            for c in clients_seen:
                cells = []
                for s in systems:
                    match = next(
                        (r for r in all_rows if r["system"] == s and r["workload"] == wl and r["protocol"] == proto and r["clients"] == c),
                        None,
                    )
                    if not match:
                        cells.append("-")
                    elif match["status"] != "ok":
                        cells.append("ERR")
                    else:
                        if "tps_min" in match:
                            cells.append(
                                f"{match['tps']:,.1f} [{match['tps_min']:,.1f}..{match['tps_max']:,.1f}] "
                                f"({match['p50_ms']:.2f}/{match['p95_ms']:.2f}/{match['p99_ms']:.2f})"
                            )
                        else:
                            cells.append(f"{match['tps']:,.1f} ({match['p50_ms']:.2f}/{match['p95_ms']:.2f}/{match['p99_ms']:.2f})")
                lines.append(f"| {c} | " + " | ".join(cells) + " |")
            lines.append("")

    return "\n".join(lines)


def raise_nofile_limit(target: int = 4096):
    # macOS defaults to 256 open FDs; 64 clients + 3x64 shard sockets hits EMFILE.
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    want = min(target, hard) if hard != resource.RLIM_INFINITY else target
    if soft < want:
        resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))


def main():
    raise_nofile_limit(4096)
    ap = argparse.ArgumentParser(description="4-way native pgbench comparison: ghostpepper vs postgres vs PgDog vs Citus.")
    ap.add_argument("--systems", default=",".join(ALL_SYSTEMS), help="Comma-separated systems to run")
    ap.add_argument("--workloads", default=",".join(ALL_WORKLOADS), help="Comma-separated workloads")
    ap.add_argument("--protocols", default="simple,prepared", help="Comma-separated pgbench protocols")
    ap.add_argument("--clients", default="1,8,32,64", help="Comma-separated client counts")
    ap.add_argument("--scale", type=int, default=100000, help="Number of accounts (orders = 3 * scale)")
    ap.add_argument("--duration", type=int, default=15, help="Measured duration per run in seconds")
    ap.add_argument("--warmup", type=int, default=5, help="Warmup duration per run in seconds")
    ap.add_argument("--reps", type=int, default=3, help="Repetitions per (workload, protocol, clients); reports median + min/max")
    ap.add_argument("--workers", type=int, default=8, help="Worker threads for both ghostpepper and PgDog")
    ap.add_argument("--pg-bin", default=os.environ.get("PG_BIN", "/opt/homebrew/opt/postgresql@14/bin"))
    ap.add_argument("--pg-lib-dir", default=os.environ.get("PG_LIB_DIR", ""))
    ap.add_argument("--citus-pg-bin", default=os.environ.get("CITUS_PG_BIN", ""))
    ap.add_argument("--citus-lib-dir", default=os.environ.get("CITUS_LIB_DIR", ""))
    ap.add_argument("--pgcat-bin", default=os.environ.get("PGCAT_BINARY", "./target/release/pgcat"))
    ap.add_argument("--pgdog-bin", default=os.environ.get("PGDOG_BINARY", "pgdog"))
    ap.add_argument("--pgbench-bin", default=os.environ.get("PGBENCH_BIN", "/opt/homebrew/bin/pgbench"))
    ap.add_argument("--base-pg-port", type=int, default=5471, help="Base port for temporary Postgres/Citus nodes (uses base..base+7)")
    ap.add_argument("--pgcat-port", type=int, default=6640)
    ap.add_argument("--pgdog-port", type=int, default=6650)
    ap.add_argument("--work-dir", default="", help="Scratch directory for temporary clusters (default: mkdtemp)")
    ap.add_argument("--repo-dir", default="", help="Git repository path for commit/dirty metadata")
    ap.add_argument("--build-profile", default="", help="Build profile label (auto-detected from --pgcat-bin if omitted)")
    ap.add_argument("--out", default="", help="Output prefix (writes <out>.json and <out>.md)")
    args = ap.parse_args()

    systems = [s.strip() for s in args.systems.split(",") if s.strip()]
    workloads = [w.strip() for w in args.workloads.split(",") if w.strip()]
    protocols = [p.strip() for p in args.protocols.split(",") if p.strip()]
    clients_list = [int(c.strip()) for c in args.clients.split(",") if c.strip()]

    created_tmp = False
    if args.work_dir:
        work_dir = Path(args.work_dir).resolve()
        work_dir.mkdir(parents=True, exist_ok=True)
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="pgcat_bench_"))
        created_tmp = True

    data = {
        "metadata": collect_metadata(args),
        "systems": {},
    }

    try:
        for sys_name in systems:
            data["systems"][sys_name] = run_system(
                sys_name, args, work_dir, workloads, protocols, clients_list
            )
    finally:
        if created_tmp:
            shutil.rmtree(work_dir, ignore_errors=True)

    md = render_markdown(data)
    if args.out:
        out_prefix = Path(args.out)
        out_prefix.parent.mkdir(parents=True, exist_ok=True)
        out_prefix.with_suffix(".json").write_text(json.dumps(data, indent=2) + "\n")
        out_prefix.with_suffix(".md").write_text(md + "\n")
        print(f"\nWrote {out_prefix.with_suffix('.json')} and {out_prefix.with_suffix('.md')}")
    else:
        print("\n" + md)


if __name__ == "__main__":
    main()
