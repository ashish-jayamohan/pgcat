#!/usr/bin/env python3
"""Focused single-client latency measurements for ghostpepper:

1. Cross-shard 2PC COMMIT cost (6-wait design with decision row) vs single-shard
   COMMIT cost on identical durable PostgreSQL 14 shards, timing both the full
   transaction and the COMMIT round-trip alone (simple and prepared protocols).
2. Simple-protocol all-shard statement latency vs extended (prepared) protocol
   latency, isolating the extra 1-shard Describe round-trip on simple protocol.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psycopg

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import compare as cmp  # reuse PgNode, load_shard_rows, start_proxy, stop_proc, PG_SETTINGS


def pct(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = (len(s) - 1) * (p / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(s) - 1)
    frac = idx - lo
    return round(s[lo] * (1.0 - frac) + s[hi] * frac, 3)


def summarize(vals: list[float]) -> dict:
    return {
        "n": len(vals),
        "p50_ms": pct(vals, 50.0),
        "p95_ms": pct(vals, 95.0),
        "p99_ms": pct(vals, 99.0),
        "avg_ms": round(statistics.mean(vals), 3) if vals else 0.0,
    }


def _connect(port: int, db: str, proto: str):
    dsn = f"host=127.0.0.1 port={port} dbname={db} user={cmp.USER} password={cmp.PASSWORD}"
    if proto == "simple":
        return psycopg.connect(dsn, autocommit=True, cursor_factory=psycopg.ClientCursor)
    return psycopg.connect(dsn, autocommit=True, prepare_threshold=0)


def measure_commit_latency(port: int, db: str, proto: str, warmup: int, runs: int) -> dict:
    # Pair (2, 3) are on different shards (cross-shard 2PC).
    # Single-shard baseline updates only customer_id = 2 twice inside BEGIN..COMMIT.
    out = {}
    with _connect(port, db, proto) as conn:
        for mode, dst in [("single_shard", 2), ("cross_shard_2pc", 3)]:
            tx_ms = []
            commit_ms = []
            for i in range(warmup + runs):
                t0 = time.perf_counter()
                conn.execute("BEGIN")
                conn.execute("UPDATE accounts SET balance = balance - 1 WHERE customer_id = %s", (2,))
                conn.execute("UPDATE accounts SET balance = balance + 1 WHERE customer_id = %s", (dst,))
                tc0 = time.perf_counter()
                conn.execute("COMMIT")
                tc1 = time.perf_counter()
                if i >= warmup:
                    tx_ms.append((tc1 - t0) * 1000.0)
                    commit_ms.append((tc1 - tc0) * 1000.0)
            out[mode] = {
                "full_tx": summarize(tx_ms),
                "commit_only": summarize(commit_ms),
            }
    return out


def measure_all_shard_protocol(port: int, db: str, warmup: int, runs: int) -> dict:
    queries = {
        "count_orders": "SELECT count(*) FROM orders",
        "group_by_status": "SELECT status, count(*), sum(amount) FROM orders GROUP BY status ORDER BY status",
    }
    out = {}
    for label, sql in queries.items():
        out[label] = {}
        for proto in ("simple", "prepared"):
            times = []
            with _connect(port, db, proto) as conn:
                for i in range(warmup + runs):
                    t0 = time.perf_counter()
                    conn.execute(sql).fetchall()
                    dt = (time.perf_counter() - t0) * 1000.0
                    if i >= warmup:
                        times.append(dt)
            out[label][proto] = summarize(times)
        s_p50 = out[label]["simple"]["p50_ms"]
        p_p50 = out[label]["prepared"]["p50_ms"]
        out[label]["simple_minus_prepared_p50_ms"] = round(s_p50 - p_p50, 3)
    return out


def main():
    ap = argparse.ArgumentParser(description="Measure ghostpepper 2PC COMMIT latency and simple-protocol all-shard describe overhead.")
    ap.add_argument("--pg-bin", default=os.environ.get("PG_BIN", "/opt/homebrew/opt/postgresql@14/bin"))
    ap.add_argument("--pg-lib-dir", default=os.environ.get("PG_LIB_DIR", ""))
    ap.add_argument("--pgcat-bin", default=os.environ.get("PGCAT_BINARY", "./target/release/pgcat"))
    ap.add_argument("--baseline-bin", default="", help="Optional c77636a binary to compare COMMIT latency against")
    ap.add_argument("--base-pg-port", type=int, default=5480)
    ap.add_argument("--pgcat-port", type=int, default=6660)
    ap.add_argument("--scale", type=int, default=10000)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--commit-runs", type=int, default=500)
    ap.add_argument("--agg-runs", type=int, default=200)
    ap.add_argument("--warmup", type=int, default=20)
    ap.add_argument("--work-dir", default="")
    ap.add_argument("--repo-dir", default="")
    ap.add_argument("--build-profile", default="")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    def try_out(cmd):
        try:
            r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5)
            return r.stdout.strip().splitlines()[0] if r.stdout.strip() else ""
        except Exception:
            return ""

    created_tmp = False
    if args.work_dir:
        work_dir = Path(args.work_dir).resolve()
        work_dir.mkdir(parents=True, exist_ok=True)
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="pgcat_extra_"))
        created_tmp = True

    pg_bin = Path(args.pg_bin)
    pg_env = os.environ.copy()
    if args.pg_lib_dir:
        pg_env["DYLD_FALLBACK_LIBRARY_PATH"] = args.pg_lib_dir

    nodes = []
    proxy_proc = None
    try:
        shard_ports = [args.base_pg_port + i for i in range(3)]
        for i, sp in enumerate(shard_ports):
            n = cmp.PgNode(f"shard{i}", work_dir / f"shard{i}", sp, pg_bin, pg_env)
            n.start()
            nodes.append(n)
            db = f"{cmp.DB_NAME}_shard{i}"
            cmp.pg_exec(sp, "postgres", f"CREATE DATABASE {db} OWNER {cmp.USER};")
            cmp.load_shard_rows(sp, db, i, 3, args.scale)

        shards_toml = "\n".join(
            f'[pools.{cmp.DB_NAME}.shards.{i}]\n'
            f'servers = [["127.0.0.1", {sp}, "primary"]]\n'
            f'database = "{cmp.DB_NAME}_shard{i}"\n'
            for i, sp in enumerate(shard_ports)
        )
        cfg = work_dir / "pgcat.toml"
        cfg.write_text(
            f'[general]\n'
            f'host = "127.0.0.1"\n'
            f'port = {args.pgcat_port}\n'
            f'worker_threads = {args.workers}\n'
            f'admin_username = "admin_user"\n'
            f'admin_password = "admin_pass"\n\n'
            f'[pools.{cmp.DB_NAME}]\n'
            f'pool_mode = "transaction"\n'
            f'default_shard = "all"\n'
            f'sharding_function = "pg_bigint_hash"\n'
            f'automatic_sharding_key = "*.customer_id"\n'
            f'query_parser_enabled = true\n'
            f'query_parser_read_write_splitting = true\n'
            f'primary_reads_enabled = true\n'
            f'prepared_statements_cache_size = 500\n'
            f'two_phase_commit = true\n\n'
            f'[pools.{cmp.DB_NAME}.users.0]\n'
            f'username = "{cmp.USER}"\n'
            f'password = "{cmp.PASSWORD}"\n'
            f'pool_size = 64\n'
            f'statement_timeout = 0\n\n'
            f'{shards_toml}'
        )

        proxy_proc = cmp.start_proxy([args.pgcat_bin, str(cfg)], work_dir / "pgcat.log", args.pgcat_port, cmp.DB_NAME)

        commit_simple = measure_commit_latency(args.pgcat_port, cmp.DB_NAME, "simple", args.warmup, args.commit_runs)
        commit_prepared = measure_commit_latency(args.pgcat_port, cmp.DB_NAME, "prepared", args.warmup, args.commit_runs)
        all_shard_proto = measure_all_shard_protocol(args.pgcat_port, cmp.DB_NAME, args.warmup, args.agg_runs)

        cmp.stop_proc(proxy_proc)
        proxy_proc = None

        baseline = None
        if args.baseline_bin:
            proxy_proc = cmp.start_proxy([args.baseline_bin, str(cfg)], work_dir / "pgcat_base.log", args.pgcat_port, cmp.DB_NAME)
            baseline = {
                "binary": args.baseline_bin,
                "commit_simple": measure_commit_latency(args.pgcat_port, cmp.DB_NAME, "simple", args.warmup, args.commit_runs),
                "all_shard_proto": measure_all_shard_protocol(args.pgcat_port, cmp.DB_NAME, args.warmup, args.agg_runs),
            }
            cmp.stop_proc(proxy_proc)
            proxy_proc = None

        repo_dir = args.repo_dir or str(HERE.parent.parent)
        mem_bytes = try_out(["sysctl", "-n", "hw.memsize"])
        build_profile = args.build_profile or ("release" if "/release/" in args.pgcat_bin else ("debug" if "/debug/" in args.pgcat_bin else "unknown"))

        result = {
            "metadata": {
                "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "command": " ".join(sys.argv),
                "git_commit": try_out(["git", "-C", repo_dir, "rev-parse", "--short", "HEAD"]),
                "uncommitted_tree": bool(try_out(["git", "-C", repo_dir, "status", "--porcelain"])),
                "build_profile": build_profile,
                "os": f"{platform.system()} {platform.mac_ver()[0] or platform.release()} ({platform.machine()})",
                "cpu": try_out(["sysctl", "-n", "machdep.cpu.brand_string"]) or platform.processor(),
                "cpu_cores": os.cpu_count(),
                "ram_gb": round(int(mem_bytes) / (1024**3), 1) if mem_bytes.isdigit() else None,
                "pg_version": try_out([str(pg_bin / "postgres"), "--version"]),
                "pg_settings": cmp.PG_SETTINGS,
                "scale_accounts": args.scale,
                "scale_orders": args.scale * 3,
                "commit_runs": args.commit_runs,
                "agg_runs": args.agg_runs,
                "warmup": args.warmup,
            },
            "commit_latency": {
                "simple": commit_simple,
                "prepared": commit_prepared,
            },
            "all_shard_protocol": all_shard_proto,
            "baseline": baseline,
        }

        print(json.dumps(result, indent=2))
        if args.out:
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(result, indent=2) + "\n")
    finally:
        cmp.stop_proc(proxy_proc)
        for n in reversed(nodes):
            n.stop_and_clean()
        if created_tmp:
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
