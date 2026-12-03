#!/usr/bin/env python3
"""Time slow-path and control query shapes through pgcat vs directly on the
unsharded reference database, over simple and extended protocols.

Prints a comparison table with median latency (ms) and pgcat/ref ratio, and
optionally writes raw per-run timings to JSON (--json).
"""

import argparse
import json
import os
import platform
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time

import psycopg

# (label, sql)
QUERIES = [
    (
        "avg by group",
        "SELECT region, avg(score) FROM customers GROUP BY region",
    ),
    (
        "HAVING",
        "SELECT region, count(*) FROM customers GROUP BY region HAVING count(*) > 50000",
    ),
    (
        "DISTINCT",
        "SELECT DISTINCT region FROM customers",
    ),
    (
        "grouped count(DISTINCT)",
        "SELECT region, count(DISTINCT score) FROM customers GROUP BY region",
    ),
    (
        "ungrouped count(DISTINCT)",
        "SELECT count(DISTINCT score) FROM customers",
    ),
    (
        "top-N by aggregate",
        "SELECT region, count(*) FROM customers GROUP BY region ORDER BY count(*) DESC LIMIT 5",
    ),
    (
        "ORDER BY expression",
        "SELECT customer_id, score FROM customers ORDER BY score + 1 DESC LIMIT 20",
    ),
    (
        "IN subquery on key",
        "SELECT count(*) FROM customers WHERE customer_id IN "
        "(SELECT customer_id FROM orders WHERE status = 'refunded')",
    ),
    (
        "EXISTS subquery on key",
        "SELECT count(*) FROM customers c WHERE EXISTS "
        "(SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.status = 'refunded')",
    ),
    (
        "GROUP BY sharding key",
        "SELECT customer_id, count(DISTINCT status) FROM orders "
        "GROUP BY customer_id ORDER BY customer_id LIMIT 20",
    ),
    (
        'ORDER BY text COLLATE "C"',
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C" LIMIT 20',
    ),
    (
        "ctrl: count/sum by group",
        "SELECT region, count(*), sum(score) FROM customers GROUP BY region",
    ),
    (
        "ctrl: ORDER BY col LIMIT",
        "SELECT customer_id, score FROM customers ORDER BY score DESC LIMIT 20",
    ),
]

SPILL_QUERY = (
    "spill past scatter_memory_limit",
    "SELECT customer_id, name FROM customers ORDER BY score + 0 DESC, customer_id OFFSET 500000 LIMIT 20",
)


def _pgcat_config(prefix, pg_host, pg_port, pgcat_port, shards, user, password, scatter_mem):
    shard_blocks = "".join(
        f'\n[pools.{prefix}.shards.{i}]\n'
        f'servers = [["{pg_host}", {pg_port}, "primary"]]\n'
        f'database = "{prefix}_shard{i}"\n'
        for i in range(shards)
    )
    return f"""[general]
host = "127.0.0.1"
port = {pgcat_port}
admin_username = "admin_user"
admin_password = "admin_pass"

[pools.{prefix}]
pool_mode = "transaction"
default_shard = "all"
automatic_sharding_key = "*.customer_id"
query_parser_enabled = true
query_parser_read_write_splitting = true
primary_reads_enabled = true
prepared_statements_cache_size = 500
scatter_memory_limit = {scatter_mem}

[pools.{prefix}.users.0]
username = "{user}"
password = "{password}"
pool_size = 10
statement_timeout = 0
{shard_blocks}"""


class PgcatRunner:
    def __init__(self, binary, config_text, port):
        self.binary = binary
        self.config_text = config_text
        self.port = port
        self._tmp = None
        self._proc = None

    def __enter__(self):
        self._tmp = tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False)
        self._tmp.write(self.config_text)
        self._tmp.close()
        self._proc = subprocess.Popen(
            [self.binary, self._tmp.name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if self._proc.poll() is not None:
                err = self._proc.stderr.read().decode(errors="replace")
                raise RuntimeError(f"pgcat exited early ({self._proc.returncode}):\n{err}")
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"pgcat did not listen on 127.0.0.1:{self.port} within 10s")

    def __exit__(self, *_):
        if self._proc is not None and self._proc.poll() is None:
            self._proc.send_signal(signal.SIGTERM)
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait()
        if self._tmp is not None:
            try:
                os.unlink(self._tmp.name)
            except OSError:
                pass


def _connect(host, port, dbname, user, password, protocol):
    kwargs = dict(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        autocommit=True,
    )
    if protocol == "simple":
        kwargs["cursor_factory"] = psycopg.ClientCursor
    elif protocol == "extended":
        kwargs["prepare_threshold"] = None
    elif protocol == "prepared":
        kwargs["prepare_threshold"] = 0
    else:
        raise ValueError(f"unknown protocol: {protocol}")
    return psycopg.connect(**kwargs)


def _time_query(conn, sql, warmup, runs):
    """Return (times_ms, row_count, error_str)."""
    row_count = None
    try:
        for _ in range(warmup):
            cur = conn.execute(sql)
            row_count = len(cur.fetchall())
        times = []
        for _ in range(runs):
            t0 = time.perf_counter()
            cur = conn.execute(sql)
            rows = cur.fetchall()
            times.append((time.perf_counter() - t0) * 1000.0)
            row_count = len(rows)
        return times, row_count, None
    except psycopg.Error as exc:
        code = getattr(exc, "sqlstate", None) or type(exc).__name__
        msg = str(exc).splitlines()[0]
        return [], row_count, f"{code}: {msg}"


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--pgcat-binary",
        default=os.environ.get("PGCAT_BINARY", "./target/debug/pgcat"),
        help="path to pgcat binary (default: $PGCAT_BINARY or ./target/debug/pgcat)",
    )
    p.add_argument("--pgcat-port", type=int, default=6640)
    p.add_argument(
        "--no-start-pgcat",
        action="store_true",
        help="connect to an already-running pgcat on --pgcat-port",
    )
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PGCAT_TEST_PG_PORT", "5432")),
        help="Postgres port (default: $PGCAT_TEST_PG_PORT or 5432)",
    )
    p.add_argument("--prefix", default="bench")
    p.add_argument("--shards", type=int, default=3)
    p.add_argument("--user", default="sharding_user")
    p.add_argument("--password", default="sharding_user")
    p.add_argument(
        "--scatter-memory-limit",
        type=int,
        default=512 * 1024 * 1024,
        help="pgcat scatter_memory_limit in bytes (default: 512 MiB)",
    )
    p.add_argument(
        "--spill-memory-limit",
        type=int,
        default=4 * 1024 * 1024,
        help="scatter_memory_limit in bytes for the spill case (default: 4 MiB; 0 disables)",
    )
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument(
        "--protocols",
        nargs="+",
        default=["simple", "extended"],
        choices=["simple", "extended", "prepared"],
    )
    p.add_argument("--filter", default=None, help="substring filter on query label")
    p.add_argument("--repo-dir", default="", help="git repo path for commit/dirty metadata")
    p.add_argument("--build-profile", default="", help="build profile label (auto-detected if omitted)")
    p.add_argument("--json", dest="json_out", default=None, help="write raw results to JSON file")
    args = p.parse_args()

    selected = [
        (label, sql)
        for label, sql in QUERIES
        if args.filter is None or args.filter.lower() in label.lower()
    ]

    def run_all(queries_to_run, print_header=True):
        results = []
        if print_header:
            header = (
                f"{'Query':<31} {'Proto':<8} {'Ref (ms)':>10} {'PgCat (ms)':>11} "
                f"{'Ratio':>8} {'<=2x':>5} {'Rows':>7}  Note"
            )
            print(header, flush=True)
            print("-" * len(header), flush=True)

        for proto in args.protocols:
            with (
                _connect(args.host, args.port, f"{args.prefix}_ref", args.user, args.password, proto) as ref_conn,
                _connect("127.0.0.1", args.pgcat_port, args.prefix, args.user, args.password, proto) as pgcat_conn,
            ):
                for label, sql in queries_to_run:
                    ref_times, ref_rows, ref_err = _time_query(ref_conn, sql, args.warmup, args.runs)
                    pgcat_times, pgcat_rows, pgcat_err = _time_query(pgcat_conn, sql, args.warmup, args.runs)

                    ref_med = statistics.median(ref_times) if ref_times else None
                    pgcat_med = statistics.median(pgcat_times) if pgcat_times else None
                    ratio = (pgcat_med / ref_med) if (ref_med and pgcat_med) else None

                    note = ""
                    if ref_err:
                        note = f"ref ERR {ref_err}"
                    elif pgcat_err:
                        note = f"ERR {pgcat_err}"
                    elif pgcat_rows != ref_rows:
                        note = f"ROW MISMATCH pgcat={pgcat_rows} ref={ref_rows}"

                    within_2x = bool(not note and ratio is not None and ratio <= 2.0)
                    w2_s = "yes" if within_2x else "no"
                    ref_s = f"{ref_med:10.1f}" if ref_med is not None else f"{'ERR':>10}"
                    pgcat_s = f"{pgcat_med:11.1f}" if pgcat_med is not None else f"{'ERR':>11}"
                    ratio_s = f"{ratio:7.2f}x" if ratio is not None else f"{'-':>8}"
                    rows_s = f"{ref_rows:7d}" if ref_rows is not None else f"{'-':>7}"
                    print(f"{label:<31} {proto:<8} {ref_s} {pgcat_s} {ratio_s} {w2_s:>5} {rows_s}  {note}", flush=True)

                    results.append(
                        {
                            "label": label,
                            "sql": sql,
                            "protocol": proto,
                            "ref_ms": ref_times,
                            "ref_median_ms": ref_med,
                            "ref_rows": ref_rows,
                            "ref_error": ref_err,
                            "pgcat_ms": pgcat_times,
                            "pgcat_median_ms": pgcat_med,
                            "pgcat_rows": pgcat_rows,
                            "pgcat_error": pgcat_err,
                            "ratio": ratio,
                            "within_2x": within_2x,
                        }
                    )
        return results

    if args.no_start_pgcat:
        results = run_all(selected)
    else:
        cfg = _pgcat_config(
            args.prefix,
            args.host,
            args.port,
            args.pgcat_port,
            args.shards,
            args.user,
            args.password,
            args.scatter_memory_limit,
        )
        with PgcatRunner(args.pgcat_binary, cfg, args.pgcat_port):
            results = run_all(selected)

        if args.spill_memory_limit > 0 and (args.filter is None or args.filter.lower() in SPILL_QUERY[0].lower()):
            spill_cfg = _pgcat_config(
                args.prefix,
                args.host,
                args.port,
                args.pgcat_port,
                args.shards,
                args.user,
                args.password,
                args.spill_memory_limit,
            )
            with PgcatRunner(args.pgcat_binary, spill_cfg, args.pgcat_port):
                results.extend(run_all([SPILL_QUERY], print_header=False))

    if args.json_out:
        def _try_out(cmd):
            try:
                r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5)
                return r.stdout.strip().splitlines()[0] if r.stdout.strip() else ""
            except Exception:
                return ""

        repo_dir = args.repo_dir or os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        git_commit = _try_out(["git", "-C", repo_dir, "rev-parse", "--short", "HEAD"])
        git_dirty = bool(_try_out(["git", "-C", repo_dir, "status", "--porcelain"]))
        build_profile = args.build_profile
        if not build_profile:
            if "/release/" in args.pgcat_binary:
                build_profile = "release"
            elif "/debug/" in args.pgcat_binary:
                build_profile = "debug"
            else:
                build_profile = "unknown"

        pg_version = ""
        pg_settings = {}
        try:
            with _connect(args.host, args.port, f"{args.prefix}_ref", args.user, args.password, "simple") as c:
                pg_version = c.execute("SHOW server_version").fetchone()[0]
                for k in ("fsync", "synchronous_commit", "shared_buffers", "work_mem", "max_connections"):
                    pg_settings[k] = c.execute(f"SHOW {k}").fetchone()[0]
        except Exception:
            pass

        mem_bytes = _try_out(["sysctl", "-n", "hw.memsize"])
        os.makedirs(os.path.dirname(os.path.abspath(args.json_out)), exist_ok=True)
        with open(args.json_out, "w") as f:
            json.dump(
                {
                    "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "command": " ".join(sys.argv),
                    "git_commit": git_commit,
                    "uncommitted_tree": git_dirty,
                    "build_profile": build_profile,
                    "os": f"{platform.system()} {platform.mac_ver()[0] or platform.release()} ({platform.machine()})",
                    "cpu": _try_out(["sysctl", "-n", "machdep.cpu.brand_string"]) or platform.processor(),
                    "cpu_cores": os.cpu_count(),
                    "ram_gb": round(int(mem_bytes) / (1024**3), 1) if mem_bytes.isdigit() else None,
                    "pg_version": pg_version,
                    "pg_settings": pg_settings,
                    "pgcat_binary": args.pgcat_binary,
                    "prefix": args.prefix,
                    "shards": args.shards,
                    "warmup": args.warmup,
                    "runs": args.runs,
                    "scatter_memory_limit": args.scatter_memory_limit,
                    "results": results,
                },
                f,
                indent=2,
            )


if __name__ == "__main__":
    main()
