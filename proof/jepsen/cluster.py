"""The system under test: three shards, each its own Postgres, each behind a
forwarder (forwarder.py), and pgcat in front of the forwarders.

    client -> pgcat :6600 -> forwarder :6610+i -> Postgres :5460+i (shard i)

Postgres runs with its durable defaults (fsync, synchronous_commit, full
page writes on): a shard that is killed keeps what it said it committed.

The Postgres binaries are found as PG_BIN says (default: the directory of
`pg_ctl` on PATH), and pgcat the binary it is given.
"""

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import psutil
import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
HOST = "127.0.0.1"
SHARDS = 3
DATABASE = "bank"
USER = "bank"
PASSWORD = "bank"

PG_CONF = """
listen_addresses = '127.0.0.1'
port = {port}
unix_socket_directories = '{data}'
max_connections = 100
max_prepared_transactions = 100
lock_timeout = '5s'
log_line_prefix = '%m [%p] '
"""

PGCAT_CONF = """
[general]
host = "127.0.0.1"
port = {port}
admin_username = "admin"
admin_password = "admin"
connect_timeout = 1000

[pools.{database}]
pool_mode = "transaction"
default_shard = "all"
automatic_sharding_key = "*.account_id"
query_parser_enabled = true
query_parser_read_write_splitting = true
primary_reads_enabled = true
prepared_statements_cache_size = 500
two_phase_commit = true

[pools.{database}.users.0]
username = "{user}"
password = "{password}"
pool_size = 20
statement_timeout = 0
{shards}"""


def pg_bin(tool):
    directory = os.environ.get("PG_BIN") or os.path.dirname(shutil.which("pg_ctl") or "")
    return os.path.join(directory, tool)


def listening(port):
    try:
        socket.create_connection((HOST, port), timeout=0.2).close()
        return True
    except OSError:
        return False


def start_on(port, command, log, env=None):
    """Starts `command`, which listens on `port`: not if another does."""
    if listening(port):
        raise RuntimeError(f"something else listens on {port}: a process left by an earlier run?")
    return subprocess.Popen(command, stdout=open(log, "a"), stderr=subprocess.STDOUT, env=env)


def wait_for_port(port, seconds=15, process=None):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if process and process.poll() is not None:
            raise RuntimeError(f"{process.args[0]} exited with {process.returncode}")
        if listening(port):
            return
        time.sleep(0.05)
    raise RuntimeError(f"nothing listens on {port} after {seconds}s")


class Shard:
    """One shard's Postgres, in `data`, on `port`."""

    def __init__(self, data, port):
        self.data = data
        self.port = port

    def create(self):
        if os.path.exists(self.data):
            shutil.rmtree(self.data)
        with tempfile.NamedTemporaryFile("w") as pw:
            pw.write("postgres\n")
            pw.flush()
            subprocess.run(
                [pg_bin("initdb"), "-D", self.data, "-U", "postgres", f"--pwfile={pw.name}",
                 "--auth=md5", "-E", "UTF8", "--locale=C"],
                check=True, stdout=subprocess.DEVNULL,
            )
        with open(os.path.join(self.data, "postgresql.conf"), "a") as conf:
            conf.write(PG_CONF.format(port=self.port, data=self.data))
        self.start()
        with self.connect(user="postgres", password="postgres", dbname="postgres") as conn:
            conn.execute(f"CREATE USER {USER} PASSWORD '{PASSWORD}'")
            conn.execute(f"CREATE DATABASE {DATABASE} OWNER {USER}")

    def start(self):
        subprocess.run(
            [pg_bin("pg_ctl"), "-D", self.data, "-l", os.path.join(self.data, "server.log"), "-w", "start"],
            check=True, stdout=subprocess.DEVNULL,
        )

    def stop(self):
        if self.postmaster():
            subprocess.run([pg_bin("pg_ctl"), "-D", self.data, "-m", "fast", "-w", "stop"],
                           check=True, stdout=subprocess.DEVNULL)

    def postmaster(self):
        try:
            with open(os.path.join(self.data, "postmaster.pid")) as pid:
                process = psutil.Process(int(pid.readline()))
            return process if process.is_running() and process.status() != psutil.STATUS_ZOMBIE else None
        except (OSError, ValueError, psutil.NoSuchProcess):
            return None

    def kill(self):
        """kill -9 of the postmaster and every backend: a crash."""
        postmaster = self.postmaster()
        if postmaster is None:
            return
        processes = [postmaster] + postmaster.children(recursive=True)
        for process in processes:
            try:
                process.send_signal(signal.SIGKILL)
            except psutil.NoSuchProcess:
                pass
        psutil.wait_procs(processes, timeout=10)

    def connect(self, user=USER, password=PASSWORD, dbname=DATABASE, **kwargs):
        return psycopg.connect(host=HOST, port=self.port, user=user, password=password,
                               dbname=dbname, autocommit=True, connect_timeout=5, **kwargs)


def home_shards(conn, keys):
    """The shard of each of `keys`, as pgcat's `pg_bigint_hash` puts it: the
    partition Postgres puts it in, of a table partitioned by hash."""
    conn.execute(
        "CREATE TEMP TABLE placed (key bigint) PARTITION BY HASH (key);"
        + "".join(f"CREATE TEMP TABLE placed_{i} PARTITION OF placed FOR VALUES WITH (MODULUS {SHARDS}, REMAINDER {i});"
                  for i in range(SHARDS))
    )
    conn.execute("INSERT INTO placed SELECT unnest(%s::bigint[])", (list(keys),))
    rows = conn.execute("SELECT key, right(tableoid::regclass::text, 1)::int FROM placed").fetchall()
    conn.execute("DROP TABLE placed")
    return dict(rows)


class Forwarder:
    """forwarder.py between pgcat and a shard, and its commands."""

    def __init__(self, port, target, control, log):
        self.port, self.target, self.control, self.log = port, target, control, log
        self.process = None

    def start(self):
        command = [sys.executable, os.path.join(HERE, "forwarder.py"), str(self.port), str(self.target), str(self.control)]
        self.process = start_on(self.port, command, self.log)
        wait_for_port(self.control, process=self.process)
        wait_for_port(self.port, process=self.process)

    def stop(self):
        if self.process:
            self.process.kill()
            self.process.wait()

    def send(self, command, timeout=30):
        with socket.create_connection((HOST, self.control), timeout=timeout) as sock:
            with sock.makefile("rw") as stream:
                stream.write(command + "\n")
                stream.flush()
                return stream.readline().strip()


class Pgcat:
    def __init__(self, binary, port, shard_ports, directory):
        self.port = port
        self.binary = binary
        self.config = os.path.join(directory, "pgcat.toml")
        self.log = os.path.join(directory, "pgcat.log")
        shards = "".join(
            f'\n[pools.{DATABASE}.shards.{i}]\nservers = [["{HOST}", {p}, "primary"]]\ndatabase = "{DATABASE}"\n'
            for i, p in enumerate(shard_ports)
        )
        with open(self.config, "w") as f:
            f.write(PGCAT_CONF.format(port=port, database=DATABASE, user=USER, password=PASSWORD, shards=shards))
        self.process = None

    def start(self):
        env = dict(os.environ, LOG_LEVEL=os.environ.get("LOG_LEVEL", "info"), NO_COLOR="true")
        self.process = start_on(self.port, [self.binary, self.config], self.log, env)
        # macOS checks a new binary for up to half a minute at its first start.
        wait_for_port(self.port, 60, self.process)

    def kill(self):
        if self.process:
            self.process.send_signal(signal.SIGKILL)
            self.process.wait()
            self.process = None

    def connect(self, **kwargs):
        return psycopg.connect(**{"host": HOST, "port": self.port, "user": USER, "password": PASSWORD, "dbname": DATABASE,
                                  "autocommit": True, "connect_timeout": 5, "cursor_factory": psycopg.ClientCursor,
                                  **kwargs})


class Cluster:
    """The shards, their forwarders and pgcat, with ports from `base`:
    pgcat on base, forwarders on base+10+i (controlled on base+20+i), and
    shard i's Postgres on `pg_base`+i. Postgres data goes in `data`, logs
    and pgcat's config in `logs`."""

    def __init__(self, binary, data, logs, base=6600, pg_base=5460):
        os.makedirs(logs, exist_ok=True)
        self.data = data
        self.shards = [Shard(os.path.join(data, f"shard{i}"), pg_base + i) for i in range(SHARDS)]
        self.forwarders = [
            Forwarder(base + 10 + i, pg_base + i, base + 20 + i, os.path.join(logs, f"forwarder{i}.log"))
            for i in range(SHARDS)
        ]
        self.pgcat = Pgcat(binary, base, [f.port for f in self.forwarders], logs)

    def create(self, schema):
        """Makes the shards anew, each with `schema`, and copies pgcat's
        binary into the data directory, so the run keeps it if it is rebuilt
        meanwhile (a clone where the file system has them: no space taken)."""
        pinned = os.path.join(self.data, "pgcat")
        os.makedirs(self.data, exist_ok=True)
        if subprocess.run(["cp", "-c", self.pgcat.binary, pinned], stderr=subprocess.DEVNULL).returncode:
            shutil.copy2(self.pgcat.binary, pinned)
        self.pgcat.binary = pinned
        for shard in self.shards:
            shard.stop()
            shard.create()
            with shard.connect() as conn:
                conn.execute(schema)

    def start(self):
        for shard in self.shards:
            if not shard.postmaster():
                shard.start()
        for forwarder in self.forwarders:
            forwarder.start()
        self.pgcat.start()

    def stop(self):
        self.pgcat.kill()
        for forwarder in self.forwarders:
            forwarder.stop()
        for shard in self.shards:
            shard.stop()
