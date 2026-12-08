"""A resharding's cutover (CONFIG.md, "The cutover") pauses the pool, and
waits for the clients to give back the servers of the old shards: those in a
transaction finish it, on the old shards, and go on, on the new ones. One that
reaches another shard after the pause isn't kept waiting for the pause that
waits for it. A transaction that holds no server yet waits like any client:
it doesn't start on the old shards once the cutover may be past waiting.

Each test moves the rows of two shards to two others, on a Postgres of its
own: a resharding needs `wal_level = logical`.
"""

import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time

import psycopg
import pytest

from utils import PgcatProcess

PORT = 6611
HOST = "127.0.0.1"
USER = "sharding_user"
POOL = "cutover"
OLD = ["cutover_old0", "cutover_old1"]
NEW = ["cutover_new0", "cutover_new1"]
SCHEMA = "CREATE TABLE accounts (customer_id bigint PRIMARY KEY, v integer NOT NULL);"
KEYS = range(1, 9)
# The cutover gives up after 5 seconds: a client's wait well under that
# wasn't for the pause.
QUICK = 2.0

CONF = """
listen_addresses = '127.0.0.1'
port = {port}
unix_socket_directories = ''
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
max_prepared_transactions = 10
fsync = off
"""


def pg_bin():
    for directory in [os.environ.get("PG_BIN"), os.path.dirname(shutil.which("pg_ctl") or "")]:
        if directory and all(os.path.exists(os.path.join(directory, tool)) for tool in ("initdb", "pg_ctl")):
            return directory
    pytest.fail("needs the Postgres server (initdb, pg_ctl, postgres): set PG_BIN to its bin directory")


def free_port():
    with socket.socket() as sock:
        sock.bind((HOST, 0))
        return sock.getsockname()[1]


class Postgres:
    """A Postgres of its own, in a temporary directory, that can replicate."""

    def __init__(self):
        self.bin = pg_bin()
        self.data = tempfile.mkdtemp(prefix="pgcat-cutover-")
        self.port = free_port()
        try:
            self.pg("initdb", "-D", self.data, "-U", "postgres", "--auth=trust", "--locale=C", "-E", "UTF8")
            with open(os.path.join(self.data, "postgresql.conf"), "a") as conf:
                conf.write(CONF.format(port=self.port))
            self.pg("pg_ctl", "-D", self.data, "-l", os.path.join(self.data, "log"), "-w", "start")
            with self.connect("postgres", user="postgres") as admin:
                admin.execute(f"CREATE ROLE {USER} LOGIN REPLICATION PASSWORD '{USER}'")
                for db in OLD + NEW:
                    admin.execute(f'CREATE DATABASE "{db}" OWNER {USER}')
            for db in OLD + NEW:
                with self.connect(db) as conn:
                    conn.execute(SCHEMA)
        except BaseException:
            self.remove()
            raise

    def pg(self, tool, *args):
        done = subprocess.run([os.path.join(self.bin, tool), *args], capture_output=True, text=True)
        assert done.returncode == 0, f"{tool} failed ({done.returncode}):\n{done.stdout}{done.stderr}"

    def connect(self, dbname, user=USER):
        return psycopg.connect(host=HOST, port=self.port, user=user, dbname=dbname, autocommit=True)

    def rows(self, dbs):
        found = {}
        for db in dbs:
            with self.connect(db) as conn:
                found.update(conn.execute("SELECT customer_id, v FROM accounts").fetchall())
        return found

    def shard_of(self, key):
        for shard, db in enumerate(OLD):
            with self.connect(db) as conn:
                if conn.execute("SELECT 1 FROM accounts WHERE customer_id = %s", (key,)).fetchone():
                    return shard

    def remove(self):
        subprocess.run([os.path.join(self.bin, "pg_ctl"), "-D", self.data, "-m", "immediate", "stop"],
                       capture_output=True)
        shutil.rmtree(self.data, ignore_errors=True)


def shards(port, dbs, section):
    return "".join(
        f'\n[pools.{POOL}.{section}.{i}]\nservers = [["{HOST}", {port}, "primary"]]\ndatabase = "{db}"\n'
        for i, db in enumerate(dbs)
    )


def config(port, two_phase=False):
    return f"""
[general]
host = "{HOST}"
port = {PORT}
admin_username = "admin_user"
admin_password = "admin_pass"

[pools.{POOL}]
pool_mode = "transaction"
default_shard = "all"
automatic_sharding_key = "*.customer_id"
query_parser_enabled = true
query_parser_read_write_splitting = true
primary_reads_enabled = true
prepared_statements_cache_size = 500
sharding_function = "pg_bigint_hash"
two_phase_commit = {str(two_phase).lower()}

[pools.{POOL}.users.0]
username = "{USER}"
password = "{USER}"
pool_size = 10
statement_timeout = 0
{shards(port, OLD, "shards")}
[pools.{POOL}.reshard]
{shards(port, NEW, "reshard.shards")}"""


class Moving:
    """A pgcat whose pool `POOL` is moving to its new shards, which follow."""

    def __init__(self, postgres, two_phase=False):
        self.postgres = postgres
        if two_phase:
            # The new shards have every table of the old ones, the one pgcat
            # makes for its decisions too.
            for db in NEW:
                with postgres.connect(db) as conn:
                    conn.execute("CREATE TABLE public.pgcat_decisions (id uuid PRIMARY KEY, pool text NOT NULL)")
        self.pgcat = PgcatProcess(config(postgres.port, two_phase), PORT).start()
        try:
            with self.connect() as conn:
                for key in KEYS:
                    conn.execute(f"INSERT INTO accounts (customer_id, v) VALUES ({key}, 0)")
            self.admin(f"RESHARD START {POOL},{USER}")
            deadline = time.monotonic() + 30
            while {row[2] for row in self.admin("RESHARD STATUS")} != {"streaming"}:
                assert time.monotonic() < deadline, self.admin("RESHARD STATUS")
                time.sleep(0.1)
        except BaseException:
            self.stop()
            raise
        # A key of each old shard.
        self.keys = [next(key for key in KEYS if postgres.shard_of(key) == shard) for shard in range(2)]

    def connect(self, **kwargs):
        return psycopg.connect(host=HOST, port=PORT, user=USER, password=USER, dbname=POOL,
                               autocommit=True, **kwargs)

    def admin(self, sql):
        with psycopg.connect(host=HOST, port=PORT, user="admin_user", password="admin_pass",
                             dbname="pgcat", autocommit=True) as admin:
            cur = admin.execute(sql)
            return cur.fetchall() if cur.description else cur.statusmessage

    def paused(self):
        with psycopg.connect(host=HOST, port=PORT, user="admin_user", password="admin_pass",
                             dbname="pgcat", autocommit=True) as admin:
            cur = admin.execute("SHOW DATABASES")
            column = [c.name for c in cur.description].index("paused")
            return any(int(row[column]) for row in cur.fetchall())

    def cutover(self):
        """Starts `RESHARD CUTOVER` and returns once the pool is paused: a
        function that waits for its outcome, None if it cut over."""
        outcome = {}

        def run():
            try:
                self.admin(f"RESHARD CUTOVER {POOL}")
                outcome["error"] = None
            except psycopg.Error as error:
                outcome["error"] = str(error)

        thread = threading.Thread(target=run)
        thread.start()
        deadline = time.monotonic() + 5
        while not self.paused() and "error" not in outcome:
            assert time.monotonic() < deadline, "the cutover didn't pause the pool"
            time.sleep(0.01)

        def ended():
            thread.join(15)
            assert not thread.is_alive(), "the cutover didn't end"
            return outcome["error"]

        return ended

    def done(self):
        return {row[2] for row in self.admin("RESHARD STATUS")} == {"done"}

    def stop(self):
        self.pgcat.stop()


@pytest.fixture
def moving(request):
    postgres = Postgres()
    try:
        moving = Moving(postgres, getattr(request, "param", False))
        try:
            yield moving
        finally:
            moving.stop()
    finally:
        postgres.remove()


def quick(run):
    """Whether `run` returns, or raises, well before the cutover gives up.
    It's left running if not: what ends the pause lets it end."""
    ended = threading.Event()
    failed = []

    def running():
        try:
            run()
        except Exception as error:
            failed.append(error)
        ended.set()

    threading.Thread(target=running, daemon=True).start()
    if not ended.wait(QUICK):
        return False
    if failed:
        raise failed[0]
    return True


BUMP = "UPDATE accounts SET v = v + 100 WHERE customer_id = {}"

# The shards of a transaction commit one after another, or in two phases:
# both while the pool is paused.
COMMITS = pytest.mark.parametrize("moving", [False, True], ids=["one_phase", "two_phase"], indirect=True)


@COMMITS

@pytest.mark.parametrize("prepare", [False, True], ids=["simple", "extended"])
def test_a_transaction_open_at_the_cutover_reaches_another_shard_and_commits(moving, prepare):
    first, second = moving.keys
    with moving.connect() as conn:
        conn.execute("BEGIN", prepare=prepare)
        conn.execute(BUMP.format(first), prepare=prepare)
        ended = moving.cutover()
        # The shard the transaction hasn't reached yet, and its COMMIT.
        assert quick(lambda: conn.execute(BUMP.format(second), prepare=prepare))
        assert quick(lambda: conn.execute("COMMIT", prepare=prepare))
    assert ended() is None
    assert moving.done()
    # Nothing it wrote is left behind on the old shards.
    assert moving.postgres.rows(NEW) == {key: 100 if key in (first, second) else 0 for key in KEYS}
    with moving.connect() as conn:
        assert conn.execute(f"SELECT v FROM accounts WHERE customer_id = {second}").fetchone() == (100,)


@COMMITS
def test_a_statement_on_several_shards_in_a_transaction_open_at_the_cutover_commits(moving):
    first, _ = moving.keys
    with moving.connect() as conn:
        conn.execute("BEGIN")
        conn.execute(BUMP.format(first))
        ended = moving.cutover()
        assert quick(lambda: conn.execute("UPDATE accounts SET v = v + 1"))
        assert quick(lambda: conn.execute("COMMIT"))
    assert ended() is None
    assert moving.done()
    assert moving.postgres.rows(NEW) == {key: 101 if key == first else 1 for key in KEYS}


def test_a_transaction_that_holds_no_server_yet_waits_for_the_cutover(moving):
    first, second = moving.keys
    waiter = moving.connect()
    with moving.connect() as holder:
        # The holder keeps the cutover waiting; the waiter's transaction has
        # begun, but is on no shard yet.
        holder.execute("BEGIN")
        holder.execute(BUMP.format(first))
        waiter.execute("BEGIN")
        ended = moving.cutover()

        outcome = {}

        def write():
            try:
                waiter.execute(BUMP.format(second))
                waiter.execute("COMMIT")
                outcome["error"] = None
            except psycopg.Error as error:
                outcome["error"] = error

        thread = threading.Thread(target=write)
        thread.start()
        time.sleep(0.5)
        # On the old shards, its write could come after the cutover had
        # stopped waiting for them: it waits for the cutover.
        assert "error" not in outcome, "a transaction began on the old shards while the pool was paused"
        holder.execute("COMMIT")
        assert ended() is None
        thread.join(10)
        assert not thread.is_alive()
    # A transaction begun on the old shards doesn't go on on the new ones.
    waiter.close()

    # It didn't write the old shards behind the cutover's back: refused,
    # or written on the new shards.
    new = moving.postgres.rows(NEW)
    assert new[second] == (0 if outcome["error"] else 100)
    assert new[first] == 100
    with moving.connect() as conn:
        assert conn.execute("SELECT count(*) FROM accounts").fetchone() == (len(KEYS),)


def test_a_statement_on_several_shards_sent_during_the_cutover_waits_for_it(moving):
    first, _ = moving.keys
    with moving.connect() as holder, moving.connect() as other:
        holder.execute("BEGIN")
        holder.execute(BUMP.format(first))
        ended = moving.cutover()

        outcome = {}

        def write():
            try:
                other.execute("UPDATE accounts SET v = v + 1")
                outcome["error"] = None
            except psycopg.Error as error:
                outcome["error"] = error

        thread = threading.Thread(target=write)
        thread.start()
        time.sleep(0.5)
        assert "error" not in outcome, "a statement began on the old shards while the pool was paused"
        holder.execute("COMMIT")
        assert ended() is None
        thread.join(10)
        assert not thread.is_alive()
    # Refused, or written on the new shards, on all of them or none.
    bump = 0 if outcome["error"] else 1
    assert moving.postgres.rows(NEW) == {key: bump + (100 if key == first else 0) for key in KEYS}


def test_a_transaction_idle_past_the_deadline_leaves_the_pool_on_its_old_shards(moving):
    first, second = moving.keys
    with moving.connect() as conn:
        conn.execute("BEGIN")
        conn.execute(BUMP.format(first))
        error = moving.cutover()()
        assert "clients still held 1 servers of the old shards" in error
        assert not moving.paused()
        assert not moving.done()
        # The transaction goes on, on the old shards, and so do the others.
        conn.execute(BUMP.format(second))
        conn.execute("COMMIT")
    with moving.connect() as conn:
        assert conn.execute("SELECT sum(v) FROM accounts").fetchone() == (200,)
    # Nothing holds it up now.
    assert moving.cutover()() is None
    assert moving.postgres.rows(NEW) == {key: 100 if key in (first, second) else 0 for key in KEYS}


def test_pause_lets_a_transaction_finish_on_another_shard_and_holds_new_ones_until_resume(moving):
    first, second = moving.keys
    with moving.connect() as conn, moving.connect() as other:
        conn.execute("BEGIN")
        conn.execute(BUMP.format(first))
        moving.admin(f"PAUSE {POOL},{USER}")
        try:
            assert quick(lambda: conn.execute(BUMP.format(second)))
            assert quick(lambda: conn.execute("COMMIT"))

            done = threading.Event()
            thread = threading.Thread(target=lambda: (other.execute(BUMP.format(first)), done.set()))
            thread.start()
            assert not done.wait(1), "a statement ran while the pool was paused"
        finally:
            moving.admin(f"RESUME {POOL},{USER}")
        assert done.wait(5)
        thread.join()
    with moving.connect() as conn:
        assert conn.execute(f"SELECT v FROM accounts WHERE customer_id = {first}").fetchone() == (200,)
