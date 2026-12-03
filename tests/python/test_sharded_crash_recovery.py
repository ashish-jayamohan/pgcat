"""pgcat dies (kill -9) in the middle of a transaction's two-phase commit
on three shards (CONFIG.md, `two_phase_commit`): once a pgcat with the pool
runs again, no shard keeps a prepared transaction, and the transaction is
on every shard or on none, on every shard if the client was told so.

A shard's part of the COMMIT is held back where the test wants it: every
shard has a trigger, checked at COMMIT (so as the shard prepares, or
commits), that waits for an advisory lock the test holds on that shard.
"""

import glob
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time

import psycopg
import pytest

from sharded import PG_HOST, PG_PORT, SCHEMA, SUPERUSER, USER, Sharded, _connect, rows
from utils import frontend, raw_connection

PORT = 6596
SECOND_PORT = 6597

# Checked as the transaction prepares or commits: waits while someone
# holds the advisory lock HELD of the shard.
HELD = 4242
HOLD_BACK = f"""
CREATE FUNCTION wait_while_held() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared({HELD});
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER held_back AFTER UPDATE ON customers
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wait_while_held();
"""

BUMP = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = {}"


@pytest.fixture
def cluster():
    cluster = Sharded("crash", PORT).create(SCHEMA).load(rows())
    for shard in range(3):
        with cluster.shard(shard) as conn:
            conn.execute(HOLD_BACK)
    cluster.start()
    yield cluster
    cluster.stop()


def keys(cluster):
    """A customer of each shard, by shard."""
    found = []
    for shard in range(3):
        with cluster.shard(shard) as conn:
            found.append(conn.execute("SELECT min(customer_id) FROM customers").fetchone()[0])
    return found


class Holder:
    """Holds the lock that the trigger of some shards waits for."""

    def __init__(self, cluster, shards):
        self.conns = {shard: cluster.shard(shard) for shard in shards}
        for conn in self.conns.values():
            conn.execute("SELECT pg_advisory_lock(%s)", (HELD,))

    def release(self, shard):
        self.conns.pop(shard).close()

    def release_all(self):
        for shard in list(self.conns):
            self.release(shard)


def waiting(cluster, shard, statement):
    """The backend of `shard` that waits for the lock in `statement`."""
    with cluster.shard(shard) as conn:
        row = conn.execute(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database()"
            " AND wait_event_type = 'Lock' AND starts_with(query, %s)",
            (statement,),
        ).fetchone()
    return row and row[0]


def wait_for(condition, seconds=10):
    deadline = time.time() + seconds
    while not (found := condition()):
        assert time.time() < deadline, "timed out"
        time.sleep(0.05)
    return found


def begin_commit(cluster):
    """A client's transaction with a write on every shard, its COMMIT sent
    and not answered yet: the client's socket, and how to read a reply."""
    sock, message = raw_connection(cluster.port, cluster.name, timeout=10)

    def query(sql):
        sock.sendall(frontend(b"Q", sql.encode() + b"\0"))
        codes = []
        while (code := message()[0]) != b"Z":
            codes.append(code)
        assert b"E" not in codes, sql

    query("BEGIN")
    for key in keys(cluster):
        query(BUMP.format(key))
    sock.sendall(frontend(b"Q", b"COMMIT\0"))
    return sock, message


def replies(message):
    """The client's messages up to its ReadyForQuery."""
    got = []
    while (reply := message())[0] != b"Z":
        got.append(reply)
    return got


def preparing(cluster):
    """The shards whose PREPARE TRANSACTION waits, once two of them do: the
    third is the deciding shard."""
    def two():
        shards = [s for s in range(3) if waiting(cluster, s, "PREPARE TRANSACTION")]
        return shards if len(shards) == 2 else None

    return wait_for(two)


def kill(cluster):
    cluster.pgcat.process.kill()
    cluster.pgcat.process.wait()


def recovered(cluster, committed):
    """Once a pgcat with the pool runs again: no prepared transaction is
    left, and every shard has the transaction's writes if `committed`, none
    of them if not."""
    wait_for(lambda: cluster.prepared_transactions() == [], 30)
    if committed:
        with cluster.ref() as ref:
            for key in keys(cluster):
                ref.execute(BUMP.format(key))
    cluster.check_data()


def test_killed_while_a_statement_waits(cluster):
    """Before the COMMIT: the last write waits for a row another holds."""
    sock, _ = raw_connection(cluster.port, cluster.name, timeout=10)
    a, b, c = keys(cluster)
    with cluster.shard(2) as other:
        other.execute("BEGIN")
        other.execute(BUMP.format(c))
        for sql in ("BEGIN", BUMP.format(a), BUMP.format(b), BUMP.format(c)):
            sock.sendall(frontend(b"Q", sql.encode() + b"\0"))
        wait_for(lambda: waiting(cluster, 2, "UPDATE"))
        kill(cluster)
        other.execute("ROLLBACK")
    cluster.start()
    recovered(cluster, committed=False)


def test_killed_before_any_shard_prepared(cluster):
    holder = Holder(cluster, range(3))
    begin_commit(cluster)
    preparing(cluster)
    kill(cluster)
    # The shards that were preparing go on and prepare: pgcat is gone.
    holder.release_all()
    wait_for(lambda: len(cluster.prepared_transactions()) == 2)
    cluster.start()
    recovered(cluster, committed=False)


def test_killed_after_one_shard_prepared(cluster):
    holder = Holder(cluster, range(3))
    begin_commit(cluster)
    first, second = preparing(cluster)
    holder.release(first)
    wait_for(lambda: len(cluster.prepared_transactions()) == 1)
    kill(cluster)
    holder.release_all()
    wait_for(lambda: len(cluster.prepared_transactions()) == 2)
    cluster.start()
    recovered(cluster, committed=False)


def all_prepared(cluster):
    """Holds the commit back with every shard but the deciding one
    prepared, and the deciding one's COMMIT waiting: returns the holder, the
    deciding shard and its backend, and how to read the client's reply."""
    holder = Holder(cluster, range(3))
    _, message = begin_commit(cluster)
    participants = preparing(cluster)
    (decider,) = set(range(3)) - set(participants)
    for shard in participants:
        holder.release(shard)
    wait_for(lambda: len(cluster.prepared_transactions()) == 2)
    backend = wait_for(lambda: waiting(cluster, decider, "COMMIT"))
    return holder, decider, backend, lambda: replies(message)


def test_killed_before_the_deciding_shard_commits(cluster):
    holder, decider, backend, _ = all_prepared(cluster)
    kill(cluster)
    # The deciding shard's transaction ends with its connection, unless it
    # was committing: so end it as a crash of that shard would.
    with cluster.shard(decider) as conn:
        conn.execute("SELECT pg_terminate_backend(%s)", (backend,))
    holder.release_all()
    cluster.start()
    recovered(cluster, committed=False)


def test_killed_while_the_deciding_shard_commits(cluster):
    """The deciding shard goes on committing after pgcat is gone."""
    holder, _, _, _ = all_prepared(cluster)
    kill(cluster)
    holder.release_all()
    cluster.start()
    recovered(cluster, committed=True)


def test_restarted_while_the_deciding_shard_commits(cluster):
    """The pgcat that starts leaves the prepared transactions alone while
    the deciding one is open, and ends them once it has committed."""
    holder, decider, _, _ = all_prepared(cluster)
    kill(cluster)
    cluster.start()
    time.sleep(1)
    assert len(cluster.prepared_transactions()) == 2
    holder.release_all()
    wait_for(lambda: waiting(cluster, decider, "COMMIT") is None)
    recovered(cluster, committed=True)


def killed_once_decided(cluster):
    """pgcat is stopped as the deciding shard commits, and killed after,
    before it ends a prepared transaction: returns the deciding shard."""
    holder, decider, _, _ = all_prepared(cluster)
    cluster.pgcat.process.send_signal(signal.SIGSTOP)
    holder.release_all()
    wait_for(lambda: waiting(cluster, decider, "COMMIT") is None)
    assert len(cluster.prepared_transactions()) == 2
    kill(cluster)
    return decider


def test_killed_after_the_deciding_shard_committed(cluster):
    killed_once_decided(cluster)
    cluster.start()
    recovered(cluster, committed=True)


def test_killed_after_the_client_was_told(cluster):
    _, message = begin_commit(cluster)
    assert replies(message) == [(b"C", b"COMMIT\0")]
    kill(cluster)
    cluster.start()
    recovered(cluster, committed=True)


# Shards down while pgcat recovers


def prepared_by_shard(cluster):
    """The shards that have prepared transactions left, read from the
    reference's database: a shard that is down can't be asked."""
    with cluster.ref() as conn:
        found = conn.execute("SELECT database FROM pg_prepared_xacts").fetchall()
    return sorted(cluster.shard_dbs.index(db) for (db,) in found if db in cluster.shard_dbs)


def down(cluster, shard):
    """No one can connect to `shard`'s database, and its connections end."""
    db = cluster.shard_dbs[shard]
    with cluster.ref() as conn:
        conn.execute(f'ALTER DATABASE "{db}" ALLOW_CONNECTIONS false')
        conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s", (db,))


def up(cluster, shard):
    with cluster.ref() as conn:
        conn.execute(f'ALTER DATABASE "{cluster.shard_dbs[shard]}" ALLOW_CONNECTIONS true')


def test_the_deciding_shard_down_while_pgcat_recovers(cluster):
    """The prepared transactions are left alone while the deciding shard
    can't say how its transaction ended, and ended once it can."""
    decider = killed_once_decided(cluster)
    down(cluster, decider)
    try:
        cluster.start()
        # The pass at startup, and one every 10 seconds after.
        time.sleep(11)
        assert len(prepared_by_shard(cluster)) == 2
    finally:
        up(cluster, decider)
    recovered(cluster, committed=True)


def test_a_prepared_shard_down_while_pgcat_recovers(cluster):
    """The shards that are up are ended, and the one that is down once it is
    up again."""
    decider = killed_once_decided(cluster)
    gone, other = sorted(set(range(3)) - {decider})
    down(cluster, gone)
    try:
        cluster.start()
        wait_for(lambda: prepared_by_shard(cluster) == [gone])
    finally:
        up(cluster, gone)
    recovered(cluster, committed=True)


# Two pgcats with the same pool


def second(cluster):
    """Another pgcat with the same pool, on its own port."""
    return Sharded(cluster.name, SECOND_PORT).start()


def test_a_second_pgcat_leaves_a_commit_going_on_alone(cluster):
    """A pgcat that starts while another is committing doesn't end the
    other's prepared transactions."""
    holder, _, _, reply = all_prepared(cluster)
    other = second(cluster)
    try:
        time.sleep(11)
        assert len(cluster.prepared_transactions()) == 2
        holder.release_all()
        assert reply() == [(b"C", b"COMMIT\0")]
        recovered(cluster, committed=True)
    finally:
        other.stop()


def test_two_pgcats_recover_the_same_transactions(cluster):
    """Both end them, as the deciding shard did, and both go on."""
    killed_once_decided(cluster)
    other = second(cluster)
    try:
        cluster.start()
        recovered(cluster, committed=True)
        for pgcat in (cluster, other):
            assert pgcat.pgcat.process.poll() is None
            with pgcat.connect() as conn:
                assert conn.execute("SELECT count(*) FROM customers").fetchone()[0] > 0
    finally:
        other.stop()


def trios(cluster, count):
    """`count` sets of three customers, one of each shard."""
    found = []
    for shard in range(3):
        with cluster.shard(shard) as conn:
            found.append([key for (key,) in conn.execute(
                "SELECT customer_id FROM customers ORDER BY customer_id LIMIT %s", (count,))])
    return list(zip(*found))


def scores(cluster, trio):
    """The sum of the scores of the customers of `trio`."""
    total = 0
    for shard, key in enumerate(trio):
        with cluster.shard(shard) as conn:
            total += conn.execute(
                "SELECT coalesce(score, 0) FROM customers WHERE customer_id = %s", (key,)
            ).fetchone()[0]
    return total


def transfers(pgcat, trio, stop, told, failed):
    """Through `pgcat` until `stop`, one customer of `trio` after the other
    gives a point to each of the two others: counts in `told` the commits
    the client was told of, and keeps in `failed` any error but a lost pgcat."""
    given = 0
    while not stop.is_set():
        try:
            with pgcat.connect() as conn:
                while not stop.is_set():
                    with conn.transaction():
                        for key in trio:
                            change = -2 if key == trio[given % 3] else 1
                            conn.execute(f"UPDATE customers SET score = coalesce(score, 0) + {change}"
                                         f" WHERE customer_id = {key}")
                    told.append(trio)
                    given += 1
        except psycopg.OperationalError:
            time.sleep(0.1)
        except psycopg.Error as error:
            failed.append(error)
            time.sleep(0.1)


def test_two_pgcats_sweep_while_both_commit(cluster):
    """Each pgcat forgets the decisions that no prepared transaction needs
    any more, and recovers as it starts and every 10 s: while the other
    commits, and killed and restarted in turn, no transaction is left half
    committed."""
    other = second(cluster)
    pgcats = [cluster, other] * 2
    work = trios(cluster, len(pgcats))
    before = [scores(cluster, trio) for trio in work]
    stop, told, failed = threading.Event(), [], []
    clients = [
        threading.Thread(target=transfers, args=(pgcat, trio, stop, told, failed))
        for pgcat, trio in zip(pgcats, work)
    ]
    try:
        for client in clients:
            client.start()
        for restarted in [other, cluster] * 3:
            time.sleep(4)
            kill(restarted)
            restarted.start()
        time.sleep(11)
        stop.set()
        for client in clients:
            client.join()
        assert failed == []
        assert {trio for trio in told} == set(work)
        wait_for(lambda: cluster.prepared_transactions() == [], 30)
        assert [scores(cluster, trio) for trio in work] == before
        for pgcat in (cluster, other):
            assert pgcat.pgcat.process.poll() is None
    finally:
        stop.set()
        other.stop()


# The deciding shard's Postgres dies

# Nothing but a COMMIT writes this Postgres's WAL out, for a while: a
# transaction that dies before its COMMIT leaves no trace of its id.
QUIET_WAL = """
listen_addresses = '127.0.0.1'
port = {port}
unix_socket_directories = ''
max_prepared_transactions = 10
wal_writer_delay = '10s'
full_page_writes = off
autovacuum = off
checkpoint_timeout = '1d'
"""


def pg_bin():
    """The directory of the Postgres server's binaries."""
    found = [os.environ.get("PG_BIN"), os.path.dirname(shutil.which("pg_ctl") or "")]
    if pg_config := shutil.which("pg_config"):
        found.append(subprocess.run([pg_config, "--bindir"], capture_output=True, text=True).stdout.strip())
    found += sorted(glob.glob("/usr/lib/postgresql/*/bin")) + sorted(glob.glob("/opt/homebrew/opt/postgresql@*/bin"))
    for directory in filter(None, found):
        if all(os.path.exists(os.path.join(directory, tool)) for tool in ("initdb", "pg_ctl", "postgres")):
            return directory
    pytest.fail("needs the Postgres server (initdb, pg_ctl, postgres): set PG_BIN to its bin directory")


def free_port():
    with socket.socket() as sock:
        sock.bind((PG_HOST, 0))
        return sock.getsockname()[1]


class Postgres:
    """A Postgres of its own, made for the test in a temporary directory."""

    def __init__(self):
        self.bin = pg_bin()
        self.data = tempfile.mkdtemp(prefix="pgcat-decider-")
        self.port = free_port()
        try:
            self.pg("initdb", "-D", self.data, "-U", SUPERUSER, "--auth=trust", "--locale=C", "-E", "UTF8")
            with open(os.path.join(self.data, "postgresql.conf"), "a") as conf:
                conf.write(QUIET_WAL.format(port=self.port))
            self.start()
            with self.connect("postgres", user=SUPERUSER) as admin:
                admin.execute(f"CREATE ROLE {USER} LOGIN PASSWORD '{USER}'")
        except BaseException:
            self.remove()
            raise

    def pg(self, tool, *args):
        done = subprocess.run([os.path.join(self.bin, tool), *args], capture_output=True, text=True)
        assert done.returncode == 0, f"{tool} failed ({done.returncode}):\n{done.stdout}{done.stderr}"

    def start(self):
        self.pg("pg_ctl", "-D", self.data, "-l", os.path.join(self.data, "log"), "-w", "start")

    def crash(self):
        """kill -9 of all its processes."""
        with open(os.path.join(self.data, "postmaster.pid")) as pid_file:
            postmaster = int(pid_file.readline())
        subprocess.run(["pkill", "-9", "-P", str(postmaster)])
        os.kill(postmaster, signal.SIGKILL)
        wait_for(lambda: subprocess.run(["kill", "-0", str(postmaster)], capture_output=True).returncode)

    def connect(self, dbname, **kwargs):
        return _connect(dbname, port=self.port, **kwargs)

    def remove(self):
        subprocess.run([os.path.join(self.bin, "pg_ctl"), "-D", self.data, "-m", "immediate", "stop"],
                       capture_output=True)
        shutil.rmtree(self.data, ignore_errors=True)


class DeciderApart(Sharded):
    """Shard `apart` on a Postgres of its own, `decider`: by default shard 2,
    which decides a transaction that reached the shards in order."""

    def __init__(self, name, port, decider, apart=2):
        self.decider = decider
        self.apart = apart
        super().__init__(name, port)
        here = f'servers = [["{PG_HOST}", {PG_PORT}, "primary"]]\ndatabase = "{self.shard_dbs[apart]}"'
        assert here in self.config
        there = here.replace(str(PG_PORT), str(decider.port), 1)
        self.pgcat.write_config(self.config.replace(here, there))

    def create(self, schema):
        super().create(schema)
        with self.decider.connect("postgres", user=SUPERUSER) as admin:
            admin.execute(f'CREATE DATABASE "{self.shard_dbs[self.apart]}" OWNER {USER}')
        with self.shard(self.apart) as conn:
            conn.execute(schema)
        return self

    def shard(self, shard, **kwargs):
        if shard == self.apart:
            return self.decider.connect(self.shard_dbs[shard], **kwargs)
        return super().shard(shard, **kwargs)


def apart(shard):
    postgres = Postgres()
    try:
        cluster = DeciderApart("crash_apart", PORT, postgres, shard).create(SCHEMA).load(rows())
        for shard in range(3):
            with cluster.shard(shard) as conn:
                conn.execute(HOLD_BACK)
        cluster.start()
        yield cluster
        cluster.stop()
    finally:
        postgres.remove()


@pytest.fixture
def decider_apart():
    yield from apart(2)


@pytest.fixture
def participant_apart():
    yield from apart(0)


def test_the_deciding_shards_postgres_killed_before_its_commit(decider_apart):
    """The deciding shard's Postgres is killed (-9) as its COMMIT waits, so
    its transaction never committed, and the client isn't told it did. Its
    id was never written out, so once the shard runs again it gives that id
    to another transaction, which commits: the prepared transactions still
    have to be rolled back."""
    cluster = decider_apart
    holder, decider, backend, reply = all_prepared(cluster)
    assert decider == 2
    with cluster.shard(2) as conn:
        query = "SELECT backend_xid::text::bigint FROM pg_stat_activity WHERE pid = %s"
        transaction = conn.execute(query, (backend,)).fetchone()[0]
    cluster.decider.crash()
    holder.release_all()
    try:
        told = reply()
    except ConnectionError:
        told = []
    assert (b"C", b"COMMIT\0") not in told, told
    cluster.decider.start()
    # Other transactions on the deciding shard, past the one that has the id
    # again if it wasn't kept: until then, recovery finds it in the future.
    with cluster.shard(2) as conn:
        while conn.execute("SELECT txid_current() % (2 ^ 32)::bigint").fetchone()[0] <= transaction + 2:
            pass
    recovered(cluster, committed=False)


def test_a_decision_outlasts_a_shard_that_left_the_pool(participant_apart):
    """Shard 0, alone on its Postgres, leaves the pool while its part of a
    committed transaction is prepared, and the others' are ended. Once it's
    back, its own commits too."""
    cluster = participant_apart
    assert killed_once_decided(cluster) == 2
    without = Sharded(cluster.name, SECOND_PORT)
    head = without.config.split(f"\n[pools.{cluster.name}.shards.0]")[0]
    shards = "".join(
        f'\n[pools.{cluster.name}.shards.{i}]\nservers = [["{PG_HOST}", {PG_PORT}, "primary"]]\n'
        f'database = "{database}"\n'
        for i, database in enumerate(cluster.shard_dbs[1:])
    )
    without.pgcat.write_config(head + shards)
    without.start()
    try:
        wait_for(lambda: [shard for shard, _ in cluster.prepared_transactions()] == [0], 30)
        # What else recovery does, it does right after.
        time.sleep(2)
    finally:
        without.stop()
    cluster.start()
    recovered(cluster, committed=True)
