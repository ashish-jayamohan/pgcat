"""A write for every shard that its client cancels, times out or leaves in
the middle, through pgcat with two-phase commit (CONFIG.md, `two_phase_commit`):
afterwards no shard is half-written, none keeps a prepared transaction, and
pgcat's connections to the shards serve the next client.

The write is held where the test wants it in one of two ways: rows of one
shard locked by the test, so the write waits there, or a trigger checked at
COMMIT (so as a shard prepares, or commits) that waits for an advisory lock
the test holds on that shard. Each shard has one connection in the pool, so
the next client gets the very connection the interrupted write had."""

import signal
import threading
import time
from contextlib import contextmanager

import pytest

from sharded import SCHEMA, SHARDS, Sharded, rows, running
from utils import frontend, raw_connection

PORT = 6589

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

UPDATE = "UPDATE customers SET balance = balance + 1"
LAST = SHARDS - 1


def started(statement_timeout=0):
    """Anew for each test, so that a write an interruption failed to stop
    doesn't show in the next test. `statement_timeout` is pgcat's, in ms."""
    cluster = Sharded("interrupted", port=PORT, pool_size=1).create(SCHEMA + HOLD_BACK).load(rows())
    cluster.pgcat.write_config(
        cluster.config.replace("statement_timeout = 0", f"statement_timeout = {statement_timeout}")
    )
    return cluster


def forget_prepared(cluster):
    """Rolls back what a failed test left prepared, which would keep the
    next test from making the databases anew."""
    for shard, gid in cluster.prepared_transactions():
        with cluster.shard(shard) as conn:
            conn.execute(f"ROLLBACK PREPARED '{gid}'")


@contextmanager
def at_most(seconds):
    """Fails the test when pgcat keeps it waiting longer than `seconds`."""

    def give_up(signum, frame):
        raise TimeoutError(f"the test took over {seconds} s")

    signal.signal(signal.SIGALRM, give_up)
    signal.alarm(seconds)
    try:
        yield
    finally:
        signal.alarm(0)


@pytest.fixture
def cluster():
    cluster = started()
    with running(cluster), at_most(15):
        yield cluster
        forget_prepared(cluster)


@pytest.fixture
def timing_out():
    cluster = started(statement_timeout=2000)
    with running(cluster), at_most(15):
        yield cluster
        forget_prepared(cluster)


def wait_for(condition, seconds=5):
    deadline = time.time() + seconds
    while not (found := condition()):
        assert time.time() < deadline, "timed out"
        time.sleep(0.05)
    return found


def waiting(cluster, shard):
    """Whether a backend of `shard` waits for a lock."""
    with cluster.shard(shard) as conn:
        return conn.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
        ).fetchone()[0]


@contextmanager
def rows_locked_on(cluster, shard):
    """Every customers row of `shard` locked, so that a write of them waits."""
    with cluster.shard(shard, autocommit=False) as conn:
        conn.execute("SELECT * FROM customers FOR UPDATE")
        yield
        conn.rollback()


@contextmanager
def commit_held_on(cluster, shard):
    """The trigger of `shard` waits, as its transaction prepares or commits."""
    with cluster.shard(shard) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (HELD,))
        yield


def shards_prepared(cluster):
    return sorted(shard for shard, _ in cluster.prepared_transactions())


def idle(cluster):
    """Whether pgcat's connections to the shards are all idle."""
    busy = (
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
        " AND pid <> pg_backend_pid() AND state <> 'idle'"
    )
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            if conn.execute(busy).fetchone()[0]:
                return False
    return True


def settled(cluster):
    """pgcat's connections to the shards are idle, and no shard keeps a
    prepared transaction, without pgcat's recovery (which logs what it
    ends) having ended it."""
    wait_for(lambda: idle(cluster))
    assert cluster.prepared_transactions() == []
    assert [line for line in cluster.pgcat.logs().splitlines() if "PREPARED '" in line] == []


def same_as_the_reference(cluster):
    """Every shard holds what the reference does, and the next client is
    served by the connections the interrupted write had."""
    cluster.check_data()
    cluster.check("SELECT count(*), sum(balance) FROM customers")


def run_in_background(cluster, statements):
    """Runs `statements` on a client of pgcat's in a thread. Returns the
    client, the thread, and the errors the statements raised."""
    conn = cluster.connect()
    errors = []

    def run():
        try:
            for sql in statements:
                conn.execute(sql)
        except Exception as error:
            errors.append(error)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return conn, thread, errors


def finished(conn, thread, errors):
    """The SQLSTATEs of the errors, once the statements ran (None for an
    error without one, as when pgcat closes the client's connection)."""
    thread.join(timeout=5)
    assert not thread.is_alive()
    conn.close()
    return [getattr(error, "sqlstate", None) for error in errors]


def last_shard_total(cluster):
    with cluster.shard(LAST) as conn:
        return conn.execute("SELECT sum(balance) FROM customers").fetchone()[0]


def all_or_nothing(cluster, total_before):
    """The UPDATE ran either on every shard or on none, as the last shard
    says."""
    if last_shard_total(cluster) != total_before:
        with cluster.ref() as ref:
            ref.execute(UPDATE)
    same_as_the_reference(cluster)


def send(cluster, sql):
    """A client of pgcat's that sends `sql` as a simple query and doesn't
    wait for the reply: its socket."""
    sock, message = raw_connection(cluster.port, cluster.name, timeout=10)
    sock.sendall(frontend(b"Q", sql.encode() + b"\0"))
    return sock, message


# pgcat's own table


def test_a_write_before_pgcat_made_its_decisions_table(cluster):
    """pgcat makes the table it writes its decisions in on each shard in
    the background, once started: a write can come first. Dropping the
    table makes that the case every time."""
    with cluster.shard(LAST) as conn:
        wait_for(lambda: conn.execute("SELECT to_regclass('public.pgcat_decisions')").fetchone()[0])
        conn.execute("DROP TABLE public.pgcat_decisions")
    cluster.check_write(UPDATE)
    settled(cluster)


# The client cancels


def test_cancelled_while_a_shard_prepares(cluster):
    with commit_held_on(cluster, 0):
        conn, thread, errors = run_in_background(cluster, [UPDATE])
        wait_for(lambda: waiting(cluster, 0))
        conn.cancel()
        thread.join(timeout=5)
    assert finished(conn, thread, errors) == ["57014"]
    settled(cluster)
    same_as_the_reference(cluster)


def test_cancelled_while_the_last_shard_commits(cluster):
    """The others prepared; the last shard's COMMIT is cancelled, so it
    rolls back, and so must they."""
    with commit_held_on(cluster, LAST):
        conn, thread, errors = run_in_background(cluster, [UPDATE])
        wait_for(lambda: waiting(cluster, LAST))
        assert shards_prepared(cluster) == list(range(LAST))
        conn.cancel()
        thread.join(timeout=5)
    assert finished(conn, thread, errors) == ["57014"]
    settled(cluster)
    same_as_the_reference(cluster)


@pytest.mark.parametrize("held", [0, LAST])
def test_cancelled_while_a_transaction_commits(cluster, held):
    with commit_held_on(cluster, held):
        conn, thread, errors = run_in_background(cluster, ["BEGIN", UPDATE, "COMMIT"])
        wait_for(lambda: waiting(cluster, held))
        conn.cancel()
        thread.join(timeout=5)
    assert finished(conn, thread, errors) == ["57014"]
    settled(cluster)
    same_as_the_reference(cluster)


# The statement times out

# Postgres doesn't time out a COMMIT whose trigger waits, whatever its
# statement_timeout says; pgcat's does.

STATEMENTS = pytest.mark.parametrize(
    "statements", [[UPDATE], ["BEGIN", UPDATE, "COMMIT"]], ids=["statement", "transaction"]
)


@STATEMENTS
def test_a_write_timing_out_as_a_shard_prepares(timing_out, statements):
    with commit_held_on(timing_out, 0):
        conn, thread, errors = run_in_background(timing_out, statements)
        wait_for(lambda: waiting(timing_out, 0))
        thread.join(timeout=5)
    assert len(finished(conn, thread, errors)) == 1
    settled(timing_out)
    same_as_the_reference(timing_out)


@STATEMENTS
def test_a_write_timing_out_as_the_deciding_shard_commits(timing_out, statements):
    """The deciding shard's COMMIT may still end either way, so pgcat says
    it doesn't know how the write ended (40003), and leaves the prepared
    transactions to its recovery, which ends them as the deciding one
    ended: not, as for a write that failed before it decided, with none
    left behind at once and nothing written."""
    before = last_shard_total(timing_out)
    with commit_held_on(timing_out, LAST):
        conn, thread, errors = run_in_background(timing_out, statements)
        wait_for(lambda: waiting(timing_out, LAST))
        thread.join(timeout=5)
        assert finished(conn, thread, errors) == ["40003"]
    wait_for(lambda: idle(timing_out) and timing_out.prepared_transactions() == [], seconds=12)
    all_or_nothing(timing_out, before)


# The client leaves


def test_client_gone_while_a_write_waits_on_the_last_shard(cluster):
    """The others prepared already."""
    before = last_shard_total(cluster)
    with rows_locked_on(cluster, LAST):
        sock, _ = send(cluster, UPDATE)
        wait_for(lambda: waiting(cluster, LAST))
        assert shards_prepared(cluster) == list(range(LAST))
        sock.close()
        time.sleep(1)
    settled(cluster)
    all_or_nothing(cluster, before)


@pytest.mark.parametrize("held", [0, LAST])
def test_client_gone_while_the_write_commits(cluster, held):
    before = last_shard_total(cluster)
    with commit_held_on(cluster, held):
        sock, _ = send(cluster, UPDATE)
        wait_for(lambda: waiting(cluster, held))
        sock.close()
        time.sleep(1)
    settled(cluster)
    all_or_nothing(cluster, before)


@pytest.mark.parametrize(
    "sql, row",
    [
        ("COPY customers (customer_id, name) FROM STDIN", "{}\tcopied\n"),
        ("COPY regions (region, country) FROM STDIN", "copied {}\tx\n"),
    ],
)
def test_client_gone_in_the_middle_of_a_copy(cluster, sql, row):
    sock, message = send(cluster, sql)
    assert message()[0] == b"G"
    sock.sendall(b"".join(frontend(b"d", row.format(key).encode()) for key in range(500000, 500100)))

    def copying_everywhere():
        for shard in range(SHARDS):
            with cluster.shard(shard) as conn:
                copying = conn.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                    " AND state = 'active' AND query LIKE 'COPY%'"
                ).fetchone()[0]
                if not copying:
                    return False
        return True

    wait_for(copying_everywhere)
    sock.close()
    settled(cluster)
    same_as_the_reference(cluster)
