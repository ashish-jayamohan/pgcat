"""A transaction a client begins over the extended protocol, as drivers do
once they prepare BEGIN, or in a pipeline, writes the rows of every shard it
names, as one begun by a simple query does. Where pgcat can't keep a
transaction across shards, a statement for another shard is refused: it
never writes nothing and says so.

Every transaction runs on pgcat and on the reference, statement by
statement: each says the same, and they hold the same rows after.
"""

import select
import time

import psycopg
from psycopg import pq
import pytest

from sharded import SCHEMA, SHARDS, Sharded, rows, running

PORT = 6510
LOOPS = 8  # psycopg prepares a statement at its 5th run


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded("extended_begin", port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


@pytest.fixture(scope="module")
def keys(cluster):
    """A customer of each shard."""
    keys = []
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            keys.append(conn.execute("SELECT min(customer_id) FROM customers").fetchone()[0])
    return keys


@pytest.fixture(autouse=True)
def restored(cluster, keys):
    """Each test starts from the rows `rows()` loads, whatever the last one
    left: the scores it writes are put back, on the shards and the reference."""
    yield
    restore = (
        "UPDATE customers SET score = CASE WHEN customer_id %% 17 = 0 THEN NULL"
        " ELSE customer_id * 37 %% 101 END WHERE customer_id = ANY(%s)"
    )
    for conn in [cluster.ref()] + [cluster.shard(shard) for shard in range(SHARDS)]:
        with conn:
            conn.execute(restore, (keys,))


def update(key):
    return (f"UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = {key}",)


# How psycopg sends a statement without parameters: as a simple query until
# its 5th run, then prepared (its defaults); prepared from the first; or
# never prepared, as Parse, Bind and Execute every time (a binary result
# keeps it from sending a simple query).
SENDS = {"defaults": (5, False), "prepared": (0, False), "unnamed": (None, True)}


def client(cluster, sends, autocommit=True):
    conn = cluster.connect("prepared", autocommit=autocommit)
    conn.prepare_threshold, conn.binary = SENDS[sends]
    return conn


def run(conn, statements):
    binary = getattr(conn, "binary", False)
    return [conn.execute(*statement, binary=binary).rowcount for statement in statements]


def check_same(cluster, conn, statements):
    """pgcat and the reference say the same to each of `statements`."""
    with cluster.ref() as ref:
        expected = run(ref, statements)
    assert run(conn, statements) == expected, statements


@pytest.mark.parametrize("begin", ["BEGIN", "START TRANSACTION"])
@pytest.mark.parametrize("sends", SENDS)
@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_a_begin_sent_extended_reaches_every_shard(cluster, keys, begin, sends, end):
    with client(cluster, sends) as conn:
        for _ in range(LOOPS):
            statements = [(begin,)] + [update(key) for key in keys] + [(end,)]
            check_same(cluster, conn, statements)
    cluster.check_data()


@pytest.mark.parametrize("sends", SENDS)
def test_savepoints_sent_extended_reach_every_shard(cluster, keys, sends):
    a, b, c = keys
    statements = [
        ("BEGIN",),
        update(a),
        ("SAVEPOINT s",),
        update(b),
        ("ROLLBACK TO SAVEPOINT s",),
        update(c),
        ("RELEASE SAVEPOINT s",),
        update(b),
        ("COMMIT",),
    ]
    with client(cluster, sends) as conn:
        for _ in range(LOOPS):
            check_same(cluster, conn, statements)
    cluster.check_data()


@pytest.mark.parametrize("sends", SENDS)
def test_the_transaction_psycopg_begins_reaches_every_shard(cluster, keys, sends):
    with client(cluster, sends, autocommit=False) as conn:
        for _ in range(LOOPS):
            check_same(cluster, conn, [update(key) for key in keys])
            conn.commit()
    cluster.check_data()


@pytest.mark.parametrize("autocommit", [True, False])
def test_a_pipeline_for_one_shard_runs(cluster, keys, autocommit):
    """Statements for one shard, and statements for none, in one batch."""
    a = keys[0]
    statements = [update(a), update(a), ("SELECT count(*) FROM regions",)]
    with client(cluster, "defaults", autocommit=autocommit) as conn:
        for _ in range(LOOPS):
            with conn.pipeline():
                cursors = [conn.execute(*statement) for statement in statements]
            conn.commit()
            with cluster.ref() as ref:
                assert [cursor.rowcount for cursor in cursors] == run(ref, statements)
    cluster.check_data()


@pytest.mark.parametrize("autocommit", [True, False])
def test_a_pipeline_for_several_shards_is_refused(cluster, keys, autocommit):
    with client(cluster, "defaults", autocommit=autocommit) as conn:
        for _ in range(LOOPS):
            with pytest.raises(psycopg.errors.FeatureNotSupported):
                with conn.pipeline():
                    for key in keys:
                        conn.execute(*update(key))
            conn.rollback()
    cluster.check_data()


def test_a_pipeline_for_several_shards_in_a_transaction_fails_it(cluster, keys):
    with client(cluster, "defaults") as conn:
        conn.execute("BEGIN")
        conn.execute(*update(keys[0]))
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            with conn.pipeline():
                for key in keys:
                    conn.execute(*update(key))
        with pytest.raises(psycopg.errors.InFailedSqlTransaction):
            conn.execute(*update(keys[1]))
        conn.execute("COMMIT")
    cluster.check_data()


def test_a_refused_pipeline_in_a_transaction_can_be_rolled_back(cluster, keys):
    """psycopg ends a pipeline with a Sync and a Flush: the Flush, with
    nothing to run, gets no answer, as from Postgres. (Statements for
    every shard are refused in a batch.)"""
    with client(cluster, "defaults") as conn:
        for _ in range(LOOPS):
            conn.execute("BEGIN")
            with pytest.raises(psycopg.errors.FeatureNotSupported):
                with conn.pipeline():
                    conn.execute("UPDATE customers SET score = score")
                    conn.execute("UPDATE customers SET score = score")
            conn.execute("ROLLBACK")
    cluster.check_data()


def test_a_pipeline_of_a_whole_transaction_on_several_shards_is_refused(cluster, keys):
    """BEGIN, the statements and COMMIT in one batch."""
    with client(cluster, "defaults") as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            with conn.pipeline():
                conn.execute("BEGIN")
                for key in keys:
                    conn.execute(*update(key))
                conn.execute("COMMIT")
        conn.execute("ROLLBACK")
    cluster.check_data()


def test_a_pipeline_of_a_whole_transaction_on_one_shard_runs(cluster, keys):
    a = keys[0]
    statements = [("BEGIN",), update(a), update(a), ("COMMIT",)]
    with client(cluster, "defaults") as conn:
        for _ in range(LOOPS):
            with conn.pipeline():
                cursors = [conn.execute(*statement) for statement in statements]
            with cluster.ref() as ref:
                assert [cursor.rowcount for cursor in cursors] == run(ref, statements)
    cluster.check_data()


@pytest.mark.parametrize("sends", SENDS)
def test_a_begin_with_other_statements_refuses_another_shards_statement(cluster, keys, sends):
    """A transaction begun in a query of several statements is one shard's."""
    a, b, _ = keys
    with client(cluster, sends) as conn:
        conn.execute(f"BEGIN; {update(a)[0]}", prepare=False)
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            run(conn, [update(b)])
        conn.execute("ROLLBACK")
    cluster.check_data()


def test_a_begin_with_a_statement_runs_on_its_shard(cluster, keys):
    """BEGIN sent with a statement for one shard: the statement writes that
    shard's row, as on the reference."""
    def updated(conn, sql):
        cursor = conn.execute(sql)
        cursor.nextset()
        conn.execute("COMMIT")
        return cursor.rowcount

    with cluster.connect() as conn, cluster.ref(cursor_factory=psycopg.ClientCursor) as ref:
        for key in keys:
            for _ in range(LOOPS):
                sql = f"BEGIN; {update(key)[0]}"
                assert updated(conn, sql) == updated(ref, sql) == 1
    cluster.check_data()


def test_a_transaction_pgbench_prepares_reaches_every_shard(cluster, keys):
    """As `pgbench -M prepared` runs `BEGIN; UPDATE ...; UPDATE ...; END;`:
    each statement prepared once by name, then executed, every time."""
    statements = [b"BEGIN"] + [update(key)[0].encode() for key in keys] + [b"END"]

    def runs(conn):
        pgconn = conn.pgconn
        for i, sql in enumerate(statements):
            assert pgconn.prepare(f"P_{i}".encode(), sql).status == pq.ExecStatus.COMMAND_OK
        return [
            pgconn.exec_prepared(f"P_{i}".encode(), []).command_status
            for _ in range(LOOPS)
            for i in range(len(statements))
        ]

    with cluster.connect(autocommit=True) as conn, cluster.ref(autocommit=True) as ref:
        assert runs(conn) == runs(ref)
    cluster.check_data()


def joined(keys):
    """A join pgcat answers itself (not on the key), whose rows the scores
    `update` writes change. A shard first says what its columns are."""
    return (
        "SELECT c.customer_id, o.order_id FROM customers c JOIN orders o"
        f" ON c.score = o.customer_id WHERE c.customer_id IN ({', '.join(map(str, keys))})"
        " ORDER BY 1, 2",
    )


@pytest.mark.parametrize("sends", SENDS)
def test_a_statement_pgcat_answers_reads_the_transactions_writes(cluster, keys, sends):
    statements = [("BEGIN",)] + [update(key) for key in keys]
    with cluster.ref() as ref:
        run(ref, statements)
        expected = ref.execute(*joined(keys)).fetchall()
        ref.rollback()
    with client(cluster, sends) as conn:
        for _ in range(LOOPS):
            run(conn, statements)
            assert conn.execute(*joined(keys), binary=conn.binary).fetchall() == expected
            conn.execute("ROLLBACK")
    cluster.check_data()


@pytest.mark.parametrize("sends", SENDS)
def test_a_statement_pgcat_answers_is_refused_in_a_one_shard_transaction(cluster, keys, sends):
    """Not as one for another shard: it isn't any shard's."""
    with client(cluster, sends) as conn:
        for _ in range(LOOPS):
            psycopg.ClientCursor(conn).execute(f"BEGIN; {update(keys[0])[0]}")
            with pytest.raises(psycopg.errors.FeatureNotSupported) as refused:
                conn.execute(*joined(keys), binary=conn.binary)
            assert "for another" not in str(refused.value)
            conn.execute("ROLLBACK")
    cluster.check_data()


def replies(pgconn, sent):
    """What pgcat or Postgres answers the `sent` statements of a pipeline and
    their Sync, if it ends with one: "timeout" for what doesn't come."""
    answers = []
    for sql in sent:
        while pgconn.is_busy():
            if not select.select([pgconn.socket], [], [], 5)[0]:
                return answers + ["timeout"]
            pgconn.consume_input()
        result = pgconn.get_result()
        if result.status == pq.ExecStatus.PIPELINE_SYNC:
            answers.append(("sync", pq.TransactionStatus(pgconn.transaction_status).name))
            continue
        sqlstate = result.error_field(pq.DiagnosticField.SQLSTATE)
        answers.append((sqlstate or result.command_status).decode())
        assert pgconn.get_result() is None
    return answers


def pipelined(dsn, script, gone=False):
    """The answers to a pipeline of statements, each sent as Parse, Bind
    and Execute, with "flush" and "sync" between: each Flush's are read
    before what follows is sent. `gone`: the client leaves at the end."""
    pgconn = pq.PGconn.connect(dsn.encode())
    pgconn.enter_pipeline_mode()
    answers, sent = [], []
    for step in script + ["flush"]:
        if step == "flush":
            pgconn.send_flush_request()
        elif step == "sync":
            pgconn.pipeline_sync()
            sent.append(step)
        else:
            pgconn.send_query_params(step.encode(), None)
            sent.append(step)
        if step == "flush":
            assert pgconn.flush() == 0
            answers += replies(pgconn, sent)
            sent = []
    if not gone:
        pgconn.exit_pipeline_mode()
    pgconn.finish()
    return answers


def dsn(conn):
    return conn.info.dsn + f" password={conn.info.password}"


def flushed(cluster, script, gone=False):
    """pgcat's answers to `script` and the reference's, which are the same."""
    with cluster.connect() as conn, cluster.ref() as ref:
        answers = pipelined(dsn(conn), script, gone), pipelined(dsn(ref), script, gone)
    assert answers[0] == answers[1]
    return answers[0]


def test_a_begin_flushed_reaches_every_shard(cluster, keys):
    """A BEGIN sent alone and answered at a Flush, not a Sync. (Statements
    for several shards in one batch are refused, as ever.)"""
    a, b, c = [update(key)[0] for key in keys]
    for script in (
        ["BEGIN", "flush", a, "sync", b, "sync", c, "sync", "COMMIT", "sync"],
        ["BEGIN", "flush", a, "flush", b, "flush", c, "sync", "COMMIT", "sync"],
    ):
        for _ in range(LOOPS):
            flushed(cluster, script)
    cluster.check_data()


def test_a_begin_flushed_then_synced_is_a_transaction(cluster, keys):
    updates = [s for key in keys for s in (update(key)[0], "sync")]
    for _ in range(LOOPS):
        flushed(cluster, ["BEGIN", "flush", "sync"] + updates + ["COMMIT", "sync"])
    cluster.check_data()


def test_a_begin_flushed_then_gone_leaves_no_transaction(cluster, keys):
    for script in (["BEGIN", "flush"], ["BEGIN", "flush", update(keys[0])[0], "flush"]):
        for _ in range(LOOPS):
            flushed(cluster, script, gone=True)
    open_ = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND xact_start IS NOT NULL AND pid <> pg_backend_pid()"
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            deadline = time.time() + 5
            while conn.execute(open_).fetchone()[0] and time.time() < deadline:
                time.sleep(0.1)
            assert conn.execute(open_).fetchone()[0] == 0, f"shard {shard} has an open transaction"
    cluster.check_data()
