"""Transactions on several shards (CONFIG.md, "Transactions on several
shards"): a transaction a client begins reaches the shards its statements
are for, and commits, rolls back, makes savepoints and fails on all of them
as one transaction on the reference database does.

Each test runs a script of statements through pgcat and, the same, on the
reference: every reply has to be the reference's, and so do the rows left
on the shards. BEGIN, COMMIT, ROLLBACK, the savepoint statements and SET go
as simple queries, as drivers send them; the statements in between go as
the protocol of the test says.
"""

import itertools
import time
from collections import Counter

import psycopg
import pytest

from sharded import PROTOCOLS, SCHEMA, Sharded, rows
from utils import error_fields, frontend, raw_connection

PORT = 6590
NO_TWO_PHASE_PORT = 6591
ONE_CONNECTION_PORT = 6592
SESSION_PORT = 6593
PLUGIN_PORT = 6594

# A table whose unique constraint is checked at COMMIT, on every shard.
NOTES = """
CREATE TABLE notes (
    customer_id bigint NOT NULL,
    note text NOT NULL,
    CONSTRAINT one_of_each UNIQUE (note) DEFERRABLE INITIALLY DEFERRED
);
"""

CONTROL = ("BEGIN", "START", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "SET", "RESET")

# Keys no row has yet, for the rows a test inserts.
fresh = itertools.count(1_000_000)


def cluster_of(name, port, **kwargs):
    return Sharded(name, port, **kwargs).create(SCHEMA + NOTES).load(rows())


def fresh_rows(cluster):
    """Gives every database the rows again, so that a test that failed
    leaves nothing for the next one."""
    for conn in [cluster.shard(shard) for shard in range(3)] + [cluster.ref()]:
        with conn:
            conn.execute("TRUNCATE customers, orders, regions, notes")
    return cluster.load(rows())


@pytest.fixture(scope="module")
def started():
    clusters = {}

    def start(name, port, **kwargs):
        if name not in clusters:
            clusters[name] = cluster_of(name, port, **kwargs).start()
        return fresh_rows(clusters[name])

    yield start
    for cluster in clusters.values():
        cluster.stop()


@pytest.fixture
def cluster(started):
    return started("txn", PORT)


@pytest.fixture
def no_two_phase(started):
    return started("txn_one_phase", NO_TWO_PHASE_PORT, two_phase_commit=False)


@pytest.fixture
def one_connection(started):
    """A pool with one connection of each shard, so the next client gets the
    connections the last one had."""
    return started("txn_one_conn", ONE_CONNECTION_PORT, pool_size=1)


def keys(cluster):
    """A customer of each shard, by shard."""
    found = []
    for shard in range(3):
        with cluster.shard(shard) as conn:
            found.append(conn.execute("SELECT min(customer_id) FROM customers").fetchone()[0])
    return found


def second_key(cluster, shard):
    """Another customer of `shard`'s."""
    with cluster.shard(shard) as conn:
        query = "SELECT customer_id FROM customers ORDER BY 1 OFFSET 1 LIMIT 1"
        return conn.execute(query).fetchone()[0]


def answer(conn, sql, params=None, pipelined=False):
    """What a statement replies: its tag, columns and rows, or its error's
    SQLSTATE. A control statement goes as a simple query, any other in a
    pipeline of its own if `pipelined` (so as an unnamed statement)."""
    simple = sql.split()[0].upper() in CONTROL
    cur = psycopg.ClientCursor(conn) if simple else conn.cursor()
    try:
        if pipelined and not simple:
            with conn.pipeline():
                cur.execute(sql, params)
        else:
            cur.execute(sql, params)
    except psycopg.Error as error:
        return ("error", error.sqlstate)
    if cur.description is None:
        return (cur.statusmessage, [], [])
    return (cur.statusmessage, [d.name for d in cur.description], Counter(cur.fetchall()))


def run(cluster, protocol, script):
    """Runs `script`, statements or (statement, parameters), on pgcat and on
    the reference: each reply is the reference's, and so is the data after.
    Returns pgcat's replies."""
    replies = []
    with cluster.connect(protocol) as conn, cluster.ref() as ref:
        for step in script:
            sql, params = step if isinstance(step, tuple) else (step, None)
            got = answer(conn, sql, params, protocol == "extended")
            expected = answer(ref, sql, params)
            assert got == expected, (
                f"{protocol} protocol: {sql}\nparams: {params}\n"
                f"pgcat:     {got}\nreference: {expected}"
            )
            replies.append(got)
    cluster.check_data()
    return replies


def writes(a, b, c):
    """Writes on the shards of customers `a`, `b` and `c`, on all of them,
    and on the reference table, each read back inside the transaction."""
    new = [next(fresh) for _ in range(3)]
    return [
        ("UPDATE customers SET score = score + 1 WHERE customer_id = %s", (a,)),
        ("SELECT customer_id, score FROM customers WHERE customer_id = %s", (a,)),
        ("INSERT INTO orders (order_id, customer_id, amount, status, placed) VALUES (%s, %s, 9.99, 'new', '2024-06-01 00:00+00')", (new[0], b)),
        ("SELECT order_id, amount FROM orders WHERE customer_id = %s", (b,)),
        ("UPDATE customers SET balance = balance - 1 WHERE customer_id = %s", (c,)),
        ("INSERT INTO customers (customer_id, name, region) VALUES (%s, 'x', 'north'), (%s, 'y', NULL)",
         (new[1], new[2])),
        "UPDATE customers SET region = 'west' WHERE score > 95",
        "SELECT region, count(*) FROM customers GROUP BY region",
        "DELETE FROM orders WHERE status = 'refunded' AND amount < 50",
        "SELECT count(*), sum(amount) FROM orders",
    ]


def reference_writes():
    return [
        ("INSERT INTO regions (region, country) VALUES (%s, 'mars')", (f"r{next(fresh)}",)),
        "UPDATE regions SET country = country || '!' WHERE region = 'north'",
        "SELECT region, country FROM regions",
    ]


# Commit and roll back


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_commit_on_every_shard(cluster, protocol):
    a, b, c = keys(cluster)
    script = ["BEGIN"] + writes(a, b, c) + reference_writes() + ["COMMIT"]
    assert run(cluster, protocol, script)[-1][0] == "COMMIT"


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_commit_on_two_shards(cluster, protocol):
    a, b, _ = keys(cluster)
    run(cluster, protocol, ["BEGIN"] + writes(a, b, b)[:5] + ["COMMIT"])


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_commit_without_two_phases(no_two_phase, protocol):
    a, b, c = keys(no_two_phase)
    run(no_two_phase, protocol, ["BEGIN"] + writes(a, b, c) + ["COMMIT"])


def test_reference_write_without_two_phases_fails_the_transaction(no_two_phase):
    a, b, c = keys(no_two_phase)
    with no_two_phase.connect() as conn:
        assert answer(conn, "BEGIN")[0] == "BEGIN"
        for sql, params in writes(a, b, c)[:3:2]:
            assert answer(conn, sql, params)[0] != "error"
        replies = [
            answer(conn, "INSERT INTO regions (region, country) VALUES ('venus', 'nowhere')"),
            answer(conn, "SELECT count(*) FROM customers"),
            answer(conn, "COMMIT"),
        ]
    assert replies == [("error", "0A000"), ("error", "25P02"), ("ROLLBACK", [], [])]
    no_two_phase.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_rollback_leaves_nothing(cluster, protocol):
    a, b, c = keys(cluster)
    run(cluster, protocol, ["BEGIN"] + writes(a, b, c) + reference_writes() + ["ROLLBACK"])


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_start_transaction(cluster, protocol):
    a, b, c = keys(cluster)
    run(cluster, protocol, ["START TRANSACTION"] + writes(a, b, c) + ["COMMIT"])


@pytest.mark.parametrize("end", ["ROLLBACK", "ROLLBACK TO s"])
@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_statements_outlive_a_rollback(cluster, protocol, end):
    """A statement prepared in a transaction that rolls back stays prepared
    on every shard (Postgres doesn't undo a Parse), and so runs again."""
    a, b, _ = keys(cluster)
    bump = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = %s"
    twice = ["BEGIN", "SAVEPOINT s", (bump, (a,)), (bump, (b,)), end, (bump, (a,)), (bump, (b,))]
    run(cluster, protocol, twice + ["COMMIT"] + twice + ["COMMIT"])


# Savepoints


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_shards_joining_after_savepoints_make_them(cluster, protocol):
    a, b, c = keys(cluster)
    bump = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = %s"
    read = "SELECT customer_id, score FROM customers WHERE customer_id IN (%s, %s, %s)"
    run(cluster, protocol, [
        "BEGIN",
        (bump, (a,)),
        "SAVEPOINT one",
        (bump, (b,)),          # b's shard joins inside one
        "SAVEPOINT two",
        (bump, (c,)),          # c's shard joins inside two
        (read, (a, b, c)),
        "ROLLBACK TO SAVEPOINT two",
        (read, (a, b, c)),
        "RELEASE SAVEPOINT two",
        "ROLLBACK TO SAVEPOINT two",   # gone on every shard
        "ROLLBACK TO SAVEPOINT one",
        (read, (a, b, c)),
        "ROLLBACK TO SAVEPOINT one",   # still stands after a rollback to it
        (bump, (a,)),
        "COMMIT",
    ])


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_released_savepoints_are_not_made_by_shards_joining_later(cluster, protocol):
    a, b, c = keys(cluster)
    bump = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = %s"
    run(cluster, protocol, [
        "BEGIN",
        (bump, (a,)),
        "SAVEPOINT kept",
        "SAVEPOINT dropped",
        "RELEASE dropped",
        "SAVEPOINT undone",
        "ROLLBACK TO kept",            # destroys undone
        (bump, (b,)),                  # b's shard makes kept only
        "ROLLBACK TO undone",
        "ROLLBACK TO kept",
        (bump, (c,)),
        "SAVEPOINT kept",              # a second of the same name
        (bump, (a,)),
        "ROLLBACK TO kept",
        "RELEASE kept",
        "ROLLBACK TO kept",            # the first still stands
        "SELECT customer_id, score FROM customers WHERE customer_id IN (%s, %s, %s)" % (a, b, c),
        "COMMIT",
    ])


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_savepoint_rolls_back_every_shards_writes(cluster, protocol):
    a, b, c = keys(cluster)
    script = ["BEGIN", "SAVEPOINT s"] + writes(a, b, c) + reference_writes()
    run(cluster, protocol, script + ["ROLLBACK TO s", "SELECT count(*) FROM orders", "COMMIT"])


# Errors


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_an_error_on_one_shard_fails_the_transaction(cluster, protocol):
    a, b, c = keys(cluster)
    replies = run(cluster, protocol, ["BEGIN"] + writes(a, b, c)[:3] + [
        ("SELECT 1 / 0 FROM customers WHERE customer_id = %s", (c,)),
        ("SELECT score FROM customers WHERE customer_id = %s", (a,)),
        "UPDATE customers SET score = 0",
        "SAVEPOINT late",
        "COMMIT",
    ])
    assert replies[-1][0] == "ROLLBACK"


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_an_error_on_every_shard_statement_fails_the_transaction(cluster, protocol):
    a, b, c = keys(cluster)
    run(cluster, protocol, ["BEGIN"] + writes(a, b, c)[:3] + [
        ("UPDATE customers SET score = 1 / (customer_id - %s)", (c,)),
        ("SELECT score FROM customers WHERE customer_id = %s", (b,)),
        "ROLLBACK",
        ("SELECT score FROM customers WHERE customer_id = %s", (b,)),
    ])


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_rollback_to_a_savepoint_recovers_from_an_error(cluster, protocol):
    a, b, c = keys(cluster)
    bump = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = %s"
    run(cluster, protocol, [
        "BEGIN",
        (bump, (a,)),
        "SAVEPOINT before",
        (bump, (b,)),
        ("SELECT 1 / 0 FROM customers WHERE customer_id = %s", (c,)),  # c's shard joins and fails
        (bump, (a,)),
        "ROLLBACK TO before",
        (bump, (c,)),
        "SELECT customer_id, score FROM customers WHERE customer_id IN (%s, %s, %s)" % (a, b, c),
        "COMMIT",
    ])


@pytest.mark.parametrize("first", [True, False], ids=["first_shard", "last_shard"])
@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_an_error_at_commit_commits_nothing(cluster, protocol, first):
    """A unique constraint checked at COMMIT fails on one shard: on the one
    the transaction reached first, or last."""
    a, b, c = keys(cluster)
    note = f"n{next(fresh)}"
    note_of = "INSERT INTO notes (customer_id, note) VALUES (%s, %s)"
    twice = [(note_of, (a, note)), (note_of, (second_key(cluster, 0), note))]
    others = [(note_of, (b, f"{note}b")), (note_of, (c, f"{note}c"))]
    middle = others + twice if not first else twice + others
    script = ["BEGIN"] + writes(a, b, c)[:5] + reference_writes()[:1] + middle + ["COMMIT"]
    assert run(cluster, protocol, script)[-1] == ("error", "23505")


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_set_constraints_immediate_fails_on_its_shard(cluster, protocol):
    a, b, c = keys(cluster)
    note = f"n{next(fresh)}"
    note_of = "INSERT INTO notes (customer_id, note) VALUES (%s, %s)"
    run(cluster, protocol, [
        "BEGIN",
        (note_of, (b, f"{note}b")),
        (note_of, (a, note)),
        (note_of, (second_key(cluster, 0), note)),
        "SET CONSTRAINTS ALL IMMEDIATE",
        (note_of, (c, f"{note}c")),
        "COMMIT",
    ])


@pytest.mark.parametrize("failing_first", [True, False], ids=["failing_first", "failing_last"])
def test_an_error_at_commit_without_two_phases_is_told(no_two_phase, failing_first):
    """Without two phases the shards commit one after another (CONFIG.md),
    and one fails at COMMIT: the shards that committed before it keep their
    rows, and the rest roll back. The client gets the shard's error if none
    had committed, or else XX000, which says how many had, as for a
    statement outside a transaction. The failing shard's part is the
    transaction's first, or its last."""
    customers = keys(no_two_phase)
    note = f"n{next(fresh)}"
    note_of = "INSERT INTO notes (customer_id, note) VALUES (%s, %s)"
    bump = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = %s"
    twice = [(note_of, (customers[0], note)), (note_of, (second_key(no_two_phase, 0), note))]
    bumps = [(bump, (key,)) for key in customers]
    with no_two_phase.connect() as conn:
        assert answer(conn, "BEGIN")[0] == "BEGIN"
        for sql, params in twice + bumps[1:] if failing_first else bumps + twice:
            assert answer(conn, sql, params)[0] != "error"
        with pytest.raises(psycopg.Error) as commit:
            psycopg.ClientCursor(conn).execute("COMMIT")
        assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE

    def score(conn, key):
        return conn.execute("SELECT score FROM customers WHERE customer_id = %s", (key,)).fetchone()[0]

    # The shards that committed, which the reference gets too.
    committed = []
    with no_two_phase.ref() as ref:
        for shard in (1, 2):
            with no_two_phase.shard(shard) as conn:
                if score(conn, customers[shard]) != score(ref, customers[shard]):
                    committed.append(shard)
                    ref.execute(bump, (customers[shard],))
    error = commit.value
    if committed:
        assert error.sqlstate == "XX000"
        assert error.diag.message_primary.startswith(f"{len(committed)} shards committed their rows")
    else:
        assert error.sqlstate == "23505"
    no_two_phase.check_data()
    # The connections the transaction had are back in the pool, ended.
    a, b, c = customers
    run(no_two_phase, "simple", ["BEGIN"] + writes(a, b, c)[:5] + ["COMMIT"])


# Control statements other than BEGIN, sent over the extended protocol
CONTROLS = [
    "COMMIT",
    "ROLLBACK",
    "SAVEPOINT t",
    "RELEASE s",
    "ROLLBACK TO s",
    "SET LOCAL lock_timeout = '9s'",
    "SET search_path = public",
]


def extended(conn, sql, named, then=None):
    """What `sql` replies over the extended protocol, named (prepared) or
    unnamed, as answer() says: alone in its batch, or with `then` after it.
    psycopg sends a named statement alone outside a pipeline, and an unnamed
    one only in a pipeline."""
    cur = conn.cursor()
    try:
        if named and not then:
            cur.execute(sql, prepare=True)
        else:
            with conn.pipeline():
                cur.execute(sql, prepare=named)
                if then:
                    conn.cursor().execute(then, prepare=named)
    except psycopg.Error as error:
        return ("error", error.sqlstate)
    return (cur.statusmessage, [], [])


@pytest.mark.parametrize("named", [False, True], ids=["unnamed", "named"])
@pytest.mark.parametrize("control", CONTROLS)
def test_control_statements_over_the_extended_protocol_run_as_simple_ones(cluster, control, named):
    """In a transaction on several shards, a control statement sent alone
    over the extended protocol, bound once and executed once in a batch that
    ends with Sync, runs as the simple query does, named or not."""
    a, b, c = keys(cluster)
    bump = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = %s"
    with cluster.connect() as conn, cluster.ref() as ref:
        for sql, params in [("BEGIN", None), ("SAVEPOINT s", None), (bump, (a,)), (bump, (b,))]:
            assert answer(conn, sql, params) == answer(ref, sql, params)
        assert extended(conn, control, named) == answer(ref, control)
        for sql, params in [(bump, (c,)), ("SHOW lock_timeout", None), ("COMMIT", None)]:
            assert answer(conn, sql, params) == answer(ref, sql, params), sql
    cluster.check_data()


@pytest.mark.parametrize("named", [False, True], ids=["unnamed", "named"])
@pytest.mark.parametrize("control", CONTROLS)
def test_control_statements_in_a_batch_are_refused(cluster, control, named):
    """In a transaction on several shards, a control statement in a batch
    with another statement is refused, named or not, and that fails the
    transaction, as any error does: nothing it wrote is committed."""
    a, b, c = keys(cluster)
    bump = "UPDATE customers SET score = coalesce(score, 0) + 1 WHERE customer_id = %s"
    with cluster.connect() as conn:
        assert answer(conn, "BEGIN")[0] == "BEGIN"
        assert answer(conn, "SAVEPOINT s")[0] == "SAVEPOINT"
        for key in (a, b):
            assert answer(conn, bump, (key,))[0] == "UPDATE 1"
        assert extended(conn, control, named, then="SELECT 1") == ("error", "0A000")
        query = "SELECT score FROM customers WHERE customer_id = %s"
        assert answer(conn, query, (c,)) == ("error", "25P02")
        assert answer(conn, "COMMIT")[0] == "ROLLBACK"
    cluster.check_data()


def test_a_flush_after_a_failed_statement_gets_no_reply(cluster):
    """A driver's pipeline sends Flush after Sync. Postgres answers a Flush
    with nothing, in a failed transaction too: an answer would be taken as
    the reply to the client's next statement."""
    a, b, c = keys(cluster)
    sock, message = raw_connection(cluster.port, cluster.name, timeout=5)

    def reply(*messages):
        sock.sendall(b"".join(messages))
        codes = []
        while (code := message()[0]) != b"Z":
            codes.append(code)
        return codes

    def unnamed(sql):
        return (
            frontend(b"P", b"\0" + sql.encode() + b"\0\0\0"),
            frontend(b"B", b"\0\0" + b"\0\0\0\0\0\0"),
            frontend(b"D", b"P\0"),
            frontend(b"E", b"\0\0\0\0\0"),
            frontend(b"S", b""),
            frontend(b"H", b""),
        )

    assert reply(frontend(b"Q", b"BEGIN\0")) == [b"C"]
    for key in (a, b):
        assert reply(*unnamed(f"UPDATE customers SET score = 1 WHERE customer_id = {key}")) == [
            b"1", b"2", b"n", b"C"
        ]
    assert reply(*unnamed(f"SELECT 1 / 0 FROM customers WHERE customer_id = {c}"))[-1] == b"E"
    assert reply(frontend(b"Q", b"ROLLBACK\0")) == [b"C"]
    sock.close()
    cluster.check_data()


# SET and isolation


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_set_reaches_shards_joining_later(cluster, protocol):
    a, b, c = keys(cluster)
    setting = (
        "SELECT current_setting('work_mem'), current_setting('application_name'),"
        " current_setting('lock_timeout') FROM customers WHERE customer_id = %s"
    )
    run(cluster, protocol, [
        "BEGIN",
        "SET LOCAL work_mem = '7MB'",
        "SET LOCAL application_name = 'in the transaction'",
        (setting, (a,)),
        "SET LOCAL lock_timeout = '3s'",
        (setting, (a,)),
        (setting, (b,)),
        "RESET lock_timeout",
        (setting, (c,)),
        (setting, (b,)),
        "SET LOCAL work_mem = 'no such size'",
        "ROLLBACK",
    ])


def test_session_set_does_not_outlive_the_transaction(cluster):
    """CONFIG.md: "a SET of the session doesn't outlive the transaction"."""
    a, b, c = keys(cluster)
    read = "SELECT current_setting('work_mem') FROM customers WHERE customer_id = %s"
    with cluster.connect() as conn:
        assert answer(conn, "BEGIN")[0] == "BEGIN"
        assert answer(conn, "SET work_mem = '9MB'")[0] == "SET"
        inside = [conn.execute(read, (key,)).fetchone()[0] for key in (a, b, c)]
        assert answer(conn, "COMMIT")[0] == "COMMIT"
        after = [conn.execute(read, (key,)).fetchone()[0] for key in (a, b, c)]
    with cluster.ref() as ref:
        default = ref.execute("SELECT current_setting('work_mem')").fetchone()[0]
    assert (inside, after) == (["9MB"] * 3, [default] * 3)


@pytest.mark.parametrize(
    "begin",
    [
        "BEGIN ISOLATION LEVEL REPEATABLE READ",
        "BEGIN ISOLATION LEVEL SERIALIZABLE, READ ONLY",
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED READ WRITE",
        "BEGIN READ ONLY",
    ],
)
@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_begin_options_apply_on_every_shard(cluster, protocol, begin):
    a, b, c = keys(cluster)
    level = (
        "SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only')"
        " FROM customers WHERE customer_id = %s"
    )
    run(cluster, protocol, [
        begin,
        (level, (a,)),
        (level, (b,)),
        (level, (c,)),
        ("UPDATE customers SET score = 1 WHERE customer_id = %s", (c,)),
        "ROLLBACK",
    ])


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_set_transaction_before_any_statement(cluster, protocol):
    a, b, c = keys(cluster)
    level = "SELECT current_setting('transaction_isolation') FROM customers WHERE customer_id = %s"
    run(cluster, protocol, [
        "BEGIN",
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        (level, (a,)),
        (level, (b,)),
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",   # too late on a's shard
        "ROLLBACK",
        "BEGIN",
        (level, (c,)),
        "COMMIT",
    ])


def test_repeatable_read_keeps_each_shards_snapshot(cluster):
    a, b, c = keys(cluster)
    read = "SELECT score FROM customers WHERE customer_id = %s"
    with cluster.connect() as conn:
        answer(conn, "BEGIN ISOLATION LEVEL REPEATABLE READ")
        before = [conn.execute(read, (key,)).fetchone()[0] for key in (a, b, c)]
        for shard, key in enumerate((a, b, c)):
            with cluster.shard(shard) as other, cluster.ref() as ref:
                bump = "UPDATE customers SET score = coalesce(score, 0) + 100 WHERE customer_id = %s"
                other.execute(bump, (key,))
                ref.execute(bump, (key,))
        again = [conn.execute(read, (key,)).fetchone()[0] for key in (a, b, c)]
        assert answer(conn, "COMMIT")[0] == "COMMIT"
    assert again == before
    cluster.check_data()


# A client that leaves


def sent(sql, protocol):
    """`sql` as a client sends it: a simple query, or an unnamed statement."""
    if protocol == "simple":
        return frontend(b"Q", sql.encode() + b"\0")
    return (
        frontend(b"P", b"\0" + sql.encode() + b"\0\0\0")
        + frontend(b"B", b"\0\0" + b"\0\0\0\0\0\0")
        + frontend(b"E", b"\0\0\0\0\0")
        + frontend(b"S", b"")
    )


def raw(cluster, protocol="simple"):
    sock, message = raw_connection(cluster.port, cluster.name, timeout=10)

    def query(sql):
        sock.sendall(sent(sql, protocol))
        errors = []
        while (reply := message())[0] != b"Z":
            if reply[0] == b"E":
                errors.append(error_fields(reply[1]))
        if errors:
            # A client left behind would hold the pool's connections.
            sock.close()
        assert errors == [], (sql, errors)

    return sock, query


def clean(cluster):
    """The next client of the pool finds no transaction, SET or lock left:
    its writes on every shard are committed at once, it can write the rows
    that the client that left wrote, with the server's defaults."""
    a, b, c = keys(cluster)
    with cluster.ref() as ref:
        default = ref.execute("SELECT current_setting('work_mem')").fetchone()[0]
    with cluster.connect(options="-c lock_timeout=5s") as conn:
        for key in (a, b, c):
            setting = conn.execute(
                "SELECT current_setting('work_mem'), now() = statement_timestamp()"
                " FROM customers WHERE customer_id = %s",
                (key,),
            ).fetchone()
            assert setting == (default, True), key
            conn.execute("UPDATE customers SET name = name WHERE customer_id = %s", (key,))
        conn.execute("UPDATE regions SET country = country")
    for shard in range(3):
        with cluster.shard(shard) as conn:
            left = conn.execute(
                "SELECT state, query FROM pg_stat_activity WHERE datname = current_database()"
                " AND state LIKE 'idle in transaction%%'"
            ).fetchall()
            assert left == [], (shard, left)
    cluster.check_data()


def running(cluster, text):
    """Whether a shard still runs a statement with `text` in it."""
    for shard in range(3):
        with cluster.shard(shard) as conn:
            if conn.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                " AND state = 'active' AND strpos(query, %s) > 0 AND pid <> pg_backend_pid()",
                (text,),
            ).fetchone()[0]:
                return True
    return False


def wait_for(condition, seconds=10):
    deadline = time.time() + seconds
    while not condition():
        assert time.time() < deadline, "timed out"
        time.sleep(0.05)


def test_client_leaving_between_statements_rolls_every_shard_back(one_connection):
    a, b, c = keys(one_connection)
    sock, query = raw(one_connection)
    query("BEGIN")
    query("SET work_mem = '11MB'")
    query("SET LOCAL lock_timeout = '1ms'")
    query(f"UPDATE customers SET score = -1 WHERE customer_id = {a}")
    query(f"UPDATE customers SET score = -1 WHERE customer_id = {b}")
    query("UPDATE customers SET region = 'gone' WHERE score > 90")
    query("INSERT INTO regions (region, country) VALUES ('left', 'nowhere')")
    query("SAVEPOINT s")
    query(f"UPDATE customers SET score = -1 WHERE customer_id = {c}")
    sock.close()
    clean(one_connection)


def test_client_leaving_during_a_statement_rolls_every_shard_back(one_connection):
    a, b, c = keys(one_connection)
    sock, query = raw(one_connection)
    query("BEGIN")
    query("SET work_mem = '11MB'")
    query(f"UPDATE customers SET score = -1 WHERE customer_id = {a}")
    query(f"UPDATE customers SET score = -1 WHERE customer_id = {b}")
    sock.sendall(frontend(b"Q", f"SELECT pg_sleep(2) FROM customers WHERE customer_id = {c}\0".encode()))
    time.sleep(0.5)
    sock.close()
    # A shard finishes the statement it runs before it sees the client is gone.
    wait_for(lambda: not running(one_connection, "pg_sleep"))
    clean(one_connection)


def test_client_leaving_during_an_every_shard_statement(one_connection):
    a, b, _ = keys(one_connection)
    sock, query = raw(one_connection)
    query("BEGIN")
    query(f"UPDATE customers SET score = -1 WHERE customer_id = {a}")
    query(f"UPDATE customers SET score = -1 WHERE customer_id = {b}")
    sleep = "UPDATE customers SET score = -2 WHERE pg_sleep(0.01) IS NOT NULL AND score > 50"
    sock.sendall(frontend(b"Q", sleep.encode() + b"\0"))
    time.sleep(0.3)
    sock.close()
    wait_for(lambda: not running(one_connection, "pg_sleep"))
    clean(one_connection)


def test_client_leaving_while_its_commit_waits(one_connection):
    """The client leaves while a shard's part of its COMMIT waits for a
    lock: every shard ends the same way, and none keeps a prepared
    transaction."""
    a, b, c = keys(one_connection)
    note = f"n{next(fresh)}"
    with one_connection.shard(2) as holder:
        holder.execute("BEGIN")
        holder.execute("INSERT INTO notes (customer_id, note) VALUES (%s, %s)", (c, note))
        sock, query = raw(one_connection)
        query("BEGIN")
        query(f"UPDATE customers SET score = -1 WHERE customer_id = {a}")
        query(f"UPDATE customers SET score = -1 WHERE customer_id = {b}")
        query(f"INSERT INTO notes (customer_id, note) VALUES ({c}, '{note}')")
        sock.sendall(frontend(b"Q", b"COMMIT\0"))
        time.sleep(0.5)
        sock.close()
        holder.execute("ROLLBACK")
    # The commit may have gone through on every shard or on none.
    wait_for(lambda: one_connection.prepared_transactions() == [], 15)
    with one_connection.shard(2) as conn:
        committed = conn.execute("SELECT count(*) FROM notes WHERE note = %s", (note,)).fetchone()[0]
    if committed:
        with one_connection.ref() as ref:
            ref.execute("UPDATE customers SET score = -1 WHERE customer_id IN (%s, %s)", (a, b))
            ref.execute("INSERT INTO notes (customer_id, note) VALUES (%s, %s)", (c, note))
    clean(one_connection)


@pytest.mark.parametrize("protocol", ["simple", "extended"])
@pytest.mark.parametrize("commit_sent", [False, True], ids=["before_commit", "right_after_commit"])
def test_client_leaving_at_commit(one_connection, protocol, commit_sent):
    """The client leaves after its last statement, or right after it sends
    COMMIT: the transaction is on every shard or on none, on none if COMMIT
    wasn't sent, and no shard keeps a prepared transaction."""
    region = f"r{next(fresh)}"
    script = [f"UPDATE customers SET score = -1 WHERE customer_id = {key}" for key in keys(one_connection)]
    script.append(f"INSERT INTO regions (region, country) VALUES ('{region}', 'left')")
    sock, query = raw(one_connection, protocol)
    query("BEGIN")
    for sql in script:
        query(sql)
    if commit_sent:
        sock.sendall(sent("COMMIT", protocol))
    sock.close()
    wait_for(lambda: one_connection.prepared_transactions() == [], 15)
    with one_connection.shard(0) as conn:
        committed = conn.execute("SELECT count(*) FROM regions WHERE region = %s", (region,)).fetchone()[0]
    assert commit_sent or not committed
    if committed:
        with one_connection.ref() as ref:
            for sql in script:
                ref.execute(sql)
    clean(one_connection)


# What a transaction pgcat doesn't keep does


def as_told(cluster, protocol, script):
    """Runs `script` through pgcat, and on the reference what pgcat told the
    client it did: a statement pgcat ran replies as the reference's does,
    and the shards end up with the reference's data. A statement pgcat
    refused or failed changes nothing, and fails its transaction."""
    with cluster.connect(protocol) as conn, cluster.ref() as ref:
        for sql, params in (s if isinstance(s, tuple) else (s, None) for s in script):
            got = answer(conn, sql, params, protocol == "extended")
            if sql == "COMMIT":
                assert answer(ref, "COMMIT" if got[0] == "COMMIT" else "ROLLBACK")[0] == got[0]
                continue
            if got[0] == "error":
                in_transaction = ref.info.transaction_status != psycopg.pq.TransactionStatus.IDLE
                if in_transaction:
                    answer(ref, "SELECT 1 / 0")
                continue
            expected = answer(ref, sql, params)
            assert got == expected, (
                f"{protocol} protocol: {sql}\nparams: {params}\n"
                f"pgcat:     {got}\nreference: {expected}"
            )
    cluster.check_data()


def documented_refusal(cluster, protocol):
    """A transaction pgcat doesn't keep is one shard's (CONFIG.md): a
    statement for every shard is refused, and the client is told the truth
    about what it wrote, and where."""
    a, b, c = keys(cluster)
    insert = "INSERT INTO customers (customer_id, name) VALUES (%s, 'told')"
    update = "UPDATE customers SET score = 6 WHERE customer_id = %s"
    with cluster.connect(protocol) as conn:
        assert answer(conn, "BEGIN")[0] == "BEGIN"
        assert answer(conn, "UPDATE customers SET score = 0 WHERE score > 99", None,
                      protocol == "extended") == ("error", "0A000")
        assert answer(conn, "COMMIT")[0] == "ROLLBACK"
    as_told(cluster, protocol, [(insert, (next(fresh),)) for _ in range(6)])
    as_told(cluster, protocol, ["BEGIN"] + [(update, (key,)) for key in (a, b, c)] + ["COMMIT"])
    as_told(cluster, protocol, ["BEGIN"] + [(insert, (next(fresh),)) for _ in range(6)] + ["COMMIT"])


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_session_mode_refuses_every_shard_statements(protocol):
    cluster = cluster_of("txn_session", SESSION_PORT)
    cluster.pgcat.write_config(
        cluster.config.replace('pool_mode = "transaction"', 'pool_mode = "session"')
    )
    cluster.start()
    try:
        documented_refusal(cluster, protocol)
    finally:
        cluster.stop()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_a_pool_with_plugins_refuses_every_shard_statements(protocol):
    plugin = "\n[pools.txn_plugin.plugins.testing]\nenabled = true\n"
    cluster = cluster_of("txn_plugin", PLUGIN_PORT, pool=plugin)
    cluster.start()
    try:
        documented_refusal(cluster, protocol)
    finally:
        cluster.stop()
