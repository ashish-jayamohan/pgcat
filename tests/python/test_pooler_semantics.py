"""
Pool behavior a client can observe: waiting for and timing out on a server
connection, PAUSE / RESUME, server_lifetime, prepared statements shared across
clients and servers, per-client parameters, the admin console as psql sees
it, and the idle-in-transaction and statement timeouts.

Ported in spirit from PgBouncer's test suite (test/test_operations.py,
test_prepared.py, test_timeouts.py, test_admin.py) where pgcat has the same
feature. Tests marked xfail are known pgcat bugs and are strict: they fail
when the bug is fixed, so the marker goes with the fix.
"""

import asyncio
import re
import struct
import subprocess
import time

import asyncpg
import psycopg
import psycopg2
import pytest

import utils
from utils import free_port

PSQL = utils.find_psql(utils.MIN_PSQL_MAJOR)

PORT = free_port()
PG = f"postgres://{utils.PG_SUPERUSER}:{utils.PG_SUPERUSER_PASSWORD}@{utils.PG_HOST}:{utils.PG_PORT}/shard0"
CONNECT_TIMEOUT_MS = 500
IDLE_IN_TRANSACTION_MS = 1500
SERVER_LIFETIME_MS = 300
STATEMENT_TIMEOUT_MS = 300


def pool(name, pool_size=1, cache_size=100, statement_timeout=0, extra=""):
    return f"""
[pools.{name}]
pool_mode = "transaction"
prepared_statements_cache_size = {cache_size}
{extra}

[pools.{name}.users.0]
username = "sharding_user"
password = "sharding_user"
pool_size = {pool_size}
statement_timeout = {statement_timeout}

[pools.{name}.shards.0]
servers = [["{utils.PG_HOST}", {utils.PG_PORT}, "primary"]]
database = "shard0"
"""


CONFIG = (
    f"""
[general]
host = "127.0.0.1"
port = {PORT}
admin_username = "admin_user"
admin_password = "admin_pass"
connect_timeout = {CONNECT_TIMEOUT_MS}
idle_client_in_transaction_timeout = {IDLE_IN_TRANSACTION_MS}
"""
    + pool("sem_one")
    + pool("sem_two", pool_size=2)
    + pool("sem_timeout", statement_timeout=STATEMENT_TIMEOUT_MS)
    + pool("sem_lifetime", extra=f"server_lifetime = {SERVER_LIFETIME_MS}")
    + pool("sem_appname_off", extra="sync_application_name = false")
    + pool("sem_limit", extra="checkout_failure_limit = 1")
    + pool("sem_session").replace('"transaction"', '"session"')
)


@pytest.fixture(scope="module")
def pgcat():
    process = utils.PgcatProcess(CONFIG, PORT).start()
    yield process
    process.stop()


@pytest.fixture
def table():
    """A fresh table sharding_user can write, read back as the superuser."""
    su = psycopg2.connect(PG)
    su.autocommit = True
    cur = su.cursor()
    cur.execute("DROP TABLE IF EXISTS pooler_semantics; CREATE TABLE pooler_semantics (v text)")
    cur.execute("GRANT ALL ON pooler_semantics TO sharding_user")

    def rows():
        cur.execute("SELECT v FROM pooler_semantics ORDER BY v")
        return [r[0] for r in cur.fetchall()]

    yield rows
    cur.execute("DROP TABLE pooler_semantics")
    su.close()


class KnownBug(Exception):
    """Raised only on a known bug's exact outcome. Known-bug tests are
    xfail(raises=KnownBug, strict=True): any other failure fails, and the
    test passing once the bug is fixed fails too, so the marker goes with
    the fix."""


def known_bug(condition, what):
    if condition:
        raise KnownBug(what)


def connect(pgcat, db, **kwargs):
    return psycopg.connect(pgcat.dsn(db), autocommit=True, **kwargs)


def admin(pgcat):
    # The admin console speaks only the simple protocol; psycopg would
    # otherwise switch a repeated query to a prepared statement.
    return psycopg.connect(
        f"postgres://admin_user:admin_pass@127.0.0.1:{pgcat.port}/pgcat",
        autocommit=True,
        prepare_threshold=None,
    )


def waiting_clients(console, db):
    cur = console.execute("SHOW POOLS")
    columns = [column.name for column in cur.description]
    for row in cur.fetchall():
        if row[columns.index("database")] == db:
            return row[columns.index("cl_waiting")]
    raise AssertionError(f"no pool {db} in SHOW POOLS")


def wait_until(condition, what, timeout=5):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            pytest.fail(f"timed out waiting for {what}")
        time.sleep(0.02)


def send(conn, sql):
    """Send a query without waiting for its result. send_query returns once
    the query is written, so the pooler has it before the caller goes on."""
    conn.pgconn.send_query(sql.encode())


def finished(conn):
    try:
        conn.pgconn.consume_input()
    except psycopg.OperationalError:
        # The server side closed (pgcat's statement timeout does this);
        # get_result() hands back what arrived first and can't block.
        return True
    return not conn.pgconn.is_busy()


def results(conn, what, timeout=10):
    """The results of a query sent with send(). get_result() blocks while
    the connection is busy, so each call waits for input first, under one
    deadline: a pooler that never answers fails the test instead of hanging it."""
    deadline = time.monotonic() + timeout
    out = []
    while True:
        wait_until(lambda: finished(conn), what, timeout=deadline - time.monotonic())
        res = conn.pgconn.get_result()
        if res is None:
            return out
        out.append(res)


def result(conn, what):
    res = results(conn, what)[0]
    assert res.status == psycopg.pq.ExecStatus.TUPLES_OK, res.error_message
    return res.get_value(0, 0).decode()


# Regression: a client waiting for an exhausted pool hangs forever, or fails
# at once, instead of waiting connect_timeout (PgBouncer's query_wait_timeout).
def test_checkout_times_out_while_pool_is_busy(pgcat):
    holder = connect(pgcat, "sem_one")
    holder.execute("BEGIN")
    holder.execute("SELECT 1")
    waiter = connect(pgcat, "sem_one")

    started = time.monotonic()
    with pytest.raises(psycopg.Error, match="could not get connection from the pool") as raised:
        waiter.execute("SELECT 1")
    waited = time.monotonic() - started
    assert CONNECT_TIMEOUT_MS / 1000 * 0.8 <= waited < 5, waited
    # too_many_connections, at ERROR: the waiter's connection stays usable.
    diag = raised.value.diag
    assert (diag.sqlstate, diag.severity_nonlocalized) == ("53300", "ERROR")

    holder.execute("COMMIT")
    assert waiter.execute("SELECT 2").fetchone() == (2,)
    assert connect(pgcat, "sem_one").execute("SELECT 2").fetchone() == (2,)


# A batch whose checkout timed out is dropped, as the server drops one after
# an error: the client was told it failed, so a later Sync must not run it.
# On Flush no ReadyForQuery comes until the client's Sync.
@pytest.mark.parametrize("end", [b"H", b"S"], ids=["flush", "sync"])
def test_a_batch_whose_checkout_timed_out_never_runs(pgcat, table, end):
    holder = connect(pgcat, "sem_one")
    holder.execute("BEGIN")
    holder.execute("SELECT 1")
    sock, message = utils.raw_connection(pgcat.port, "sem_one", timeout=5)
    try:
        insert = b"INSERT INTO pooler_semantics VALUES ('late')"
        sock.sendall(
            utils.frontend(b"P", b"\0" + insert + b"\0" + struct.pack("!h", 0))
            + utils.frontend(b"B", b"\0\0" + struct.pack("!hhh", 0, 0, 0))
            + utils.frontend(b"E", b"\0" + struct.pack("!i", 0))
            + utils.frontend(end, b"")
        )
        code, body = message()
        assert code == b"E", (code, body)
        failed = utils.error_fields(body)
        assert (failed["V"], failed["C"]) == ("ERROR", "53300"), failed

        # A server is free now: a batch still buffered would run at the Sync.
        holder.execute("COMMIT")
        if end == b"H":
            sock.sendall(utils.frontend(b"S", b""))
        sock.sendall(utils.frontend(b"Q", b"SELECT 'fence'\0"))
        codes = []
        while b"D" not in codes or codes[-1] != b"Z":
            code, _ = message()
            # ParameterStatus and notices may come with the fence's server.
            if code not in (b"S", b"N"):
                codes.append(code)
        assert codes == [b"Z", b"T", b"D", b"C", b"Z"], codes
        assert table() == []
    finally:
        sock.close()
        holder.close()


# checkout_failure_limit ends the connection with FATAL 53300, after the
# failed checkout's own ERROR.
def test_checkout_failure_limit_closes_with_fatal_too_many_connections(pgcat):
    holder = connect(pgcat, "sem_limit")
    holder.execute("BEGIN")
    holder.execute("SELECT 1")
    sock, message = utils.raw_connection(pgcat.port, "sem_limit", timeout=5)
    try:
        sock.sendall(utils.frontend(b"Q", b"SELECT 1\0"))
        replies = [message() for _ in range(3)]
        assert [code for code, _ in replies] == [b"E", b"Z", b"E"], replies

        failed = utils.error_fields(replies[0][1])
        assert (failed["V"], failed["C"]) == ("ERROR", "53300"), failed
        assert failed["M"].startswith("could not get connection from the pool"), failed
        assert utils.error_fields(replies[2][1]) == {
            "S": "FATAL",
            "V": "FATAL",
            "C": "53300",
            "M": "checkout failure limit reached (1 / 1)",
        }
        assert utils.closed(sock)
    finally:
        sock.close()
        holder.execute("COMMIT")


# Regression: a server connection released by one client doesn't wake a
# client already waiting for it.
def test_waiting_client_gets_released_connection(pgcat):
    holder = connect(pgcat, "sem_one")
    holder.execute("BEGIN")
    holder.execute("SELECT 1")
    waiter = connect(pgcat, "sem_one")
    console = admin(pgcat)

    send(waiter, "SELECT 'got it'")
    wait_until(lambda: waiting_clients(console, "sem_one") >= 1, "the waiter to queue")
    holder.execute("COMMIT")
    assert result(waiter, "the waiter's result after COMMIT") == "got it"


# Regression: PAUSE lets queries through, or RESUME doesn't release the
# clients that queued while paused (PgBouncer test_pause_resume).
def test_pause_holds_queries_until_resume(pgcat):
    client = connect(pgcat, "sem_one")
    client.execute("SELECT 1")
    console = admin(pgcat)
    console.execute("PAUSE sem_one,sharding_user")
    try:
        send(client, "SELECT 'resumed'")
        # A client held by PAUSE shows as idle in SHOW POOLS and SHOW CLIENTS,
        # so nothing to wait on: proving the query didn't run needs a window.
        # Twice connect_timeout, because a paused pool is not a busy pool and
        # must not time the client out.
        time.sleep(CONNECT_TIMEOUT_MS / 1000 * 2)
        assert not finished(client), "query ran while the pool was paused"
    finally:
        console.execute("RESUME sem_one,sharding_user")
    assert result(client, "the paused query's result after RESUME") == "resumed"


# Regression: server_lifetime is not enforced, so backends live forever
# (memory bloat, no rebalancing after failover), or enforcing it breaks the
# client using the pool.
def test_server_lifetime_replaces_backend(pgcat):
    client = connect(pgcat, "sem_lifetime", prepare_threshold=None)
    first = client.execute("SELECT pg_backend_pid()").fetchone()[0]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        pid = client.execute("SELECT pg_backend_pid()").fetchone()[0]
        if pid != first:
            return
        time.sleep(0.05)
    pytest.fail(f"backend {first} outlived server_lifetime = {SERVER_LIFETIME_MS} ms")


# Regression: the statement cache maps a client's statement name to another
# client's statement on the same server (PgBouncer
# test_discard_or_deallocate_all, first half).
def test_same_statement_name_is_per_client(pgcat):
    one = connect(pgcat, "sem_one")
    two = connect(pgcat, "sem_one")
    one.pgconn.prepare(b"stmt", b"SELECT 'one'")
    two.pgconn.prepare(b"stmt", b"SELECT 'two'")
    for _ in range(3):
        assert one.pgconn.exec_prepared(b"stmt", []).get_value(0, 0) == b"one"
        assert two.pgconn.exec_prepared(b"stmt", []).get_value(0, 0) == b"two"


# Regression: a statement a client prepared on one server is not prepared on
# another server before that client's Bind lands there (PgBouncer
# test_prepared_statement).
def test_prepared_statement_follows_client_across_servers(pgcat):
    client = connect(pgcat, "sem_two")
    query = "SELECT pg_backend_pid(), %s::text"
    prepared_on = client.execute(query, ["first"], prepare=True).fetchone()[0]

    # Hold both servers, then free only the one the statement isn't on.
    hogs = [connect(pgcat, "sem_two") for _ in range(2)]
    held = {}
    for hog in hogs:
        hog.execute("BEGIN")
        held[hog.execute("SELECT pg_backend_pid()").fetchone()[0]] = hog
    assert prepared_on in held and len(held) == 2, held
    other = next(pid for pid in held if pid != prepared_on)
    held[other].execute("COMMIT")

    assert client.execute(query, ["second"], prepare=True).fetchone() == (other, "second")
    held[prepared_on].execute("COMMIT")
    assert client.execute(query, ["third"], prepare=True).fetchone()[1] == "third"


# Regression: parameters a client SET are lost or swapped when another
# client's transaction runs on the same server in between.
def test_client_parameters_survive_interleaving(pgcat):
    tokyo = connect(pgcat, "sem_one")
    chicago = connect(pgcat, "sem_one")
    tokyo.execute("SET TimeZone = 'Asia/Tokyo'")
    chicago.execute("SET TimeZone = 'America/Chicago'")
    tokyo.execute("SET application_name = 'tokyo_app'")
    for _ in range(2):
        assert tokyo.execute("SHOW TimeZone").fetchone() == ("Asia/Tokyo",)
        assert chicago.execute("SHOW TimeZone").fetchone() == ("America/Chicago",)
        assert tokyo.execute("SHOW application_name").fetchone() == ("tokyo_app",)
        assert chicago.execute("SHOW application_name").fetchone() != ("tokyo_app",)


def application_name_sets(su):
    """The SET application_name statements sharding_user's server connections
    ran in shard0 since the last pg_stat_statements_reset()."""
    return su.execute(
        "SELECT coalesce(sum(calls), 0) FROM pg_stat_statements"
        " WHERE query ILIKE 'SET application_name TO %'"
        " AND dbid = (SELECT oid FROM pg_database WHERE datname = 'shard0')"
        " AND userid = 'sharding_user'::regrole"
    ).fetchone()[0]


def server_application_name(conn):
    return conn.execute("SELECT current_setting('application_name')").fetchone()[0]


# By default the server connection takes each client's application_name, a
# SET whenever the next client's name differs.
def test_application_name_synced_by_default(pgcat):
    su = psycopg.connect(PG, autocommit=True)
    su.execute("SELECT pg_stat_statements_reset()")
    app_a = connect(pgcat, "sem_one", application_name="app-a")
    app_b = connect(pgcat, "sem_one", application_name="app-b")
    try:
        for _ in range(2):
            assert server_application_name(app_a) == "app-a"
            assert server_application_name(app_b) == "app-b"
        assert application_name_sets(su) == 4
    finally:
        app_a.close()
        app_b.close()
        su.close()


# With sync_application_name off, clients with different names share the
# server connection without that SET: it keeps pgcat's name, and pgcat still
# reports each client's own.
def test_application_name_not_synced_when_off(pgcat):
    su = psycopg.connect(PG, autocommit=True)
    su.execute("SELECT pg_stat_statements_reset()")
    app_a = connect(pgcat, "sem_appname_off", application_name="app-a")
    app_b = connect(pgcat, "sem_appname_off", application_name="app-b")
    try:
        for _ in range(2):
            assert server_application_name(app_a) == "pgcat"
            assert server_application_name(app_b) == "pgcat"
        assert application_name_sets(su) == 0

        # set_config has no SET command tag, so the cleanup at checkin leaves
        # the name; the next checkout puts pgcat's back.
        app_a.execute("SELECT set_config('application_name', 'drifted', false)")
        assert server_application_name(app_b) == "pgcat"
        assert application_name_sets(su) == 1

        app_a.execute("SET application_name TO 'x'")
        assert server_application_name(app_b) == "pgcat"
        assert application_name_sets(su) == 2  # the client's own SET; pgcat sent no reset

        with admin(pgcat) as console:
            cur = console.execute("SHOW CLIENTS")
            columns = [c.name for c in cur.description]
            database = columns.index("database")
            name = columns.index("application_name")
            names = sorted(r[name] for r in cur.fetchall() if r[database] == "sem_appname_off")
        assert names == ["app-a", "app-b"]
    finally:
        app_a.close()
        app_b.close()
        su.close()


# Regression: the admin console misreports to a stock psql client, or an
# unknown command drops the console connection (PgBouncer test_admin).
@pytest.mark.skipif(PSQL is None, reason="needs psql")
def test_admin_console_in_psql(pgcat):
    script = "\n".join(
        [
            "SHOW VERSION;",
            "SHOW DATABASES;",
            "SHOW POOLS;",
            "SHOW CONFIG;",
            "NOT A COMMAND;",
            "SHOW VERSION;",
        ]
    )
    result = subprocess.run(
        [PSQL, "-X", "--csv", "-v", "ON_ERROR_STOP=0", "-h", "127.0.0.1",
         "-p", str(pgcat.port), "-U", "admin_user", "-d", "pgcat"],
        input=script, capture_output=True, text=True, timeout=30,
        env={"PGPASSWORD": "admin_pass", "PATH": "/usr/bin:/bin"},
    )
    out = result.stdout
    assert len(re.findall(r"^PgCat \d+\.\d+\.\d+$", out, re.M)) == 2, out
    pools = [line for line in out.splitlines() if line.startswith("sem_")]
    assert {line.split(",")[0] for line in pools} >= {"sem_one", "sem_two", "sem_timeout", "sem_lifetime"}
    assert re.search(rf"^connect_timeout,{CONNECT_TIMEOUT_MS},", out, re.M), out
    assert "Unsupported query against the admin database" in result.stderr, result.stderr


# The console answers an unknown command with severity FATAL yet keeps the
# connection; a client trusting the severity treats the session as dead.
@pytest.mark.xfail(
    raises=KnownBug, strict=True,
    reason="admin console reports unknown commands as FATAL instead of ERROR",
)
def test_admin_console_unknown_command_is_error(pgcat):
    console = admin(pgcat)
    with pytest.raises(psycopg.Error, match="Unsupported query against the admin database") as raised:
        console.execute("NOT A COMMAND")
    assert console.execute("SHOW VERSION").fetchone()[0].startswith("PgCat")
    severity = raised.value.diag.severity
    known_bug(severity == "FATAL", "unknown admin command reported as FATAL")
    assert severity == "ERROR"


# Pgcat answers the idle timeout with an ERROR and keeps the session, but
# rolls the transaction back underneath the client, so the client's next
# statement is reported failed yet runs in autocommit, and the client's
# COMMIT succeeds. Postgres ends the session instead (FATAL), so nothing commits.
@pytest.mark.xfail(
    raises=KnownBug, strict=True,
    reason="after idle_client_in_transaction_timeout the next statement is reported failed but commits",
)
def test_idle_in_transaction_timeout_commits_nothing(pgcat, table):
    client = psycopg2.connect(pgcat.dsn("sem_one"))
    cur = client.cursor()
    cur.execute("INSERT INTO pooler_semantics VALUES ('first')")
    time.sleep(IDLE_IN_TRANSACTION_MS / 1000 + 0.5)
    # Any error: a fix may close the session instead, as Postgres does.
    with pytest.raises(psycopg2.Error):
        cur.execute("INSERT INTO pooler_semantics VALUES ('second')")
    # In Postgres a COMMIT after an error in the transaction rolls back.
    try:
        client.commit()
    except psycopg2.Error:
        pass
    client.close()
    rows = table()
    known_bug(rows == ["second"], "statement reported failed after the timeout committed")
    # The transaction timed out, and the statement after it was reported
    # failed: neither may commit.
    assert rows == []


def backend_running(su, marker):
    return su.execute(
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE state = 'active' AND query LIKE %s AND pid <> pg_backend_pid()",
        [f"%{marker}%"],
    ).fetchone()[0] > 0


TIMEOUT_ERRORS = {
    # Pgcat's own timeout, which closes the client connection.
    (b"FATAL", b"58000", b"pool statement timeout"),
    # What Postgres reports if a fix cancels the query instead.
    (b"ERROR", b"57014", b"canceling statement due to statement timeout"),
}


# statement_timeout cancels the query on the server before the client is told:
# nothing commits after the client saw the timeout.
def test_statement_timeout_cancels_query(pgcat, table):
    su = psycopg.connect(PG, autocommit=True)
    marker = "statement_timeout_probe"
    client = connect(pgcat, "sem_timeout")
    send(client, f"INSERT INTO pooler_semantics SELECT 'late' FROM pg_sleep(1) /* {marker} */")
    wait_until(lambda: backend_running(su, marker), "the query to reach Postgres")

    res = results(client, "the statement timeout")[0]
    field = psycopg.pq.DiagnosticField
    error = (
        res.error_field(field.SEVERITY_NONLOCALIZED),
        res.error_field(field.SQLSTATE),
        res.error_field(field.MESSAGE_PRIMARY),
    )
    assert error in TIMEOUT_ERRORS, error

    wait_until(lambda: not backend_running(su, marker), "the backend query to end")
    rows = table()
    su.close()
    known_bug(rows == ["late"], "query committed after the client saw the timeout")
    assert rows == []


# The server connection dies after pgcat forwarded the statement, which may
# have run: FATAL 08006, never the shutdown code a client may retry, and not
# Postgres's own 57P01 either.
def test_a_lost_server_reply_is_fatal_connection_failure(pgcat):
    su = psycopg.connect(PG, autocommit=True)
    marker = "lost_reply_probe"
    sock, message = utils.raw_connection(pgcat.port, "sem_two", timeout=10)
    try:
        sock.sendall(utils.frontend(b"Q", f"SELECT pg_sleep(30) /* {marker} */\0".encode()))
        wait_until(lambda: backend_running(su, marker), "the query to reach Postgres")
        su.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE query LIKE %s AND pid <> pg_backend_pid()",
            [f"%{marker}%"],
        )

        code, body = message()
        assert code == b"E", (code, body)
        error = utils.error_fields(body)
        assert (error["S"], error["V"], error["C"]) == ("FATAL", "FATAL", "08006"), error
        assert error["M"].startswith("error receiving data from server"), error
        assert utils.closed(sock)
    finally:
        sock.close()
        su.close()


# Regression: the options startup parameter (PGOPTIONS) is dropped, and so
# are the other startup parameters pgcat doesn't track. As on Postgres, each
# client gets its own startup settings, on any server connection, in either
# pool mode.
DIRECT = f"postgres://sharding_user:sharding_user@{utils.PG_HOST}:{utils.PG_PORT}/shard0"
OPTIONS = (
    r"-c geqo=off -c statement_timeout=5min --work-mem=7MB -c DateStyle=German"
    r" -c search_path=public,\ pg_catalog"
)
SETTINGS = (
    "SELECT current_setting('geqo'), current_setting('statement_timeout'),"
    " current_setting('work_mem'), current_setting('DateStyle'),"
    " current_setting('search_path')"
)
MODES = ["sem_one", "sem_session"]


def settings(conn, prepare=False):
    return conn.execute(SETTINGS, prepare=prepare).fetchone()


@pytest.mark.parametrize("prepare", [False, True])
@pytest.mark.parametrize("db", MODES)
def test_options_settings_apply_as_on_postgres(pgcat, db, prepare):
    with psycopg.connect(DIRECT, options=OPTIONS, autocommit=True) as direct:
        expected = settings(direct, prepare)
    assert expected == ("off", "5min", "7MB", "German, DMY", "public, pg_catalog")
    with connect(pgcat, db, options=OPTIONS) as conn:
        for _ in range(2):
            assert settings(conn, prepare) == expected


@pytest.mark.parametrize("db", MODES)
def test_options_settings_do_not_leak_to_the_next_client(pgcat, db):
    with psycopg.connect(DIRECT, autocommit=True) as direct:
        defaults = settings(direct)
    with connect(pgcat, db, options=OPTIONS) as conn:
        assert settings(conn) != defaults
    # One server connection: the next client gets the one the last had.
    with connect(pgcat, db) as conn:
        assert settings(conn) == defaults


def test_options_settings_follow_their_client_between_transactions(pgcat):
    with psycopg.connect(DIRECT, options=OPTIONS, autocommit=True) as direct:
        expected = settings(direct)
    with connect(pgcat, "sem_one", options=OPTIONS) as a, connect(pgcat, "sem_one") as b:
        defaults = settings(b)
        for _ in range(2):
            assert settings(a) == expected
            assert settings(b) == defaults


@pytest.mark.parametrize("db", MODES)
def test_other_startup_parameters_apply_as_on_postgres(pgcat, db):
    async def startup_settings(dsn):
        conn = await asyncpg.connect(dsn, server_settings={"geqo": "off", "work_mem": "3MB"})
        try:
            row = await conn.fetchrow("SELECT current_setting('geqo'), current_setting('work_mem')")
            return tuple(row)
        finally:
            await conn.close()

    assert asyncio.run(startup_settings(DIRECT)) == ("off", "3MB")
    assert asyncio.run(startup_settings(pgcat.dsn(db))) == ("off", "3MB")


# Each entry runs in turn; the settings, and the DateStyle the client was told,
# are compared with Postgres's after each, once out of the transaction: in
# one, a reset setting is the server's default until the transaction ends. A
# SET of a setting pgcat doesn't track lasts only for its transaction in
# transaction mode, so those are in transactions.
RESETS = [
    ["SET DateStyle = SQL"],
    ["RESET DateStyle"],
    ["SET DateStyle = Postgres"],
    ["SET DateStyle TO DEFAULT"],
    ["SET DateStyle = SQL"],
    ["RESET ALL"],
    ["SET DateStyle = SQL"],
    ["DISCARD ALL"],
    [
        "BEGIN",
        "SET geqo = on",
        "SET statement_timeout = '1s'",
        "RESET geqo",
        "SET statement_timeout TO DEFAULT",
        "COMMIT",
    ],
    ["BEGIN", "SET work_mem = '1MB'", "SET DateStyle = SQL", "RESET ALL", "COMMIT"],
    ["SET DateStyle = SQL"],
    ["BEGIN", "RESET DateStyle", "ROLLBACK"],
    ["RESET work_mem"],
    ["SET work_mem = '1MB'; RESET work_mem"],
]


def replay_resets(conn, prepare):
    seen = []
    for statements in RESETS:
        for statement in statements:
            conn.execute(statement, prepare=prepare and ";" not in statement)
        seen.append((statements[-1], conn.info.parameter_status("DateStyle"), settings(conn, prepare)))
    return seen


@pytest.mark.parametrize("prepare", [False, True])
@pytest.mark.parametrize("db", MODES)
def test_reset_returns_to_the_startup_value(pgcat, db, prepare):
    with psycopg.connect(DIRECT, options=OPTIONS, autocommit=True) as direct:
        expected = replay_resets(direct, prepare)
    with connect(pgcat, db, options=OPTIONS) as conn:
        assert replay_resets(conn, prepare) == expected


# A startup parameter pgcat always passed on: RESET returns to it too, in the
# simple protocol (execute) and the extended one (fetchval).
@pytest.mark.parametrize("db", MODES)
def test_reset_returns_to_a_startup_parameter(pgcat, db):
    async def resets(dsn):
        conn = await asyncpg.connect(dsn, server_settings={"DateStyle": "German"})
        try:
            seen = []
            for statement in ["RESET DateStyle", "SET DateStyle TO DEFAULT", "RESET ALL"]:
                for run in (conn.execute, conn.fetchval):
                    await conn.execute("SET DateStyle = SQL")
                    await run(statement)
                    seen.append(await conn.fetchval("SELECT current_setting('DateStyle')"))
            return seen
        finally:
            await conn.close()

    expected = asyncio.run(resets(DIRECT))
    assert expected == ["German, DMY"] * 6
    assert asyncio.run(resets(pgcat.dsn(db))) == expected


# pgcat sets a reset startup setting again once the transaction is over,
# not in it: the transaction's own statements, SET TRANSACTION say, still
# come first.
@pytest.mark.parametrize("db", MODES)
def test_reset_in_a_transaction_leaves_the_transaction_to_the_client(pgcat, db):
    with psycopg.connect(DIRECT, autocommit=True) as direct:
        default = direct.execute("SHOW work_mem").fetchone()
    with connect(pgcat, db, options="-c work_mem=5MB") as conn:
        conn.execute("BEGIN")
        conn.execute("RESET work_mem")
        assert conn.execute("SHOW work_mem").fetchone() == default
        conn.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        assert conn.execute("SHOW transaction_isolation").fetchone() == ("serializable",)
        conn.execute("COMMIT")
        assert conn.execute("SHOW work_mem").fetchone() == ("5MB",)


# A custom setting the client set to '' stays '', as on Postgres, whatever
# pgcat sets again after a RESET of another setting, in a later batch or the
# same one.
@pytest.mark.parametrize("db", MODES)
def test_a_custom_setting_the_client_emptied_stays_empty_after_a_reset(pgcat, db):
    probe = "SELECT current_setting('app.user_id', true)"
    for statements in [["SET app.user_id = ''", "RESET ROLE"], ["RESET ALL; SET app.user_id = ''"]]:
        with psycopg.connect(DIRECT, options="-c app.user_id=42", autocommit=True) as direct:
            for statement in statements:
                direct.execute(statement)
            expected = direct.execute(probe).fetchone()
        assert expected == ("",)
        with connect(pgcat, db, options="-c app.user_id=42") as conn:
            conn.execute("BEGIN")
            for statement in statements:
                conn.execute(statement)
            assert conn.execute(probe).fetchone() == expected
            conn.execute("COMMIT")
            if db == "sem_session":
                assert conn.execute(probe).fetchone() == expected


# A notification that comes while pgcat sets a reset startup setting again,
# one sent while the client was in its transaction, reaches the client.
def test_a_notification_during_the_restore_reaches_the_client(pgcat):
    got = []
    with connect(pgcat, "sem_session", options="-c work_mem=5MB") as conn:
        conn.add_notify_handler(lambda notify: got.append(notify.payload))
        conn.execute("LISTEN pgcat_restore")
        conn.execute("BEGIN")
        conn.execute("RESET work_mem")
        with psycopg.connect(DIRECT, autocommit=True) as other:
            other.execute("NOTIFY pgcat_restore, 'during'")
        conn.execute("COMMIT")
        assert conn.execute("SHOW work_mem").fetchone() == ("5MB",)
        conn.execute("SELECT 1")
    assert got == ["during"]


# SET TIME ZONE LOCAL is SET TimeZone TO DEFAULT.
@pytest.mark.parametrize("db", MODES)
def test_set_time_zone_local_returns_to_the_startup_value(pgcat, db):
    options = "-c TimeZone=Asia/Tokyo"
    probe = "SELECT current_setting('TimeZone')"
    with psycopg.connect(DIRECT, options=options, autocommit=True) as direct:
        direct.execute("SET TIME ZONE 'UTC'")
        direct.execute("SET TIME ZONE LOCAL")
        expected = direct.execute(probe).fetchone()
    assert expected == ("Asia/Tokyo",)
    with connect(pgcat, db, options=options) as conn:
        conn.execute("SET TIME ZONE 'UTC'")
        conn.execute("SET TIME ZONE LOCAL")
        assert conn.execute(probe).fetchone() == expected
        assert conn.info.parameter_status("TimeZone") == "Asia/Tokyo"


# A startup setting the server no longer accepts, here a text search
# configuration dropped since, can't be set again after a RESET: that one
# stays reset, with a warning in the log, the others are set again, and the
# session goes on.
def test_a_startup_setting_that_cannot_be_set_again_leaves_the_session_open(pgcat):
    with psycopg.connect(PG, autocommit=True) as su:
        su.execute("DROP TEXT SEARCH CONFIGURATION IF EXISTS public.tsc_x")
        su.execute("CREATE TEXT SEARCH CONFIGURATION public.tsc_x (COPY = english)")
    try:
        options = "-c default_text_search_config=public.tsc_x -c work_mem=5MB"
        with connect(pgcat, "sem_session", options=options) as conn:
            assert conn.execute("SHOW work_mem").fetchone() == ("5MB",)
            with psycopg.connect(PG, autocommit=True) as su:
                su.execute("DROP TEXT SEARCH CONFIGURATION public.tsc_x")
            conn.execute("RESET ALL")
            assert conn.execute("SELECT 1").fetchone() == (1,)
            assert conn.execute("SHOW work_mem").fetchone() == ("5MB",)
        assert '"default_text_search_config" not set again after a RESET' in pgcat.logs()
    finally:
        with psycopg.connect(PG, autocommit=True) as su:
            su.execute("DROP TEXT SEARCH CONFIGURATION IF EXISTS public.tsc_x")


@pytest.mark.parametrize(
    "options, error",
    [
        ("-c role=postgres", 'pgcat sets "role" itself'),
        ("-c session_authorization=postgres", 'pgcat sets "session_authorization" itself'),
        ("-c work_mem", "-c work_mem requires a value"),
        ("foo", "invalid command-line argument for server process: foo"),
        ("-c " + "x" * 64 + "=1", "pgcat can't set a setting named"),
    ],
)
def test_options_pgcat_cannot_apply_are_refused_at_connect(pgcat, options, error):
    with pytest.raises(psycopg.OperationalError, match=re.escape(error)):
        connect(pgcat, "sem_one", options=options)


# Postgres's other switches, settings it reads only when a session starts,
# those for one transaction, and idle_session_timeout, which would act while
# the server connection waits in the pool: they're ignored, with a warning
# in the log, and the rest of options applies.
@pytest.mark.parametrize("db", MODES)
def test_options_pgcat_cannot_apply_are_ignored(pgcat, db):
    options = (
        "-e -B 64 -S 1024 -c log_connections=on -c transaction_isolation=serializable"
        " -c idle_session_timeout=1000 -c geqo=off"
    )
    probe = (
        "SELECT current_setting('geqo'), current_setting('transaction_isolation'),"
        " current_setting('idle_session_timeout')"
    )
    with connect(pgcat, db, options=options) as conn:
        assert conn.execute(probe).fetchone() == ("off", "read committed", "0")
    for ignored in [
        "ignoring -e in options",
        "ignoring -B 64 in options",
        "ignoring -S 1024 in options",
        'ignoring "log_connections"',
        'ignoring "transaction_isolation"',
        'ignoring "idle_session_timeout"',
    ]:
        assert ignored in pgcat.logs()


# Set on a pooled server connection, idle_session_timeout would close it
# under the next client.
def test_idle_session_timeout_does_not_close_the_next_clients_connection(pgcat):
    with connect(pgcat, "sem_one", options="-c idle_session_timeout=1000") as a:
        a.execute("SELECT 1")
    time.sleep(2)
    with connect(pgcat, "sem_one") as b:
        assert b.execute("SELECT 1").fetchone() == (1,)


# Postgres refuses the session; pgcat can only tell once it sets them on a
# server connection, before the first statement, which closes the session.
@pytest.mark.parametrize("db", MODES)
def test_options_the_server_refuses_close_the_session(pgcat, db):
    with connect(pgcat, db, options="-c work_mem=bogus") as conn:
        with pytest.raises(psycopg.errors.InvalidParameterValue, match="bogus"):
            conn.execute("SELECT 1")
        with pytest.raises(psycopg.OperationalError):
            conn.execute("SELECT 1")
    with connect(pgcat, db) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)


# Drivers send startup parameters of their own that a server may not have,
# or not accept, and pgcat used to ignore them all: the server refusing one
# leaves it out, with a warning in the log, where Postgres would refuse the
# session. The others still apply.
@pytest.mark.parametrize("db", MODES)
def test_startup_parameters_the_server_refuses_are_ignored(pgcat, db):
    async def startup_settings():
        refused = {"nosuch_param": "x", "work_mem": "bogus", "shared_buffers": "1MB"}
        conn = await asyncpg.connect(pgcat.dsn(db), server_settings={"geqo": "off", **refused})
        try:
            seen = []
            for _ in range(2):
                row = await conn.fetchrow("SELECT current_setting('geqo'), current_setting('work_mem')")
                seen.append(tuple(row))
            return seen
        finally:
            await conn.close()

    with psycopg.connect(DIRECT, autocommit=True) as direct:
        work_mem = direct.execute("SHOW work_mem").fetchone()[0]
    assert asyncio.run(startup_settings()) == [("off", work_mem)] * 2
    assert 'ignoring startup parameter "nosuch_param"' in pgcat.logs()
    assert 'ignoring startup parameter "work_mem"' in pgcat.logs()


# What each driver sends at startup by default (pgjdbc, Npgsql, pgx and
# asyncpg's own keys, sent here through asyncpg), and libpq's (psycopg, psql):
# all connect and run, as they did.
DRIVER_STARTUP = {
    "pgjdbc": {
        "DateStyle": "ISO",
        "TimeZone": "America/Los_Angeles",
        "extra_float_digits": "3",
        "application_name": "PostgreSQL JDBC Driver",
    },
    "npgsql": {"application_name": "npgsql"},
    "pgx": {},
    "asyncpg": {},
}


FLOATS = "SELECT 0.1::float8::text, (1/3.0)::float4::text, pi()::text"


@pytest.mark.parametrize("driver", sorted(DRIVER_STARTUP))
@pytest.mark.parametrize("db", MODES)
def test_driver_startup_packets_still_connect(pgcat, db, driver):
    async def floats(dsn):
        conn = await asyncpg.connect(dsn, server_settings=DRIVER_STARTUP[driver])
        try:
            return tuple(await conn.fetchrow(FLOATS))
        finally:
            await conn.close()

    # pgjdbc's extra_float_digits is left out on Postgres 12 and later,
    # which shows floats the same with it.
    assert asyncio.run(floats(pgcat.dsn(db))) == asyncio.run(floats(DIRECT))


# A session pool's check-in ends the client's session with DISCARD ALL: the
# next client on the same server connection gets its own settings, none of
# the last one's.
def test_session_pool_clients_take_turns_on_one_server_connection(pgcat):
    other = "-c geqo=on -c statement_timeout=7s -c DateStyle=SQL"
    with psycopg.connect(DIRECT, autocommit=True) as direct:
        defaults = settings(direct)
    with psycopg.connect(DIRECT, options=OPTIONS, autocommit=True) as direct:
        startup = settings(direct)
    with psycopg.connect(DIRECT, options=other, autocommit=True) as direct:
        other_startup = settings(direct)

    pids = set()
    for options, expected in [
        (OPTIONS, startup),
        ("", defaults),
        (other, other_startup),
        (OPTIONS, startup),
        (OPTIONS, startup),
        ("", defaults),
    ]:
        with connect(pgcat, "sem_session", options=options) as conn:
            pids.add(conn.execute("SELECT pg_backend_pid()").fetchone())
            assert settings(conn) == expected
            conn.execute("SET work_mem = '1MB'")
            conn.execute("RESET ALL")
            assert settings(conn) == expected
    assert len(pids) == 1


# The check-in cleanup (RESET ALL, or DISCARD ALL) leaves the server
# connection with its own defaults, settings Postgres doesn't report
# included: the next client with the same startup settings gets them set
# again, and a client without gets the defaults.
@pytest.mark.parametrize("db", MODES)
def test_startup_settings_are_set_again_after_the_check_in_cleanup(pgcat, db):
    options = r"-c work_mem=5MB -c search_path=public,\ pg_catalog"
    probe = "SELECT current_setting('work_mem'), current_setting('search_path')"
    with psycopg.connect(DIRECT, autocommit=True) as direct:
        defaults = direct.execute(probe).fetchone()
    pids = set()
    with connect(pgcat, db, options=options) as a:
        pids.add(a.execute("SELECT pg_backend_pid()").fetchone())
        a.execute("SET statement_timeout = '3s'")
    with connect(pgcat, db, options=options) as b:
        pids.add(b.execute("SELECT pg_backend_pid()").fetchone())
        assert b.execute(probe).fetchone() == ("5MB", "public, pg_catalog")
        assert b.execute("SHOW statement_timeout").fetchone() == ("0",)
    with connect(pgcat, db) as c:
        pids.add(c.execute("SELECT pg_backend_pid()").fetchone())
        assert c.execute(probe).fetchone() == defaults
    assert len(pids) == 1


# Postgres reports IntervalStyle and default_transaction_read_only: a client
# that sets them at startup is told its own values, as Postgres tells it.
@pytest.mark.parametrize("db", MODES)
def test_reported_startup_settings_are_reported_with_the_clients_values(pgcat, db):
    options = "-c IntervalStyle=ISO_8601 -c default_transaction_read_only=true"
    reported = ("IntervalStyle", "default_transaction_read_only")
    with psycopg.connect(DIRECT, options=options, autocommit=True) as direct:
        expected = [direct.info.parameter_status(name) for name in reported]
    assert expected == ["iso_8601", "on"]
    with connect(pgcat, db, options=options) as conn:
        assert [conn.info.parameter_status(name) for name in reported] == expected
        assert conn.execute("SHOW IntervalStyle").fetchone() == ("iso_8601",)


def statements_seen(pattern):
    """How many statements matching `pattern` (LIKE) pg_stat_statements counted
    since it was reset."""
    with psycopg.connect(PG, autocommit=True) as conn:
        return conn.execute(
            "SELECT coalesce(sum(calls), 0) FROM pg_stat_statements WHERE query LIKE %s",
            (pattern,),
        ).fetchone()[0]


@pytest.fixture
def counted(pgcat):
    # The last test's client may have left settings to reset.
    with connect(pgcat, "sem_one") as conn:
        conn.execute("SELECT 1")
    with psycopg.connect(PG, autocommit=True) as conn:
        conn.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        conn.execute("SELECT pg_stat_statements_reset()")


# pgcat's statements setting startup settings are round trips a client
# didn't have: none for pgjdbc's startup packet, which pgcat leaves its
# extra_float_digits out of, as Postgres 12 and later shows floats the same
# with it; and none for a SET LOCAL of another setting.
def test_startup_settings_cost_no_statement_they_do_not_need(pgcat, counted):
    async def jdbc_like():
        conn = await asyncpg.connect(
            pgcat.dsn("sem_one"), server_settings=DRIVER_STARTUP["pgjdbc"]
        )
        try:
            await conn.fetchval("SELECT 1")
        finally:
            await conn.close()

    for _ in range(3):
        asyncio.run(jdbc_like())
        with connect(pgcat, "sem_one") as conn:
            conn.execute("SELECT 1")
    with connect(pgcat, "sem_one", options="-c geqo=off") as conn:
        for _ in range(3):
            conn.execute("BEGIN")
            conn.execute("SET LOCAL work_mem = '2MB'")
            assert conn.execute("SELECT current_setting('geqo')").fetchone() == ("off",)
            conn.execute("COMMIT")
    assert statements_seen("%set_config%") == 1
    assert statements_seen("RESET%") == 0
    # And none setting them again: no statement here resets one.
    assert statements_seen("%pg_settings%") == 0


# Only a SET says DEFAULT of a setting: a prepared UPDATE ... SET c = DEFAULT
# costs a client with startup settings no statement setting them again.
def test_an_update_to_a_columns_default_costs_no_statement(pgcat, counted):
    with connect(pgcat, "sem_session", options="-c geqo=off") as conn:
        conn.execute("CREATE TEMP TABLE defaults_seen (c int DEFAULT 1)")
        for _ in range(3):
            conn.execute("BEGIN")
            conn.execute("UPDATE defaults_seen SET c = DEFAULT", prepare=True)
            conn.execute("SET LOCAL work_mem = '2MB'")
            conn.execute("COMMIT")
            conn.execute("SET statement_timeout = '1min'")
        assert conn.execute("SELECT current_setting('geqo')").fetchone() == ("off",)
    assert statements_seen("%pg_settings%") == 0


# A value is the client's bytes, as Postgres reads it: not text pgcat wrote
# into a statement, which a client encoding like SJIS, whose characters can
# end in a backslash, could make another statement.
def test_options_values_reach_the_server_as_the_client_sent_them(pgcat):
    options = r"-c search_path=Ábc,\ public"
    probe = "SELECT current_setting('search_path')"
    with psycopg.connect(DIRECT, options=options, autocommit=True) as direct:
        expected = direct.execute(probe).fetchone()
    assert expected[0].startswith("Ábc")
    with connect(pgcat, "sem_one", options=options) as conn:
        assert conn.execute(probe).fetchone() == expected

    crafted = "-c search_path=Á" + "\\\\" + r"\',\ false);\ SELECT\ pg_sleep(3);\ --"
    with connect(pgcat, "sem_one") as conn:
        conn.execute("BEGIN")
        conn.execute("SET backslash_quote = on")
        conn.execute("COMMIT")
    try:
        start = time.time()
        # Postgres refuses the value too: it isn't a list.
        with pytest.raises(psycopg.Error):
            with connect(pgcat, "sem_one", options=crafted, client_encoding="SJIS") as conn:
                conn.execute("SELECT 1")
        assert time.time() - start < 2
    finally:
        with connect(pgcat, "sem_one") as conn:
            conn.execute("BEGIN")
            conn.execute("RESET backslash_quote")
            conn.execute("COMMIT")
