"""
Function calls (the fast-path interface libpq's large-object functions use)
run on the client's server and are answered as a simple Query is. Where
pgcat can't send one, and for a message no client sends, the client gets an
answer instead of waiting forever.

Every pool has pool_size = 1, so a server connection left in a bad state by
one test would be the next test's.
"""

import os
import struct
import subprocess

import psycopg
import pytest

import utils
from utils import PG_HOST, PG_PORT, PG_SUPERUSER, PG_SUPERUSER_PASSWORD, free_port

PORT = free_port()
PSQL = os.path.join(os.environ.get("PG_BIN", "/usr/lib/postgresql/14/bin"), "psql")
# int4pl(int4, int4), the function behind +, at the same OID on every Postgres.
INT4PL = 177


def pool(name, mode, shards=("shard0",), settings="", parser="false"):
    config = f"""
[pools.{name}]
pool_mode = "{mode}"
query_parser_enabled = {parser}
sharding_function = "pg_bigint_hash"
{settings}

[pools.{name}.users.0]
username = "sharding_user"
password = "sharding_user"
pool_size = 1
statement_timeout = 0
"""
    for i, database in enumerate(shards):
        config += f"""
[pools.{name}.shards.{i}]
servers = [["{PG_HOST}", {PG_PORT}, "primary"]]
database = "{database}"
"""
    return config


CONFIG = (
    f"""
[general]
host = "127.0.0.1"
port = {PORT}
admin_username = "admin_user"
admin_password = "admin_pass"
"""
    + pool("call_session", "session")
    + pool("call_tx", "transaction")
    + pool("call_sharded", "transaction", ("shard0", "shard1"), 'default_shard = "random"')
    + pool("call_default", "transaction", ("shard0", "shard1"), 'default_shard = "shard_1"')
    + pool("call_reload_session", "session", parser="true")
    + pool("call_reload_tx", "transaction", parser="true")
)

# What a reload turns on for the call_reload pools.
PLUGIN = """
[pools.{name}.plugins.table_access]
enabled = true
tables = ["call_forbidden"]
"""

POOLS = ["call_session", "call_tx"]


def postgres():
    return psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname="shard0",
        user=PG_SUPERUSER,
        password=PG_SUPERUSER_PASSWORD,
        autocommit=True,
    )


# A pool whose reads go to a replica: the same Postgres a second time. Each
# server has its own connection (pool_size = 1), so the backend pid says which
# of the two ran a statement.
REPLICA_POOL = f"""
[pools.call_replica]
pool_mode = "transaction"
query_parser_enabled = false
default_role = "replica"

[pools.call_replica.users.0]
username = "sharding_user"
password = "sharding_user"
pool_size = 1
statement_timeout = 0

[pools.call_replica.shards.0]
servers = [["{PG_HOST}", {PG_PORT}, "primary"], ["{PG_HOST}", {PG_PORT}, "replica"]]
database = "shard0"
"""


@pytest.fixture(scope="module")
def pgcat():
    config = CONFIG + REPLICA_POOL
    process = utils.PgcatProcess(config, PORT).start()
    process.config = config
    yield process
    process.stop()


def function_call(oid, *args):
    """A FunctionCall of `oid` with text arguments, for a text result."""
    body = struct.pack("!ih", oid, 0) + struct.pack("!h", len(args))
    for arg in args:
        body += struct.pack("!i", len(arg)) + arg
    return utils.frontend(b"F", body + struct.pack("!h", 0))


def query(sql):
    return utils.frontend(b"Q", sql.encode() + b"\0")


def reply(message):
    """The messages up to and including ReadyForQuery."""
    seen = []
    while True:
        code, body = message()
        seen.append((code, body))
        if code == b"Z":
            return seen


def raw(db):
    return utils.raw_connection(PORT, db, timeout=10)


@pytest.mark.parametrize("db", POOLS)
def test_a_function_call_is_answered(pgcat, db):
    sock, message = raw(db)
    sock.sendall(function_call(INT4PL, b"2", b"3"))
    assert reply(message) == [(b"V", struct.pack("!i", 1) + b"5"), (b"Z", b"I")]
    sock.close()


@pytest.mark.parametrize("db", POOLS)
def test_a_function_call_runs_in_the_clients_transaction(pgcat, db):
    sock, message = raw(db)
    sock.sendall(query("BEGIN; SELECT pg_backend_pid()"))
    pid = [body for code, body in reply(message) if code == b"D"][0]
    sock.sendall(function_call(INT4PL, b"2", b"3"))
    assert reply(message) == [(b"V", struct.pack("!i", 1) + b"5"), (b"Z", b"T")]
    sock.sendall(query("SELECT pg_backend_pid(); COMMIT"))
    seen = reply(message)
    assert [body for code, body in seen if code == b"D"] == [pid]
    assert seen[-1] == (b"Z", b"I")
    sock.close()


@pytest.mark.parametrize("db", POOLS)
def test_a_failed_function_call_fails_the_transaction(pgcat, db):
    sock, message = raw(db)
    sock.sendall(query("BEGIN"))
    reply(message)
    sock.sendall(function_call(INT4PL, b"2147483647", b"1"))
    seen = reply(message)
    assert [code for code, _ in seen] == [b"E", b"Z"]
    assert utils.error_fields(seen[0][1])["C"] == "22003"
    assert seen[-1] == (b"Z", b"E")
    sock.sendall(query("ROLLBACK"))
    assert reply(message)[-1] == (b"Z", b"I")
    sock.close()


def test_a_function_call_with_no_shard_is_refused(pgcat):
    sock, message = raw("call_sharded")
    sock.sendall(function_call(INT4PL, b"2", b"3"))
    seen = reply(message)
    assert [code for code, _ in seen] == [b"E", b"Z"]
    assert utils.error_fields(seen[0][1])["C"] == "0A000"
    assert seen[-1] == (b"Z", b"I")

    # Once the client chose a shard, it runs there.
    sock.sendall(query("SET SHARD TO '1'"))
    reply(message)
    sock.sendall(function_call(INT4PL, b"2", b"3"))
    assert reply(message) == [(b"V", struct.pack("!i", 1) + b"5"), (b"Z", b"I")]
    sock.close()


def oid(function):
    with postgres() as conn:
        return conn.execute(f"SELECT '{function}'::regproc::oid").fetchone()[0]


def text_result(value):
    return [(b"V", struct.pack("!i", len(value)) + value), (b"Z", b"I")]


def test_a_function_call_goes_to_the_default_shard(pgcat):
    sock, message = raw("call_default")
    sock.sendall(function_call(oid("current_database")))
    assert reply(message) == text_result(b"shard1")
    sock.close()


def test_a_function_call_runs_on_the_primary(pgcat):
    sock, message = raw("call_replica")

    def query_pid():
        sock.sendall(query("SELECT pg_backend_pid()"))
        rows = [body for code, body in reply(message) if code == b"D"]
        assert len(rows) == 1
        return rows[0][6:]

    def call_pid():
        sock.sendall(function_call(oid("pg_backend_pid")))
        seen = reply(message)
        assert [code for code, _ in seen] == [b"V", b"Z"]
        return seen[0][1][4:]

    # A query is read on the replica.
    replica = query_pid()
    assert query_pid() == replica
    # A function call may write.
    primary = call_pid()
    assert primary != replica
    assert call_pid() == primary
    sock.sendall(query("SET SERVER ROLE TO 'primary'"))
    reply(message)
    assert query_pid() == primary

    # Unless the client chose the replica.
    sock.sendall(query("SET SERVER ROLE TO 'replica'"))
    reply(message)
    assert call_pid() == replica
    sock.close()


def test_what_a_function_call_sets_does_not_reach_the_next_transaction(pgcat):
    sock, message = raw("call_tx")
    sock.sendall(query("SELECT pg_backend_pid()"))
    pid = [body for code, body in reply(message) if code == b"D"]
    sock.sendall(function_call(oid("set_config"), b"work_mem", b"7734kB", b"false"))
    assert reply(message) == text_result(b"7734kB")
    sock.close()

    # The pool's one server connection, for another client.
    sock, message = raw("call_tx")
    sock.sendall(query("SELECT pg_backend_pid(); SHOW work_mem"))
    rows = [body for code, body in reply(message) if code == b"D"]
    assert rows[0] == pid[0]
    assert not rows[1].endswith(b"7734kB")
    sock.close()


@pytest.mark.parametrize("db", ["call_reload_session", "call_reload_tx"])
def test_a_function_call_is_checked_with_the_pool_after_a_reload(pgcat, db):
    sock, message = raw(db)
    sock.sendall(function_call(INT4PL, b"2", b"3"))
    assert reply(message) == text_result(b"5")

    # The session pool's client holds its server through the reload.
    pgcat.write_config(pgcat.config + PLUGIN.format(name=db))
    pgcat.reload()
    try:
        sock.sendall(function_call(INT4PL, b"2", b"3"))
        seen = reply(message)
        assert [code for code, _ in seen] == [b"E", b"Z"]
        assert utils.error_fields(seen[0][1])["C"] == "0A000"
    finally:
        sock.close()
        pgcat.write_config(pgcat.config)
        pgcat.reload()


@pytest.mark.parametrize("in_transaction", [False, True])
@pytest.mark.parametrize("db", POOLS)
def test_an_unknown_message_ends_the_session(pgcat, db, in_transaction):
    sock, message = raw(db)
    if in_transaction:
        sock.sendall(query("BEGIN"))
        reply(message)
    sock.sendall(utils.frontend(b"y", b""))
    code, body = message()
    assert code == b"E"
    fields = utils.error_fields(body)
    assert (fields["S"], fields["C"]) == ("FATAL", "08P01")
    assert utils.closed(sock)

    # The pool's one server connection is still there for the next client.
    with psycopg.connect(pgcat.dsn(db), autocommit=True, connect_timeout=5) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)


@pytest.mark.parametrize("in_transaction", [False, True])
@pytest.mark.parametrize("db", POOLS)
def test_psql_imports_and_exports_a_large_object(pgcat, db, in_transaction, tmp_path):
    data = os.urandom(100_000)
    (tmp_path / "in.bin").write_bytes(data)
    script = "\\lo_import in.bin\n\\lo_export :LASTOID out.bin\n\\lo_unlink :LASTOID\n"
    if in_transaction:
        script = "BEGIN;\n" + script + "COMMIT;\n"
    # psql runs each backslash command of -c alone: one -c per line.
    env = dict(os.environ, PGPASSWORD="sharding_user", PGCONNECT_TIMEOUT="5")
    command = [PSQL, "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
               "-p", str(pgcat.port), "-U", "sharding_user", "-d", db]
    for line in script.splitlines():
        command += ["-c", line]
    result = subprocess.run(
        command, env=env, cwd=tmp_path, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "out.bin").read_bytes() == data
