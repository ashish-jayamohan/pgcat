"""
What a client leaves on a server connection doesn't reach the next client.

Every pool has pool_size = 1, so the next client always gets the previous
client's server connection; each test checks that it did (same backend pid).
The superuser pools log in as postgres, which may change the session
authorization.
"""

import psycopg
import pytest

import utils
from utils import PG_HOST, PG_PORT, PG_SUPERUSER, PG_SUPERUSER_PASSWORD, free_port

PORT = free_port()
SUPERUSER = (PG_SUPERUSER, PG_SUPERUSER_PASSWORD)


def pool(name, mode, user="sharding_user", password="sharding_user"):
    return f"""
[pools.{name}]
pool_mode = "{mode}"

[pools.{name}.users.0]
username = "{user}"
password = "{password}"
pool_size = 1
statement_timeout = 0

[pools.{name}.shards.0]
servers = [["{PG_HOST}", {PG_PORT}, "primary"]]
database = "shard0"
"""


CONFIG = (
    f"""
[general]
host = "127.0.0.1"
port = {PORT}
admin_username = "admin_user"
admin_password = "admin_pass"
"""
    + pool("cleanup_su_session", "session", *SUPERUSER)
    + pool("cleanup_su_tx", "transaction", *SUPERUSER)
    + pool("cleanup_session", "session")
    + pool("cleanup_tx", "transaction")
    + """
[pools.cleanup_sharded_session]
pool_mode = "session"
query_parser_enabled = true
automatic_sharding_key = "data.id"
prepared_statements_cache_size = 100

[pools.cleanup_sharded_session.users.0]
username = "sharding_user"
password = "sharding_user"
pool_size = 1
statement_timeout = 0
"""
    + "".join(
        f"""
[pools.cleanup_sharded_session.shards.{shard}]
servers = [["{PG_HOST}", {PG_PORT}, "primary"]]
database = "shard{shard}"
"""
        for shard in range(3)
    )
)

SUPERUSER_POOLS = {"session": "cleanup_su_session", "transaction": "cleanup_su_tx"}
POOLS = {"session": "cleanup_session", "transaction": "cleanup_tx"}


@pytest.fixture(scope="module")
def pgcat():
    process = utils.PgcatProcess(CONFIG, PORT).start()
    yield process
    process.stop()


def connect(pgcat, db, user="sharding_user", password="sharding_user"):
    return psycopg.connect(pgcat.dsn(db, user, password), autocommit=True)


def one(conn, sql):
    return conn.execute(sql).fetchone()[0]


# How a client can change the session authorization, each without a SET
# command tag outside a transaction.
SET_SESSION_AUTHORIZATION = {
    "set": ["SET SESSION AUTHORIZATION sharding_user"],
    "set_in_transaction": ["BEGIN", "SET SESSION AUTHORIZATION sharding_user", "COMMIT"],
    "set_config": ["SELECT set_config('session_authorization', 'sharding_user', false)"],
}


@pytest.mark.parametrize("how", SET_SESSION_AUTHORIZATION)
@pytest.mark.parametrize("mode", SUPERUSER_POOLS)
def test_session_authorization_does_not_reach_the_next_client(pgcat, mode, how):
    db = SUPERUSER_POOLS[mode]
    with connect(pgcat, db, *SUPERUSER) as first:
        pid = one(first, "SELECT pg_backend_pid()")
        for sql in SET_SESSION_AUTHORIZATION[how]:
            first.execute(sql)
        if mode == "session":
            # It took: the client runs as the role until it leaves.
            assert one(first, "SELECT session_user") == "sharding_user"

    with connect(pgcat, db, *SUPERUSER) as second:
        row = second.execute(
            "SELECT pg_backend_pid(), session_user, current_user, "
            "current_setting('is_superuser')"
        ).fetchone()
    assert row == (pid, "postgres", "postgres", "on")


@pytest.mark.parametrize("mode", SUPERUSER_POOLS)
def test_a_role_set_in_a_transaction_does_not_reach_the_next_client(pgcat, mode):
    # A superuser's SET ROLE to a role that isn't one is reported (is_superuser).
    db = SUPERUSER_POOLS[mode]
    with connect(pgcat, db, *SUPERUSER) as first:
        pid = one(first, "SELECT pg_backend_pid()")
        first.execute("BEGIN")
        first.execute("SET ROLE sharding_user")
        first.execute("COMMIT")

    with connect(pgcat, db, *SUPERUSER) as second:
        row = second.execute("SELECT pg_backend_pid(), current_user").fetchone()
    assert row == (pid, "postgres")


@pytest.mark.parametrize("mode", POOLS)
def test_listen_does_not_reach_the_next_client(pgcat, mode):
    db = POOLS[mode]
    with connect(pgcat, db) as first:
        pid = one(first, "SELECT pg_backend_pid()")
        first.execute("LISTEN cleanup_channel")

    with connect(pgcat, db) as second:
        row = second.execute(
            "SELECT pg_backend_pid(), (SELECT count(*) FROM pg_listening_channels())"
        ).fetchone()
    assert row == (pid, 0)


def test_a_session_pool_client_leaves_a_fresh_session(pgcat):
    db = POOLS["session"]
    with connect(pgcat, db) as first:
        pid = one(first, "SELECT pg_backend_pid()")
        first.execute("CREATE TEMP TABLE cleanup_temp (x int)")
        first.execute("SELECT pg_advisory_lock(7731)")
        first.execute("DECLARE cleanup_held CURSOR WITH HOLD FOR SELECT 1")
        first.execute("BEGIN")
        first.execute("SET work_mem = '7731kB'")
        first.execute("COMMIT")
        first.execute("SELECT set_config('search_path', 'pg_catalog', false)")

    with connect(pgcat, db) as second:
        row = second.execute(
            "SELECT pg_backend_pid(), "
            "(SELECT count(*) FROM pg_class WHERE relname = 'cleanup_temp'), "
            "(SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()), "
            "(SELECT count(*) FROM pg_cursors), "
            "current_setting('work_mem') = '7731kB', "
            "current_setting('search_path') = 'pg_catalog'"
        ).fetchone()
    assert row == (pid, 0, 0, 0, False, False)


def test_a_session_pool_client_keeps_its_session_until_it_leaves(pgcat):
    db = POOLS["session"]
    with connect(pgcat, db) as client:
        client.execute("CREATE TEMP TABLE cleanup_kept (x int)")
        client.execute("SET work_mem = '7732kB'")
        client.execute("INSERT INTO cleanup_kept VALUES (1)")
        assert one(client, "SELECT count(*) FROM cleanup_kept") == 1
        assert one(client, "SHOW work_mem") == "7732kB"


def test_a_session_whose_cleanup_fails_does_not_reach_the_next_client(pgcat):
    # With statement_timeout = 1 a DISCARD ALL of this many temp tables is
    # canceled: the connection is closed rather than handed on as it is.
    db = SUPERUSER_POOLS["session"]
    with connect(pgcat, db, *SUPERUSER) as first:
        pid = one(first, "SELECT pg_backend_pid()")
        first.execute("SET SESSION AUTHORIZATION sharding_user")
        first.execute(
            "DO $$ BEGIN FOR i IN 1..2000 LOOP "
            "EXECUTE format('CREATE TEMP TABLE cleanup_many_%s (x int)', i); "
            "END LOOP; END $$"
        )
        first.execute("SET statement_timeout = 1")

    with connect(pgcat, db, *SUPERUSER) as second:
        row = second.execute(
            "SELECT session_user, current_user, current_setting('statement_timeout'), "
            "(SELECT count(*) FROM pg_class WHERE relnamespace = pg_my_temp_schema()), "
            "pg_backend_pid() <> %s",
            (pid,),
        ).fetchone()
    assert row == ("postgres", "postgres", "0", 0, True)


def test_a_sharded_session_pool_client_keeps_its_session_between_statements(pgcat):
    with connect(pgcat, "cleanup_sharded_session") as client:
        pid = one(client, "SELECT pg_backend_pid()")
        client.execute("SET work_mem = '7733kB'")
        client.execute("CREATE TEMP TABLE cleanup_sharded_kept (x int)")
        client.execute("PREPARE cleanup_plan AS SELECT 1")
        for key in [1, 2, 3, 1]:
            client.execute(
                "SELECT count(*) FROM data WHERE id = %s", (key,), prepare=True
            ).fetchall()
        row = client.execute(
            "SELECT pg_backend_pid(), current_setting('work_mem'), "
            "(SELECT count(*) FROM cleanup_sharded_kept)"
        ).fetchone()
        assert row == (pid, "7733kB", 0)
        assert one(client, "EXECUTE cleanup_plan") == 1
