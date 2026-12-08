"""Online resharding (CONFIG.md, "Moving a pool to new shards") writes the
moved rows on the new shards as a subscription would: in
`session_replication_role = replica`, so their ordinary triggers and rules
don't fire again on rows the old shards fired for, and `ENABLE ALWAYS`
triggers do. A user that can't set it is refused where something would
fire. Clients cut over to the new shards get connections in the ordinary
role.

The old shards need `wal_level = logical`: the test runs a Postgres of its
own (PG_BIN), whose superuser is trusted.
"""

import os
import shutil
import subprocess
import tempfile

import psycopg
import pytest

from sharded import PG_HOST, SUPERUSER, USER, _connect
from test_sharded_crash_recovery import free_port, pg_bin, wait_for
from utils import PgcatProcess

PORT = 6598

# Superuser: it may set session_replication_role on any version.
OWNER = "reshard_owner"

OLD = ["rt_old0", "rt_old1"]
NEW = ["rt_new0", "rt_new1", "rt_new2"]

SCHEMA = """
CREATE TABLE events (customer_id bigint PRIMARY KEY, note text,
    created_at timestamptz NOT NULL DEFAULT now());
CREATE FUNCTION stamp() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.created_at := now(); RETURN NEW; END $$;
CREATE TRIGGER events_stamp BEFORE INSERT OR UPDATE ON events
    FOR EACH ROW EXECUTE FUNCTION stamp();
"""

# Only on the new shards: what fired there, and for which row.
FIRED = """
CREATE TABLE fired (customer_id bigint, what text);
CREATE FUNCTION record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO fired VALUES (NEW.customer_id, TG_OP); RETURN NEW; END $$;
CREATE TRIGGER events_record AFTER INSERT OR UPDATE ON events
    FOR EACH ROW EXECUTE FUNCTION record();
ALTER TABLE events ENABLE ALWAYS TRIGGER events_record;
CREATE RULE events_rule AS ON INSERT TO events
    DO ALSO INSERT INTO fired VALUES (NEW.customer_id, 'rule');
"""

ORIGINAL = "timestamptz '2020-01-01 00:00:00+00' + customer_id * interval '1 day'"


class Postgres:
    """A Postgres of its own, with logical replication."""

    def __init__(self):
        self.bin = pg_bin()
        self.data = tempfile.mkdtemp(prefix="pgcat-reshard-")
        self.port = free_port()
        try:
            self.pg("initdb", "-D", self.data, "-U", SUPERUSER, "--auth=trust", "--locale=C", "-E", "UTF8")
            with open(os.path.join(self.data, "postgresql.conf"), "a") as conf:
                conf.write(
                    f"listen_addresses = '{PG_HOST}'\nport = {self.port}\n"
                    "unix_socket_directories = ''\nwal_level = logical\n"
                    "max_replication_slots = 10\nmax_wal_senders = 10\nfsync = off\n"
                )
            self.pg("pg_ctl", "-D", self.data, "-l", os.path.join(self.data, "log"), "-w", "start")
            with self.connect("postgres", user=SUPERUSER) as admin:
                admin.execute(f"CREATE ROLE {USER} LOGIN REPLICATION PASSWORD '{USER}'")
                admin.execute(f"CREATE ROLE {OWNER} LOGIN SUPERUSER PASSWORD '{OWNER}'")
                self.version = admin.info.server_version
        except BaseException:
            self.remove()
            raise

    def pg(self, tool, *args):
        done = subprocess.run([os.path.join(self.bin, tool), *args], capture_output=True, text=True)
        assert done.returncode == 0, f"{tool} failed ({done.returncode}):\n{done.stdout}{done.stderr}"

    def connect(self, dbname, **kwargs):
        return _connect(dbname, port=self.port, **kwargs)

    def remove(self):
        subprocess.run([os.path.join(self.bin, "pg_ctl"), "-D", self.data, "-m", "immediate", "stop"],
                       capture_output=True)
        shutil.rmtree(self.data, ignore_errors=True)


@pytest.fixture(scope="module")
def postgres():
    postgres = Postgres()
    yield postgres
    postgres.remove()


def shards(postgres, dbs, section):
    return "".join(
        f'\n[pools.rt.{section}.{i}]\nservers = [["{PG_HOST}", {postgres.port}, "primary"]]\n'
        f'database = "{db}"\n'
        for i, db in enumerate(dbs)
    )


class Move:
    """Old and new shards made afresh, and a pgcat in front of them whose
    pool `rt` moves from the old to the new as `user`."""

    def __init__(self, postgres, user, new_schema=FIRED):
        self.postgres, self.user = postgres, user
        with postgres.connect("postgres", user=SUPERUSER) as admin:
            for db in OLD + NEW:
                admin.execute(f'DROP DATABASE IF EXISTS "{db}" WITH (FORCE)')
                admin.execute(f'CREATE DATABASE "{db}" OWNER {USER}')
        # The pool's user owns the tables, as the shards' owner does.
        for db in OLD + NEW:
            with postgres.connect(db) as conn:
                conn.execute(SCHEMA + (new_schema if db in NEW else ""))
        users = "".join(
            f'\n[pools.rt.users.{i}]\nusername = "{name}"\npassword = "{name}"\n'
            "pool_size = 2\nstatement_timeout = 0\n"
            for i, name in enumerate(sorted({USER, user}))
        )
        self.pgcat = PgcatProcess(
            f"""
[general]
host = "127.0.0.1"
port = {PORT}
admin_username = "admin_user"
admin_password = "admin_pass"

[pools.rt]
pool_mode = "transaction"
default_shard = "all"
automatic_sharding_key = "*.customer_id"
query_parser_enabled = true
query_parser_read_write_splitting = true
primary_reads_enabled = true
prepared_statements_cache_size = 500
sharding_function = "pg_bigint_hash"
{users}
{shards(postgres, OLD, "shards")}
[pools.rt.reshard]
{shards(postgres, NEW, "reshard.shards")}
""",
            PORT,
        ).start()

    def db(self, db):
        return self.postgres.connect(db, user=SUPERUSER)

    def client(self):
        """A client of the moving user: the pool whose connections the move
        writes with is that user's."""
        return psycopg.connect(host=PG_HOST, port=PORT, user=self.user, password=self.user,
                               dbname="rt", autocommit=True, cursor_factory=psycopg.ClientCursor)

    def ordinary(self, start):
        """Two clients at once, so each shard's two connections are used: in
        the ordinary role, the ordinary trigger stamps the rows they insert."""
        first, second = self.client(), self.client()
        try:
            stamped = []
            for client in (first, second):
                client.execute("BEGIN")
            for key in range(start, start + 30):
                client = (first, second)[key % 2]
                stamped += client.execute(
                    f"INSERT INTO events (customer_id, note) VALUES ({key}, 'ordinary') "
                    "RETURNING current_setting('session_replication_role'), "
                    "created_at > now() - interval '1 hour'"
                ).fetchall()
            for client in (first, second):
                client.execute("COMMIT")
        finally:
            first.close()
            second.close()
        assert stamped == [("origin", True)] * 30

    def admin(self, sql):
        with psycopg.connect(host=PG_HOST, port=PORT, user="admin_user", password="admin_pass",
                             dbname="pgcat", autocommit=True) as admin:
            cur = admin.execute(sql)
            return cur.fetchall() if cur.description else cur.statusmessage

    def start(self):
        return self.admin(f"RESHARD START rt,{self.user}")

    def streaming(self):
        def states():
            states = [row[2] for row in self.admin("RESHARD STATUS")]
            assert "failed" not in states, self.admin("RESHARD STATUS")
            return states and all(state == "streaming" for state in states)

        wait_for(states, seconds=30)

    def rows(self, dbs, sql):
        found = []
        for db in dbs:
            with self.db(db) as conn:
                found += conn.execute(sql).fetchall()
        return sorted(found)

    def stop(self):
        self.pgcat.stop()


@pytest.fixture
def move(request, postgres):
    moves = []

    def make(user, new_schema=FIRED):
        moves.append(Move(postgres, user, new_schema))
        return moves[-1]

    yield make
    for made in moves:
        made.stop()


def moved_as_a_subscription_would(move):
    with move.client() as client:
        for key in range(1, 13):
            client.execute(f"INSERT INTO events (customer_id, note) VALUES ({key}, 'row {key}')")
    # The rows' own timestamps, which an UPDATE in replica role keeps.
    for db in OLD:
        with move.db(db) as conn:
            conn.execute("SET session_replication_role = replica")
            conn.execute(f"UPDATE events SET created_at = {ORIGINAL}")

    assert move.start() == "RESHARD"
    move.streaming()
    with move.client() as client:
        client.execute("INSERT INTO events (customer_id, note) VALUES (1001, 'during the move')")
        client.execute("UPDATE events SET note = 'changed during the move' WHERE customer_id = 1")
    old = move.rows(OLD, "SELECT customer_id, note, created_at FROM events")
    wait_for(lambda: move.rows(NEW, "SELECT customer_id, note, created_at FROM events") == old)
    assert move.admin("RESHARD CUTOVER rt") == "RESHARD"

    # Copied and streamed rows alike: the ordinary trigger didn't stamp them
    # again (the streamed ones the old shards stamped), the rule didn't
    # fire, the ENABLE ALWAYS trigger did, once a change.
    assert move.rows(NEW, "SELECT customer_id, note, created_at FROM events") == old
    fired = [(key, "INSERT") for key in [*range(1, 13), 1001]] + [(1, "UPDATE")]
    assert move.rows(NEW, "SELECT customer_id, what FROM fired") == sorted(fired)

    # The clients, on the connections the move wrote with, are in the
    # ordinary role: everything fires for their rows.
    with move.client() as client:
        assert client.execute("SHOW session_replication_role").fetchall() == [("origin",)]
    move.ordinary(2001)
    fired = move.rows(NEW, "SELECT what FROM fired WHERE customer_id > 2000")
    assert fired == [("INSERT",)] * 30 + [("rule",)] * 30


def test_a_superuser_moves_rows_without_firing_their_triggers_again(move):
    moved_as_a_subscription_would(move(OWNER))


def test_a_user_granted_the_role_moves_rows_without_firing_their_triggers_again(move, postgres):
    if postgres.version < 150000:
        pytest.skip("GRANT SET ON PARAMETER is PostgreSQL 15 and later")
    with postgres.connect("postgres", user=SUPERUSER) as admin:
        admin.execute(f"GRANT SET ON PARAMETER session_replication_role TO {USER}")
    try:
        moved_as_a_subscription_would(move(USER))
    finally:
        with postgres.connect("postgres", user=SUPERUSER) as admin:
            admin.execute(f"REVOKE SET ON PARAMETER session_replication_role FROM {USER}")


def test_a_user_that_cant_set_the_role_is_refused_while_a_trigger_would_fire(move):
    moving = move(USER)
    with moving.client() as client:
        client.execute("INSERT INTO events (customer_id, note) VALUES (1, 'one')")
    with pytest.raises(psycopg.Error, match="new shard 0 has a trigger .* session_replication_role"):
        moving.start()
    assert moving.admin("RESHARD STATUS") == []

    # Disabled, the ordinary trigger doesn't fire, and an ENABLE ALWAYS one
    # fires as it would for a subscription. The rule still would.
    for db in NEW:
        with moving.db(db) as conn:
            conn.execute("ALTER TABLE events DISABLE TRIGGER events_stamp")
    with pytest.raises(psycopg.Error, match="new shard 0 has a rule"):
        moving.start()
    for db in NEW:
        with moving.db(db) as conn:
            conn.execute("ALTER TABLE events DISABLE RULE events_rule")
    assert moving.start() == "RESHARD"
    moving.streaming()
    assert moving.admin("RESHARD ABORT rt") == "RESHARD"
    with moving.client() as client:
        assert client.execute("SELECT note FROM events WHERE customer_id = 1").fetchall() == [("one",)]


@pytest.mark.parametrize(
    "user, change, refused",
    [
        # A subscription fires no rule, whatever it's enabled for.
        (OWNER, "ALTER TABLE events ENABLE ALWAYS RULE events_rule", "has a rule"),
        (OWNER, "ALTER TABLE events ENABLE REPLICA RULE events_rule", "has a rule"),
        # Without the role an ENABLE REPLICA trigger wouldn't fire.
        (USER, "ALTER TABLE events DISABLE TRIGGER events_stamp; "
               "ALTER TABLE events DISABLE RULE events_rule; "
               "ALTER TABLE events ENABLE REPLICA TRIGGER events_record", "has a trigger"),
        (USER, "ALTER TABLE events DISABLE TRIGGER events_stamp; "
               "ALTER TABLE events DISABLE RULE events_rule; "
               "ALTER TABLE events ENABLE ROW LEVEL SECURITY; "
               "ALTER TABLE events FORCE ROW LEVEL SECURITY", "has row-level security"),
        (OWNER, "ALTER TABLE events ADD COLUMN serial bigint GENERATED ALWAYS AS IDENTITY",
         "has a GENERATED ALWAYS identity column"),
    ],
)
def test_what_would_change_the_moved_rows_on_a_new_shard_refuses_the_start(move, user, change, refused):
    moving = move(user)
    with moving.db(NEW[0]) as conn:
        conn.execute(change)
    with pytest.raises(psycopg.Error, match=f"table public.events on new shard 0 {refused}"):
        moving.start()
    assert moving.admin("RESHARD STATUS") == []


@pytest.mark.parametrize("when", ["copied", "streamed"])
def test_a_row_a_new_shard_refuses_fails_the_move_which_leaves_nothing_open_there(move, when):
    moving = move(OWNER)
    for db in NEW:
        with moving.db(db) as conn:
            conn.execute("ALTER TABLE events ADD CONSTRAINT not_bad CHECK (note <> 'bad')")
    with moving.client() as client:
        for key in range(1, 13):
            note = "bad" if when == "copied" and key == 7 else f"row {key}"
            client.execute(f"INSERT INTO events (customer_id, note) VALUES ({key}, '{note}')")
    assert moving.start() == "RESHARD"
    if when == "streamed":
        moving.streaming()
        with moving.client() as client:
            client.execute("INSERT INTO events (customer_id, note) VALUES (1001, 'bad')")

    def failed():
        return [row[6] for row in moving.admin("RESHARD STATUS") if row[2] == "failed"]

    wait_for(failed, seconds=30)
    assert "not_bad" in failed()[0]
    for db in NEW:
        with moving.db(db) as conn:
            open_there = conn.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                "AND state LIKE 'idle in transaction%'"
            ).fetchone()[0]
            assert open_there == 0
    assert moving.admin("RESHARD ABORT rt") == "RESHARD"
    with moving.client() as client:
        notes = client.execute("SELECT count(*) FROM events").fetchall()
        assert notes == [(12 if when == "copied" else 13,)]
        assert client.execute("SHOW session_replication_role").fetchall() == [("origin",)]
    moving.ordinary(2001)


def test_a_table_named_with_a_backslash_and_a_quote_is_checked_whatever_the_strings_setting(move, postgres):
    moving = move(USER)
    odd = """CREATE TABLE "odd\\'name" (customer_id bigint PRIMARY KEY);"""
    for db in OLD + NEW:
        with postgres.connect(db) as conn:
            conn.execute(odd)
    with postgres.connect(NEW[0]) as conn:
        conn.execute("""CREATE TRIGGER odd_stamp BEFORE INSERT ON "odd\\'name" FOR EACH ROW EXECUTE FUNCTION stamp()""")
        conn.execute("ALTER TABLE events DISABLE TRIGGER events_stamp; ALTER TABLE events DISABLE RULE events_rule")
    with moving.db("postgres") as admin:
        admin.execute(f'ALTER DATABASE "{NEW[0]}" SET standard_conforming_strings = off')
    # The connections the pool has were made before: those it makes now read it.
    moving.stop()
    moving.pgcat.start()
    with pytest.raises(psycopg.Error, match=r"table public\.odd\\'name on new shard 0 has a trigger"):
        moving.start()
