"""Two-phase commit (CONFIG.md, `two_phase_commit`): what it writes to decide,
which transactions take part, what recovery leaves alone, and how a shard's
error reaches the client."""

import threading
import time

import psycopg
import pytest

from sharded import PG_HOST, PG_PORT, PIPELINED, PROTOCOLS, SCHEMA, SHARDS, Sharded, rows, running
from utils import admin_reload

NAME = "twophase"
PORT = 6690
PORT_WITHOUT_2PC = 6691
PORT_WITH_TIMEOUT = 6692

DECISIONS = "public.pgcat_decisions"


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded(NAME, port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


@pytest.fixture(scope="module")
def cluster_without_2pc(cluster):
    """The same databases, behind a pgcat without `two_phase_commit`."""
    with running(Sharded(NAME, port=PORT_WITHOUT_2PC, two_phase_commit=False)) as other:
        yield other


@pytest.fixture(scope="module")
def cluster_with_timeout(cluster):
    """The same databases, behind a pgcat whose statements time out after a
    second."""
    other = Sharded(NAME, port=PORT_WITH_TIMEOUT)
    other.pgcat.write_config(other.config.replace("statement_timeout = 0", "statement_timeout = 1000"))
    with running(other) as other:
        yield other


def keys(cluster):
    """A customer of each shard, by shard."""
    found = []
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            found.append(conn.execute("SELECT min(customer_id) FROM customers").fetchone()[0])
    return found


def decisions(cluster, shard):
    with cluster.shard(shard) as conn:
        return conn.execute(f"SELECT count(*) FROM {DECISIONS}").fetchone()[0]


def wait_for(condition, seconds=25):
    deadline = time.time() + seconds
    while not condition():
        assert time.time() < deadline, "timed out"
        time.sleep(0.2)


def test_a_read_only_transaction_on_several_shards_commits(cluster):
    with cluster.connect() as conn:
        conn.execute("BEGIN READ ONLY")
        for key in keys(cluster):
            conn.execute("SELECT name FROM customers WHERE customer_id = %s", (key,))
        conn.execute("COMMIT")
    assert cluster.prepared_transactions() == []


def test_a_transaction_writing_one_shard_of_several_needs_no_decision(cluster):
    first, *others = keys(cluster)
    before = [decisions(cluster, shard) for shard in range(SHARDS)]
    with cluster.connect() as conn, cluster.ref() as ref:
        conn.execute("BEGIN")
        for key in others:
            conn.execute("SELECT name FROM customers WHERE customer_id = %s", (key,))
        for db in (conn, ref):
            db.execute("UPDATE customers SET score = 7 WHERE customer_id = %s", (first,))
        conn.execute("COMMIT")
        ref.commit()
    assert [decisions(cluster, shard) for shard in range(SHARDS)] == before
    cluster.check_data()


def test_a_transaction_writing_several_shards_commits_on_all(cluster):
    with cluster.connect() as conn, cluster.ref() as ref:
        conn.execute("BEGIN")
        for db in (conn, ref):
            for key in keys(cluster):
                db.execute("UPDATE customers SET score = 8 WHERE customer_id = %s", (key,))
        conn.execute("COMMIT")
        ref.commit()
    cluster.check_data()


def test_decisions_are_forgotten_once_every_shard_committed(cluster):
    cluster.check_write("UPDATE customers SET score = coalesce(score, 0) + 1 WHERE score < %s", (50,))
    wait_for(lambda: all(decisions(cluster, shard) == 0 for shard in range(SHARDS)))


@pytest.fixture
def unusable_decisions(cluster):
    """The decisions' table is there on the deciding shard, but the pool's
    user may not write it."""
    shard = SHARDS - 1
    with cluster.shard(shard, user="postgres", password="postgres") as conn:
        conn.execute(f"DROP TABLE IF EXISTS {DECISIONS}")
        conn.execute(f"CREATE TABLE {DECISIONS} (id uuid PRIMARY KEY, pool text NOT NULL)")
    yield
    with cluster.shard(shard, user="postgres", password="postgres") as conn:
        conn.execute(f"DROP TABLE {DECISIONS}")
        conn.execute(f"CREATE TABLE {DECISIONS} (id uuid PRIMARY KEY, pool text NOT NULL)")
        conn.execute(f"ALTER TABLE {DECISIONS} OWNER TO sharding_user")


def test_no_shard_commits_if_the_decision_cant_be_written(cluster, unusable_decisions):
    """The client gets the deciding shard's error, and the connection goes on."""
    with cluster.connect() as conn:
        conn.autocommit = True
        conn.execute("BEGIN")
        for key in keys(cluster):
            conn.execute("UPDATE customers SET score = -1 WHERE customer_id = %s", (key,))
        with pytest.raises(psycopg.Error) as error:
            conn.execute("COMMIT")
        assert error.value.sqlstate == "42501"
        assert conn.execute("SELECT 1").fetchone() == (1,)
        with pytest.raises(psycopg.Error) as error:
            conn.execute("UPDATE customers SET score = -2 WHERE customer_id IN (%s, %s, %s)", tuple(keys(cluster)))
        assert error.value.sqlstate == "42501"
        assert conn.execute("SELECT 1").fetchone() == (1,)
    assert cluster.prepared_transactions() == []
    cluster.check_data()


def test_first_transactions_at_once_all_make_the_decisions_table(cluster):
    """Transactions that find no decisions' table make it at the same time:
    none fails for another having made it first."""
    clients = 8
    customers = []
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            found = conn.execute("SELECT customer_id FROM customers ORDER BY 1 LIMIT %s", (clients,))
            customers.append([key for (key,) in found])
    for round in range(5):
        for shard in range(SHARDS):
            with cluster.shard(shard, user="postgres", password="postgres") as conn:
                conn.execute(f"DROP TABLE IF EXISTS {DECISIONS}")
        ready = threading.Barrier(clients)
        errors = []

        def write(client):
            score = -(100 * round + client)
            client_keys = [keys[client] for keys in customers]
            try:
                with cluster.connect() as conn:
                    conn.autocommit = True
                    conn.execute("BEGIN")
                    for key in client_keys:
                        conn.execute("UPDATE customers SET score = %s WHERE customer_id = %s", (score, key))
                    ready.wait()
                    conn.execute("COMMIT")
            except psycopg.Error as error:
                errors.append(error.sqlstate)
                return
            with cluster.ref() as conn:
                conn.execute("UPDATE customers SET score = %s WHERE customer_id = ANY(%s)", (score, client_keys))

        threads = [threading.Thread(target=write, args=(client,)) for client in range(clients)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert errors == []
    assert cluster.prepared_transactions() == []
    cluster.check_data()


def test_another_object_by_the_decisions_table_name_fails_the_commit_with_its_own_error(cluster):
    """Not as if the table were there: its insert would only say it isn't."""
    customers = []
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            customers.append(conn.execute("SELECT customer_id FROM customers ORDER BY 1 LIMIT 1").fetchone()[0])
    try:
        for shard in range(SHARDS):
            with cluster.shard(shard, user="postgres", password="postgres") as conn:
                conn.execute(f"DROP TABLE IF EXISTS {DECISIONS}")
                conn.execute(f"CREATE DOMAIN {DECISIONS} AS integer")
        with cluster.connect() as conn:
            conn.autocommit = True
            conn.execute("BEGIN")
            for key in customers:
                conn.execute("UPDATE customers SET score = -1 WHERE customer_id = %s", (key,))
            with pytest.raises(psycopg.Error) as error:
                conn.execute("COMMIT")
        assert error.value.sqlstate == "42710"
    finally:
        for shard in range(SHARDS):
            with cluster.shard(shard, user="postgres", password="postgres") as conn:
                conn.execute(f"DROP DOMAIN IF EXISTS {DECISIONS}")
    assert cluster.prepared_transactions() == []
    cluster.check_data()


def test_a_client_cant_name_the_decisions(cluster):
    """Deleting a decision would turn a commit into a rollback."""
    with cluster.connect() as conn:
        conn.autocommit = True
        for sql in [f"DELETE FROM {DECISIONS}", "SELECT * FROM pgcat_decisions"]:
            with pytest.raises(psycopg.Error) as error:
                conn.execute(sql)
            assert error.value.sqlstate == "0A000", sql
    cluster.check_data()


@pytest.fixture
def decisions_restored(cluster):
    """Puts back what a client's statement did to the decisions, if pgcat
    let it run."""
    yield
    for shard in range(SHARDS):
        with cluster.shard(shard, user="postgres", password="postgres") as conn:
            if conn.execute(f"SELECT to_regclass('{DECISIONS}')").fetchone() == (None,):
                conn.execute(f"CREATE TABLE {DECISIONS} (id uuid PRIMARY KEY, pool text NOT NULL)")
                conn.execute(f"ALTER TABLE {DECISIONS} OWNER TO sharding_user")
            conn.execute(f"DELETE FROM {DECISIONS} WHERE pool = 'client'")


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize("route", ["", "SET SHARD TO '1'", "SET SHARDING KEY TO '5'"])
@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM pgcat_decisions",
        "UPDATE pgcat_decisions SET pool = 'client'",
        "INSERT INTO public.pgcat_decisions VALUES (gen_random_uuid(), 'client')",
        "SELECT * FROM pgcat_decisions",
        "TRUNCATE pgcat_decisions",
        "DROP TABLE pgcat_decisions",
        "DROP TABLE IF EXISTS no_such_table, public.pgcat_decisions CASCADE",
        # These reach it without naming it. Run, they fail on Postgres
        # (an unknown role, no right to the schema) or change nothing.
        "DROP OWNED BY no_such_role",
        "REASSIGN OWNED BY no_such_role TO postgres",
        "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM PUBLIC",
        "DROP SCHEMA public CASCADE",
        "GRANT SELECT ON ALL TABLES IN SCHEMA public TO no_such_role",
        "ALTER SCHEMA public RENAME TO public_renamed",
    ],
)
def test_no_route_reaches_the_decisions(cluster, decisions_restored, protocol, route, sql):
    """Whichever shard the client chose, if any."""
    with cluster.connect(protocol) as conn:
        conn.autocommit = True
        if route:
            psycopg.ClientCursor(conn).execute(route)
        with pytest.raises(psycopg.Error) as error:
            if protocol == PIPELINED:
                with conn.pipeline():
                    conn.execute(sql)
            else:
                conn.execute(sql, prepare=protocol == "prepared")
        assert error.value.sqlstate == "0A000"


PORT_ONE_SHARD = 6693
PORT_ONE_SHARD_2PC = 6695
PORT_ONE_SHARD_SHARED = 6696
PORT_LATE_DECISIONS = 6697
OWNER = "twophase_owner"


def _run(conn, protocol, sql):
    if protocol == PIPELINED:
        with conn.pipeline():
            conn.execute(sql)
    else:
        conn.execute(sql, prepare=protocol == "prepared")


@pytest.fixture(params=[False, True], ids=["without_2pc", "with_2pc"])
def one_shard(request):
    """A pool of one shard, of databases of its own, with `two_phase_commit`
    or not, and a role whose objects its user may give away or drop."""
    two_phase = request.param
    name = f"{NAME}_one{'_2pc' if two_phase else ''}"
    port = PORT_ONE_SHARD_2PC if two_phase else PORT_ONE_SHARD
    sharded = Sharded(name, port=port, two_phase_commit=two_phase).create(SCHEMA)
    sharded.pgcat.write_config(sharded.config.split(f"\n[pools.{name}.shards.1]")[0])
    with sharded.shard(0, user="postgres", password="postgres") as conn:
        conn.execute(f"DROP ROLE IF EXISTS {OWNER}")
        conn.execute(f"CREATE ROLE {OWNER}")
        conn.execute(f"GRANT {OWNER} TO sharding_user")
        conn.execute("ALTER SCHEMA public OWNER TO sharding_user")
    try:
        with running(sharded) as cluster:
            yield cluster, two_phase
    finally:
        with sharded.shard(0, user="postgres", password="postgres") as conn:
            conn.execute(f"DROP OWNED BY {OWNER}")
            conn.execute(f"DROP ROLE {OWNER}")


ADMINISTRATION = [
    f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {OWNER}",
    f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {OWNER}",
    f"REASSIGN OWNED BY {OWNER} TO sharding_user",
    f"DROP OWNED BY {OWNER}",
    "ALTER SCHEMA public RENAME TO public_renamed",
    "ALTER SCHEMA public_renamed RENAME TO public",
]


def test_administration_of_every_table_is_refused_only_where_decisions_are_made(one_shard):
    """Only a two-phase pool makes decisions: a pool without it has none to
    lose, and its user may grant, reassign or drop as on Postgres."""
    cluster, two_phase = one_shard
    for protocol in PROTOCOLS:
        for sql in ADMINISTRATION + (["DROP SCHEMA public CASCADE"] if protocol == PROTOCOLS[-1] else []):
            if two_phase and "public_renamed RENAME" in sql:
                # Its schema was never renamed, and it has no decisions.
                continue
            with cluster.connect(protocol) as conn:
                conn.autocommit = True
                if two_phase:
                    with pytest.raises(psycopg.Error) as error:
                        _run(conn, protocol, sql)
                    assert error.value.sqlstate == "0A000", sql
                else:
                    _run(conn, protocol, sql)
    with cluster.shard(0) as conn:
        public = conn.execute("SELECT to_regnamespace('public') IS NOT NULL").fetchone()
    assert public == (two_phase,)


def test_a_pool_without_two_phase_commit_keeps_decisions_it_may_share(cluster):
    """Another pool's, or its own from before the setting was turned off:
    dropped, recovery would roll back what was decided to commit. Shards
    may get them after pgcat starts; a pool of one shard that has them when
    it starts keeps them too."""
    late = Sharded(f"{NAME}_late", port=PORT_LATE_DECISIONS, two_phase_commit=False).create(SCHEMA)
    one = Sharded(NAME, port=PORT_ONE_SHARD_SHARED, two_phase_commit=False)
    one.pgcat.write_config(one.config.split(f"\n[pools.{NAME}.shards.1]")[0])
    with cluster.shard(0) as conn:
        wait_for(lambda: conn.execute(f"SELECT to_regclass('{DECISIONS}')").fetchone() != (None,))
    with running(late), running(one):
        for shard in range(SHARDS):
            with late.shard(shard) as conn:
                conn.execute(f"CREATE TABLE {DECISIONS} (id uuid PRIMARY KEY, pool text NOT NULL)")
        for through in [late, one]:
            for protocol in PROTOCOLS:
                for sql in ["DROP OWNED BY no_such_role", "DROP TABLE pgcat_decisions", "DROP SCHEMA public CASCADE"]:
                    with through.connect(protocol) as conn:
                        conn.autocommit = True
                        with pytest.raises(psycopg.Error) as error:
                            _run(conn, protocol, sql)
                        assert error.value.sqlstate == "0A000", sql


def test_recovery_leaves_alone_a_name_of_a_transaction_id(cluster):
    """Before decisions were written, a prepared transaction was named after
    the deciding shard's transaction id, which a shard that crashes gives
    again. Such a name is never ended by recovery: this one names a
    transaction that committed."""
    decider = SHARDS - 1
    with cluster.shard(decider) as conn:
        system, transaction = conn.execute(
            "SELECT system_identifier, txid_current() FROM pg_control_system()"
        ).fetchone()
    name = f"pgcat_{decider}_{system}_{transaction}_0"
    with cluster.shard(0, autocommit=True) as conn:
        conn.execute("BEGIN")
        conn.execute("UPDATE customers SET score = 12345 WHERE customer_id = %s", (keys(cluster)[0],))
        conn.execute(f"PREPARE TRANSACTION '{name}'")
    try:
        # A pgcat that starts recovers at once.
        cluster.stop()
        cluster.start()
        time.sleep(2)
        assert (0, name) in cluster.prepared_transactions()
    finally:
        with cluster.shard(0, autocommit=True) as conn:
            if conn.execute("SELECT 1 FROM pg_prepared_xacts WHERE gid = %s", (name,)).fetchone():
                conn.execute(f"ROLLBACK PREPARED '{name}'")
    cluster.check_data()


@pytest.mark.parametrize("two_phase", [True, False])
@pytest.mark.parametrize("failing", range(SHARDS))
def test_a_shards_error_reaches_the_client_whichever_fails(cluster, cluster_without_2pc, two_phase, failing):
    """A sharded INSERT on every shard, and a reference-table write, that
    one shard rejects: the client gets its error, and the same connection
    goes on."""
    through = cluster if two_phase else cluster_without_2pc
    with cluster.shard(failing) as conn:
        conn.execute("ALTER TABLE customers ADD CONSTRAINT not_forbidden CHECK (name <> 'forbidden')")
        conn.execute("ALTER TABLE regions ADD CONSTRAINT not_forbidden CHECK (country <> 'forbidden')")
    try:
        values = ", ".join(f"({key}, 'forbidden')" for key in range(100001, 100031))
        writes = [f"INSERT INTO customers (customer_id, name) VALUES {values}"]
        if two_phase:
            writes.append("INSERT INTO regions VALUES ('checked', 'forbidden'), ('fine', 'ok')")
        with through.connect() as conn:
            conn.autocommit = True
            for write in writes:
                with pytest.raises(psycopg.Error) as error:
                    conn.execute(write)
                assert error.value.sqlstate == "23514"
                assert conn.execute("SELECT 1").fetchone() == (1,)
    finally:
        with cluster.shard(failing) as conn:
            conn.execute("ALTER TABLE customers DROP CONSTRAINT not_forbidden")
            conn.execute("ALTER TABLE regions DROP CONSTRAINT not_forbidden")
    # Without two-phase commit the other shards keep their rows.
    if not two_phase:
        for shard in range(SHARDS):
            with cluster.shard(shard) as conn:
                conn.execute("DELETE FROM customers WHERE customer_id > 100000")
    cluster.check_data()


@pytest.mark.parametrize("decider_commits", [True, False])
def test_a_commit_that_times_out_ends_as_the_decision_says(cluster, cluster_with_timeout, decider_commits):
    """The deciding shard's COMMIT outlasts pgcat's statement timeout: the
    client is told the outcome is unknown (40003), and recovery ends the
    other shards' parts as the deciding shard did: committed if it went on
    to commit, rolled back if its connection was ended first."""
    decider = SHARDS - 1
    score = -40003
    with cluster.shard(decider, user="postgres", password="postgres") as conn:
        conn.execute(
            "CREATE FUNCTION slow_commit() RETURNS trigger LANGUAGE plpgsql "
            "AS 'BEGIN PERFORM pg_sleep(3); RETURN NULL; END'"
        )
        conn.execute(
            "CREATE CONSTRAINT TRIGGER slow_commit AFTER UPDATE ON customers "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
            f"WHEN (NEW.score = {score}) EXECUTE FUNCTION slow_commit()"
        )
    try:
        with cluster_with_timeout.connect() as conn:
            conn.autocommit = True
            conn.execute("BEGIN")
            for key in keys(cluster):
                conn.execute("UPDATE customers SET score = %s WHERE customer_id = %s", (score, key))
            with pytest.raises(psycopg.Error) as error:
                conn.execute("COMMIT")
            assert error.value.sqlstate == "40003"
        if not decider_commits:
            with cluster.shard(decider, user="postgres", password="postgres") as conn:
                ended = conn.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND query = 'COMMIT'"
                ).fetchall()
            assert ended == [(True,)]
        wait_for(lambda: cluster.prepared_transactions() == [], seconds=40)
    finally:
        with cluster.shard(decider, user="postgres", password="postgres") as conn:
            conn.execute("DROP TRIGGER slow_commit ON customers")
            conn.execute("DROP FUNCTION slow_commit()")
    if decider_commits:
        with cluster.ref() as conn:
            conn.execute(
                "UPDATE customers SET score = %s WHERE customer_id = ANY(%s)", (score, keys(cluster))
            )
    cluster.check_data()


PORT_OTHER_SHARDS = 6694


def with_shards(databases):
    """Another pgcat of the pool, whose shards are `databases`, in order."""
    other = Sharded(NAME, port=PORT_OTHER_SHARDS)
    head = other.config.split(f"\n[pools.{NAME}.shards.0]")[0]
    shards = "".join(
        f'\n[pools.{NAME}.shards.{i}]\nservers = [["{PG_HOST}", {PG_PORT}, "primary"]]\n'
        f'database = "{database}"\n'
        for i, database in enumerate(databases)
    )
    other.pgcat.write_config(head + shards)
    return other


@pytest.fixture
def left_committed(cluster, cluster_with_timeout):
    """A transaction decided to commit, left prepared on every shard but the
    deciding one by a pgcat that stopped, and no pgcat running to end it.
    Yields its customers and their new score."""
    decider = SHARDS - 1
    score = -40004
    cluster.stop()
    with cluster.shard(decider, user="postgres", password="postgres") as conn:
        conn.execute(
            "CREATE FUNCTION slow_commit() RETURNS trigger LANGUAGE plpgsql "
            "AS 'BEGIN PERFORM pg_sleep(3); RETURN NULL; END'"
        )
        conn.execute(
            "CREATE CONSTRAINT TRIGGER slow_commit AFTER UPDATE ON customers "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
            f"WHEN (NEW.score = {score}) EXECUTE FUNCTION slow_commit()"
        )
    try:
        customers = keys(cluster)
        with cluster_with_timeout.connect() as conn:
            conn.autocommit = True
            conn.execute("BEGIN")
            for key in customers:
                conn.execute("UPDATE customers SET score = %s WHERE customer_id = %s", (score, key))
            with pytest.raises(psycopg.Error) as error:
                conn.execute("COMMIT")
            assert error.value.sqlstate == "40003"
        cluster_with_timeout.stop()
        with cluster.shard(decider) as conn:
            committed = "SELECT score FROM customers WHERE customer_id = %s"
            wait_for(lambda: conn.execute(committed, (customers[decider],)).fetchone() == (score,))
        assert len(cluster.prepared_transactions()) == SHARDS - 1
        with cluster.ref() as conn:
            conn.execute("UPDATE customers SET score = %s WHERE customer_id = ANY(%s)", (score, customers))
        yield
    finally:
        with cluster.shard(decider, user="postgres", password="postgres") as conn:
            conn.execute("DROP TRIGGER slow_commit ON customers")
            conn.execute("DROP FUNCTION slow_commit()")
        cluster_with_timeout.start()
        cluster.start()


def test_recovery_finds_the_deciding_shard_after_the_shards_are_reordered(cluster, left_committed):
    """The pgcat that recovers has the shards in another order: its shard of
    the decider's number is another database of the same cluster."""
    with running(with_shards(reversed(cluster.shard_dbs))):
        wait_for(lambda: cluster.prepared_transactions() == [], seconds=40)
    cluster.check_data()



PORT_ONE_CONNECTION = 6695


def test_recovery_runs_without_the_startup_settings_of_the_last_client(cluster, cluster_with_timeout):
    """Recovery runs on the pool's server connections, which the last client
    left with its startup settings: not with its default_transaction_read_only,
    which would refuse the decision recovery writes."""
    cluster.stop()
    cluster_with_timeout.stop()
    one = Sharded(NAME, port=PORT_ONE_CONNECTION, pool_size=1)
    name = None
    try:
        with running(one):
            with one.connect(options="-c default_transaction_read_only=on") as conn:
                assert conn.execute("SELECT count(*) > 0 FROM customers").fetchone() == (True,)
            id = "00000000-0000-0000-0000-00000000b1b1"
            with cluster.shard(0, autocommit=True) as conn:
                system, database = conn.execute(
                    "SELECT system_identifier, (SELECT oid FROM pg_database"
                    " WHERE datname = current_database()) FROM pg_control_system()"
                ).fetchone()
                conn.execute(f"CREATE TABLE IF NOT EXISTS {DECISIONS} (id uuid PRIMARY KEY, pool text NOT NULL)")
                conn.execute(f"INSERT INTO {DECISIONS} VALUES ('{id}', '')")
                name = f"pgcat_0_{system}_{database}_{id}_1"
                conn.execute("BEGIN")
                conn.execute(f"PREPARE TRANSACTION '{name}'")
            # Recovery runs every ten seconds.
            wait_for(lambda: cluster.prepared_transactions() == [], seconds=25)
    finally:
        with cluster.shard(0, autocommit=True) as conn:
            if name and conn.execute("SELECT 1 FROM pg_prepared_xacts WHERE gid = %s", (name,)).fetchone():
                conn.execute(f"ROLLBACK PREPARED '{name}'")
            conn.execute(f"DELETE FROM {DECISIONS} WHERE id = '00000000-0000-0000-0000-00000000b1b1'")
        cluster_with_timeout.start()
        cluster.start()


def test_the_schema_is_read_without_the_client_encoding_of_the_last_client(cluster):
    """Loading the schema, on a server connection whose last client had
    LATIN1, reads a table name LATIN1 can't show: in the pool's own
    client_encoding."""
    table = '"客户_notes"'
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            conn.execute(f"CREATE TABLE {table} (customer_id bigint)")
    one = Sharded(NAME, port=PORT_ONE_CONNECTION, pool_size=1)
    try:
        with running(one):
            # The schema is read on the first shard.
            first = keys(cluster)[0]
            with one.connect(client_encoding="LATIN1") as conn:
                found = conn.execute(f"SELECT 1 FROM customers WHERE customer_id = {first}")
                assert found.fetchone() == (1,)
            admin_reload(PORT_ONE_CONNECTION)
            wait_for(lambda: one.pgcat.logs().count("schema loaded") == 2)
            assert "schema not loaded" not in one.pgcat.logs()
    finally:
        for shard in range(SHARDS):
            with cluster.shard(shard) as conn:
                conn.execute(f"DROP TABLE IF EXISTS {table}")


PORT_UNRESOLVED = 6698
PROMETHEUS_UNRESOLVED = 9938


def test_a_transaction_recovery_cannot_end_is_warned_about_once_and_counted(cluster):
    """A prepared transaction whose decision was made in a database that is no
    shard of the pool stays prepared, holding its locks: recovery says so once,
    not every pass, and counts it for Prometheus."""
    id = "00000000-0000-0000-0000-00000000c2c2"
    name = None

    def gauge():
        import urllib.request

        body = urllib.request.urlopen(f"http://127.0.0.1:{PROMETHEUS_UNRESOLVED}/metrics").read().decode()
        return [line for line in body.splitlines() if line.startswith("pgcat_two_phase_unresolved_prepared_transactions{")]

    try:
        cluster.stop()
        one = Sharded(NAME, port=PORT_UNRESOLVED)
        one.pgcat.write_config(
            one.config.replace(
                'admin_password = "admin_pass"',
                f'admin_password = "admin_pass"\nenable_prometheus_exporter = true\n'
                f"prometheus_exporter_port = {PROMETHEUS_UNRESOLVED}",
            )
        )
        with cluster.shard(0, autocommit=True) as conn:
            system = conn.execute("SELECT system_identifier FROM pg_control_system()").fetchone()[0]
            # No database has the oid 1 but template1, which is no shard.
            name = f"pgcat_0_{system}_1_{id}_1"
            conn.execute("BEGIN")
            conn.execute(f"PREPARE TRANSACTION '{name}'")
        with running(one):
            expected = f'pgcat_two_phase_unresolved_prepared_transactions{{pool="{NAME}",shard="0",user="sharding_user"}} 1'
            wait_for(lambda: expected in gauge(), seconds=40)
            # Two more passes leave it as it is without another warning.
            time.sleep(21)
            warned = [line for line in one.pgcat.logs().splitlines() if name in line and "left unresolved" in line]
            assert len(warned) == 1, warned
            assert "is not a shard of this pool" in warned[0]
            assert (0, name) in cluster.prepared_transactions()
    finally:
        with cluster.shard(0, autocommit=True) as conn:
            if name and conn.execute("SELECT 1 FROM pg_prepared_xacts WHERE gid = %s", (name,)).fetchone():
                conn.execute(f"ROLLBACK PREPARED '{name}'")
        cluster.start()
