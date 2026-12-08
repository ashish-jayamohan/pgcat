"""Guards against statements that would misplace rows or silently read one shard."""

import os
import signal
import socket
import threading
import time

import psycopg
import pytest

from sharded import PG_HOST, PG_PORT, PROTOCOLS, SCHEMA, SHARDS, Sharded, rows, running
from utils import PgcatProcess

SETS_KEY = "the sharding key can't be updated"
SHARDED_VIEW = "views of sharded tables aren't supported"
SCHEMA_NOT_LOADED = "the pool's schema isn't loaded"

VIEWS_SCHEMA = (
    SCHEMA
    + """
CREATE VIEW v_customers AS SELECT customer_id, name, region, score FROM customers;
CREATE VIEW v_customers_nested AS SELECT customer_id, name, score FROM v_customers;
CREATE MATERIALIZED VIEW mv_customers AS SELECT customer_id, name, region, score FROM customers;
CREATE VIEW v_customer_names AS SELECT name, region FROM customers;
CREATE VIEW v_regions AS SELECT region, country FROM regions;
CREATE VIEW v_regions_nested AS SELECT region, country FROM v_regions;
CREATE MATERIALIZED VIEW mv_regions AS SELECT region, country FROM regions;
"""
)


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("guards", port=6520).create(SCHEMA).load(rows(customers=60, orders_each=2))
    with running(sharded) as live:
        yield live


@pytest.fixture(scope="module")
def views_cluster():
    sharded = (
        Sharded("guards_views", port=6521)
        .create(VIEWS_SCHEMA)
        .load(rows(customers=60, orders_each=2))
    )
    with sharded.ref() as ref:
        ref.execute("REFRESH MATERIALIZED VIEW mv_customers")
        ref.execute("REFRESH MATERIALIZED VIEW mv_regions")
    for shard in range(SHARDS):
        with sharded.shard(shard) as conn:
            conn.execute("REFRESH MATERIALIZED VIEW mv_customers")
            conn.execute("REFRESH MATERIALIZED VIEW mv_regions")
    with running(sharded) as live:
        yield live


def _refused(cluster, sql, params=None, protocol="simple", message=SETS_KEY):
    with cluster.connect(protocol) as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported) as exc:
            if protocol == "extended":
                with conn.pipeline():
                    conn.execute(sql, params)
            else:
                conn.execute(sql, params)
    assert message in str(exc.value), f"got: {exc.value}"


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "sql,params",
    [
        # Single-row keyed INSERT with literal key in DO UPDATE.
        (
            "INSERT INTO customers (customer_id, name) VALUES (1, 'a')"
            " ON CONFLICT (customer_id) DO UPDATE SET customer_id = 2",
            None,
        ),
        # Single-row keyed INSERT with parameter in VALUES and DO UPDATE.
        (
            "INSERT INTO customers (customer_id, name) VALUES (%s, 'a')"
            " ON CONFLICT (customer_id) DO UPDATE SET customer_id = %s",
            (1, 2),
        ),
        # Single-row keyed INSERT setting key to EXCLUDED.customer_id.
        (
            "INSERT INTO customers (customer_id, name) VALUES (1, 'a')"
            " ON CONFLICT (customer_id) DO UPDATE SET customer_id = EXCLUDED.customer_id",
            None,
        ),
        # Single-row keyed INSERT with multi-column SET form.
        (
            "INSERT INTO customers (customer_id, name) VALUES (1, 'a')"
            " ON CONFLICT (customer_id) DO UPDATE SET (name, customer_id) = ('b', 2)",
            None,
        ),
        (
            "INSERT INTO customers (customer_id, name) VALUES (%s, 'a')"
            " ON CONFLICT (customer_id) DO UPDATE SET (name, customer_id) = (EXCLUDED.name, EXCLUDED.customer_id)",
            (1,),
        ),
        # Multi-row INSERT that pgcat splits across shards.
        (
            "INSERT INTO customers (customer_id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')"
            " ON CONFLICT (customer_id) DO UPDATE SET customer_id = 99",
            None,
        ),
        (
            "INSERT INTO customers (customer_id, name) VALUES (%s, 'a'), (%s, 'b'), (%s, 'c')"
            " ON CONFLICT (customer_id) DO UPDATE SET customer_id = EXCLUDED.customer_id",
            (1, 2, 3),
        ),
        (
            "INSERT INTO customers (customer_id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')"
            " ON CONFLICT (customer_id) DO UPDATE SET (name, customer_id) = (EXCLUDED.name, 99)",
            None,
        ),
    ],
)
def test_insert_on_conflict_do_update_setting_key_is_refused(cluster, protocol, sql, params):
    _refused(cluster, sql, params, protocol=protocol)
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "sql,params",
    [
        ("UPDATE customers SET customer_id = 2 WHERE customer_id = 1", None),
        ("UPDATE customers SET customer_id = %s WHERE customer_id = %s", (2, 1)),
        ("UPDATE customers SET customer_id = customer_id + 1 WHERE customer_id = 1", None),
        ("UPDATE customers SET (name, customer_id) = ('x', 2) WHERE customer_id = 1", None),
        # Writable CTEs setting the sharding key, even when the outer query has a key.
        (
            "WITH u AS (UPDATE customers SET customer_id = 9003 WHERE customer_id = 3 RETURNING customer_id)"
            " SELECT 1 FROM customers WHERE customer_id = 3",
            None,
        ),
        (
            "WITH u AS (INSERT INTO customers (customer_id, name) VALUES (1, 'x')"
            " ON CONFLICT (customer_id) DO UPDATE SET customer_id = 9001 RETURNING customer_id)"
            " SELECT * FROM u WHERE customer_id = 1",
            None,
        ),
    ],
)
def test_keyed_update_setting_key_is_refused(cluster, protocol, sql, params):
    _refused(cluster, sql, params, protocol=protocol)
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_insert_on_conflict_do_update_without_key_works(cluster, protocol):
    # Single-row keyed upsert that updates a non-key column.
    cluster.check_write(
        "INSERT INTO customers (customer_id, name, score) VALUES (%s, %s, %s)"
        " ON CONFLICT (customer_id) DO UPDATE SET name = EXCLUDED.name, score = EXCLUDED.score"
        " RETURNING customer_id, name, score",
        (1, f"updated-{protocol}", 77),
        protocol=protocol,
    )
    # Multi-row upsert split across shards, updating non-key columns and inserting new rows.
    new_id = 1000 + PROTOCOLS.index(protocol) * 10
    cluster.check_write(
        "INSERT INTO customers (customer_id, name, score)"
        " VALUES (%s, %s, 10), (%s, %s, 20), (%s, %s, 30)"
        " ON CONFLICT (customer_id) DO UPDATE SET name = EXCLUDED.name, score = EXCLUDED.score"
        " RETURNING customer_id, name, score",
        (2, f"multi-{protocol}-2", 3, f"multi-{protocol}-3", new_id, f"fresh-{protocol}"),
        protocol=protocol,
    )
    # DO NOTHING also works.
    cluster.check_write(
        "INSERT INTO customers (customer_id, name) VALUES (%s, 'ignored'), (%s, 'ignored2')"
        " ON CONFLICT (customer_id) DO NOTHING",
        (1, 2),
        protocol=protocol,
    )


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "sql,params",
    [
        # Plain view over a sharded table.
        ("SELECT customer_id, name FROM v_customers ORDER BY customer_id", None),
        # View over a view over a sharded table.
        ("SELECT customer_id, name FROM v_customers_nested ORDER BY customer_id", None),
        # Materialized view over a sharded table.
        ("SELECT customer_id, name FROM mv_customers ORDER BY customer_id", None),
        # View that hides the sharding key column.
        ("SELECT name, region FROM v_customer_names ORDER BY name", None),
        # Aggregate over a view of a sharded table.
        ("SELECT count(*), sum(score) FROM v_customers", None),
        # Keyed SELECT on a view of a sharded table.
        ("SELECT customer_id, name FROM v_customers WHERE customer_id = 1", None),
        ("SELECT customer_id, name FROM v_customers WHERE customer_id = %s", (1,)),
        # Write through an updatable view of a sharded table (unkeyed and keyed).
        ("UPDATE v_customers SET score = 0", None),
        ("UPDATE v_customers SET score = 0 WHERE customer_id = 1", None),
        ("INSERT INTO v_customers (customer_id, name) VALUES (999, 'via-view')", None),
        ("DELETE FROM v_customers WHERE customer_id = 1", None),
    ],
)
def test_views_of_sharded_tables_are_refused(views_cluster, protocol, sql, params):
    _refused(views_cluster, sql, params, protocol=protocol, message=SHARDED_VIEW)
    views_cluster.check_data()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT region, country FROM v_regions ORDER BY region",
        "SELECT region, country FROM v_regions_nested ORDER BY region",
        "SELECT region, country FROM mv_regions ORDER BY region",
        "SELECT count(*) FROM v_regions",
    ],
)
def test_views_of_reference_tables_still_work(views_cluster, sql):
    views_cluster.check(sql)


class _DelayProxy:
    """Minimal TCP proxy in front of shard 0 to delay or refuse connections."""

    def __init__(self, target_host, target_port, delay=0.0, delay_count=1):
        self.target = (target_host, target_port)
        self.delay = delay
        self.delay_count = delay_count
        self.refuse = False
        self._seen = 0
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self.port = self._sock.getsockname()[1]
        self._sock.listen(32)
        self._sock.settimeout(0.1)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                client, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self.refuse:
                client.close()
                continue
            self._seen += 1
            delay = self.delay if self._seen <= self.delay_count else 0.0
            threading.Thread(target=self._bridge, args=(client, delay), daemon=True).start()

    def _bridge(self, client, delay):
        if delay > 0:
            time.sleep(delay)
        try:
            server = socket.create_connection(self.target, timeout=5)
        except OSError:
            client.close()
            return

        def pipe(src, dst):
            try:
                while not self._stop.is_set():
                    data = src.recv(65536)
                    if not data:
                        break
                    dst.sendall(data)
            except OSError:
                pass
            finally:
                try:
                    dst.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

        t1 = threading.Thread(target=pipe, args=(client, server), daemon=True)
        t2 = threading.Thread(target=pipe, args=(server, client), daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        client.close()
        server.close()

    def close(self):
        self._stop.set()
        self._sock.close()
        self._thread.join(timeout=2)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def _with_shard0_port(sharded, port):
    """Return a PgcatProcess whose shard 0 points at `port` instead of `PG_PORT`."""
    old = f'[pools.{sharded.name}.shards.0]\nservers = [["{PG_HOST}", {PG_PORT}, "primary"]]'
    new = f'[pools.{sharded.name}.shards.0]\nservers = [["{PG_HOST}", {port}, "primary"]]'
    assert old in sharded.config
    sharded.config = sharded.config.replace(old, new, 1)
    return PgcatProcess(sharded.config, sharded.port)


def test_startup_waits_for_schema_load_before_routing():
    sharded = Sharded("guards_start", port=6522).create(SCHEMA).load(rows(customers=60, orders_each=1))
    with _DelayProxy(PG_HOST, PG_PORT, delay=0.6, delay_count=1) as proxy:
        sharded.pgcat = _with_shard0_port(sharded, proxy.port)
        with running(sharded) as live:
            # First statement right after start must see the loaded schema, not 1 shard.
            live.check("SELECT count(*) FROM customers")
            # Reference-table write must replicate to every shard, not land on one.
            live.check_write("INSERT INTO regions (region, country) VALUES ('zz', 'Zed')")
            # Guarded keyed upsert must be refused even on a freshly started pgcat.
            _refused(
                live,
                "INSERT INTO customers (customer_id, name) VALUES (1, 'a')"
                " ON CONFLICT (customer_id) DO UPDATE SET customer_id = 2",
            )


def test_restart_immediate_read_and_write_loop():
    sharded = Sharded("guards_loop", port=6525).create(SCHEMA).load(rows(customers=60, orders_each=1))
    for i in range(5):
        sharded.pgcat = PgcatProcess(sharded.config, sharded.port)
        with running(sharded) as live:
            live.check("SELECT count(*) FROM customers")
            live.check_write(
                "INSERT INTO customers (customer_id, name, score) VALUES (%s, %s, %s)",
                (5000 + i, f"boot-{i}", i),
            )
            live.check_write(
                "INSERT INTO regions (region, country) VALUES (%s, %s)",
                (f"r{i}", f"Region-{i}"),
            )


def test_failed_schema_load_at_startup_refuses_queries():
    # Reserve a port and close it immediately so shard 0 gets instant ECONNREFUSED.
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    closed_port = sock.getsockname()[1]
    sock.close()

    sharded = (
        Sharded("guards_fail", port=6523, pool="connect_timeout = 500")
        .create(SCHEMA)
        .load(rows(customers=60, orders_each=1))
    )
    sharded.pgcat = _with_shard0_port(sharded, closed_port)
    with running(sharded) as live:
        for sql in (
            "SELECT count(*) FROM customers",
            "SELECT customer_id, name FROM customers WHERE customer_id = 1",
            "INSERT INTO regions (region, country) VALUES ('yy', 'Why')",
        ):
            _refused(live, sql, message=SCHEMA_NOT_LOADED)


def test_reload_and_sighup_keep_old_schema_until_new_loads():
    sharded = (
        Sharded("guards_reload", port=6524, pool="connect_timeout = 1500\nidle_timeout = 40000")
        .create(SCHEMA)
        .load(rows(customers=60, orders_each=1))
    )
    with _DelayProxy(PG_HOST, PG_PORT, delay=0.0, delay_count=0) as proxy:
        sharded.pgcat = _with_shard0_port(sharded, proxy.port)
        with running(sharded) as live:
            live.check("SELECT count(*) FROM customers")

            # (a) SIGHUP with a config change while shard 0's schema load is slow
            # must keep the old schema in use.
            proxy._seen = 0
            proxy.delay = 0.8
            proxy.delay_count = 1
            with open(live.pgcat.config_file.name, "w") as f:
                f.write(live.config.replace("idle_timeout = 40000", "idle_timeout = 40001"))
            os.kill(live.pgcat.process.pid, signal.SIGHUP)
            deadline = time.monotonic() + 0.4
            while time.monotonic() < deadline:
                live.check("SELECT count(*) FROM customers")

            # (b) Admin RELOAD with a config change while shard 0 is unreachable must keep
            # the old schema instead of wiping it to empty.
            proxy.delay = 0.0
            proxy.delay_count = 0
            proxy.refuse = True
            with open(live.pgcat.config_file.name, "w") as f:
                f.write(live.config.replace("idle_timeout = 40000", "idle_timeout = 40002"))
            with psycopg.connect(
                host=PG_HOST,
                port=live.port,
                user="admin_user",
                password="admin_pass",
                dbname="pgcat",
                autocommit=True,
            ) as admin:
                admin.execute("RELOAD")
            # Bring shard 0 back without another RELOAD: old schema must still be active.
            proxy.refuse = False
            live.check("SELECT count(*) FROM customers")

            # (c) Admin RELOAD with shard 0 healthy must load new DDL before returning.
            ddl = "CREATE TABLE extra (customer_id int primary key, v text)"
            for conn_ctx in [live.ref()] + [live.shard(s) for s in range(SHARDS)]:
                with conn_ctx as conn:
                    conn.execute(ddl)
            live.load({"extra": (("customer_id", "v"), [(1, "a"), (2, "b"), (3, "c"), (4, "d")])})
            with psycopg.connect(
                host=PG_HOST,
                port=live.port,
                user="admin_user",
                password="admin_pass",
                dbname="pgcat",
                autocommit=True,
            ) as admin:
                admin.execute("RELOAD")
            live.check("SELECT count(*) FROM extra")


def test_kill9_restart_never_reads_partial_shard():
    """After SIGKILL + restart, an unkeyed aggregate looped from the instant
    the port opens must always match the reference sum, never one shard's."""
    s = Sharded("guards_kill9", port=6525).create(SCHEMA).load(rows(customers=100, orders_each=1))
    with s.ref() as ref:
        expected = ref.execute("SELECT sum(score) FROM customers").fetchall()

    pg1 = PgcatProcess(s.config, port=s.port)
    pg1.start()
    try:
        with s.connect() as conn:
            assert conn.execute("SELECT sum(score) FROM customers").fetchall() == expected
        os.kill(pg1.process.pid, signal.SIGKILL)
        pg1.process.wait(timeout=5)
    finally:
        pg1.stop()

    pg2 = PgcatProcess(s.config, port=s.port)
    errors = []
    reads = 0
    stop = threading.Event()

    def reader():
        nonlocal reads
        while not stop.is_set():
            try:
                with s.connect() as conn:
                    got = conn.execute("SELECT sum(score) FROM customers").fetchall()
                    reads += 1
                    if got != expected:
                        errors.append(f"got {got}, expected {expected}")
                        return
            except psycopg.OperationalError:
                time.sleep(0.005)
            except Exception as exc:
                errors.append(repr(exc))
                return

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    try:
        pg2.start()
        # Keep hammering for 0.3s after listen opens.
        time.sleep(0.3)
    finally:
        stop.set()
        t.join(timeout=5)
        pg2.stop()

    assert not errors, f"partial-shard or unexpected reads after kill -9 restart: {errors}"
    assert reads >= 5, f"expected at least 5 reads after restart, got {reads}"


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "sql,params",
    [
        (
            "UPDATE customers SET score = (SELECT count(*) FROM customers)"
            " WHERE customer_id = %s RETURNING score",
            (5,),
        ),
        (
            "DELETE FROM customers WHERE customer_id = %s"
            " AND score < (SELECT avg(score) FROM customers)",
            (5,),
        ),
        (
            "INSERT INTO customers (customer_id, name, score)"
            " VALUES (9999, 'x', (SELECT count(*) FROM customers))",
            None,
        ),
        (
            "UPDATE customers c SET score = 1 FROM orders o WHERE c.customer_id = %s",
            (5,),
        ),
        (
            "WITH c AS (SELECT count(*) AS n FROM customers)"
            " UPDATE customers SET score = c.n FROM c WHERE customer_id = %s",
            (5,),
        ),
    ],
)
def test_keyed_write_with_non_colocated_sharded_table_is_refused(cluster, protocol, sql, params):
    _refused(cluster, sql, params, protocol=protocol, message="can run on several shards")
    cluster.check_data()


@pytest.mark.parametrize(
    "sql,params",
    [
        ("SELECT (SELECT count(*) FROM customers) AS n FROM customers WHERE customer_id = 5", None),
        ("SELECT (SELECT count(*) FROM customers) AS n FROM customers WHERE customer_id = %s", (5,)),
        (
            "WITH c AS (SELECT count(*) AS n FROM customers)"
            " SELECT c.n FROM customers, c WHERE customers.customer_id = 5",
            None,
        ),
    ],
)
def test_keyed_select_with_non_colocated_sharded_table_matches_reference(cluster, sql, params):
    cluster.check(sql, params)


def a_key_on(cluster, shard):
    with cluster.shard(shard) as conn:
        return conn.execute("SELECT min(customer_id) FROM customers").fetchone()[0]


@pytest.mark.parametrize(
    "condition,params",
    [
        ("customer_id = %s OR customer_id = %s OR customer_id = {c}", ("a", "b")),
        ("customer_id = {c} OR customer_id = %s OR customer_id = %s", ("a", "b")),
        ("customer_id = %s OR customer_id = {c} OR customer_id = %s", ("a", "b")),
        ("customer_id = %s OR customer_id = %s::bigint OR customer_id = {c}::bigint", ("a", "b")),
        ("customer_id IN (%s, %s, {c})", ("a", "b")),
        # Keys Postgres reads and pgcat can't: they may be on any shard.
        ("customer_id = %s OR customer_id = {c}.0", ("a",)),
        ("customer_id = %s OR customer_id = ' {c}'", ("a",)),
        ("customer_id = %s OR customer_id = %s OR customer_id = {c}", ("a", " b")),
        ("customer_id = %s OR customer_id = %s OR customer_id = {c}", ("a", None)),
    ],
)
def test_a_select_for_keys_of_several_shards_reads_all_of_them(cluster, condition, params):
    keys = {"a": a_key_on(cluster, 0), "b": a_key_on(cluster, 1), " b": f" {a_key_on(cluster, 1)}"}
    keys[None] = None
    cluster.check(
        f"SELECT customer_id, name FROM customers WHERE {condition.format(c=a_key_on(cluster, 2))}",
        tuple(keys[param] for param in params),
    )


@pytest.mark.parametrize("protocol", ["extended", "prepared"])
def test_a_statement_bound_again_with_keys_of_other_shards_reads_all_of_them(cluster, protocol):
    a, b, c = (a_key_on(cluster, shard) for shard in range(SHARDS))
    sql = (
        "SELECT customer_id FROM customers"
        f" WHERE customer_id = %s OR customer_id = %s OR customer_id = {c} ORDER BY 1"
    )
    with cluster.ref() as ref, cluster.connect(protocol) as conn:
        for params in [(c, c), (a, c), (a, b), (b, b), (a, None), (a, b)]:
            expected = ref.execute(sql, params).fetchall()
            assert conn.execute(sql, params).fetchall() == expected, params


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_keyed_select_unaliased_scalar_subquery_rows_match_reference(cluster, protocol):
    sql = "SELECT (SELECT count(*) FROM customers) FROM customers WHERE customer_id = 5"
    with cluster.ref() as ref:
        expected = ref.execute(sql).fetchall()
    with cluster.connect(protocol) as conn:
        got = conn.execute(sql).fetchall()
    assert got == expected


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_keyed_statements_with_colocated_or_unsharded_tables_still_work(cluster, protocol):
    cluster.check(
        "SELECT c.customer_id, count(o.order_id)"
        " FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id"
        " WHERE c.customer_id = 5 GROUP BY c.customer_id",
    )
    cluster.check_write(
        "UPDATE customers SET score = (SELECT count(*) FROM regions)"
        " WHERE customer_id = %s RETURNING score",
        (5,),
        protocol=protocol,
    )


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_keyed_locking_reads_work_and_unkeyed_are_refused(cluster, protocol):
    for sql, params in (
        ("SELECT customer_id, name FROM customers WHERE customer_id = %s FOR UPDATE", (5,)),
        ("SELECT customer_id, name FROM customers WHERE customer_id = %s FOR SHARE", (5,)),
        (
            "SELECT c.customer_id, o.order_id FROM customers c JOIN orders o USING (customer_id)"
            " WHERE customer_id = %s ORDER BY o.order_id FOR UPDATE OF c",
            (5,),
        ),
    ):
        with cluster.ref() as ref:
            expected = ref.execute(sql, params).fetchall()
        with cluster.connect(protocol) as conn:
            got = conn.execute(sql, params).fetchall()
        assert got == expected, sql
    _refused(
        cluster,
        "SELECT * FROM customers FOR UPDATE",
        protocol=protocol,
        message="can run on several shards",
    )


def test_keyed_correlated_scalar_subquery_in_select_keeps_column_name(cluster):
    cluster.check(
        "SELECT c.name, (SELECT count(*) FROM orders o WHERE o.customer_id = c.customer_id)"
        " FROM customers c WHERE c.customer_id = %s",
        (5,),
    )
    cluster.check(
        "WITH r AS (SELECT * FROM regions)"
        " SELECT c.name, r.country FROM customers c JOIN r USING (region)"
        " WHERE c.customer_id = %s",
        (5,),
    )


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_keyed_writes_with_colocated_sublinks_and_reference_ctes(cluster, protocol):
    for sql, params in (
        (
            "WITH r AS (SELECT region FROM regions WHERE region = 'north')"
            " UPDATE customers SET region = (SELECT region FROM r) WHERE customer_id = %s",
            (10,),
        ),
        (
            "UPDATE customers SET score ="
            " (SELECT count(*) FROM orders o WHERE o.customer_id = customers.customer_id)"
            " WHERE customer_id = %s",
            (11,),
        ),
        (
            "UPDATE customers SET score = score + 1 WHERE customer_id = %s"
            " RETURNING (SELECT count(*) FROM orders o WHERE o.customer_id = customers.customer_id)",
            (12,),
        ),
        (
            "INSERT INTO customers (customer_id, name, score) VALUES (%s, 'x', 0)"
            " ON CONFLICT (customer_id) DO UPDATE"
            " SET score = (SELECT count(*) FROM orders WHERE orders.customer_id = EXCLUDED.customer_id)",
            (13,),
        ),
        (
            "DELETE FROM orders WHERE customer_id = 14"
            " AND order_id IN (SELECT order_id FROM orders WHERE customer_id = 14 AND amount > 100)",
            None,
        ),
        (
            "DELETE FROM orders WHERE customer_id = %s"
            " AND order_id IN (SELECT order_id FROM orders o2"
            " WHERE o2.customer_id = orders.customer_id AND o2.amount > 100)",
            (15,),
        ),
        (
            "UPDATE customers c SET score = score + 1 WHERE c.customer_id = 16"
            " AND EXISTS (SELECT 1 FROM orders o WHERE o.customer_id::int = c.customer_id)",
            None,
        ),
        (
            "UPDATE customers c SET score = score + 1 WHERE c.customer_id = 17"
            " AND EXISTS (SELECT 1 FROM orders o WHERE o.customer_id IS NOT DISTINCT FROM c.customer_id)",
            None,
        ),
        (
            f"INSERT INTO orders (order_id, customer_id, amount, status, placed)"
            f" VALUES ({9900 + PROTOCOLS.index(protocol)}, 18,"
            f" (SELECT count(*) FROM orders WHERE customer_id = 18), 'new', '2026-01-01Z')",
            None,
        ),
    ):
        cluster.check_write(sql, params, protocol=protocol)


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_cross_key_sublink_and_cte_reads_match_reference(cluster, protocol):
    for sql, params in (
        (
            "SELECT c.name, (SELECT count(*) FROM orders o WHERE o.customer_id = 3)"
            " FROM customers c WHERE c.customer_id = 1",
            None,
        ),
        (
            "SELECT c.name, (SELECT count(*) FROM orders o WHERE o.customer_id = %s)"
            " FROM customers c WHERE c.customer_id = %s",
            (3, 1),
        ),
        (
            "WITH x AS (SELECT * FROM orders WHERE customer_id = 3)"
            " SELECT c.name, (SELECT count(*) FROM x) FROM customers c WHERE c.customer_id = 1",
            None,
        ),
        (
            "SELECT c.name, (SELECT count(*) FROM orders o WHERE o.customer_id = c.customer_id"
            " AND EXISTS (SELECT 1 FROM orders o2 WHERE o2.customer_id = 3))"
            " FROM customers c WHERE c.customer_id = 1",
            None,
        ),
    ):
        with cluster.ref() as ref:
            expected = ref.execute(sql, params).fetchall()
        with cluster.connect(protocol) as conn:
            got = conn.execute(sql, params).fetchall()
        assert got == expected, (protocol, sql)


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_cross_key_sublink_and_cte_writes_and_locks_are_refused(cluster, protocol):
    for sql, params in (
        (
            "SELECT * FROM customers c WHERE c.customer_id = 1"
            " AND EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = 3) FOR UPDATE",
            None,
        ),
        (
            "UPDATE customers c SET score = 1 WHERE c.customer_id = 1"
            " AND EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = 3)",
            None,
        ),
        (
            "UPDATE customers SET score = (SELECT count(*) FROM orders o WHERE o.customer_id = 3)"
            " WHERE customer_id = 1",
            None,
        ),
        (
            "WITH x AS (SELECT * FROM orders WHERE customer_id = 3)"
            " UPDATE customers SET score = (SELECT count(*) FROM x) WHERE customer_id = 1",
            None,
        ),
        (
            "WITH x AS (SELECT count(*) n FROM orders WHERE customer_id = 3)"
            " UPDATE customers c SET score = x.n FROM x WHERE c.customer_id = 1",
            None,
        ),
        (
            "DELETE FROM orders WHERE customer_id = 1"
            " AND EXISTS (SELECT 1 FROM orders o2 WHERE o2.customer_id = 3)",
            None,
        ),
        (
            "DELETE FROM orders WHERE customer_id = 1"
            " AND order_id IN (SELECT order_id FROM orders WHERE customer_id = 3)",
            None,
        ),
        (
            "DELETE FROM orders WHERE customer_id = %s"
            " AND order_id IN (SELECT order_id FROM orders WHERE customer_id = %s)",
            (1, 3),
        ),
        (
            "DELETE FROM customers WHERE customer_id = 1"
            " RETURNING (SELECT count(*) FROM orders o WHERE o.customer_id = 3)",
            None,
        ),
        (
            "INSERT INTO orders (order_id, customer_id, amount, status, placed)"
            " VALUES (9999, 1, (SELECT count(*) FROM orders WHERE customer_id = 3), 'new', '2026-01-01Z')",
            None,
        ),
    ):
        _refused(cluster, sql, params, protocol=protocol, message="can run on several shards")
    cluster.check_data()


CI_SCHEMA = (
    SCHEMA
    + """
CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
CREATE TABLE ci_items (
    id bigint NOT NULL,
    customer_id bigint NOT NULL,
    label text COLLATE ci NOT NULL,
    PRIMARY KEY (customer_id, id)
);
"""
)


def test_nondeterministic_collation_refuses_cross_shard_merge():
    sharded = Sharded("guards_ci", port=6529).create(CI_SCHEMA).load(rows(customers=9, orders_each=1))
    # Insert case-variants of the same labels across different shards (customers 1..9).
    labels = ["Alpha", "alpha", "ALPHA", "Beta", "beta", "Gamma", "gamma", "Delta", "delta"]
    with running(sharded) as live:
        for i, label in enumerate(labels, start=1):
            live.check_write(
                "INSERT INTO ci_items (id, customer_id, label) VALUES (%s, %s, %s)",
                (i, i, label),
                protocol="extended",
            )
        # Cross-shard DISTINCT, GROUP BY, and DataFusion paths on `label` must be refused
        # with 0A000 instead of silently returning wrong byte-compared counts.
        for protocol in PROTOCOLS:
            for sql in (
                "SELECT DISTINCT label FROM ci_items",
                "SELECT DISTINCT id, label FROM ci_items",
                "SELECT label, count(*) FROM ci_items GROUP BY label",
                "SELECT label, count(*) FROM ci_items GROUP BY 1",
                "SELECT label AS l, count(*) FROM ci_items GROUP BY l",
                "SELECT count(DISTINCT label) FROM ci_items",
                "SELECT id, label FROM ci_items ORDER BY label",
            ):
                _refused(
                    live,
                    sql,
                    protocol=protocol,
                    message="nondeterministic collation",
                )
        # Queries that don't compare `label` in pgcat (or run on one shard) still work
        # and match the unsharded reference.
        live.check("SELECT id, label FROM ci_items ORDER BY id")
        live.check("SELECT DISTINCT * FROM ci_items", ordered=False)
        live.check("SELECT id, label FROM ci_items WHERE label = 'alpha' ORDER BY id")
        live.check("SELECT DISTINCT label FROM ci_items WHERE customer_id = 1")
        live.check(
            "SELECT customer_id, label, count(*) FROM ci_items GROUP BY customer_id, label ORDER BY customer_id"
        )


def _prepared_xacts(shard_dbs):
    found = []
    for db in shard_dbs:
        with psycopg.connect(
            host=PG_HOST,
            port=PG_PORT,
            dbname=db,
            user="sharding_user",
            password="sharding_user",
            autocommit=True,
        ) as conn:
            rows_db = conn.execute(
                "SELECT gid FROM pg_prepared_xacts WHERE database = current_database()"
            ).fetchall()
            found.extend((db, r[0]) for r in rows_db)
    return found


def test_statement_timeout_cancels_shards_and_rolls_back_prepared():
    sharded = Sharded("guards_stmt_timeout", port=6530).create(SCHEMA).load(rows(customers=9, orders_each=2))
    sharded.config = sharded.config.replace("statement_timeout = 0", "statement_timeout = 500")
    sharded.pgcat = PgcatProcess(sharded.config, 6530)

    with running(sharded) as live:
        # Hold a row lock on shard 1 so shard 0 finishes UPDATE + PREPARE TRANSACTION
        # while shard 1 blocks on UPDATE with a queued PREPARE TRANSACTION behind it.
        blocker = psycopg.connect(
            host=PG_HOST,
            port=PG_PORT,
            dbname=sharded.shard_dbs[1],
            user="sharding_user",
            password="sharding_user",
            autocommit=False,
        )
        try:
            blocker.execute("SELECT order_id FROM orders LIMIT 1 FOR UPDATE").fetchall()

            with pytest.raises(psycopg.Error) as exc:
                with live.connect(autocommit=True) as conn:
                    conn.execute("UPDATE orders SET amount = amount + 1")
            assert "statement timeout" in str(exc.value).lower()

            # Before answering, pgcat must have rolled back shard 0's prepared txn
            # and cancelled shard 1's blocked UPDATE.
            assert _prepared_xacts(sharded.shard_dbs) == []
        finally:
            blocker.rollback()
            blocker.close()

        # Give shard 1 a moment: if the blocked UPDATE wasn't cancelled, its queued
        # PREPARE TRANSACTION would now run and leave a prepared transaction behind.
        time.sleep(0.3)
        assert _prepared_xacts(sharded.shard_dbs) == []
        live.check_data()




