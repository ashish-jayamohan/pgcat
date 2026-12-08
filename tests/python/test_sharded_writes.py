"""Writes to sharded tables through pgcat (`default_shard = "all"`), checked
against an unsharded reference holding the same rows.

An UPDATE or a DELETE without the sharding key runs on every shard; one with
it, and the rows of an INSERT, go to their key's shard. After every write the
shards must hold the reference's rows, each on its key's shard, with no
prepared transaction left behind."""

import threading
import time
from contextlib import contextmanager
from decimal import Decimal

import psycopg
import pytest

from sharded import PROTOCOLS, _answer, SCHEMA, SHARDS, Sharded, rows, running

NAME = "writes"
PORT = 6580
PORT_WITHOUT_2PC = 6581
PORT_WITH_DEFAULTS = 6584

# A statement for every shard that pgcat can't run so, and says so.
NOT_FOR_SEVERAL_SHARDS = "0A000"


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded(NAME, port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


@pytest.fixture(scope="module")
def cluster_without_2pc(cluster):
    """The same databases, behind a pgcat without `two_phase_commit`."""
    with running(Sharded(NAME, port=PORT_WITHOUT_2PC, two_phase_commit=False)) as other:
        yield other


def refused(cluster, sql, params=None, protocol="simple"):
    """Runs `sql` through pgcat, which must refuse it. Returns the error."""
    with cluster.connect(protocol) as conn:
        with pytest.raises(psycopg.Error) as error:
            _answer(conn, sql, params, pipelined=protocol == "extended")
    return error.value


def fails_as_on_the_reference(cluster, sql, params=None, through=None):
    """`sql` fails on the reference, and through pgcat (`through` another
    pgcat of the cluster's) with the same error, leaving the shards as the
    reference."""
    with cluster.ref() as ref:
        with pytest.raises(psycopg.Error) as expected:
            ref.execute(sql, params)
    assert refused(through or cluster, sql, params).sqlstate == expected.value.sqlstate
    cluster.check_data()


def a_key_on(cluster, shard):
    """A customer that lives on `shard`."""
    with cluster.shard(shard) as conn:
        return conn.execute("SELECT min(customer_id) FROM customers").fetchone()[0]


# Cross-shard UPDATE and DELETE

# Each runs once per protocol, with the protocol's number in its parameters
# where it would otherwise find nothing to do the second time.
CROSS_SHARD_WRITES = [
    ("UPDATE customers SET score = score + %s WHERE score > %s RETURNING customer_id, score", (1, 80)),
    ("UPDATE customers SET balance = balance * 2 WHERE region = %s", ("north",)),
    ("UPDATE customers SET name = 'nobody' WHERE name = %s RETURNING *", ("no such name",)),
    ("DELETE FROM orders WHERE status = %s AND amount < %s RETURNING order_id, customer_id, amount", ("new", 50)),
    ("DELETE FROM orders WHERE order_id < 0", None),
    # Another sharded table, joined on the sharding key.
    (
        "UPDATE customers c SET balance = c.balance + o.amount FROM orders o"
        " WHERE o.customer_id = c.customer_id AND o.status = %s RETURNING c.customer_id, c.balance",
        ("paid",),
    ),
    (
        "DELETE FROM orders o USING customers c"
        " WHERE o.customer_id = c.customer_id AND c.score < %s RETURNING o.order_id",
        (10,),
    ),
    # A reference table, in FROM and in a subquery.
    (
        "UPDATE customers c SET name = c.name || ' of ' || r.country FROM regions r"
        " WHERE r.region = c.region AND c.score = %s RETURNING c.customer_id, c.name",
        (40,),
    ),
    (
        "DELETE FROM customers WHERE score = %s"
        " AND region IN (SELECT region FROM regions WHERE country LIKE %s) RETURNING customer_id",
        (55, "country of %"),
    ),
    ("UPDATE customers SET score = (SELECT count(*) FROM regions) WHERE score = %s", (66,)),
]


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize("sql, params", CROSS_SHARD_WRITES)
def test_a_write_without_the_key_changes_every_shards_rows(cluster, protocol, sql, params):
    cluster.check_write(sql, params, protocol=protocol)


@pytest.mark.parametrize("protocol", ["extended", "prepared"])
def test_a_write_without_the_key_takes_binary_parameters(cluster, protocol):
    cluster.check_write(
        "UPDATE customers SET score = score - %b WHERE score > %b RETURNING customer_id, score",
        (1, 90),
        protocol=protocol,
    )
    cluster.check_write(
        "DELETE FROM orders WHERE status = %b AND amount > %b RETURNING order_id",
        ("refunded", 450),
        protocol=protocol,
    )


@pytest.mark.parametrize(
    "sql",
    [
        # Other sharded tables it reads have to be joined to it on the key.
        "UPDATE customers c SET balance = 1 FROM orders o WHERE o.order_id = c.customer_id",
        "DELETE FROM orders o USING customers c WHERE o.order_id = c.customer_id",
        "UPDATE customers SET score = 0 WHERE customer_id IN (SELECT order_id FROM orders)",
        "DELETE FROM customers c WHERE c.score > (SELECT max(amount) FROM orders)",
    ],
)
def test_a_write_reading_a_sharded_table_not_on_the_key_is_refused(cluster, sql):
    assert refused(cluster, sql).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE customers SET customer_id = customer_id + 1000 WHERE score > 90",
        "UPDATE customers c SET customer_id = 5 WHERE score > 90",
        'UPDATE customers SET "customer_id" = 5 WHERE score > 90',
        "UPDATE customers SET CUSTOMER_ID = 5 WHERE score > 90",
        "UPDATE customers SET name = 'x', customer_id = 5 WHERE score > 90",
        "UPDATE customers SET (name, customer_id) = ('x', 5) WHERE score > 90",
        "UPDATE customers SET (name, customer_id) = (SELECT 'x', 5) WHERE score > 90",
        "UPDATE customers SET customer_id = DEFAULT WHERE score > 90",
        "UPDATE orders o SET customer_id = c.customer_id FROM customers c"
        " WHERE c.customer_id = o.customer_id",
        # With the key, the row would leave its shard just the same.
        "UPDATE customers SET customer_id = 100000 WHERE customer_id = 7",
    ],
)
def test_setting_the_sharding_key_is_refused(cluster, protocol, sql):
    error = refused(cluster, sql, protocol=protocol)
    assert (error.sqlstate, str(error).splitlines()[0]) == (
        NOT_FOR_SEVERAL_SHARDS,
        "the sharding key can't be updated",
    )
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_a_write_without_the_key_and_without_two_phase_commit(cluster, cluster_without_2pc, protocol):
    cluster_without_2pc.check_write(
        "UPDATE customers SET score = score + 1 WHERE score < %s RETURNING customer_id, score",
        (20,),
        protocol=protocol,
    )
    cluster_without_2pc.check_write(
        "DELETE FROM orders o USING customers c WHERE o.customer_id = c.customer_id"
        " AND c.score = %s RETURNING o.order_id",
        (21,),
        protocol=protocol,
    )


@pytest.mark.parametrize("which", ["first", "middle", "last"])
@pytest.mark.parametrize("with_2pc", [True, False])
def test_a_write_failing_on_one_shard_changes_no_shard(cluster, cluster_without_2pc, which, with_2pc):
    """Only one shard's rows divide by zero. The shards write one after
    another, so the others may have written already: all must roll back,
    with two-phase commit or without it (CONFIG.md: they commit once all have
    written)."""
    shard = {"first": 0, "middle": 1, "last": SHARDS - 1}[which]
    sql = "UPDATE customers SET balance = balance + 100 / (customer_id - %s)"
    params = (a_key_on(cluster, shard),)
    fails_as_on_the_reference(cluster, sql, params, through=None if with_2pc else cluster_without_2pc)


@pytest.mark.parametrize("with_2pc", [True, False])
def test_a_unique_violation_on_one_shard_changes_no_shard(cluster, cluster_without_2pc, with_2pc):
    """Every shard but the last renames its rows' orders; the last one's
    collide on the primary key."""
    with cluster.shard(SHARDS - 1) as conn:
        (last,) = conn.execute(
            "SELECT customer_id FROM orders GROUP BY 1 HAVING count(*) > 1 ORDER BY 1 LIMIT 1"
        ).fetchone()
    sql = (
        "UPDATE orders SET order_id = CASE WHEN customer_id = %s THEN 1 ELSE order_id + 1000000 END"
        " WHERE customer_id = %s OR order_id %% 3 = 0"
    )
    fails_as_on_the_reference(cluster, sql, (last, last), through=None if with_2pc else cluster_without_2pc)


def test_concurrent_writes_without_the_key_keep_the_shards_right(cluster):
    """Clients at once add to balances, region by region and all at once.
    Additions don't depend on their order, so the reference runs them one by
    one. Rows that two statements both write can deadlock on one shard, as on
    one Postgres: the statement is then rolled back on every shard, and the
    client runs it again."""
    regions = ["north", "south", "east", "west", "Zürich", "apac", "EMEA"]
    writes = [
        ("UPDATE customers SET balance = balance + %s WHERE region = %s", (client + 1, region))
        for client in range(6)
        for region in regions
    ] + [("UPDATE customers SET balance = balance + %s", (client,)) for client in range(6)]
    errors = []

    def client(mine):
        try:
            with cluster.connect("extended") as conn:
                for sql, params in mine:
                    while True:
                        try:
                            conn.execute(sql, params)
                            break
                        except psycopg.errors.DeadlockDetected:
                            pass
        except Exception as error:
            errors.append(error)

    threads = [threading.Thread(target=client, args=(writes[i::6],)) for i in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=120)
    assert not any(thread.is_alive() for thread in threads), "a client is still waiting"
    assert errors == []
    with cluster.ref() as ref:
        for sql, params in writes:
            ref.execute(sql, params)
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_a_write_without_the_key_returns_many_rows(cluster, protocol):
    first = 1000000 + 100000 * PROTOCOLS.index(protocol)
    columns = ["customer_id", "name", "region", "score"]
    cluster.load({"customers": (columns, [(key, f"many {key}", "many", key % 101) for key in range(first, first + 12000)])})
    cluster.check_write(
        "UPDATE customers SET score = score + 1 WHERE region = %s RETURNING *", ("many",), protocol=protocol
    )
    cluster.check_write("DELETE FROM customers WHERE region = %s RETURNING customer_id, name", ("many",), protocol=protocol)


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_a_write_with_keys_on_several_shards(cluster, protocol):
    keys = tuple(a_key_on(cluster, shard) for shard in range(SHARDS)) + (8, 9)
    cluster.check_write(
        "UPDATE customers SET score = score + 1 WHERE customer_id IN (%s, %s, %s, %s, %s) RETURNING customer_id, score",
        keys,
        protocol=protocol,
    )
    cluster.check_write(
        "UPDATE customers SET name = name || '!' WHERE customer_id = ANY(%s) RETURNING customer_id, name",
        (list(keys),),
        protocol=protocol,
    )
    cluster.check_write(
        "DELETE FROM orders WHERE customer_id IN (%s, %s) RETURNING order_id", keys[:2], protocol=protocol
    )


@pytest.mark.parametrize(
    "sql",
    [
        # Each shard would take its own first rows: three times as many.
        "DELETE FROM customers WHERE customer_id IN (SELECT customer_id FROM customers ORDER BY customer_id LIMIT 5)",
        "DELETE FROM customers WHERE ctid IN (SELECT ctid FROM customers LIMIT 5)",
        "UPDATE customers SET score = 0 WHERE customer_id = ANY(ARRAY(SELECT customer_id FROM customers LIMIT 3))",
        "UPDATE customers SET score = 1 WHERE score = (SELECT max(score) FROM customers)",
        "WITH gone AS (DELETE FROM orders WHERE amount < 2 RETURNING *) SELECT count(*) FROM gone",
        "WITH changed AS (UPDATE customers SET score = score WHERE score > 90 RETURNING customer_id)"
        " SELECT * FROM changed ORDER BY 1",
    ],
)
def test_a_write_whose_rows_depend_on_every_shard_is_refused(cluster, sql):
    assert refused(cluster, sql).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


def test_a_write_reading_its_own_table_on_the_key(cluster):
    cluster.check_write(
        "DELETE FROM customers c WHERE c.customer_id IN (SELECT d.customer_id FROM customers d WHERE d.score > %s)"
        " RETURNING customer_id",
        (99,),
    )


@contextmanager
def rows_locked_on(cluster, shard):
    """Holds every customers row of `shard` locked, so that a write of them
    waits."""
    with cluster.shard(shard, autocommit=False) as conn:
        conn.execute("SELECT * FROM customers FOR UPDATE")
        yield
        conn.rollback()


def waiting_on_a_lock(cluster, shard):
    with cluster.shard(shard) as conn:
        sql = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
        for _ in range(100):
            if conn.execute(sql).fetchone()[0]:
                return True
            time.sleep(0.05)
    return False


def test_a_cancelled_write_without_the_key_changes_no_shard(cluster):
    """The client cancels the UPDATE while it waits on the last shard, after
    the others wrote and prepared."""
    errors = []
    with cluster.connect() as conn:

        def update():
            try:
                conn.execute("UPDATE customers SET balance = balance + 1")
            except psycopg.Error as error:
                errors.append(error)

        with rows_locked_on(cluster, SHARDS - 1):
            thread = threading.Thread(target=update)
            thread.start()
            assert waiting_on_a_lock(cluster, SHARDS - 1)
            # The other shards wrote, and prepared to commit.
            assert [shard for shard, _ in cluster.prepared_transactions()] == list(range(SHARDS - 1))
            conn.cancel()
            thread.join(timeout=10)
        thread.join(timeout=10)
        assert not thread.is_alive()
        assert [error.sqlstate for error in errors] == ["57014"]
        assert conn.execute("SELECT 1").fetchone() == (1,)
    cluster.check_data()


def test_a_write_without_the_key_past_its_statement_timeout_changes_no_shard(cluster):
    with cluster.connect() as conn:
        with rows_locked_on(cluster, SHARDS - 1):
            conn.execute("BEGIN")
            conn.execute("SET LOCAL statement_timeout = '300ms'")
            with pytest.raises(psycopg.errors.QueryCanceled):
                conn.execute("UPDATE customers SET balance = balance + 1")
            assert conn.execute("COMMIT").statusmessage == "ROLLBACK"
    cluster.check_data()


# Writes with the sharding key


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_writes_with_the_key_go_to_its_shard(cluster, protocol):
    key = 10000 + PROTOCOLS.index(protocol)
    cluster.check_write(
        "INSERT INTO customers (customer_id, name, region, score) VALUES (%s, %s, %s, %s) RETURNING *",
        (key, "new one", "north", 5),
        protocol=protocol,
    )
    cluster.check_write(
        "UPDATE customers SET score = score + 1 WHERE customer_id = %s RETURNING customer_id, score",
        (key,),
        protocol=protocol,
    )
    cluster.check_write(
        "INSERT INTO orders (order_id, customer_id, amount, status, placed)"
        " VALUES (%s, %s, 1.50, 'new', '2024-06-01T00:00:00Z')",
        (key * 100, key),
        protocol=protocol,
    )
    cluster.check_write("DELETE FROM orders WHERE customer_id = %s RETURNING order_id", (key,), protocol=protocol)
    cluster.check_write("DELETE FROM customers WHERE customer_id = %s", (key,), protocol=protocol)


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_an_insert_of_rows_for_several_shards_is_split(cluster, protocol):
    first = 20000 + 100 * PROTOCOLS.index(protocol)
    keys = range(first, first + 12)
    values = ", ".join(["(%s, %s, %s)"] * len(keys))
    params = [value for key in keys for value in (key, f"split {key}", key % 7)]
    cluster.check_write(
        f"INSERT INTO customers (customer_id, name, score) VALUES {values} RETURNING customer_id, name",
        params,
        protocol=protocol,
    )
    cluster.check_write(
        f"INSERT INTO customers (name, score, customer_id) VALUES"
        f" ('a', 1, {first + 50}), ('b', 2, {first + 51}), ('c', 3, {first + 52})",
        protocol=protocol,
    )


@pytest.mark.parametrize("protocol", ["extended", "prepared"])
def test_an_insert_split_across_shards_takes_binary_parameters(cluster, protocol):
    first = 30000 + 100 * PROTOCOLS.index(protocol)
    keys = range(first, first + 6)
    values = ", ".join(["(%b, %b)"] * len(keys))
    params = [value for key in keys for value in (key, f"binary {key}")]
    cluster.check_write(
        f"INSERT INTO customers (customer_id, name) VALUES {values} RETURNING *", params, protocol=protocol
    )


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO customers (name) VALUES ('no key')",
        "INSERT INTO customers VALUES (40000, 'no column list')",
        "INSERT INTO customers (customer_id, name) SELECT customer_id + 50000, name FROM customers",
        "INSERT INTO customers (customer_id, name) SELECT 40002, 'selected'",
        "INSERT INTO orders (order_id, customer_id, amount, status, placed)"
        " SELECT order_id + 1000000, customer_id, amount, status, placed FROM orders",
    ],
)
def test_an_insert_whose_rows_pgcat_cant_place_is_refused(cluster, sql):
    assert refused(cluster, sql).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


@pytest.mark.parametrize("key", ["DEFAULT", "NULL"])
def test_an_insert_of_a_row_without_a_key_value_is_refused(cluster, key):
    # Where the column has a default, or allows NULL, Postgres would take
    # the row on whichever shard it went to.
    sql = f"INSERT INTO customers (customer_id, name) VALUES (40001, 'a'), ({key}, 'b')"
    assert refused(cluster, sql).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


def keys_on_every_shard(cluster, first):
    """A key from `first` on for each shard, in the shards' order."""
    with cluster.ref() as ref:
        shard_of = cluster._shards_of(ref, "customers", set(range(first, first + 100)))
    return [min(key for key, shard in shard_of.items() if shard == on) for on in range(SHARDS)]


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_an_insert_of_rows_with_their_keys_cast_to_the_keys_type_is_split(cluster, protocol):
    a, b, c = keys_on_every_shard(cluster, 41000 + 1000 * PROTOCOLS.index(protocol))
    cluster.check_write(
        "INSERT INTO customers (customer_id, name) VALUES"
        f" ({a}, 'plain'), ({b}::bigint, 'cast'), ('{c}'::int8, 'text cast'),"
        " (CAST(%s AS integer), 'parameter cast'), (%s::bigint, 'parameter')"
        " RETURNING customer_id, name",
        (a + 500, b + 500),
        protocol=protocol,
    )


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "key",
    [
        # Each is the key {b} to Postgres, on another shard than {a}.
        "{below}.7::bigint",
        "{b}.0",
        "' {b}'",
        "{b}::numeric",
        "'{b}'::text::bigint",
    ],
)
def test_an_insert_of_a_row_whose_key_a_cast_may_change_is_refused(cluster, protocol, key):
    a, b, _ = keys_on_every_shard(cluster, 44000 + 1000 * PROTOCOLS.index(protocol))
    key = key.format(b=b, below=b - 1)
    sql = f"INSERT INTO customers (customer_id, name) VALUES ({a}, 'a'), ({key}, 'b')"
    assert refused(cluster, sql, protocol=protocol).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


@pytest.mark.parametrize("protocol", ["extended", "prepared"])
def test_an_insert_of_a_row_whose_key_parameter_is_of_another_type_is_refused(cluster, protocol):
    # The second key is sent as text, in the binary format, which Postgres
    # casts to a bigint and pgcat doesn't read as one.
    a, b, _ = keys_on_every_shard(cluster, 47000 + 1000 * PROTOCOLS.index(protocol))
    sql = "INSERT INTO customers (customer_id, name) VALUES (%s, 'a'), (%b::bigint, 'b')"
    assert refused(cluster, sql, (a, str(b)), protocol=protocol).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


@pytest.mark.parametrize("protocol", ["extended", "prepared"])
def test_an_insert_of_rows_whose_keys_are_whole_numerics_is_split(cluster, protocol):
    # psycopg sends a Decimal as a numeric, in the text format, as JDBC
    # drivers send a BigDecimal.
    a, b, c = keys_on_every_shard(cluster, 51000 + 1000 * PROTOCOLS.index(protocol))
    cluster.check_write(
        "INSERT INTO customers (customer_id, name) VALUES (%s, 'a') RETURNING customer_id",
        (Decimal(a),),
        protocol=protocol,
    )
    cluster.check_write(
        "INSERT INTO customers (customer_id, name) VALUES (%s, 'b'), (%s, 'c')"
        " RETURNING customer_id",
        (Decimal(b), Decimal(c)),
        protocol=protocol,
    )


# A key column with a default, and one that allows NULL.
DEFAULTS = """
CREATE TABLE customers (customer_id bigint PRIMARY KEY DEFAULT 3, name text);
CREATE TABLE notes (customer_id bigint, body text);
"""


@pytest.fixture(scope="module")
def cluster_with_defaults():
    with running(Sharded(f"{NAME}_defaults", port=PORT_WITH_DEFAULTS).create(DEFAULTS)) as cluster:
        yield cluster


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "sql,params",
    [
        # 3, the default, is on another shard than 2.
        ("INSERT INTO customers (customer_id, name) VALUES (%s, 'two'), (DEFAULT, 'three')", (2,)),
        ("INSERT INTO customers (customer_id, name) VALUES (DEFAULT, 'three')", None),
        ("INSERT INTO notes (customer_id, body) VALUES (%s, 'two'), (NULL, 'none')", (2,)),
        ("INSERT INTO notes (customer_id, body) VALUES (%s, 'two'), (%s, 'none')", (2, None)),
    ],
)
def test_an_insert_of_a_row_whose_key_postgres_fills_in_is_refused(
    cluster_with_defaults, protocol, sql, params
):
    error = refused(cluster_with_defaults, sql, params, protocol=protocol)
    assert error.sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster_with_defaults.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "condition",
    [
        "customer_id = %s OR customer_id = %s OR customer_id = {c}",
        "customer_id = {c} OR customer_id = %s OR customer_id = %s",
        "customer_id = %s OR customer_id = %s",
        "customer_id = %s OR customer_id = %s::bigint OR customer_id = {c}::bigint",
    ],
)
def test_a_write_for_keys_of_several_shards_runs_on_all_of_them(cluster, protocol, condition):
    a, b, c = (a_key_on(cluster, shard) for shard in range(SHARDS))
    cluster.check_write(
        f"UPDATE customers SET score = score + 1 WHERE {condition.format(c=c)}"
        " RETURNING customer_id, score",
        (a, b),
        protocol=protocol,
    )


@pytest.mark.parametrize("protocol", PROTOCOLS)
@pytest.mark.parametrize(
    "conflict",
    [
        "ON CONFLICT DO NOTHING",
        "ON CONFLICT (customer_id) DO NOTHING RETURNING *",
        "ON CONFLICT (customer_id) DO UPDATE SET name = excluded.name, score = customers.score + 1 RETURNING *",
        "ON CONFLICT (customer_id) DO UPDATE SET name = 'kept' WHERE customers.score > 50",
    ],
)
def test_an_insert_on_conflict_not_touching_the_key(cluster, protocol, conflict):
    cluster.check_write(
        f"INSERT INTO customers (customer_id, name) VALUES (%s, %s), (%s, %s), (%s, %s) {conflict}",
        (5, "again", 6, "again", 60000 + PROTOCOLS.index(protocol), "new"),
        protocol=protocol,
    )


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_an_insert_on_conflict_setting_the_key_is_refused(cluster, protocol):
    error = refused(
        cluster,
        "INSERT INTO customers (customer_id, name) VALUES (%s, 'x')"
        " ON CONFLICT (customer_id) DO UPDATE SET customer_id = excluded.customer_id + 70000",
        (8,),
        protocol=protocol,
    )
    assert (error.sqlstate, str(error).splitlines()[0]) == (
        NOT_FOR_SEVERAL_SHARDS,
        "the sharding key can't be updated",
    )
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_a_write_with_the_key_reading_every_shard_is_refused(cluster, protocol):
    """The subquery reads all customers, but the key's shard holds only some."""
    error = refused(
        cluster,
        "UPDATE customers SET score = (SELECT count(*) FROM customers) WHERE customer_id = %s RETURNING score",
        (5,),
        protocol,
    )
    assert error.sqlstate == NOT_FOR_SEVERAL_SHARDS, error
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_a_read_with_the_key_reading_every_shard(cluster, protocol):
    """A read can fan out, so it reads every shard's customers."""
    cluster.check(
        "SELECT customer_id, (SELECT count(*) FROM customers) FROM customers WHERE customer_id = %s",
        (5,),
        protocols=[protocol],
    )
