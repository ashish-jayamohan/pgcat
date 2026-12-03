"""A statement that DataFusion answers in pgcat, sent as a simple query, has
the columns Postgres says it has: their names and types are a shard's
description of it, as for a prepared one, and its values are of those types.
"""

import psycopg
import pytest

from sharded import SCHEMA, Sharded, _answer, _same, _show, rows, running

PORT = 6502

JOINED = "FROM customers c JOIN orders o ON o.customer_id = c.customer_id"
# A subquery that a shard can't answer alone, so DataFusion does.
NOT_IN = "c.customer_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)"


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded("simple_describe", port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


@pytest.mark.parametrize(
    "sql",
    [
        # Postgres names an aggregate by its function: count, not count(*).
        "SELECT count(*) FROM customers c"
        " WHERE c.customer_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)",
        # A sum of bigints is a numeric.
        "SELECT o.status, sum(o.customer_id), sum(o.order_id) FROM orders o"
        " WHERE o.customer_id NOT IN (SELECT c.customer_id FROM customers c WHERE c.score > 50)"
        " GROUP BY o.status",
        # A numeric(12, 2) keeps its two digits after a sum and a product.
        f"SELECT c.region, sum(o.amount), sum(o.amount * 2), min(o.amount) {JOINED} GROUP BY c.region",
        # An expression without a name is ?column?, or its function's.
        f"SELECT c.customer_id + 1, upper(c.name), o.amount * 2, CASE WHEN c.score > 50 THEN 'hi' END"
        f" {JOINED} ORDER BY o.order_id LIMIT 7",
        # Aliases, and a cast's name.
        f"SELECT c.name AS who, count(o.order_id) AS n, max(o.order_id)::text {JOINED}"
        ' GROUP BY c.name ORDER BY c.name COLLATE "C" LIMIT 9',
        # Two columns of one name.
        f"SELECT c.customer_id, o.customer_id, c.name, o.status AS name {JOINED}"
        " ORDER BY o.order_id LIMIT 6",
    ],
)
def test_columns_are_as_postgres_says(cluster, sql):
    cluster.check(sql, protocols=("simple",))


def test_a_statement_a_shard_cant_describe_fails_once(cluster):
    sql = f"SELECT c.name FROM customers c WHERE {NOT_IN} AND c.score > 'not a number'"
    with cluster.ref() as ref:
        with pytest.raises(psycopg.Error) as expected:
            ref.execute(sql)
    with cluster.connect("simple") as conn:
        with pytest.raises(psycopg.Error) as got:
            conn.execute(sql)
        assert (got.value.sqlstate, str(got.value)) == (
            expected.value.sqlstate,
            str(expected.value),
        )
        # The connection goes on.
        assert conn.execute("SELECT 1").fetchall() == [(1,)]
        count = f"SELECT count(*), sum(c.score) FROM customers c WHERE {NOT_IN}"
        with cluster.ref() as ref:
            assert _same(_answer(conn, count, None), _answer(ref, count, None), False)


def test_in_a_transaction_on_several_shards(cluster):
    writes = [
        "UPDATE customers SET score = score + 1000 WHERE customer_id = %s" % key for key in (1, 2, 3)
    ]
    read = f"SELECT c.customer_id, c.score FROM customers c WHERE c.score > 1000 AND {NOT_IN}"
    try:
        with cluster.ref() as ref, cluster.connect("simple") as conn:
            for each in (ref, conn):
                each.execute("BEGIN")
                for write in writes:
                    each.execute(write)
            got, expected = _answer(conn, read, None), _answer(ref, read, None)
            assert _same(got, expected, False), f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
            for each in (ref, conn):
                each.execute("COMMIT")
        cluster.check_data()
    finally:
        cluster.check_write("UPDATE customers SET score = score - 1000 WHERE score > 1000")
