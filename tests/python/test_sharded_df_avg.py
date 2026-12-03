"""avg in a statement that DataFusion answers in pgcat is Postgres's: of an
integer or a numeric, a numeric with as many decimals as Postgres gives it,
which may differ from row to row; of a float, a float8. A use of it pgcat
can't answer exactly is refused rather than answered with other decimals.
"""

import time

import psycopg
import pytest

from sharded import PIPELINED, SCHEMA, Sharded, _answer, _same, _show, rows, running

PORT = 6505

# Subqueries that a shard can't answer alone, so DataFusion does.
ORDERS = "o.customer_id NOT IN (SELECT c.customer_id FROM customers c WHERE c.score > 50)"
CUSTOMERS = "c.customer_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)"


@pytest.fixture(scope="module")
def cluster():
    cluster = Sharded("df_avg", port=PORT)
    cluster.pgcat.log_level = "debug"
    with running(cluster.create(SCHEMA).load(rows())) as cluster:
        yield cluster


def in_datafusion(cluster, check):
    """Runs `check`, which DataFusion is to answer."""
    since = len(cluster.pgcat.logs())
    check()
    # pgcat writes its log a moment after.
    deadline = time.monotonic() + 2
    while "datafusion execute" not in cluster.pgcat.logs()[since:]:
        assert time.monotonic() < deadline, "not run in DataFusion"
        time.sleep(0.05)


@pytest.mark.parametrize(
    "sql,ordered",
    [
        # Of a bigint, an integer and a numeric(12, 2), by group.
        (
            "SELECT o.status, avg(o.amount), avg(o.customer_id), avg(o.order_id)"
            f" FROM orders o WHERE {ORDERS} GROUP BY o.status",
            False,
        ),
        (f"SELECT c.region, avg(c.score), avg(c.customer_id) FROM customers c WHERE {CUSTOMERS} GROUP BY c.region", False),
        # Of one value each: the decimals depend on the sum and the count,
        # 1.5 / 1 has 20 of them and 15 / 10 has 16.
        (
            f"SELECT o.order_id, avg(o.amount), avg(o.amount * 1000) FROM orders o WHERE {ORDERS}"
            " GROUP BY o.order_id ORDER BY o.order_id LIMIT 40",
            True,
        ),
        # Of no values: NULL.
        (f"SELECT avg(c.score), avg(CASE WHEN c.score > 1000 THEN o.amount END) FROM customers c, orders o WHERE false", False),
        (
            f"SELECT c.region, avg(CASE WHEN c.score > 1000 THEN c.score END) FROM customers c WHERE {CUSTOMERS}"
            " GROUP BY c.region",
            False,
        ),
        # Compared, and ordered by, as a number.
        (
            "SELECT o.status, avg(o.amount) FROM orders o"
            f" WHERE {ORDERS} GROUP BY o.status HAVING avg(o.amount) > 46 OR avg(o.amount) IS NULL"
            " ORDER BY avg(o.amount) DESC",
            True,
        ),
        (
            f"SELECT c.region, avg(c.score) AS a FROM customers c WHERE {CUSTOMERS}"
            " GROUP BY c.region ORDER BY a, c.region COLLATE \"C\" LIMIT 5",
            True,
        ),
        # Of a float, a float8, beside one of an integer.
        (f"SELECT c.region, avg(c.score::float4), avg(c.customer_id) FROM customers c WHERE {CUSTOMERS} GROUP BY c.region", False),
        # Rounded, with as many decimals as asked for.
        (
            f"SELECT o.status, round(avg(o.amount), 2), round(avg(o.customer_id)), round(avg(o.amount), 5)"
            f" FROM orders o WHERE {ORDERS} GROUP BY o.status",
            False,
        ),
        # Cast: to an integer or a numeric rounded, to a float or text read.
        (
            # (Aliased, as DataFusion names two casts of one avg alike.)
            f"SELECT o.status, avg(o.amount)::int AS i, avg(o.customer_id)::numeric(10, 2) AS n,"
            f" avg(o.customer_id)::float8 AS f, avg(o.amount)::text AS t FROM orders o WHERE {ORDERS}"
            f" GROUP BY o.status HAVING avg(o.amount)::int > 0",
            False,
        ),
        # Of distinct values, alone: DataFusion groups by them first.
        (f"SELECT avg(DISTINCT c.score) FROM customers c WHERE {CUSTOMERS}", False),
    ],
)
def test_avg_is_postgres_avg(cluster, sql, ordered):
    in_datafusion(cluster, lambda: cluster.check(sql, ordered=ordered))
    with cluster.ref() as ref:
        expected = _answer(ref, sql, None, binary=True)
    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            got = _answer(conn, sql, None, protocol == PIPELINED, binary=True)
            assert _same(got, expected, ordered), f"{protocol} binary\npgcat:     {_show(got)}\nreference: {_show(expected)}"


# What pgcat says it refuses, or None where DataFusion refuses first,
# being asked arithmetic of the avg's text.
AVG = f"SELECT c.region, avg(c.score) AS a FROM customers c WHERE {CUSTOMERS} GROUP BY c.region"


@pytest.mark.parametrize(
    "sql, says",
    [
        (f"SELECT c.region, avg(c.score) * 2 FROM customers c WHERE {CUSTOMERS} GROUP BY c.region", None),
        (f"SELECT max(a) FROM ({AVG}) t", "avg"),
        (f"SELECT coalesce(avg(c.score), 0) FROM customers c WHERE {CUSTOMERS}", "avg"),
        (f"SELECT DISTINCT a FROM ({AVG}) t", "avg"),
        (f"SELECT t.region FROM ({AVG}) t JOIN ({AVG}) u ON t.a = u.a", "avg"),
        (f"SELECT a FROM ({AVG}) t UNION SELECT a FROM ({AVG}) u", "avg"),
        # With another aggregate, DataFusion can't group by the distinct values.
        (f"SELECT avg(DISTINCT c.score), count(*) FROM customers c WHERE {CUSTOMERS}", "avg"),
    ],
)
def test_avg_in_an_expression_is_refused(cluster, sql, says):
    with cluster.connect("simple") as conn:
        with pytest.raises(psycopg.Error) as refused:
            conn.execute(sql)
        assert refused.value.sqlstate == "0A000", str(refused.value)
        if says:
            assert says in str(refused.value), str(refused.value)
        # The connection goes on.
        assert conn.execute("SELECT 1").fetchall() == [(1,)]
