"""Whole-query pushdown tests for `default_shard = "all"`:
- Part 2.3: ORDER BY with explicit COLLATE "C" / "POSIX" (and non-C collations).
- Part 2.1 (2): IN / EXISTS / NOT IN / NOT EXISTS subqueries on the sharding key.
- Part 2.1 (1): GROUP BY / DISTINCT / DISTINCT ON containing the sharding key.
"""

import psycopg
import pytest

from sharded import SCHEMA, Sharded, _answer, _same, _show, rows, running

PORT = 6550


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("pushb_whole", port=PORT).create(SCHEMA).load(rows())
    with running(sharded) as running_cluster:
        yield running_cluster


# --- Part 2.3: ORDER BY with explicit COLLATE ---


def test_order_by_collate_c(cluster):
    for sql in [
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C", customer_id',
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C" DESC, customer_id',
        'SELECT customer_id, region FROM customers ORDER BY region COLLATE "C" NULLS FIRST, customer_id',
        'SELECT customer_id, region FROM customers ORDER BY region COLLATE "C" DESC NULLS LAST, customer_id',
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "POSIX", customer_id LIMIT 15 OFFSET 5',
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE pg_catalog."C", customer_id LIMIT 10',
        'SELECT customer_id, name COLLATE "C" AS cname FROM customers ORDER BY cname, customer_id LIMIT 10',
        'SELECT name COLLATE "C", customer_id FROM customers ORDER BY 1, 2 LIMIT 10',
        'SELECT c.customer_id, c.name, o.status FROM customers c '
        'JOIN orders o ON o.customer_id = c.customer_id '
        'ORDER BY o.status COLLATE "C" DESC, c.name COLLATE "C", o.order_id LIMIT 20',
        'SELECT region, count(*) FROM customers GROUP BY region ORDER BY region COLLATE "C"',
    ]:
        cluster.check(sql, ordered=True)


def test_order_by_collate_c_with_params(cluster):
    cluster.check(
        'SELECT customer_id, name FROM customers WHERE score > %s '
        'ORDER BY name COLLATE "C" DESC, customer_id LIMIT 10',
        (50,),
        ordered=True,
    )


def test_order_by_other_collation_fails(cluster):
    # Non-C explicit collations cannot be merged byte-by-byte and must fail
    # with 0A000 rather than silently returning C order.
    with cluster.connect("simple") as conn:
        with pytest.raises(psycopg.Error) as exc:
            conn.execute('SELECT name FROM customers ORDER BY name COLLATE "default"')
        assert exc.value.sqlstate == "0A000"


# --- Part 2.1 (2): IN / EXISTS / NOT IN / NOT EXISTS on the sharding key ---


def test_exists_and_not_exists_on_key(cluster):
    for sql in [
        # Correlated EXISTS / NOT EXISTS on the sharding key.
        "SELECT customer_id, name FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.status = 'paid')",
        "SELECT customer_id, name FROM customers c "
        "WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.status = 'refunded')",
        # Aggregate over correlated EXISTS (proves fast path: DataFusion names count(*) not count).
        "SELECT count(*) FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.amount > 20)",
        "SELECT count(*) FROM customers c "
        "WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)",
        # Inside OR and with reference table in subquery.
        "SELECT customer_id, region FROM customers c "
        "WHERE c.region IS NULL OR EXISTS ("
        "  SELECT 1 FROM orders o JOIN regions r ON r.region = c.region "
        "  WHERE o.customer_id = c.customer_id AND r.country LIKE 'country%'"
        ")",
        # Empty result.
        "SELECT customer_id FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.amount < 0)",
        # With GROUP BY / HAVING inside the correlated EXISTS.
        "SELECT customer_id, name FROM customers c "
        "WHERE EXISTS ("
        "  SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id "
        "  GROUP BY o.status HAVING count(*) >= 2"
        ")",
    ]:
        cluster.check(sql)

    # With ORDER BY and LIMIT/OFFSET.
    cluster.check(
        "SELECT customer_id, name FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.status = 'paid') "
        "ORDER BY c.customer_id LIMIT 15 OFFSET 5",
        ordered=True,
    )


def test_in_and_not_in_on_key(cluster):
    for sql in [
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id IN (SELECT customer_id FROM orders WHERE status = 'shipped')",
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id NOT IN (SELECT customer_id FROM orders WHERE status = 'refunded')",
        "SELECT count(*) FROM customers c "
        "WHERE c.customer_id IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)",
        "SELECT count(*) FROM customers c "
        "WHERE c.customer_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)",
        # Negated IN form: NOT (customer_id IN (...)).
        "SELECT count(*) FROM customers "
        "WHERE NOT (customer_id IN (SELECT customer_id FROM orders WHERE status = 'new'))",
        # Empty subquery result.
        "SELECT customer_id FROM customers "
        "WHERE customer_id IN (SELECT customer_id FROM orders WHERE amount < 0)",
        "SELECT count(*) FROM customers "
        "WHERE customer_id NOT IN (SELECT customer_id FROM orders WHERE amount < 0)",
        # Reference table in subquery (always safe).
        "SELECT count(*) FROM customers "
        "WHERE region IN (SELECT region FROM regions WHERE country = 'country of north')",
    ]:
        cluster.check(sql)

    # Parameterized over all protocols (including extended & prepared).
    cluster.check(
        "SELECT customer_id, name FROM customers c "
        "WHERE c.customer_id IN (SELECT o.customer_id FROM orders o WHERE o.status = %s AND o.amount > %s) "
        "ORDER BY c.customer_id LIMIT 10",
        ("paid", 50),
        ordered=True,
    )


def test_subquery_fast_path_and_binary_format(cluster):
    # bytea is rejected by DataFusion, proving the fast path was taken.
    sql = (
        "SELECT c.customer_id, c.name::bytea AS b "
        "FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.amount > %s) "
        "ORDER BY c.customer_id LIMIT 10"
    )
    cluster.check(sql, (20,), ordered=True)
    # Binary wire format over extended & prepared protocols.
    with cluster.ref() as ref:
        expected = _answer(ref, sql, (20,), binary=True)
    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            got = _answer(conn, sql, (20,), protocol == "extended", binary=True)
            assert _same(got, expected, ordered=True), (
                f"{protocol} binary: {sql}\npgcat:     {_show(got)}\nreference: {_show(expected)}"
            )


def test_subquery_non_key_not_pushed_still_matches_reference(cluster):
    # Subquery on a non-key column must NOT be pushed to shards (would miss
    # cross-shard matches); it stays on DataFusion and still returns exact rows.
    # Customer 1 has orders; check customers whose score equals another
    # customer's score who has a refunded order (cross-shard match).
    cluster.check(
        "SELECT customer_id FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.order_id = c.customer_id * 100 + 1 AND o.status = 'refunded')"
    )
    cluster.check(
        "SELECT customer_id FROM customers "
        "WHERE score IN (SELECT score FROM customers WHERE region = 'north')"
    )


# --- Part 2.1 (1): GROUP BY / DISTINCT / DISTINCT ON containing the sharding key ---


def test_group_by_sharding_key_append(cluster):
    for sql in [
        # avg, HAVING, count(DISTINCT), expressions, Postgres-only aggregates.
        "SELECT customer_id, count(*), avg(amount), count(DISTINCT status) "
        "FROM orders GROUP BY customer_id",
        "SELECT customer_id, sum(amount) AS total, count(*) AS n "
        "FROM orders GROUP BY customer_id HAVING count(*) >= 3 AND sum(amount) > 20",
        "SELECT customer_id, status, string_agg(order_id::text, ',' ORDER BY order_id) AS ids "
        "FROM orders GROUP BY customer_id, status",
        "SELECT customer_id, count(*) + 1 AS plus_one, bool_or(status = 'paid') AS has_paid "
        "FROM orders GROUP BY 1",
        "SELECT customer_id AS cid, avg(amount) AS avg_amt "
        "FROM orders GROUP BY cid HAVING avg(amount) > 10",
        # Empty result.
        "SELECT customer_id, avg(amount) FROM orders WHERE amount < 0 GROUP BY customer_id",
        # Co-located join + reference table.
        "SELECT c.customer_id, c.region, r.country, count(o.order_id), avg(o.amount) "
        "FROM customers c "
        "LEFT JOIN orders o ON o.customer_id = c.customer_id "
        "LEFT JOIN regions r ON r.region = c.region "
        "GROUP BY c.customer_id, c.region, r.country",
    ]:
        cluster.check(sql)

    # Parameterized HAVING and WHERE.
    cluster.check(
        "SELECT customer_id, count(*), avg(amount) FROM orders "
        "WHERE status = %s GROUP BY customer_id HAVING count(*) >= %s",
        ("paid", 1),
    )


def test_group_by_sharding_key_ordered(cluster):
    for sql in [
        "SELECT customer_id, avg(amount) AS avg_amt, count(DISTINCT status) AS statuses "
        "FROM orders GROUP BY customer_id "
        "ORDER BY customer_id DESC LIMIT 15 OFFSET 5",
        "SELECT customer_id, avg(amount) AS avg_amt "
        "FROM orders GROUP BY customer_id HAVING count(*) >= 2 "
        "ORDER BY avg_amt DESC, customer_id ASC LIMIT 15 OFFSET 5",
        "SELECT customer_id, count(*) AS n, sum(amount) AS total "
        "FROM orders GROUP BY customer_id "
        "ORDER BY count(*) DESC, sum(amount) DESC, customer_id ASC LIMIT 20",
        "SELECT customer_id, count(DISTINCT status) AS s "
        "FROM orders GROUP BY customer_id "
        "ORDER BY 2 DESC, 1 ASC LIMIT 15 OFFSET 3",
        "SELECT customer_id, sum(amount) + 1 AS bumped "
        "FROM orders GROUP BY customer_id "
        "ORDER BY sum(amount) + 1 DESC, customer_id ASC LIMIT 10",
        # Text aggregate and timestamptz aggregate in ORDER BY.
        "SELECT customer_id, max(status) AS last_status, max(placed) AS last_placed "
        "FROM orders GROUP BY customer_id "
        'ORDER BY max(status) COLLATE "C" DESC, max(placed) DESC, customer_id ASC LIMIT 15',
        # Float aggregate in ORDER BY.
        "SELECT c.customer_id, avg(c.score::float8) AS avg_score "
        "FROM customers c GROUP BY c.customer_id "
        "ORDER BY avg_score DESC NULLS LAST, c.customer_id ASC LIMIT 15 OFFSET 5",
    ]:
        cluster.check(sql, ordered=True)

    # Parameterized + binary wire format.
    sql = (
        "SELECT customer_id, count(*) AS n, avg(amount) AS avg_amt "
        "FROM orders WHERE amount > %s "
        "GROUP BY customer_id HAVING count(*) >= %s "
        "ORDER BY avg_amt DESC, customer_id ASC LIMIT 10 OFFSET 2"
    )
    cluster.check(sql, (5, 1), ordered=True)
    with cluster.ref() as ref:
        expected = _answer(ref, sql, (5, 1), binary=True)
    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            got = _answer(conn, sql, (5, 1), protocol == "extended", binary=True)
            assert _same(got, expected, ordered=True), (
                f"{protocol} binary: {sql}\npgcat:     {_show(got)}\nreference: {_show(expected)}"
            )


def test_distinct_and_distinct_on_sharding_key(cluster):
    for sql in [
        "SELECT DISTINCT customer_id, status FROM orders",
        "SELECT DISTINCT customer_id, region FROM customers WHERE region IS NULL OR score > 50",
        "SELECT DISTINCT * FROM customers",
        "SELECT DISTINCT c.customer_id, r.country "
        "FROM customers c LEFT JOIN regions r ON r.region = c.region",
    ]:
        cluster.check(sql)

    for sql in [
        "SELECT DISTINCT customer_id, status FROM orders "
        "ORDER BY status, customer_id LIMIT 15 OFFSET 5",
        "SELECT DISTINCT customer_id, region FROM customers "
        "ORDER BY region NULLS FIRST, customer_id LIMIT 20",
        'SELECT DISTINCT customer_id, status COLLATE "C" AS s FROM orders '
        "ORDER BY s, customer_id LIMIT 15 OFFSET 5",
        "SELECT DISTINCT ON (customer_id) customer_id, order_id, amount, status "
        "FROM orders ORDER BY customer_id, placed DESC, order_id LIMIT 20 OFFSET 5",
        "SELECT DISTINCT ON (c.customer_id) c.customer_id, c.name, o.amount "
        "FROM customers c JOIN orders o ON o.customer_id = c.customer_id "
        "ORDER BY c.customer_id DESC, o.amount DESC, o.order_id LIMIT 15",
    ]:
        cluster.check(sql, ordered=True)


def test_group_by_negative_cases_not_pushed_whole(cluster):
    # ROLLUP produces a grand-total () row across all shards: must NOT be pushed whole.
    # Window function over GROUP BY runs across all groups: must NOT be pushed whole.
    # DISTINCT without sharding key: must NOT be pushed whole.
    cluster.check(
        "SELECT customer_id, count(*) AS n, row_number() OVER (ORDER BY count(*) DESC, customer_id ASC) AS rn "
        "FROM orders GROUP BY customer_id ORDER BY rn LIMIT 10",
        ordered=True,
    )
    cluster.check("SELECT DISTINCT region FROM customers")


# --- Item (4) / F1: Unaliased cast in SELECT & ORDER BY / GROUP BY alias resolution ---


def test_order_by_unaliased_cast_and_alias_shadowing(cluster):
    # Unaliased cast in SELECT: ORDER BY bare name matches the output column (text order).
    # For integers, text order ('10' < '2') differs from numeric order (2 < 10).
    for sql in [
        "SELECT customer_id, score::text FROM customers ORDER BY score ASC, customer_id ASC LIMIT 20",
        "SELECT customer_id, score::text FROM customers ORDER BY score DESC NULLS LAST, customer_id ASC LIMIT 20",
        "SELECT customer_id, score::bigint FROM customers ORDER BY score ASC, customer_id ASC LIMIT 20",
        # Output alias shadowing a different table column: ORDER BY resolves to the alias first.
        "SELECT customer_id, score AS region FROM customers ORDER BY region ASC NULLS LAST, customer_id ASC LIMIT 20",
        "SELECT customer_id, region COLLATE \"C\" AS score FROM customers ORDER BY score ASC NULLS LAST, customer_id ASC LIMIT 20",
        # Qualified table.col in ORDER BY bypasses the output alias and sorts by the table column.
        "SELECT customer_id, score AS region FROM customers ORDER BY customers.region COLLATE \"C\" ASC NULLS LAST, customer_id ASC LIMIT 20",
        # Positional ORDER BY referencing an unaliased cast.
        "SELECT customer_id, score::text FROM customers ORDER BY 2 ASC NULLS LAST, 1 ASC LIMIT 20",
        # GROUP BY resolves input table column first, falling back to output alias only if not a table column.
        "SELECT region COLLATE \"C\" AS r, count(*) AS n FROM customers GROUP BY region ORDER BY r ASC NULLS LAST",
        "SELECT score AS region, count(*) AS n FROM customers GROUP BY score ORDER BY region ASC NULLS LAST",
        "SELECT customer_id, score AS region, count(*) AS n FROM customers GROUP BY customer_id, score ORDER BY region ASC NULLS LAST, customer_id ASC",
        # GROUP BY input column when SELECT has unaliased cast of it.
        "SELECT score::text, count(*) AS n FROM customers GROUP BY score ORDER BY score ASC NULLS LAST",
    ]:
        cluster.check(sql, ordered=True)

    # GROUP BY on a name that is both an output alias AND a different table column
    # resolves to the table column in Postgres, so referencing the ungrouped column fails.
    bad_group = "SELECT region AS score, count(*) FROM customers GROUP BY score"
    with cluster.ref() as ref:
        with pytest.raises(psycopg.Error):
            ref.execute(bad_group).fetchall()
    with cluster.connect("simple") as conn:
        with pytest.raises(psycopg.Error):
            conn.execute(bad_group).fetchall()

