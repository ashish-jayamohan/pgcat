"""Integration tests for joins on a sharded cluster (`default_shard = "all"`)."""

import asyncio

import asyncpg
import pytest

from sharded import PG_HOST, PG_PORT, SCHEMA, USER, Sharded, _answer, _same, _show, rows, running

PORT = 6570


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("sharded_joins", port=PORT).create(SCHEMA).load(rows())
    with running(sharded) as running_cluster:
        yield running_cluster


def _check_binary(cluster, sql, params=None, ordered=False):
    """Run `sql` with psycopg binary-format cursors over extended and prepared protocols."""
    with cluster.ref() as ref:
        expected = _answer(ref, sql, params, binary=True)

    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == "extended", binary=True)
                assert _same(got, expected, ordered), (
                    f"{protocol} binary, {run} run of: {sql}\nparams: {params}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
                )


def _check_asyncpg(cluster, sql, *args, ordered=False):
    """Run `sql` through asyncpg (which always uses extended binary format)."""

    async def run():
        ref = await asyncpg.connect(
            host=PG_HOST, port=PG_PORT, user=USER, password=USER, database=cluster.ref_db
        )
        pgcat = await asyncpg.connect(
            host=PG_HOST, port=cluster.port, user=USER, password=USER, database=cluster.name
        )
        try:
            ref_stmt = await ref.prepare(sql)
            ref_rows = [tuple(r) for r in await ref_stmt.fetch(*args)]
            expected = (
                [(a.name, a.type.oid) for a in ref_stmt.get_attributes()],
                len(ref_rows),
                ref_rows,
            )
            for attempt in ("first", "second"):
                stmt = await pgcat.prepare(sql)
                got_rows = [tuple(r) for r in await stmt.fetch(*args)]
                got = (
                    [(a.name, a.type.oid) for a in stmt.get_attributes()],
                    len(got_rows),
                    got_rows,
                )
                assert _same(got, expected, ordered), (
                    f"asyncpg, {attempt} run of: {sql}\nargs: {args}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
                )
        finally:
            await ref.close()
            await pgcat.close()

    asyncio.run(run())


KEY_JOIN_CASES = [
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id",
        None,
        id="inner_join_on_key",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c, orders o WHERE c.customer_id = o.customer_id",
        None,
        id="comma_join_on_key",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.status "
        "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id",
        None,
        id="left_join_on_key",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name "
        "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE o.order_id IS NULL",
        None,
        id="left_anti_join_on_key",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c RIGHT JOIN orders o "
        "ON c.customer_id = o.customer_id AND c.score > 50",
        None,
        id="right_join_on_key_with_filter",
    ),
    pytest.param(
        "SELECT c.customer_id, o.customer_id AS o_cid, o.order_id "
        "FROM customers c FULL OUTER JOIN orders o "
        "ON c.customer_id = o.customer_id AND c.score > 50 AND o.status = 'paid'",
        None,
        id="full_join_on_key_with_filters",
    ),
    pytest.param(
        "SELECT customer_id, c.name, o.order_id, o.amount "
        "FROM customers c INNER JOIN orders o USING (customer_id)",
        None,
        id="inner_join_using_key",
    ),
    pytest.param(
        "SELECT customer_id, c.name, o.order_id "
        "FROM customers c LEFT JOIN orders o USING (customer_id)",
        None,
        id="left_join_using_key",
    ),
    pytest.param(
        "SELECT customer_id, c.name, o.order_id "
        "FROM customers c RIGHT JOIN orders o USING (customer_id)",
        None,
        id="right_join_using_key",
    ),
    pytest.param(
        "SELECT customer_id, c.name, o.order_id "
        "FROM customers c FULL JOIN orders o USING (customer_id)",
        None,
        id="full_join_using_key",
    ),
    pytest.param(
        "SELECT customer_id, name, order_id, amount "
        "FROM customers NATURAL JOIN orders",
        None,
        id="natural_inner_join_on_key",
    ),
    pytest.param(
        "SELECT customer_id, name, order_id "
        "FROM customers NATURAL LEFT JOIN orders",
        None,
        id="natural_left_join_on_key",
    ),
    pytest.param(
        "SELECT a.customer_id, a.name, b.score "
        "FROM customers a INNER JOIN customers b ON a.customer_id = b.customer_id",
        None,
        id="self_join_on_key",
    ),
    pytest.param(
        "SELECT a.customer_id, a.order_id AS first_order, b.order_id AS second_order "
        "FROM orders a INNER JOIN orders b "
        "ON a.customer_id = b.customer_id AND a.order_id < b.order_id",
        None,
        id="self_join_orders_pairs",
    ),
    pytest.param(
        "SELECT c.customer_id, o1.order_id AS o1, o2.order_id AS o2 "
        "FROM customers c "
        "INNER JOIN orders o1 ON c.customer_id = o1.customer_id "
        "INNER JOIN orders o2 ON o1.customer_id = o2.customer_id "
        "WHERE o1.order_id < o2.order_id AND c.score > 70",
        None,
        id="three_way_sharded_join",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, r.country "
        "FROM customers c "
        "INNER JOIN orders o ON c.customer_id = o.customer_id "
        "INNER JOIN regions r ON c.region = r.region",
        None,
        id="three_way_with_reference_table",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id, r.country "
        "FROM customers c "
        "LEFT JOIN orders o ON c.customer_id = o.customer_id "
        "LEFT JOIN regions r ON c.region = r.region",
        None,
        id="three_way_left_join_with_reference",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, r.country "
        "FROM customers c INNER JOIN regions r ON c.region = r.region",
        None,
        id="sharded_inner_join_reference",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, r.country "
        "FROM customers c LEFT JOIN regions r ON c.region = r.region",
        None,
        id="sharded_left_join_reference",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, r.country "
        "FROM regions r INNER JOIN customers c ON r.region = c.region",
        None,
        id="reference_inner_join_sharded",
    ),
    pytest.param(
        "SELECT customer_id, name, country FROM customers NATURAL JOIN regions",
        None,
        id="natural_join_with_reference",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id, o.amount "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE o.status = %s AND c.score >= %s",
        ("paid", 50),
        id="inner_join_with_params",
    ),
]


@pytest.mark.parametrize("sql,params", KEY_JOIN_CASES)
def test_key_and_reference_joins(cluster, sql, params):
    cluster.check(sql, params)


REFERENCE_OUTER_CASES = [
    pytest.param(
        "SELECT r.region, r.country, c.customer_id "
        "FROM regions r LEFT JOIN customers c ON r.region = c.region",
        None,
        id="reference_left_join_sharded",
    ),
    pytest.param(
        "SELECT r.region, r.country, c.customer_id "
        "FROM customers c RIGHT JOIN regions r ON c.region = r.region",
        None,
        id="sharded_right_join_reference",
    ),
    pytest.param(
        "SELECT r.region, c.region AS c_region, c.customer_id "
        "FROM regions r FULL OUTER JOIN customers c ON r.region = c.region",
        None,
        id="reference_full_join_sharded",
    ),
    pytest.param(
        "SELECT r.region, c.customer_id "
        "FROM regions r LEFT JOIN customers c "
        "ON r.region = c.region AND c.score > 95",
        None,
        id="reference_left_join_sparse_matches",
    ),
    pytest.param(
        "SELECT r.region, c.customer_id, o.order_id "
        "FROM regions r LEFT JOIN "
        "(customers c INNER JOIN orders o ON c.customer_id = o.customer_id) "
        "ON r.region = c.region",
        None,
        id="reference_left_join_sharded_pair",
    ),
]


@pytest.mark.parametrize("sql,params", REFERENCE_OUTER_CASES)
def test_reference_outer_joins(cluster, sql, params):
    cluster.check(sql, params)


SINGLE_SHARD_JOIN_CASES = [
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE c.customer_id = 42",
        None,
        id="join_where_customer_id_literal",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE c.customer_id = %s",
        (42,),
        id="join_where_customer_id_param",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE c.customer_id = %s",
        (5,),
        id="left_join_where_customer_id_no_orders",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id, r.country "
        "FROM customers c "
        "INNER JOIN orders o ON c.customer_id = o.customer_id "
        "LEFT JOIN regions r ON c.region = r.region "
        "WHERE o.customer_id = %s",
        (17,),
        id="three_way_join_where_order_customer_id",
    ),
]


@pytest.mark.parametrize("sql,params", SINGLE_SHARD_JOIN_CASES)
def test_single_shard_joins(cluster, sql, params):
    cluster.check(sql, params)


NON_KEY_JOIN_CASES = [
    pytest.param(
        "SELECT a.customer_id AS a_id, b.customer_id AS b_id, a.region "
        "FROM customers a INNER JOIN customers b "
        "ON a.region = b.region AND a.customer_id < b.customer_id "
        "WHERE a.customer_id <= 15 AND b.customer_id <= 15",
        None,
        id="self_join_on_region_not_key",
    ),
    pytest.param(
        "SELECT c.customer_id, o.customer_id AS o_cid, o.order_id "
        "FROM customers c INNER JOIN orders o ON c.balance = o.amount "
        "WHERE c.customer_id <= 50 AND o.customer_id <= 50",
        None,
        id="join_on_amount_not_key",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id "
        "FROM customers c CROSS JOIN orders o "
        "WHERE c.customer_id <= 4 AND o.customer_id <= 4",
        None,
        id="cross_join_sharded_tables",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id "
        "FROM customers c LEFT JOIN orders o ON c.score = o.customer_id "
        "WHERE c.customer_id <= 15",
        None,
        id="left_join_on_non_key",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id "
        "FROM customers c INNER JOIN orders o "
        "ON c.customer_id = o.customer_id OR c.score = o.customer_id "
        "WHERE c.customer_id <= 10 AND o.customer_id <= 10",
        None,
        id="join_on_key_or_non_key",
    ),
]


@pytest.mark.parametrize("sql,params", NON_KEY_JOIN_CASES)
def test_non_key_joins(cluster, sql, params):
    cluster.check(sql, params)


ALIAS_SUBQUERY_CTE_CASES = [
    pytest.param(
        "SELECT cust.customer_id AS cid, cust.name AS cname, ord.amount AS amt "
        "FROM customers AS cust INNER JOIN orders AS ord "
        "ON cust.customer_id = ord.customer_id "
        "WHERE ord.status = 'shipped'",
        None,
        id="table_and_column_aliases",
    ),
    pytest.param(
        "SELECT c.customer_id, o.oid, o.amt "
        "FROM customers c "
        "INNER JOIN orders AS o(oid, cid, amt, st, pl) ON c.customer_id = o.cid "
        "WHERE o.st = 'paid'",
        None,
        id="column_list_table_alias",
    ),
    pytest.param(
        "SELECT j.customer_id, j.order_id "
        "FROM (customers INNER JOIN orders USING (customer_id)) AS j "
        "WHERE j.status = 'paid'",
        None,
        id="parenthesized_join_alias",
    ),
    pytest.param(
        "SELECT sub.customer_id, sub.name, o.order_id "
        "FROM (SELECT customer_id, name FROM customers WHERE score > 60) sub "
        "INNER JOIN orders o ON sub.customer_id = o.customer_id",
        None,
        id="subquery_in_from_left",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id, o.amount "
        "FROM customers c "
        "INNER JOIN (SELECT customer_id, order_id, amount FROM orders WHERE status = 'paid') o "
        "ON c.customer_id = o.customer_id",
        None,
        id="subquery_in_from_right",
    ),
    pytest.param(
        "SELECT c.customer_id, r.country "
        "FROM customers c "
        "INNER JOIN (SELECT region, country FROM regions WHERE region <> 'unused') r "
        "ON c.region = r.region",
        None,
        id="subquery_in_from_reference",
    ),
    pytest.param(
        "WITH high_score AS (SELECT customer_id, name FROM customers WHERE score > 60) "
        "SELECT h.customer_id, h.name, o.order_id "
        "FROM high_score h INNER JOIN orders o ON h.customer_id = o.customer_id",
        None,
        id="cte_joined_with_sharded",
    ),
    pytest.param(
        "WITH paid AS ("
        "  SELECT c.customer_id, c.region, o.order_id, o.amount "
        "  FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "  WHERE o.status = 'paid'"
        ") "
        "SELECT p.customer_id, p.order_id, r.country "
        "FROM paid p LEFT JOIN regions r ON p.region = r.region",
        None,
        id="cte_of_join_with_reference",
    ),
    pytest.param(
        "WITH active_regions AS (SELECT region, country FROM regions WHERE region <> 'unused') "
        "SELECT c.customer_id, ar.country "
        "FROM customers c INNER JOIN active_regions ar ON c.region = ar.region",
        None,
        id="cte_of_reference_table",
    ),
]


@pytest.mark.parametrize("sql,params", ALIAS_SUBQUERY_CTE_CASES)
def test_aliases_subqueries_and_ctes(cluster, sql, params):
    cluster.check(sql, params)


BINARY_JOIN_CASES = [
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount, o.placed "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE o.status = %s",
        ("paid",),
        id="binary_inner_join_on_key",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, r.country "
        "FROM customers c "
        "LEFT JOIN orders o ON c.customer_id = o.customer_id "
        "LEFT JOIN regions r ON c.region = r.region",
        None,
        id="binary_three_way_left_join",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE c.customer_id = %s",
        (42,),
        id="binary_single_shard_join",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id "
        "FROM customers c INNER JOIN orders o ON c.balance = o.amount "
        "WHERE c.customer_id <= 50 AND o.customer_id <= 50",
        None,
        id="binary_non_key_join",
    ),
]


@pytest.mark.parametrize("sql,params", BINARY_JOIN_CASES)
def test_joins_binary_protocol(cluster, sql, params):
    _check_binary(cluster, sql, params)


ASYNCPG_JOIN_CASES = [
    pytest.param(
        "SELECT c.customer_id, c.name, o.order_id, o.amount "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE o.status = $1",
        ("paid",),
        id="asyncpg_inner_join_on_key",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id, r.country "
        "FROM customers c "
        "LEFT JOIN orders o ON c.customer_id = o.customer_id "
        "INNER JOIN regions r ON c.region = r.region",
        (),
        id="asyncpg_three_way_join",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE c.customer_id = $1",
        (42,),
        id="asyncpg_single_shard_join",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id "
        "FROM customers c INNER JOIN orders o ON c.balance = o.amount "
        "WHERE c.customer_id <= 50 AND o.customer_id <= 50",
        (),
        id="asyncpg_non_key_join",
    ),
]


@pytest.mark.parametrize("sql,args", ASYNCPG_JOIN_CASES)
def test_joins_asyncpg(cluster, sql, args):
    _check_asyncpg(cluster, sql, *args)
