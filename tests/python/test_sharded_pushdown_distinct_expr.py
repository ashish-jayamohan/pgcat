"""End-to-end tests for merged plain SELECT DISTINCT (without sharding key)
and ORDER BY non-aggregate expressions against 3 shards + reference DB over
simple, extended, and prepared protocols.
"""

import pytest

from sharded import PROTOCOLS, SCHEMA, Sharded, _answer, _same, _show, rows, running

PORT = 6552


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("pushb_distinct_expr", port=PORT).create(SCHEMA).load(rows())
    with running(sharded) as running_cluster:
        yield running_cluster


def _check_ordered_c(cluster, sql, ref_sql, params=None):
    """Compare pgcat against reference with explicit COLLATE "C" in ref_sql."""
    with cluster.ref() as ref:
        want = _answer(ref, ref_sql, params)
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == "extended")
                assert _same(got, want, ordered=True), (
                    f"{protocol} ({run}) mismatch for {sql}\n"
                    f"  got:  {_show(got)}\n"
                    f"  want: {_show(want)}"
                )


# --- Plain SELECT DISTINCT without sharding key ---


@pytest.mark.parametrize(
    "sql,params",
    [
        pytest.param("SELECT DISTINCT region FROM customers", None, id="distinct_text"),
        pytest.param("SELECT DISTINCT score FROM customers", None, id="distinct_nullable_int"),
        pytest.param("SELECT DISTINCT status FROM orders", None, id="distinct_orders_status"),
        pytest.param(
            "SELECT DISTINCT region, score FROM customers", None, id="distinct_two_cols"
        ),
        pytest.param(
            "SELECT DISTINCT lower(name) FROM customers", None, id="distinct_lower_expr"
        ),
        pytest.param(
            "SELECT DISTINCT score + 1 AS s FROM customers", None, id="distinct_arith_expr"
        ),
        pytest.param(
            "SELECT DISTINCT region FROM customers WHERE score > %s",
            (50,),
            id="distinct_with_param",
        ),
        pytest.param(
            "SELECT DISTINCT score FROM customers WHERE score > 999999",
            None,
            id="distinct_empty",
        ),
        pytest.param(
            "SELECT DISTINCT c.region, o.status FROM customers c "
            "JOIN orders o ON o.customer_id = c.customer_id",
            None,
            id="distinct_colocated_join",
        ),
    ],
)
def test_distinct_unordered(cluster, sql, params):
    cluster.check(sql, params)


@pytest.mark.parametrize(
    "sql,params",
    [
        pytest.param(
            "SELECT DISTINCT score FROM customers ORDER BY score DESC NULLS LAST LIMIT 10 OFFSET 5",
            None,
            id="distinct_int_limit_offset",
        ),
        pytest.param(
            "SELECT DISTINCT score FROM customers WHERE score >= %s "
            "ORDER BY score ASC LIMIT %s OFFSET %s",
            (20, 8, 3),
            id="distinct_int_params",
        ),
        pytest.param(
            "SELECT DISTINCT score + 1 AS s FROM customers ORDER BY s DESC NULLS LAST LIMIT 10",
            None,
            id="distinct_expr_order_alias",
        ),
        pytest.param(
            "SELECT DISTINCT score * 2 FROM customers ORDER BY 1 ASC NULLS FIRST LIMIT 10",
            None,
            id="distinct_expr_order_pos",
        ),
        pytest.param(
            'SELECT DISTINCT region COLLATE "C" FROM customers ORDER BY region COLLATE "C" DESC NULLS FIRST LIMIT 4',
            None,
            id="distinct_text_collate_c",
        ),
        pytest.param(
            'SELECT DISTINCT region COLLATE "C", score FROM customers '
            'ORDER BY score DESC NULLS LAST, region COLLATE "C" ASC LIMIT 12 OFFSET 2',
            None,
            id="distinct_multi_order_limit_offset",
        ),
    ],
)
def test_distinct_ordered(cluster, sql, params):
    cluster.check(sql, params, ordered=True)


def test_distinct_ordered_text_default_collation(cluster):
    _check_ordered_c(
        cluster,
        "SELECT DISTINCT region FROM customers ORDER BY region ASC NULLS LAST",
        'SELECT region FROM (SELECT DISTINCT region FROM customers) t '
        'ORDER BY region COLLATE "C" ASC NULLS LAST',
    )


# --- ORDER BY non-aggregate expression ---


@pytest.mark.parametrize(
    "sql,params",
    [
        pytest.param(
            "SELECT customer_id, score FROM customers ORDER BY score * 2 DESC NULLS LAST, customer_id ASC LIMIT 20",
            None,
            id="order_by_mul",
        ),
        pytest.param(
            "SELECT customer_id, score FROM customers ORDER BY score + 10 DESC NULLS LAST, customer_id ASC LIMIT 20 OFFSET 5",
            None,
            id="order_by_add_offset",
        ),
        pytest.param(
            "SELECT customer_id, score FROM customers ORDER BY score + %s DESC NULLS LAST, customer_id ASC LIMIT 15",
            (7,),
            id="order_by_param_arith",
        ),
        pytest.param(
            "SELECT customer_id, score * 2 AS doubled FROM customers ORDER BY 2 DESC NULLS LAST, 1 ASC LIMIT 20",
            None,
            id="order_by_pos_expr",
        ),
        pytest.param(
            "SELECT customer_id, score * 2 AS doubled FROM customers ORDER BY doubled DESC NULLS LAST, customer_id ASC LIMIT 20",
            None,
            id="order_by_alias_expr",
        ),
        pytest.param(
            'SELECT customer_id, name FROM customers ORDER BY lower(name) COLLATE "C" ASC, customer_id ASC LIMIT 20',
            None,
            id="order_by_lower_collate_c",
        ),
        pytest.param(
            'SELECT customer_id, lower(name) COLLATE "C" AS lname FROM customers ORDER BY lname DESC, customer_id ASC LIMIT 20',
            None,
            id="order_by_alias_lower_collate_c",
        ),
        pytest.param(
            "SELECT customer_id, score FROM customers ORDER BY coalesce(score, -1) ASC, customer_id ASC LIMIT 25",
            None,
            id="order_by_coalesce",
        ),
        pytest.param(
            "SELECT customer_id, score FROM customers ORDER BY abs(score - 50) ASC NULLS LAST, customer_id ASC LIMIT 25",
            None,
            id="order_by_abs",
        ),
        pytest.param(
            "SELECT order_id, customer_id, amount FROM orders ORDER BY amount * 2 DESC, order_id ASC LIMIT 25",
            None,
            id="order_by_numeric_mul",
        ),
        pytest.param(
            "SELECT customer_id, score FROM customers "
            "ORDER BY CASE WHEN score IS NULL THEN 0 ELSE score END DESC, customer_id ASC LIMIT 25",
            None,
            id="order_by_case",
        ),
        pytest.param(
            "SELECT customer_id, name FROM customers ORDER BY length(name) DESC, customer_id ASC LIMIT 20",
            None,
            id="order_by_length",
        ),
    ],
)
def test_order_by_expression(cluster, sql, params):
    cluster.check(sql, params, ordered=True)


def test_order_by_lower_text_default_collation(cluster):
    _check_ordered_c(
        cluster,
        "SELECT customer_id, name FROM customers ORDER BY lower(name) ASC, customer_id ASC LIMIT 25",
        'SELECT customer_id, name FROM customers ORDER BY lower(name) COLLATE "C" ASC, customer_id ASC LIMIT 25',
    )


def test_outer_join_nullable_key_not_duplicated(cluster):
    """A sharding key from the nullable side of an outer join can produce NULL
    groups/rows on every shard and must not be duplicated across shards.
    """
    for sql in [
        "SELECT o.customer_id, count(*) FROM customers c "
        "LEFT JOIN orders o ON o.customer_id = c.customer_id GROUP BY o.customer_id",
        "SELECT o.customer_id, count(*) FROM customers c "
        "LEFT JOIN orders o ON o.customer_id = c.customer_id AND o.amount > 400 "
        "GROUP BY o.customer_id",
        "SELECT DISTINCT o.customer_id FROM customers c "
        "LEFT JOIN orders o ON o.customer_id = c.customer_id",
        "SELECT DISTINCT ON (o.customer_id) o.customer_id, c.name FROM customers c "
        "LEFT JOIN orders o ON o.customer_id = c.customer_id "
        "ORDER BY o.customer_id NULLS FIRST, c.customer_id",
    ]:
        cluster.check(sql)
    cluster.check(
        "SELECT o.customer_id, count(*) FROM customers c "
        "LEFT JOIN orders o ON o.customer_id = c.customer_id "
        "GROUP BY o.customer_id ORDER BY 1 NULLS FIRST LIMIT 3",
        ordered=True,
    )
