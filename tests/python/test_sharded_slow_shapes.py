"""Acceptance tests for Part 2 slow-path / pushdown read shapes across all three protocols."""

import decimal
from collections import Counter

import pytest

from sharded import PROTOCOLS, SCHEMA, Sharded, _answer, _same, rows, running

PORT = 6577
AVG_PORT = 6578

AVG_SCHEMA = """
CREATE TABLE measurements (
    customer_id bigint PRIMARY KEY,
    grp text,
    i integer,
    num numeric(12, 2),
    f8 double precision
);
"""


def _avg_rows():
    D = decimal.Decimal
    # Groups spanning all 3 shards: normal, mixed NULLs, all-NULL group, NULL group name.
    data = [
        (1, "normal", 10, D("10.50"), 1.5),
        (2, "normal", 20, D("20.25"), 2.5),
        (3, "normal", 30, D("30.75"), 3.5),
        (4, "normal", 40, D("40.00"), 4.5),
        (5, "mixed_null", 10, D("10.00"), 2.0),
        (6, "mixed_null", None, None, None),
        (7, "mixed_null", 25, D("25.50"), 4.0),
        (8, "mixed_null", None, D("5.50"), None),
        (9, "all_null", None, None, None),
        (10, "all_null", None, None, None),
        (11, "all_null", None, None, None),
        (12, None, 100, D("100.00"), 10.0),
        (13, None, 200, D("200.00"), 20.0),
    ]
    return {"measurements": (["customer_id", "grp", "i", "num", "f8"], data)}


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("sharded_slow_shapes", port=PORT).create(SCHEMA).load(rows())
    with running(sharded) as running_cluster:
        yield running_cluster


@pytest.fixture(scope="module")
def avg_cluster():
    sharded = Sharded("sharded_slow_avg", port=AVG_PORT).create(AVG_SCHEMA).load(_avg_rows())
    with running(sharded) as running_cluster:
        yield running_cluster


def _check_ordered_ref(cluster, sql, params=None, ref_sql=None):
    """Compare `sql` on pgcat against `ref_sql` (default `sql`) on the reference,
    preserving order over all three protocols (two runs each)."""
    with cluster.ref() as ref:
        expected = _answer(ref, ref_sql or sql, params)
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == "extended")
                assert _same(got, expected, ordered=True), (
                    f"{protocol} protocol, {run} run of: {sql}\nparams: {params}\n"
                    f"pgcat:     {got[0]} ({got[1]} rows) {got[2][:10]}\n"
                    f"reference: {expected[0]} ({expected[1]} rows) {expected[2][:10]}"
                )


# 1. avg (int, numeric, float, with NULLs and empty groups)

AVG_SCHEMA_CASES = [
    pytest.param(
        "SELECT avg(score) AS avg_score FROM customers",
        None,
        id="ungrouped_avg_int_with_nulls",
    ),
    pytest.param(
        "SELECT avg(balance) AS avg_bal FROM customers",
        None,
        id="ungrouped_avg_numeric",
    ),
    pytest.param(
        "SELECT avg(score) AS avg_score, avg(balance) AS avg_bal "
        "FROM customers WHERE score > 999999",
        None,
        id="ungrouped_avg_empty_result",
    ),
    pytest.param(
        "SELECT region, avg(score) AS avg_score FROM customers GROUP BY region",
        None,
        id="grouped_avg_int_with_nulls",
    ),
    pytest.param(
        "SELECT region, avg(balance) AS avg_bal FROM customers GROUP BY region",
        None,
        id="grouped_avg_numeric",
    ),
    pytest.param(
        "SELECT region, avg(score) AS avg_score FROM customers "
        "WHERE score > 999999 GROUP BY region",
        None,
        id="grouped_avg_empty_result",
    ),
]


@pytest.mark.parametrize("sql,params", AVG_SCHEMA_CASES)
def test_avg_standard_schema(cluster, sql, params):
    cluster.check(sql, params)


AVG_TYPES_CASES = [
    pytest.param(
        "SELECT avg(i) AS avg_i, avg(num) AS avg_num, avg(f8) AS avg_f8 FROM measurements",
        None,
        id="ungrouped_avg_int_numeric_float",
    ),
    pytest.param(
        "SELECT grp, avg(i) AS avg_i, avg(num) AS avg_num, avg(f8) AS avg_f8 "
        "FROM measurements GROUP BY grp",
        None,
        id="grouped_avg_int_numeric_float_with_all_null_group",
    ),
    pytest.param(
        "SELECT grp, avg(f8) AS avg_f8 FROM measurements WHERE grp = %s GROUP BY grp",
        ("all_null",),
        id="grouped_avg_only_all_null_group",
    ),
    pytest.param(
        "SELECT avg(f8) AS avg_f8 FROM measurements WHERE grp = %s",
        ("all_null",),
        id="ungrouped_avg_float_all_null",
    ),
]


@pytest.mark.parametrize("sql,params", AVG_TYPES_CASES)
def test_avg_all_types_and_null_groups(avg_cluster, sql, params):
    avg_cluster.check(sql, params)


# 2. HAVING (aggregates, parameters, groups filtered to none)

HAVING_CASES = [
    pytest.param(
        "SELECT region, count(*) AS cnt FROM customers GROUP BY region HAVING count(*) > 35",
        None,
        id="having_count_gt",
    ),
    pytest.param(
        "SELECT region, sum(balance) AS total FROM customers "
        "GROUP BY region HAVING sum(balance) > 18000",
        None,
        id="having_sum_gt",
    ),
    pytest.param(
        "SELECT region, min(score) AS lo, max(score) AS hi FROM customers "
        "GROUP BY region HAVING min(score) >= 0 AND max(score) <= 100",
        None,
        id="having_min_and_max",
    ),
    pytest.param(
        "SELECT region, avg(score) AS avg_s FROM customers "
        "GROUP BY region HAVING avg(score) > 49",
        None,
        id="having_avg",
    ),
    pytest.param(
        "SELECT region, count(*) AS cnt FROM customers GROUP BY region HAVING count(*) > %s",
        (37,),
        id="having_param_count",
    ),
    pytest.param(
        "SELECT status, count(*) AS cnt, sum(amount) AS total FROM orders "
        "GROUP BY status HAVING sum(amount) >= %s AND count(*) <= %s",
        (decimal.Decimal("10000"), 200),
        id="having_multiple_params",
    ),
    pytest.param(
        "SELECT region, count(*) AS cnt FROM customers GROUP BY region HAVING count(*) > 999999",
        None,
        id="having_filters_all_groups_to_none",
    ),
    pytest.param(
        "SELECT c.region, count(*) AS cnt, sum(o.amount) AS total "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "GROUP BY c.region HAVING count(*) > %s",
        (70,),
        id="having_over_colocated_join",
    ),
]


@pytest.mark.parametrize("sql,params", HAVING_CASES)
def test_having(cluster, sql, params):
    cluster.check(sql, params)


def test_having_with_order_and_limit(cluster):
    _check_ordered_ref(
        cluster,
        "SELECT region, count(*) AS cnt FROM customers "
        "GROUP BY region HAVING count(*) >= %s "
        "ORDER BY region ASC NULLS LAST LIMIT 4",
        (37,),
        ref_sql=(
            "SELECT region, count(*) AS cnt FROM customers "
            "GROUP BY region HAVING count(*) >= %s "
            'ORDER BY region COLLATE "C" ASC NULLS LAST LIMIT 4'
        ),
    )


# 3. DISTINCT and DISTINCT with ORDER BY / LIMIT

DISTINCT_UNORDERED_CASES = [
    pytest.param("SELECT DISTINCT region FROM customers", None, id="distinct_single_nullable_col"),
    pytest.param("SELECT DISTINCT status FROM orders", None, id="distinct_orders_status"),
    pytest.param("SELECT DISTINCT region, score FROM customers", None, id="distinct_two_cols"),
    pytest.param(
        "SELECT DISTINCT region FROM customers WHERE score > 999999",
        None,
        id="distinct_empty_result",
    ),
    pytest.param(
        "SELECT DISTINCT c.region, o.status "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE o.amount > %s",
        (decimal.Decimal("200"),),
        id="distinct_over_colocated_join",
    ),
]


@pytest.mark.parametrize("sql,params", DISTINCT_UNORDERED_CASES)
def test_distinct_unordered(cluster, sql, params):
    cluster.check(sql, params)


DISTINCT_ORDERED_CASES = [
    pytest.param(
        "SELECT DISTINCT region FROM customers ORDER BY region ASC NULLS LAST",
        None,
        'SELECT region FROM (SELECT DISTINCT region FROM customers) t '
        'ORDER BY region COLLATE "C" ASC NULLS LAST',
        id="distinct_order_by_text_asc",
    ),
    pytest.param(
        "SELECT DISTINCT region FROM customers ORDER BY region DESC NULLS FIRST LIMIT 4",
        None,
        'SELECT region FROM (SELECT DISTINCT region FROM customers) t '
        'ORDER BY region COLLATE "C" DESC NULLS FIRST LIMIT 4',
        id="distinct_order_by_text_desc_limit",
    ),
    pytest.param(
        "SELECT DISTINCT score FROM customers ORDER BY score DESC NULLS LAST LIMIT 10 OFFSET 5",
        None,
        None,
        id="distinct_order_by_int_limit_offset",
    ),
    pytest.param(
        "SELECT DISTINCT score FROM customers WHERE score >= %s "
        "ORDER BY score ASC LIMIT %s OFFSET %s",
        (20, 8, 3),
        None,
        id="distinct_order_by_with_params",
    ),
]


@pytest.mark.parametrize("sql,params,ref_sql", DISTINCT_ORDERED_CASES)
def test_distinct_with_order_and_limit(cluster, sql, params, ref_sql):
    _check_ordered_ref(cluster, sql, params, ref_sql=ref_sql)


# 4. count(DISTINCT) grouped and ungrouped

COUNT_DISTINCT_CASES = [
    pytest.param(
        "SELECT count(DISTINCT region) AS n FROM customers",
        None,
        id="ungrouped_count_distinct_nullable_text",
    ),
    pytest.param(
        "SELECT count(DISTINCT score) AS n FROM customers",
        None,
        id="ungrouped_count_distinct_nullable_int",
    ),
    pytest.param(
        "SELECT count(DISTINCT customer_id) AS n FROM orders",
        None,
        id="ungrouped_count_distinct_sharding_key",
    ),
    pytest.param(
        "SELECT count(DISTINCT score) AS n FROM customers WHERE score > 999999",
        None,
        id="ungrouped_count_distinct_empty",
    ),
    pytest.param(
        "SELECT region, count(DISTINCT score) AS distinct_scores FROM customers GROUP BY region",
        None,
        id="grouped_count_distinct_int",
    ),
    pytest.param(
        "SELECT status, count(DISTINCT customer_id) AS distinct_custs, count(*) AS total "
        "FROM orders GROUP BY status",
        None,
        id="grouped_count_distinct_mixed_with_count_star",
    ),
    pytest.param(
        "SELECT region, count(DISTINCT score) AS s, count(DISTINCT joined) AS j "
        "FROM customers GROUP BY region",
        None,
        id="grouped_multiple_count_distinct",
    ),
]


@pytest.mark.parametrize("sql,params", COUNT_DISTINCT_CASES)
def test_count_distinct(cluster, sql, params):
    cluster.check(sql, params)


# 5. ORDER BY aggregate with ties + LIMIT / OFFSET (including parameters)

ORDER_BY_AGG_CASES = [
    pytest.param(
        "SELECT region, count(*) AS cnt FROM customers GROUP BY region "
        "ORDER BY count(*) DESC, region ASC NULLS LAST",
        None,
        'SELECT region, count(*) AS cnt FROM customers GROUP BY region '
        'ORDER BY count(*) DESC, region COLLATE "C" ASC NULLS LAST',
        id="order_by_count_desc_with_ties",
    ),
    pytest.param(
        "SELECT region, count(*) AS cnt FROM customers GROUP BY region "
        "ORDER BY cnt DESC, region ASC NULLS LAST LIMIT 5 OFFSET 2",
        None,
        'SELECT region, count(*) AS cnt FROM customers GROUP BY region '
        'ORDER BY cnt DESC, region COLLATE "C" ASC NULLS LAST LIMIT 5 OFFSET 2',
        id="order_by_count_alias_limit_offset",
    ),
    pytest.param(
        "SELECT region, sum(balance) AS total FROM customers GROUP BY region "
        "ORDER BY sum(balance) DESC LIMIT %s OFFSET %s",
        (4, 2),
        None,
        id="order_by_sum_with_limit_offset_params",
    ),
    pytest.param(
        "SELECT score, count(*) AS cnt FROM customers WHERE score IS NOT NULL "
        "GROUP BY score ORDER BY count(*) DESC, score ASC LIMIT %s OFFSET %s",
        (15, 10),
        None,
        id="order_by_count_many_ties_params",
    ),
    pytest.param(
        "SELECT score, count(*) AS cnt FROM customers WHERE score IS NOT NULL "
        "GROUP BY score ORDER BY count(*) DESC, score ASC LIMIT %s OFFSET %s",
        (10, 500),
        None,
        id="order_by_count_offset_past_end_param",
    ),
    pytest.param(
        "SELECT score, count(*) AS cnt FROM customers WHERE score IS NOT NULL "
        "GROUP BY score ORDER BY count(*) DESC, score ASC LIMIT %s OFFSET %s",
        (0, 5),
        None,
        id="order_by_count_limit_zero_param",
    ),
    pytest.param(
        "SELECT region, min(balance) AS lo FROM customers GROUP BY region "
        "ORDER BY min(balance) ASC, region ASC NULLS LAST",
        None,
        'SELECT region, min(balance) AS lo FROM customers GROUP BY region '
        'ORDER BY min(balance) ASC, region COLLATE "C" ASC NULLS LAST',
        id="order_by_min_asc",
    ),
]


@pytest.mark.parametrize("sql,params,ref_sql", ORDER_BY_AGG_CASES)
def test_order_by_aggregate_with_ties_and_limit(cluster, sql, params, ref_sql):
    _check_ordered_ref(cluster, sql, params, ref_sql=ref_sql)


# 6. ORDER BY expression

ORDER_BY_EXPR_CASES = [
    pytest.param(
        "SELECT customer_id, score FROM customers "
        "ORDER BY score + 10 DESC NULLS LAST, customer_id ASC LIMIT 25",
        None,
        None,
        id="order_by_arithmetic_expr",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers "
        "ORDER BY coalesce(score, -1) ASC, customer_id ASC LIMIT 25",
        None,
        None,
        id="order_by_coalesce_expr",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers "
        "ORDER BY abs(score - 50) ASC NULLS LAST, customer_id ASC LIMIT 25",
        None,
        None,
        id="order_by_abs_expr",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "ORDER BY lower(name) ASC, customer_id ASC LIMIT 25",
        None,
        'SELECT customer_id, name FROM customers '
        'ORDER BY lower(name) COLLATE "C" ASC, customer_id ASC LIMIT 25',
        id="order_by_lower_text_expr",
    ),
    pytest.param(
        "SELECT order_id, customer_id, amount FROM orders "
        "ORDER BY amount * 2 DESC, order_id ASC LIMIT 25",
        None,
        None,
        id="order_by_numeric_mul_expr",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers "
        "ORDER BY CASE WHEN score IS NULL THEN 0 ELSE score END DESC, customer_id ASC LIMIT 25",
        None,
        None,
        id="order_by_case_expr",
    ),
]


@pytest.mark.parametrize("sql,params,ref_sql", ORDER_BY_EXPR_CASES)
def test_order_by_expression(cluster, sql, params, ref_sql):
    _check_ordered_ref(cluster, sql, params, ref_sql=ref_sql)


# 7. IN / EXISTS / NOT IN / NOT EXISTS on the sharding key (including NULL keys in NOT IN)

SUBLINK_KEY_CASES = [
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id IN (SELECT customer_id FROM orders WHERE status = 'paid')",
        None,
        id="in_subquery_on_key",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id IN (SELECT customer_id FROM orders WHERE amount > %s)",
        (decimal.Decimal("400"),),
        id="in_subquery_on_key_param",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.status = 'paid')",
        None,
        id="exists_on_key",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name FROM customers c "
        "WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)",
        None,
        id="not_exists_on_key_no_orders",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name FROM customers c "
        "WHERE NOT EXISTS ("
        "  SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.status = %s"
        ")",
        ("refunded",),
        id="not_exists_on_key_param",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id NOT IN (SELECT customer_id FROM orders WHERE status = 'paid')",
        None,
        id="not_in_subquery_on_key_no_nulls",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id NOT IN (SELECT customer_id FROM orders WHERE status = 'nonexistent')",
        None,
        id="not_in_empty_subquery_on_key",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id NOT IN ("
        "  SELECT CASE WHEN status = 'refunded' THEN NULL ELSE customer_id END FROM orders"
        ")",
        None,
        id="not_in_subquery_with_null_keys",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "WHERE customer_id IN ("
        "  SELECT CASE WHEN status = 'refunded' THEN NULL ELSE customer_id END FROM orders"
        ")",
        None,
        id="in_subquery_with_null_keys",
    ),
]


@pytest.mark.parametrize("sql,params", SUBLINK_KEY_CASES)
def test_in_exists_not_in_not_exists_on_key(cluster, sql, params):
    cluster.check(sql, params)


# 8. GROUP BY containing the sharding key

GROUP_BY_KEY_CASES = [
    pytest.param(
        "SELECT customer_id, count(*), sum(amount), min(amount), max(amount) "
        "FROM orders GROUP BY customer_id",
        None,
        id="group_by_key_basic_aggregates",
    ),
    pytest.param(
        "SELECT customer_id, status, count(*), sum(amount) "
        "FROM orders GROUP BY customer_id, status",
        None,
        id="group_by_key_and_extra_col",
    ),
    pytest.param(
        "SELECT customer_id, avg(amount) AS avg_amt FROM orders GROUP BY customer_id",
        None,
        id="group_by_key_with_avg",
    ),
    pytest.param(
        "SELECT customer_id, count(*) AS cnt FROM orders "
        "GROUP BY customer_id HAVING count(*) >= 3",
        None,
        id="group_by_key_with_having",
    ),
    pytest.param(
        "SELECT customer_id, count(DISTINCT status) AS statuses "
        "FROM orders GROUP BY customer_id",
        None,
        id="group_by_key_with_count_distinct",
    ),
    pytest.param(
        "SELECT c.customer_id, c.name, count(o.order_id) AS cnt, sum(o.amount) AS total "
        "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
        "GROUP BY c.customer_id, c.name",
        None,
        id="group_by_key_over_left_join",
    ),
]


@pytest.mark.parametrize("sql,params", GROUP_BY_KEY_CASES)
def test_group_by_containing_sharding_key(cluster, sql, params):
    cluster.check(sql, params)


def test_group_by_key_order_by_agg_limit(cluster):
    cluster.check(
        "SELECT customer_id, count(*) AS cnt FROM orders "
        "GROUP BY customer_id ORDER BY count(*) DESC, customer_id ASC LIMIT 20",
        ordered=True,
    )


# 9. ORDER BY ... COLLATE "C"

COLLATE_C_CASES = [
    pytest.param(
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C" ASC, customer_id ASC',
        None,
        id="order_by_text_collate_c_asc",
    ),
    pytest.param(
        'SELECT customer_id, name FROM customers '
        'ORDER BY name COLLATE "C" DESC, customer_id ASC LIMIT 30',
        None,
        id="order_by_text_collate_c_desc_limit",
    ),
    pytest.param(
        'SELECT customer_id, region FROM customers '
        'ORDER BY region COLLATE "C" ASC NULLS FIRST, customer_id ASC',
        None,
        id="order_by_nullable_text_collate_c_nulls_first",
    ),
    pytest.param(
        'SELECT customer_id, region FROM customers '
        'ORDER BY region COLLATE "C" DESC NULLS LAST, customer_id ASC LIMIT %s OFFSET %s',
        (25, 10),
        id="order_by_nullable_text_collate_c_limit_offset_params",
    ),
    pytest.param(
        'SELECT region, count(*) AS cnt FROM customers GROUP BY region '
        'ORDER BY region COLLATE "C" ASC NULLS LAST',
        None,
        id="group_by_order_by_collate_c",
    ),
]


@pytest.mark.parametrize("sql,params", COLLATE_C_CASES)
def test_order_by_collate_c(cluster, sql, params):
    cluster.check(sql, params, ordered=True)
