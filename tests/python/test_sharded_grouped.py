"""Integration tests for grouped and ungrouped aggregates on a sharded cluster."""

import asyncio
import decimal

import asyncpg
import psycopg
import pytest

from sharded import PG_HOST, PG_PORT, PROTOCOLS, SCHEMA, USER, Sharded, _answer, _same, _show, rows, running

PORT = 6575
NUMBERS_PORT = 6576

NUMBERS_SCHEMA = """
CREATE TABLE metrics (
    customer_id bigint PRIMARY KEY,
    grp text,
    s smallint,
    i integer,
    b bigint,
    f4 real,
    f8 double precision,
    num numeric(20, 4)
);
CREATE TABLE special_floats (
    customer_id bigint PRIMARY KEY,
    grp text,
    val double precision
);
CREATE TABLE special_numerics (
    customer_id bigint PRIMARY KEY,
    grp text,
    val numeric
);
"""


def _numbers_rows():
    D = decimal.Decimal
    # Spread rows across all 3 shards with groups spanning shards, NULLs,
    # negative numbers, and bigints whose sum exceeds int64::MAX (9.22e18).
    metrics = [
        (1, "a", 10, 1_500_000_000, 4_000_000_000_000_000_000, 1.5, 1.25, D("100.2500")),
        (2, "a", -5, 1_500_000_000, 4_000_000_000_000_000_000, -0.5, 2.75, D("-50.1250")),
        (3, "a", 20, 1_500_000_000, 4_000_000_000_000_000_000, 2.0, 0.5, D("25.8750")),
        (4, "b", None, None, None, None, None, None),
        (5, "b", 100, -200, -500, 3.25, -4.5, D("999999999999.9999")),
        (6, "b", -100, 200, 500, -3.25, 4.5, D("-999999999999.9999")),
        (7, None, 7, 10, 100, 0.5, 0.5, D("1.0000")),
        (8, None, 3, 20, 200, 1.5, 1.5, D("2.0000")),
        (9, "c", 30000, 1000, 1000, 10.0, 10.0, D("0.0001")),
        (10, "c", 30000, 2000, 2000, 20.0, 20.0, D("0.0002")),
    ]
    special_floats = [
        (1, "nan_grp", 1.0),
        (2, "nan_grp", float("nan")),
        (3, "nan_grp", 2.0),
        (4, "inf_grp", 1.0),
        (5, "inf_grp", float("inf")),
        (6, "inf_grp", 2.0),
        (7, "neginf_grp", float("-inf")),
        (8, "neginf_grp", 5.0),
    ]
    special_numerics = [
        (1, "nan_grp", D("1.0")),
        (2, "nan_grp", D("NaN")),
        (3, "inf_grp", D("Infinity")),
        (4, "inf_grp", D("2.0")),
        (5, "neginf_grp", D("-Infinity")),
        (6, "neginf_grp", D("3.0")),
    ]
    return {
        "metrics": (["customer_id", "grp", "s", "i", "b", "f4", "f8", "num"], metrics),
        "special_floats": (["customer_id", "grp", "val"], special_floats),
        "special_numerics": (["customer_id", "grp", "val"], special_numerics),
    }


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("sharded_grouped", port=PORT).create(SCHEMA).load(rows())
    with running(sharded) as running_cluster:
        yield running_cluster


@pytest.fixture(scope="module")
def numbers_cluster():
    sharded = Sharded("sharded_grouped_num", port=NUMBERS_PORT).create(NUMBERS_SCHEMA).load(
        _numbers_rows()
    )
    with running(sharded) as running_cluster:
        yield running_cluster


def _check_ordered_ref(cluster, sql, params=None, ref_sql=None):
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


def _check_binary(cluster, sql, params=None, ordered=False, ref_sql=None):
    with cluster.ref() as ref:
        expected = _answer(ref, ref_sql or sql, params, binary=True)
    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == "extended", binary=True)
                assert _same(got, expected, ordered), (
                    f"{protocol} binary, {run} run of: {sql}\nparams: {params}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
                )


def _check_asyncpg(cluster, sql, *args, ordered=False):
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


GROUPED_CASES = [
    pytest.param(
        "SELECT region, count(*) FROM customers GROUP BY region",
        None,
        id="group_by_region_count_star",
    ),
    pytest.param(
        "SELECT region, count(*), count(score), count(1) FROM customers GROUP BY region",
        None,
        id="count_star_vs_count_col_vs_count_1",
    ),
    pytest.param(
        "SELECT region, sum(score), min(score), max(score) FROM customers GROUP BY region",
        None,
        id="group_by_region_sum_min_max_int",
    ),
    pytest.param(
        "SELECT region, sum(balance), min(balance), max(balance) FROM customers GROUP BY region",
        None,
        id="group_by_region_sum_min_max_numeric",
    ),
    pytest.param(
        "SELECT status, count(*), sum(amount), min(amount), max(amount) FROM orders GROUP BY status",
        None,
        id="group_by_status_orders",
    ),
    pytest.param(
        "SELECT region, score, count(*), sum(balance) "
        "FROM customers GROUP BY region, score",
        None,
        id="group_by_two_columns_with_nulls",
    ),
    pytest.param(
        "SELECT region, count(*), sum(balance) "
        "FROM customers WHERE score >= %s GROUP BY region",
        (50,),
        id="group_by_with_where_param",
    ),
    pytest.param(
        "SELECT region, count(*), sum(score) "
        "FROM customers WHERE region IS NULL GROUP BY region",
        None,
        id="group_by_only_null_group",
    ),
    pytest.param(
        "SELECT region, count(*), sum(score), min(score), max(score) "
        "FROM customers WHERE score > 999999 GROUP BY region",
        None,
        id="group_by_empty_result",
    ),
    pytest.param(
        "SELECT region, min(joined), max(joined) FROM customers GROUP BY region",
        None,
        id="group_by_min_max_date",
    ),
    pytest.param(
        "SELECT status, min(placed), max(placed) FROM orders GROUP BY status",
        None,
        id="group_by_min_max_timestamptz",
    ),
]


@pytest.mark.parametrize("sql,params", GROUPED_CASES)
def test_grouped_aggregates(cluster, sql, params):
    cluster.check(sql, params)


def test_grouped_min_max_text(cluster):
    """min/max on text compared against COLLATE "C" on the reference so it is locale-independent."""
    sql = "SELECT region, min(name), max(name) FROM customers GROUP BY region"
    ref_sql = 'SELECT region, min(name COLLATE "C"), max(name COLLATE "C") FROM customers GROUP BY region'
    with cluster.ref() as ref:
        expected = _answer(ref, ref_sql, None)
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, None, protocol == "extended")
                assert _same(got, expected, ordered=False), (
                    f"{protocol} protocol, {run} run of: {sql}\n"
                    f"pgcat:     {got[0]} ({got[1]} rows) {got[2][:10]}\n"
                    f"reference: {expected[0]} ({expected[1]} rows) {expected[2][:10]}"
                )


GROUPED_ORDERED_CASES = [
    pytest.param(
        "SELECT region, count(*) AS cnt, sum(balance) AS total "
        "FROM customers GROUP BY region ORDER BY region ASC NULLS LAST",
        None,
        'SELECT region, count(*) AS cnt, sum(balance) AS total '
        'FROM customers GROUP BY region ORDER BY region COLLATE "C" ASC NULLS LAST',
        id="group_by_order_by_key_asc",
    ),
    pytest.param(
        "SELECT region, count(*) AS cnt "
        "FROM customers GROUP BY region ORDER BY region DESC NULLS FIRST LIMIT 4",
        None,
        'SELECT region, count(*) AS cnt '
        'FROM customers GROUP BY region ORDER BY region COLLATE "C" DESC NULLS FIRST LIMIT 4',
        id="group_by_order_by_key_desc_limit",
    ),
    pytest.param(
        "SELECT status, count(*) AS cnt, sum(amount) AS total "
        "FROM orders GROUP BY status ORDER BY status ASC LIMIT %s OFFSET %s",
        (2, 1),
        'SELECT status, count(*) AS cnt, sum(amount) AS total '
        'FROM orders GROUP BY status ORDER BY status COLLATE "C" ASC LIMIT %s OFFSET %s',
        id="group_by_order_by_limit_offset_params",
    ),
    pytest.param(
        "SELECT score, count(*) AS cnt "
        "FROM customers GROUP BY score ORDER BY score ASC NULLS FIRST LIMIT 15",
        None,
        None,
        id="group_by_int_order_by_limit",
    ),
]


@pytest.mark.parametrize("sql,params,ref_sql", GROUPED_ORDERED_CASES)
def test_grouped_with_order_and_limit(cluster, sql, params, ref_sql):
    _check_ordered_ref(cluster, sql, params, ref_sql=ref_sql)


UNGROUPED_CASES = [
    pytest.param(
        "SELECT count(*) FROM customers",
        None,
        id="ungrouped_count_star",
    ),
    pytest.param(
        "SELECT count(*), count(score), count(region) FROM customers",
        None,
        id="ungrouped_count_star_vs_cols",
    ),
    pytest.param(
        "SELECT sum(score), min(score), max(score) FROM customers",
        None,
        id="ungrouped_sum_min_max_int",
    ),
    pytest.param(
        "SELECT sum(balance), min(balance), max(balance) FROM customers",
        None,
        id="ungrouped_sum_min_max_numeric",
    ),
    pytest.param(
        "SELECT count(*), sum(score), min(score), max(score) "
        "FROM customers WHERE score > 999999",
        None,
        id="ungrouped_empty_result",
    ),
    pytest.param(
        "SELECT count(*), sum(amount), min(amount), max(amount) "
        "FROM orders WHERE status = %s",
        ("paid",),
        id="ungrouped_where_param",
    ),
    pytest.param(
        "SELECT min(joined), max(joined) FROM customers",
        None,
        id="ungrouped_min_max_date",
    ),
    pytest.param(
        "SELECT min(placed), max(placed) FROM orders",
        None,
        id="ungrouped_min_max_timestamptz",
    ),
]


@pytest.mark.parametrize("sql,params", UNGROUPED_CASES)
def test_ungrouped_aggregates(cluster, sql, params):
    cluster.check(sql, params)


JOIN_AGGREGATE_CASES = [
    pytest.param(
        "SELECT c.region, count(*), sum(o.amount), min(o.amount), max(o.amount) "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "GROUP BY c.region",
        None,
        id="grouped_over_inner_join",
    ),
    pytest.param(
        "SELECT c.region, count(*), count(o.order_id), sum(o.amount) "
        "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
        "GROUP BY c.region",
        None,
        id="grouped_over_left_join_count_col",
    ),
    pytest.param(
        "SELECT r.country, o.status, count(*), sum(o.amount) "
        "FROM customers c "
        "INNER JOIN orders o ON c.customer_id = o.customer_id "
        "INNER JOIN regions r ON c.region = r.region "
        "GROUP BY r.country, o.status",
        None,
        id="grouped_over_three_way_join_with_reference",
    ),
    pytest.param(
        "SELECT count(*), sum(o.amount), min(o.amount), max(o.amount) "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE o.status = %s",
        ("shipped",),
        id="ungrouped_over_inner_join",
    ),
]


@pytest.mark.parametrize("sql,params", JOIN_AGGREGATE_CASES)
def test_aggregates_over_joins(cluster, sql, params):
    cluster.check(sql, params)


NUMERIC_TYPE_CASES = [
    pytest.param(
        "SELECT grp, sum(s), min(s), max(s) FROM metrics GROUP BY grp",
        None,
        id="grouped_smallint_sum_overflow_past_i16",
    ),
    pytest.param(
        "SELECT grp, sum(i), min(i), max(i) FROM metrics GROUP BY grp",
        None,
        id="grouped_integer_sum_overflow_past_i32",
    ),
    pytest.param(
        "SELECT grp, sum(b), min(b), max(b) FROM metrics GROUP BY grp",
        None,
        id="grouped_bigint_sum_overflow_past_i64",
    ),
    pytest.param(
        "SELECT grp, sum(f4), min(f4), max(f4) FROM metrics GROUP BY grp",
        None,
        id="grouped_real_sum_min_max",
    ),
    pytest.param(
        "SELECT grp, sum(f8), min(f8), max(f8) FROM metrics GROUP BY grp",
        None,
        id="grouped_double_sum_min_max",
    ),
    pytest.param(
        "SELECT grp, sum(num), min(num), max(num) FROM metrics GROUP BY grp",
        None,
        id="grouped_numeric_sum_min_max",
    ),
    pytest.param(
        "SELECT sum(s), sum(i), sum(b), sum(num) FROM metrics",
        None,
        id="ungrouped_sum_all_numeric_types_with_bigint_overflow",
    ),
    pytest.param(
        "SELECT sum(f4), sum(f8) FROM metrics",
        None,
        id="ungrouped_sum_floats",
    ),
]


@pytest.mark.parametrize("sql,params", NUMERIC_TYPE_CASES)
def test_numeric_types_and_overflow(numbers_cluster, sql, params):
    numbers_cluster.check(sql, params)


NAN_INF_CASES = [
    pytest.param(
        "SELECT grp, sum(val) FROM special_floats WHERE grp = 'nan_grp' GROUP BY grp",
        id="grouped_sum_float_nan",
    ),
    pytest.param(
        "SELECT grp, min(val) FROM special_floats WHERE grp = 'nan_grp' GROUP BY grp",
        id="grouped_min_float_nan",
    ),
    pytest.param(
        "SELECT grp, max(val) FROM special_floats WHERE grp = 'nan_grp' GROUP BY grp",
        id="grouped_max_float_nan",
    ),
    pytest.param(
        "SELECT grp, sum(val) FROM special_floats WHERE grp = 'inf_grp' GROUP BY grp",
        id="grouped_sum_float_inf",
    ),
    pytest.param(
        "SELECT grp, min(val) FROM special_floats WHERE grp = 'neginf_grp' GROUP BY grp",
        id="grouped_min_float_neginf",
    ),
    pytest.param(
        "SELECT grp, sum(val) FROM special_numerics WHERE grp = 'nan_grp' GROUP BY grp",
        id="grouped_sum_numeric_nan",
    ),
    pytest.param(
        "SELECT grp, max(val) FROM special_numerics WHERE grp = 'inf_grp' GROUP BY grp",
        id="grouped_max_numeric_inf",
    ),
]


@pytest.mark.parametrize("sql", NAN_INF_CASES)
def test_grouped_nan_and_infinity(numbers_cluster, sql):
    """Postgres sums and compares NaN and the infinities, and never fails them."""
    numbers_cluster.check(sql)


REWORKED_FEATURE_CASES = [
    pytest.param(
        "SELECT region, avg(balance) AS avg_bal FROM customers GROUP BY region",
        False,
        None,
        id="grouped_avg",
    ),
    pytest.param(
        "SELECT region, count(*) AS cnt FROM customers GROUP BY region HAVING count(*) > 35",
        False,
        None,
        id="grouped_having",
    ),
    pytest.param(
        "SELECT DISTINCT region FROM customers",
        False,
        None,
        id="select_distinct",
    ),
    pytest.param(
        "SELECT region, count(DISTINCT score) AS distinct_scores FROM customers GROUP BY region",
        False,
        None,
        id="grouped_count_distinct",
    ),
    pytest.param(
        "SELECT region, count(*) AS cnt FROM customers GROUP BY region "
        "ORDER BY count(*) DESC, region ASC NULLS LAST",
        True,
        'SELECT region, count(*) AS cnt FROM customers GROUP BY region '
        'ORDER BY count(*) DESC, region COLLATE "C" ASC NULLS LAST',
        id="grouped_order_by_aggregate",
    ),
]


@pytest.mark.parametrize("sql,ordered,ref_sql", REWORKED_FEATURE_CASES)
def test_avg_having_distinct_and_order_by_agg(cluster, sql, ordered, ref_sql):
    if ordered:
        _check_ordered_ref(cluster, sql, ref_sql=ref_sql)
    else:
        cluster.check(sql, ordered=False)


BINARY_GROUPED_CASES = [
    pytest.param(
        "SELECT region, count(*), sum(score), min(balance), max(balance) "
        "FROM customers GROUP BY region",
        None,
        False,
        None,
        id="binary_grouped_aggregates",
    ),
    pytest.param(
        "SELECT count(*), count(score), sum(balance) FROM customers WHERE score >= %s",
        (50,),
        False,
        None,
        id="binary_ungrouped_aggregates",
    ),
    pytest.param(
        "SELECT status, count(*) AS cnt, sum(amount) AS total "
        "FROM orders GROUP BY status ORDER BY status ASC",
        None,
        True,
        'SELECT status, count(*) AS cnt, sum(amount) AS total '
        'FROM orders GROUP BY status ORDER BY status COLLATE "C" ASC',
        id="binary_grouped_ordered",
    ),
]


@pytest.mark.parametrize("sql,params,ordered,ref_sql", BINARY_GROUPED_CASES)
def test_grouped_binary_protocol(cluster, sql, params, ordered, ref_sql):
    _check_binary(cluster, sql, params, ordered=ordered, ref_sql=ref_sql)


ASYNCPG_GROUPED_CASES = [
    pytest.param(
        "SELECT region, count(*), sum(score), sum(balance) FROM customers GROUP BY region",
        (),
        False,
        id="asyncpg_grouped_aggregates",
    ),
    pytest.param(
        "SELECT count(*), sum(amount) FROM orders WHERE status = $1",
        ("paid",),
        False,
        id="asyncpg_ungrouped_with_param",
    ),
    pytest.param(
        "SELECT c.region, count(*), sum(o.amount) "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "GROUP BY c.region",
        (),
        False,
        id="asyncpg_grouped_over_join",
    ),
]


@pytest.mark.parametrize("sql,args,ordered", ASYNCPG_GROUPED_CASES)
def test_grouped_asyncpg(cluster, sql, args, ordered):
    _check_asyncpg(cluster, sql, *args, ordered=ordered)


@pytest.mark.parametrize(
    "sql",
    [
        # Each shard's groups are distinct, but not of each other's.
        "SELECT DISTINCT region FROM customers GROUP BY customer_id, region",
        "SELECT DISTINCT count(*) FROM orders GROUP BY customer_id",
        "SELECT DISTINCT ON (region) region, customer_id FROM customers "
        "GROUP BY customer_id, region ORDER BY region, customer_id",
        "SELECT DISTINCT customer_id, region FROM customers GROUP BY customer_id, region",
    ],
)
def test_a_distinct_of_groups_of_the_key_is_the_references(cluster, sql):
    cluster.check(sql)


@pytest.mark.parametrize(
    "sql",
    [
        # As in ORDER BY, the name is the output column's: not the key's.
        "SELECT DISTINCT ON (customer_id) region AS customer_id FROM customers",
        "SELECT DISTINCT ON (customer_id) score AS customer_id FROM customers",
        "SELECT DISTINCT ON (customer_id) status AS customer_id FROM orders",
        "SELECT DISTINCT ON (customer_id) region AS customer_id FROM customers ORDER BY customer_id",
        "SELECT DISTINCT ON (customer_id) customer_id AS customer_id, region FROM customers",
        # A star of what isn't a sharded table names columns of its own.
        "SELECT DISTINCT ON (customer_id) r.* FROM orders o "
        "LEFT JOIN (SELECT region AS customer_id FROM regions) r ON true",
    ],
)
def test_distinct_on_an_output_columns_name_is_the_references(cluster, sql):
    cluster.check(sql)


def test_distinct_on_a_lateral_columns_name_is_refused(cluster):
    """Not run whole: DataFusion can't run it either."""
    sql = "SELECT DISTINCT ON (customer_id) s.* FROM orders o, LATERAL (SELECT o.status AS customer_id) s"
    with cluster.connect() as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            conn.execute(sql).fetchall()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT region FROM customers INTERSECT ALL SELECT region FROM customers WHERE score > 50",
        "SELECT region FROM customers EXCEPT ALL SELECT region FROM customers WHERE score > 50",
        "SELECT region FROM customers EXCEPT ALL SELECT region FROM regions",
        "SELECT count(*) FROM (SELECT status FROM orders INTERSECT ALL SELECT status FROM orders) s",
    ],
)
@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_an_intersect_all_or_except_all_across_shards_is_refused(cluster, sql, protocol):
    """Merged, they kept every row of a value or none of it."""
    with cluster.connect(protocol) as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported) as error:
            _answer(conn, sql, None, protocol == "extended")
        assert "INTERSECT ALL and EXCEPT ALL can't be merged across shards" in str(error.value)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT region FROM customers INTERSECT SELECT region FROM customers WHERE score > 50",
        "SELECT region FROM customers EXCEPT SELECT region FROM customers WHERE score > 50",
        "SELECT region FROM customers UNION ALL SELECT region FROM customers WHERE score > 50",
    ],
)
def test_other_set_operations_across_shards_are_the_references(cluster, sql):
    cluster.check(sql)
