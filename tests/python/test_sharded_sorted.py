"""Integration tests for sorted merge (`ORDER BY`, `LIMIT`, `OFFSET`) on a sharded cluster."""

import asyncio
import datetime
import decimal
from collections import Counter

import asyncpg
import pytest

from sharded import PG_HOST, PG_PORT, PROTOCOLS, SCHEMA, USER, Sharded, _answer, _same, _show, rows, running

PORT = 6571
EDGE_PORT = 6572
BIG_PORT = 6573

EDGE_SCHEMA = """
CREATE TABLE items (
    customer_id bigint PRIMARY KEY,
    flag boolean,
    s smallint,
    i integer,
    b bigint,
    r real,
    d double precision,
    num numeric,
    dt date,
    ts timestamp,
    tstz timestamptz,
    txt text
);
"""


def _edge_rows():
    D = decimal.Decimal
    # 12 rows spread across the 3 shards with edge values for every supported type.
    data = [
        (1, False, -32768, -2147483648, -9223372036854775808, float("-inf"), float("-inf"), D("-1000000000000000000000000000000"), datetime.date(1, 1, 1), datetime.datetime(1969, 12, 31, 23, 59, 59, 999999), datetime.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=datetime.timezone.utc), ""),
        (2, True, -1, -1, -1, -1e10, -1e100, D("-0.5"), datetime.date(1970, 1, 1), datetime.datetime(1970, 1, 1, 0, 0, 0), datetime.datetime(1970, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc), " "),
        (3, None, 0, 0, 0, -0.5, -0.5, D("0"), datetime.date(1999, 12, 31), datetime.datetime(1999, 12, 31, 23, 59, 59, 500000), datetime.datetime(1999, 12, 31, 23, 59, 59, 500000, tzinfo=datetime.timezone.utc), "A"),
        (4, False, 1, 1, 1, 0.0, 0.0, D("0.0000000001"), datetime.date(2000, 1, 1), datetime.datetime(2000, 1, 1, 0, 0, 0), datetime.datetime(2000, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc), "B"),
        (5, True, 32767, 2147483647, 9223372036854775807, 0.5, 0.5, D("1.5"), datetime.date(2024, 6, 15), datetime.datetime(2024, 6, 15, 12, 30, 0, 1), datetime.datetime(2024, 6, 15, 12, 30, 0, 1, tzinfo=datetime.timezone.utc), "Zürich"),
        (6, False, None, None, None, 1e10, 1e100, D("1.50"), datetime.date(9999, 12, 31), datetime.datetime(2099, 12, 31, 23, 59, 59), datetime.datetime(2099, 12, 31, 23, 59, 59, tzinfo=datetime.timezone.utc), "a"),
        (7, True, -100, -100000, -100000000000, float("inf"), float("inf"), D("1000000000000000000000000000000"), None, None, None, "z"),
        (8, None, 100, 100000, 100000000000, float("nan"), float("nan"), D("NaN"), datetime.date(2024, 6, 15), datetime.datetime(2024, 6, 15, 12, 30, 0, 1), datetime.datetime(2024, 6, 15, 12, 30, 0, 1, tzinfo=datetime.timezone.utc), "é"),
        (9, True, 0, 0, 0, None, None, D("Infinity"), datetime.date(2000, 1, 1), datetime.datetime(2000, 1, 1, 0, 0, 0), datetime.datetime(2000, 1, 1, 2, 0, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=2))), None),
        (10, False, -1, -1, -1, -0.0, -0.0, D("-Infinity"), datetime.date(2020, 2, 29), datetime.datetime(2020, 2, 29, 0, 0, 0), datetime.datetime(2020, 2, 29, 0, 0, 0, tzinfo=datetime.timezone.utc), "~"),
        (11, True, 42, 42, 42, float("nan"), float("nan"), D("NaN"), datetime.date(2024, 1, 1), datetime.datetime(2024, 1, 1, 0, 0, 0), datetime.datetime(2024, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc), "AA"),
        (12, False, -42, -42, -42, 1e-20, 1e-200, None, datetime.date(1900, 1, 1), datetime.datetime(1900, 1, 1, 0, 0, 0), datetime.datetime(1900, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc), "aa"),
    ]
    return {
        "items": (
            ["customer_id", "flag", "s", "i", "b", "r", "d", "num", "dt", "ts", "tstz", "txt"],
            data,
        )
    }


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("sharded_sorted", port=PORT).create(SCHEMA).load(rows())
    with running(sharded) as running_cluster:
        yield running_cluster


@pytest.fixture(scope="module")
def edge_cluster():
    sharded = Sharded("sharded_sorted_edge", port=EDGE_PORT).create(EDGE_SCHEMA).load(_edge_rows())
    with running(sharded) as running_cluster:
        yield running_cluster


@pytest.fixture(scope="module")
def big_cluster():
    sharded = Sharded("sharded_sorted_big", port=BIG_PORT).create(SCHEMA).load(rows(customers=5000))
    with running(sharded) as running_cluster:
        yield running_cluster


def _check_ordered(cluster, sql, params=None, ref_sql=None, protocols=PROTOCOLS):
    """Compare `sql` on pgcat against `ref_sql` (default `sql`) on the reference,
    preserving order and handling NaN values without loosening type checks."""
    with cluster.ref() as ref:
        expected = _answer(ref, ref_sql or sql, params)
    for protocol in protocols:
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == "extended")
                assert _same(got, expected, ordered=True), (
                    f"{protocol} protocol, {run} run of: {sql}\nparams: {params}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
                )
    return expected[2]


def _check_binary_ordered(cluster, sql, params=None, ref_sql=None):
    with cluster.ref() as ref:
        expected = _answer(ref, ref_sql or sql, params, binary=True)
    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == "extended", binary=True)
                assert _same(got, expected, ordered=True), (
                    f"{protocol} binary, {run} run of: {sql}\nparams: {params}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
                )


def _check_asyncpg_ordered(cluster, sql, *args, ref_sql=None):
    async def run():
        ref = await asyncpg.connect(
            host=PG_HOST, port=PG_PORT, user=USER, password=USER, database=cluster.ref_db
        )
        pgcat = await asyncpg.connect(
            host=PG_HOST, port=cluster.port, user=USER, password=USER, database=cluster.name
        )
        try:
            ref_stmt = await ref.prepare(ref_sql or sql)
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
                assert _same(got, expected, ordered=True), (
                    f"asyncpg, {attempt} run of: {sql}\nargs: {args}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
                )
        finally:
            await ref.close()
            await pgcat.close()

    asyncio.run(run())


SORTED_CASES = [
    pytest.param(
        "SELECT customer_id, name FROM customers ORDER BY customer_id ASC",
        None,
        None,
        id="single_col_bigint_asc",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers ORDER BY customer_id DESC",
        None,
        None,
        id="single_col_bigint_desc",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers ORDER BY score ASC, customer_id ASC",
        None,
        None,
        id="int_asc_with_tiebreaker",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers ORDER BY score DESC, customer_id DESC",
        None,
        None,
        id="int_desc_with_tiebreaker",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers ORDER BY score ASC NULLS FIRST, customer_id ASC",
        None,
        None,
        id="nulls_first_asc",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers ORDER BY score ASC NULLS LAST, customer_id ASC",
        None,
        None,
        id="nulls_last_asc",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers ORDER BY score DESC NULLS FIRST, customer_id ASC",
        None,
        None,
        id="nulls_first_desc",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers ORDER BY score DESC NULLS LAST, customer_id ASC",
        None,
        None,
        id="nulls_last_desc",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers ORDER BY name ASC, customer_id ASC",
        None,
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C" ASC, customer_id ASC',
        id="text_asc_c_collation",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers ORDER BY name DESC, customer_id ASC",
        None,
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C" DESC, customer_id ASC',
        id="text_desc_c_collation",
    ),
    pytest.param(
        "SELECT customer_id, region FROM customers "
        "ORDER BY region ASC NULLS FIRST, customer_id ASC",
        None,
        'SELECT customer_id, region FROM customers '
        'ORDER BY region COLLATE "C" ASC NULLS FIRST, customer_id ASC',
        id="text_nullable_nulls_first",
    ),
    pytest.param(
        "SELECT customer_id, region FROM customers "
        "ORDER BY region DESC NULLS LAST, customer_id ASC",
        None,
        'SELECT customer_id, region FROM customers '
        'ORDER BY region COLLATE "C" DESC NULLS LAST, customer_id ASC',
        id="text_nullable_nulls_last",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance ASC, customer_id ASC",
        None,
        None,
        id="numeric_asc",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC",
        None,
        None,
        id="numeric_desc",
    ),
    pytest.param(
        "SELECT customer_id, joined FROM customers ORDER BY joined ASC, customer_id ASC",
        None,
        None,
        id="date_asc",
    ),
    pytest.param(
        "SELECT customer_id, joined FROM customers ORDER BY joined DESC, customer_id ASC",
        None,
        None,
        id="date_desc",
    ),
    pytest.param(
        "SELECT order_id, customer_id, placed FROM orders ORDER BY placed ASC, order_id ASC",
        None,
        None,
        id="timestamptz_asc",
    ),
    pytest.param(
        "SELECT order_id, customer_id, placed FROM orders ORDER BY placed DESC, order_id ASC",
        None,
        None,
        id="timestamptz_desc",
    ),
    pytest.param(
        "SELECT customer_id, region, score, balance FROM customers "
        "ORDER BY region ASC NULLS LAST, score DESC NULLS FIRST, balance ASC, customer_id ASC",
        None,
        'SELECT customer_id, region, score, balance FROM customers '
        'ORDER BY region COLLATE "C" ASC NULLS LAST, score DESC NULLS FIRST, balance ASC, customer_id ASC',
        id="multi_col_mixed_directions_and_nulls",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers ORDER BY 2 DESC NULLS LAST, 1 ASC",
        None,
        None,
        id="order_by_ordinal",
    ),
    pytest.param(
        "SELECT customer_id AS cid, score AS s FROM customers ORDER BY s DESC NULLS LAST, cid ASC",
        None,
        None,
        id="order_by_alias",
    ),
    pytest.param(
        "SELECT name FROM customers ORDER BY score DESC NULLS LAST, customer_id ASC",
        None,
        None,
        id="order_by_column_not_in_select",
    ),
    pytest.param(
        "SELECT c.customer_id, o.order_id, o.amount, o.placed "
        "FROM customers c INNER JOIN orders o ON c.customer_id = o.customer_id "
        "WHERE o.status = %s "
        "ORDER BY o.placed DESC, o.order_id ASC LIMIT 30",
        ("paid",),
        None,
        id="order_by_over_colocated_join",
    ),
    pytest.param(
        "SELECT customer_id, score FROM customers WHERE score > 999999 ORDER BY customer_id ASC",
        None,
        None,
        id="empty_result_ordered",
    ),
]


@pytest.mark.parametrize("sql,params,ref_sql", SORTED_CASES)
def test_sorted_merge(cluster, sql, params, ref_sql):
    _check_ordered(cluster, sql, params, ref_sql=ref_sql)


LIMIT_OFFSET_CASES = [
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 10",
        None,
        id="limit_10",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 1",
        None,
        id="limit_1",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 0",
        None,
        id="limit_0",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 5000",
        None,
        id="limit_past_end",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC OFFSET 0",
        None,
        id="offset_0",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC OFFSET 25",
        None,
        id="offset_25",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC OFFSET 1000",
        None,
        id="offset_past_end",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 20 OFFSET 15",
        None,
        id="limit_20_offset_15",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 20 OFFSET 295",
        None,
        id="limit_straddling_end",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 0 OFFSET 10",
        None,
        id="limit_0_with_offset",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT 10 OFFSET 1000",
        None,
        id="limit_with_offset_past_end",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT %s",
        (12,),
        id="limit_param",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC OFFSET %s",
        (280,),
        id="offset_param",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT %s OFFSET %s",
        (15, 25),
        id="limit_and_offset_params",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT %s OFFSET %s",
        (0, 10),
        id="limit_zero_param",
    ),
    pytest.param(
        "SELECT customer_id, balance FROM customers ORDER BY balance DESC, customer_id ASC LIMIT %s OFFSET %s",
        (10, 500),
        id="offset_past_end_param",
    ),
]


@pytest.mark.parametrize("sql,params", LIMIT_OFFSET_CASES)
def test_limit_and_offset(cluster, sql, params):
    cluster.check(sql, params, ordered=True)


def test_ties_without_tiebreaker(cluster):
    """When ORDER BY has ties, rows come back in valid sort order with the same multiset as reference."""
    sql = "SELECT score, customer_id FROM customers WHERE score IS NOT NULL ORDER BY score ASC"
    with cluster.ref() as ref:
        expected = _answer(ref, sql, None)[2]
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            got = _answer(conn, sql, None, protocol == "extended")[2]
            assert Counter(got) == Counter(expected), f"{protocol}: row multiset mismatch"
            scores = [row[0] for row in got]
            assert scores == sorted(scores), f"{protocol}: scores out of order"


ORDER_BY_EXPRESSION_CASES = [
    pytest.param(
        "SELECT customer_id, score FROM customers WHERE score IS NOT NULL "
        "ORDER BY score + 10 DESC, customer_id ASC LIMIT 20",
        None,
        id="order_by_arithmetic_expr",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers "
        "ORDER BY lower(name), customer_id ASC LIMIT 20",
        'SELECT customer_id, name FROM customers '
        'ORDER BY lower(name) COLLATE "C", customer_id ASC LIMIT 20',
        id="order_by_function_expr",
    ),
]


@pytest.mark.parametrize("sql,ref_sql", ORDER_BY_EXPRESSION_CASES)
def test_order_by_expression(cluster, sql, ref_sql):
    _check_ordered(cluster, sql, ref_sql=ref_sql)


EDGE_TYPE_CASES = [
    pytest.param(
        "SELECT customer_id, flag FROM items ORDER BY flag ASC NULLS FIRST, customer_id ASC",
        None,
        id="edge_bool_asc_nulls_first",
    ),
    pytest.param(
        "SELECT customer_id, flag FROM items ORDER BY flag DESC NULLS LAST, customer_id ASC",
        None,
        id="edge_bool_desc_nulls_last",
    ),
    pytest.param(
        "SELECT customer_id, s FROM items ORDER BY s ASC, customer_id ASC",
        None,
        id="edge_smallint_asc",
    ),
    pytest.param(
        "SELECT customer_id, i FROM items ORDER BY i DESC NULLS LAST, customer_id ASC",
        None,
        id="edge_integer_desc",
    ),
    pytest.param(
        "SELECT customer_id, b FROM items ORDER BY b ASC NULLS FIRST, customer_id ASC",
        None,
        id="edge_bigint_asc",
    ),
    pytest.param(
        "SELECT customer_id, r FROM items ORDER BY r ASC, customer_id ASC",
        None,
        id="edge_real_with_inf_nan_asc",
    ),
    pytest.param(
        "SELECT customer_id, r FROM items ORDER BY r DESC NULLS LAST, customer_id ASC",
        None,
        id="edge_real_with_inf_nan_desc",
    ),
    pytest.param(
        "SELECT customer_id, d FROM items ORDER BY d ASC, customer_id ASC",
        None,
        id="edge_double_with_inf_nan_asc",
    ),
    pytest.param(
        "SELECT customer_id, num FROM items ORDER BY num ASC, customer_id ASC",
        None,
        id="edge_numeric_with_inf_nan_asc",
    ),
    pytest.param(
        "SELECT customer_id, num FROM items ORDER BY num DESC NULLS LAST, customer_id ASC",
        None,
        id="edge_numeric_with_inf_nan_desc",
    ),
    pytest.param(
        "SELECT customer_id, dt FROM items ORDER BY dt ASC NULLS FIRST, customer_id ASC",
        None,
        id="edge_date_asc",
    ),
    pytest.param(
        "SELECT customer_id, ts FROM items ORDER BY ts DESC NULLS LAST, customer_id ASC",
        None,
        id="edge_timestamp_desc",
    ),
    pytest.param(
        "SELECT customer_id, tstz FROM items ORDER BY tstz ASC, customer_id ASC",
        None,
        id="edge_timestamptz_asc",
    ),
    pytest.param(
        "SELECT customer_id, txt FROM items ORDER BY txt ASC NULLS FIRST, customer_id ASC",
        'SELECT customer_id, txt FROM items ORDER BY txt COLLATE "C" ASC NULLS FIRST, customer_id ASC',
        id="edge_text_asc",
    ),
]


@pytest.mark.parametrize("sql,ref_sql", EDGE_TYPE_CASES)
def test_edge_value_types(edge_cluster, sql, ref_sql):
    _check_ordered(edge_cluster, sql, ref_sql=ref_sql)


def test_infinity_date_and_timestamp_sorted():
    """Date and timestamptz infinity/-infinity sort and deduplicate correctly
    across shards, while shapes that still fall back to DataFusion refuse
    infinity dates with SQLSTATE 0A000 (CONFIG.md).

    Updated from checking 0A000 on `SELECT DISTINCT dt FROM events`: pgcat now
    merges DISTINCT directly instead of routing it to DataFusion, so we compare
    `DISTINCT dt::text` / `DISTINCT tstz::text` against the reference (casting
    to text because psycopg cannot decode Postgres +/-infinity into Python
    date/datetime) and keep the 0A000 check on a window query that still goes
    to DataFusion.
    """
    import psycopg

    schema = """
    CREATE TABLE events (
        customer_id bigint PRIMARY KEY,
        dt date,
        tstz timestamptz
    );
    """
    sharded = Sharded("sharded_sorted_inf", port=6574).create(schema)
    inf_rows = [
        (1, "-infinity", "-infinity"),
        (2, "2024-01-01", "2024-01-01 00:00:00+00"),
        (3, "infinity", "infinity"),
        (4, "1970-01-01", "1970-01-01 00:00:00+00"),
        (5, None, None),
        (6, "infinity", "-infinity"),
    ]
    sharded.load({"events": (["customer_id", "dt", "tstz"], inf_rows)})
    with running(sharded) as cluster:
        _check_ordered(
            cluster,
            "SELECT customer_id, dt::text AS dt_text, tstz::text AS tstz_text "
            "FROM events ORDER BY dt ASC, customer_id ASC",
        )
        _check_ordered(
            cluster,
            "SELECT customer_id, dt::text AS dt_text, tstz::text AS tstz_text "
            "FROM events ORDER BY tstz DESC NULLS LAST, customer_id ASC",
        )
        cluster.check("SELECT DISTINCT dt::text AS dt_text FROM events")
        cluster.check("SELECT DISTINCT tstz::text AS tstz_text FROM events")
        # DataFusion fallback still refuses infinity date with SQLSTATE 0A000.
        for protocol in PROTOCOLS:
            with cluster.connect(protocol) as conn:
                with pytest.raises(psycopg.errors.FeatureNotSupported) as exc:
                    conn.execute(
                        "SELECT customer_id, dt, row_number() OVER (ORDER BY customer_id) "
                        "FROM events"
                    ).fetchall()
                assert exc.value.sqlstate == "0A000"


def test_order_by_column_with_unaliased_cast_in_select(cluster):
    """Unaliased cast in SELECT list with ORDER BY on the same column name."""
    _check_ordered(
        cluster,
        "SELECT customer_id, joined::text FROM customers ORDER BY joined ASC, customer_id ASC LIMIT 20",
    )


def test_big_result_sorted(big_cluster):
    big_cluster.check(
        "SELECT customer_id, score, balance FROM customers "
        "ORDER BY score DESC NULLS LAST, customer_id ASC",
        ordered=True,
    )
    big_cluster.check(
        "SELECT customer_id, score FROM customers "
        "ORDER BY score ASC NULLS FIRST, customer_id ASC LIMIT 50 OFFSET 4900",
        ordered=True,
    )
    big_cluster.check(
        "SELECT order_id, customer_id, placed FROM orders "
        "ORDER BY placed DESC, order_id ASC",
        ordered=True,
    )


BINARY_SORTED_CASES = [
    pytest.param(
        "SELECT customer_id, name, score, balance, joined FROM customers "
        "ORDER BY score DESC NULLS LAST, customer_id ASC LIMIT %s OFFSET %s",
        (25, 10),
        None,
        id="binary_multi_col_limit_offset",
    ),
    pytest.param(
        "SELECT order_id, customer_id, amount, placed FROM orders "
        "ORDER BY placed ASC, order_id ASC LIMIT 40",
        None,
        None,
        id="binary_timestamptz_sorted",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers ORDER BY name ASC, customer_id ASC LIMIT 30",
        None,
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C" ASC, customer_id ASC LIMIT 30',
        id="binary_text_sorted",
    ),
]


@pytest.mark.parametrize("sql,params,ref_sql", BINARY_SORTED_CASES)
def test_sorted_binary_protocol(cluster, sql, params, ref_sql):
    _check_binary_ordered(cluster, sql, params, ref_sql=ref_sql)


def test_edge_types_binary_protocol(edge_cluster):
    _check_binary_ordered(
        edge_cluster,
        "SELECT customer_id, flag, s, i, b, r, d, num, dt, ts, tstz, txt "
        "FROM items ORDER BY num ASC, customer_id ASC",
    )


ASYNCPG_SORTED_CASES = [
    pytest.param(
        "SELECT customer_id, score, balance FROM customers "
        "ORDER BY score DESC NULLS LAST, customer_id ASC LIMIT $1 OFFSET $2",
        (20, 15),
        None,
        id="asyncpg_limit_offset_params",
    ),
    pytest.param(
        "SELECT order_id, customer_id, placed FROM orders "
        "ORDER BY placed DESC, order_id ASC LIMIT 30",
        (),
        None,
        id="asyncpg_timestamptz_sorted",
    ),
    pytest.param(
        "SELECT customer_id, name FROM customers ORDER BY name ASC, customer_id ASC LIMIT 20",
        (),
        'SELECT customer_id, name FROM customers ORDER BY name COLLATE "C" ASC, customer_id ASC LIMIT 20',
        id="asyncpg_text_sorted",
    ),
]


@pytest.mark.parametrize("sql,args,ref_sql", ASYNCPG_SORTED_CASES)
def test_sorted_asyncpg(cluster, sql, args, ref_sql):
    _check_asyncpg_ordered(cluster, sql, *args, ref_sql=ref_sql)
