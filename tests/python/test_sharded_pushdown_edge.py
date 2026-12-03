"""Adversarial reference-checked tests for the sharded merge paths:
avg, HAVING, top-N, DISTINCT, ORDER BY expressions, shard skew (empty on one
or two shards), duplicate column names, 0-row results, LIMIT 0, huge OFFSET,
parameters in every position, binary result format, int2/int4/float4/numeric
with scale, and multibyte UTF-8 text with COLLATE "C".
"""

from decimal import Decimal

import pytest

from sharded import PIPELINED, SHARDS, Sharded, _answer, _same, _show, running


SCHEMA = """
CREATE TABLE metrics (
    customer_id bigint PRIMARY KEY,
    grp text,
    i2 smallint,
    i4 integer,
    f4 real,
    num numeric(12, 4),
    num_var numeric,
    label text
);

CREATE TABLE one_empty_shard (
    customer_id bigint PRIMARY KEY,
    grp text,
    i4 integer,
    num numeric(10, 2)
);

CREATE TABLE single_shard_only (
    customer_id bigint PRIMARY KEY,
    grp text,
    i4 integer,
    num numeric(10, 2)
);

CREATE TABLE empty_tbl (
    customer_id bigint PRIMARY KEY,
    grp text,
    i4 integer,
    num numeric(10, 2)
);
"""

GROUPS = [
    "Zürich",
    "München",
    "東京",
    "café",
    "naïve",
    "αβγ",
    "Alpha",
    "alpha",
    "",
    None,
    "all_null",
]

LABELS = [
    "Zürich-01",
    "zürich-01",
    "München-straße",
    "東京-タワー",
    "café-crème",
    "naïve-résumé",
    "αβγ-δεζ",
    "Alpha",
    "alpha",
    "",
    None,
    "🚀-rocket",
]

NUM_VAR_VALUES = [
    Decimal("1"),
    Decimal("1.5"),
    Decimal("1.2500"),
    Decimal("-0.000001"),
    Decimal("100.00"),
    Decimal("0"),
    None,
]


def _build_metrics_rows():
    rows = []
    for cid in range(1, 121):
        grp = GROUPS[(cid - 1) % len(GROUPS)]
        label = LABELS[(cid * 3) % len(LABELS)]
        if grp == "all_null":
            rows.append((cid, grp, None, None, None, None, None, label))
            continue
        i2 = None if cid % 7 == 0 else ((cid % 11) - 5) * 10
        i4 = None if cid % 5 == 0 else ((cid % 13) - 6) * 100
        f4 = None if cid % 6 == 0 else float(((cid % 9) - 4) * 1.25)
        num = None if cid % 8 == 0 else Decimal(f"{((cid % 15) - 7) * 3}.{(cid * 125) % 10000:04d}")
        num_var = NUM_VAR_VALUES[cid % len(NUM_VAR_VALUES)]
        rows.append((cid, grp, i2, i4, f4, num, num_var, label))
    return rows


def _check_binary(cluster, sql, params=None, ordered=False, ref_sql=None):
    with cluster.ref() as ref:
        expected = _answer(ref, ref_sql or sql, params, binary=True)
    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == PIPELINED, binary=True)
                assert _same(got, expected, ordered), (
                    f"{protocol} binary, {run} run of: {sql}\n"
                    f"params: {params!r}\n"
                    f"pgcat:     {_show(got)}\n"
                    f"reference: {_show(expected)}"
                )


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("sharded_pushdown_edge", port=6579).create(SCHEMA)

    # Determine actual shard placement for candidate keys so shard skew is exact.
    with sharded.ref() as ref:
        shard_of = sharded._shards_of(ref, "one_empty_shard", set(range(1, 200)))

    s0_keys = [k for k in range(1, 200) if shard_of[k] == 0][:20]
    s1_keys = [k for k in range(1, 200) if shard_of[k] == 1][:20]
    assert len(s0_keys) == 20 and len(s1_keys) == 20

    skew_groups = ["Zürich", "東京", "alpha", None]
    one_empty_rows = [
        (
            k,
            skew_groups[idx % len(skew_groups)],
            None if idx % 5 == 0 else (idx - 10) * 7,
            None if idx % 4 == 0 else Decimal(f"{(idx - 12) * 2}.{(idx * 25) % 100:02d}"),
        )
        for idx, k in enumerate(s0_keys + s1_keys)
    ]
    single_shard_rows = [
        (
            k,
            skew_groups[idx % len(skew_groups)],
            None if idx % 4 == 0 else (idx - 8) * 5,
            None if idx % 3 == 0 else Decimal(f"{(idx - 5) * 3}.{(idx * 50) % 100:02d}"),
        )
        for idx, k in enumerate(s0_keys)
    ]

    sharded.load(
        {
            "metrics": (
                ["customer_id", "grp", "i2", "i4", "f4", "num", "num_var", "label"],
                _build_metrics_rows(),
            ),
            "one_empty_shard": (["customer_id", "grp", "i4", "num"], one_empty_rows),
            "single_shard_only": (["customer_id", "grp", "i4", "num"], single_shard_rows),
        }
    )

    # Verify shard placement matches intent.
    counts_one_empty = []
    counts_single = []
    for s in range(SHARDS):
        with sharded.shard(s) as conn:
            counts_one_empty.append(conn.execute("SELECT count(*) FROM one_empty_shard").fetchone()[0])
            counts_single.append(conn.execute("SELECT count(*) FROM single_shard_only").fetchone()[0])
    assert counts_one_empty == [20, 20, 0], f"unexpected one_empty_shard split: {counts_one_empty}"
    assert counts_single == [20, 0, 0], f"unexpected single_shard_only split: {counts_single}"

    with running(sharded) as c:
        yield c


# ---------------------------------------------------------------------------
# 1. avg and HAVING mixed with NULLs and int2/int4/float4/numeric with scale
# ---------------------------------------------------------------------------

AVG_AND_HAVING_CASES = [
    pytest.param(
        "SELECT avg(i2) AS a_i2, avg(i4) AS a_i4, avg(f4) AS a_f4, "
        "avg(num) AS a_num FROM metrics",
        None,
        False,
        id="ungrouped_avg_fixed_numeric_types",
    ),
    pytest.param(
        "SELECT avg(i2) AS a_i2, avg(i4) AS a_i4, avg(f4) AS a_f4, "
        "avg(num) AS a_num, avg(num_var) AS a_nv FROM metrics",
        None,
        False,
        id="ungrouped_avg_all_numeric_types",
    ),
    pytest.param(
        "SELECT avg(i2) AS a_i2, avg(i4) AS a_i4, avg(f4) AS a_f4, "
        "avg(num) AS a_num FROM metrics WHERE grp = 'all_null'",
        None,
        False,
        id="ungrouped_avg_all_null_values",
    ),
    pytest.param(
        "SELECT grp, avg(i2) AS a_i2, avg(i4) AS a_i4, avg(f4) AS a_f4, "
        "avg(num) AS a_num FROM metrics GROUP BY grp",
        None,
        False,
        id="grouped_avg_fixed_numeric_types_with_nulls",
    ),
    pytest.param(
        "SELECT grp, avg(i2) AS a_i2, avg(i4) AS a_i4, avg(f4) AS a_f4, "
        "avg(num) AS a_num, avg(num_var) AS a_nv FROM metrics GROUP BY grp",
        None,
        False,
        id="grouped_avg_all_numeric_types_with_nulls",
    ),
    pytest.param(
        "SELECT grp, avg(i4) AS a_i4, count(i4) AS c_i4 FROM metrics "
        "GROUP BY grp HAVING avg(i4) > 0",
        None,
        False,
        id="having_avg_int4_gt_zero",
    ),
    pytest.param(
        "SELECT grp, avg(num) AS a_num FROM metrics "
        "GROUP BY grp HAVING avg(num) IS NULL",
        None,
        False,
        id="having_avg_is_null",
    ),
    pytest.param(
        "SELECT grp, avg(num) AS a_num FROM metrics "
        "GROUP BY grp HAVING avg(num) > 0 OR avg(num) IS NULL",
        None,
        False,
        id="having_avg_or_is_null",
    ),
    pytest.param(
        "SELECT grp, avg(f4) AS a_f4, count(i2) AS c_i2 FROM metrics "
        "GROUP BY grp HAVING count(i2) >= 5 AND avg(f4) < 10",
        None,
        False,
        id="having_count_and_avg_float4",
    ),
    pytest.param(
        "SELECT grp, count(*) AS cnt FROM metrics "
        "GROUP BY grp HAVING avg(i2) >= -50",
        None,
        False,
        id="having_avg_not_in_select",
    ),
    pytest.param(
        "SELECT grp, avg(i2) AS a_i2, sum(i4) AS s_i4 FROM metrics "
        "GROUP BY grp HAVING avg(num_var) > 0 "
        'ORDER BY avg(i2) DESC NULLS LAST, grp COLLATE "C" ASC LIMIT 5 OFFSET 1',
        None,
        True,
        id="having_avg_with_order_by_avg_limit_offset",
    ),
    pytest.param(
        "SELECT grp, avg(num) AS a_num FROM metrics "
        "GROUP BY grp HAVING avg(num) > 999999",
        None,
        False,
        id="having_matches_zero_groups",
    ),
]


@pytest.mark.parametrize("sql,params,ordered", AVG_AND_HAVING_CASES)
def test_avg_and_having_with_nulls_and_types(cluster, sql, params, ordered):
    cluster.check(sql, params, ordered=ordered)


# ---------------------------------------------------------------------------
# 2. DISTINCT, top-N, ORDER BY expression mixed with NULLs
# ---------------------------------------------------------------------------

DISTINCT_AND_ORDER_EXPR_CASES = [
    pytest.param(
        "SELECT DISTINCT grp FROM metrics",
        None,
        False,
        id="distinct_text_with_null_and_utf8",
    ),
    pytest.param(
        "SELECT DISTINCT i2, f4 FROM metrics",
        None,
        False,
        id="distinct_int2_float4_with_nulls",
    ),
    pytest.param(
        "SELECT DISTINCT num_var FROM metrics",
        None,
        False,
        id="distinct_numeric_mixed_scales_with_null",
    ),
    pytest.param(
        'SELECT DISTINCT grp COLLATE "C" AS grp, i2 FROM metrics '
        'ORDER BY i2 DESC NULLS FIRST, grp COLLATE "C" ASC NULLS LAST LIMIT 15 OFFSET 3',
        None,
        True,
        id="distinct_top_n_with_nulls_first_last",
    ),
    pytest.param(
        "SELECT DISTINCT i4, coalesce(i4, -99999) AS ord FROM metrics "
        "ORDER BY coalesce(i4, -99999) ASC LIMIT 10 OFFSET 2",
        None,
        True,
        id="distinct_order_by_expr_with_nulls",
    ),
    pytest.param(
        "SELECT customer_id, i4, num FROM metrics "
        "ORDER BY abs(i4) DESC NULLS LAST, num ASC NULLS FIRST, customer_id ASC LIMIT 20 OFFSET 5",
        None,
        True,
        id="top_n_order_by_abs_expr_with_nulls",
    ),
    pytest.param(
        "SELECT customer_id, grp FROM metrics "
        "ORDER BY (coalesce(i4, 0) + coalesce(i2, 0)) DESC, customer_id ASC LIMIT 15",
        None,
        True,
        id="order_by_expr_not_in_select",
    ),
    pytest.param(
        "SELECT customer_id, num, num_var FROM metrics "
        "ORDER BY (num + 1.2500) DESC NULLS FIRST, customer_id ASC LIMIT 20",
        None,
        True,
        id="order_by_numeric_scale_expr_with_nulls",
    ),
    pytest.param(
        "SELECT customer_id, label FROM metrics "
        "ORDER BY length(label) DESC NULLS LAST, customer_id ASC LIMIT 20",
        None,
        True,
        id="order_by_utf8_length_expr_with_nulls",
    ),
    pytest.param(
        "SELECT count(DISTINCT i2) AS cd_i2, count(DISTINCT num) AS cd_num, "
        "count(DISTINCT grp) AS cd_grp FROM metrics",
        None,
        False,
        id="ungrouped_count_distinct_mixed_types",
    ),
    pytest.param(
        "SELECT grp, count(DISTINCT i2) AS cd_i2, count(DISTINCT num_var) AS cd_nv "
        "FROM metrics GROUP BY grp",
        None,
        False,
        id="grouped_count_distinct_with_nulls",
    ),
]


@pytest.mark.parametrize("sql,params,ordered", DISTINCT_AND_ORDER_EXPR_CASES)
def test_distinct_top_n_and_order_by_expr(cluster, sql, params, ordered):
    cluster.check(sql, params, ordered=ordered)


# ---------------------------------------------------------------------------
# 3. Shard skew: empty on one shard only & all rows on one shard
# ---------------------------------------------------------------------------

SKEW_QUERY_TEMPLATES = [
    ("avg_ungrouped", "SELECT avg(i4) AS a_i4, avg(num) AS a_num, count(*) AS cnt FROM {tbl}", False),
    ("avg_grouped", "SELECT grp, avg(i4) AS a_i4, avg(num) AS a_num FROM {tbl} GROUP BY grp", False),
    ("having_avg", "SELECT grp, avg(num) AS a_num FROM {tbl} GROUP BY grp HAVING avg(num) > 0 OR avg(num) IS NULL", False),
    ("distinct_grp", "SELECT DISTINCT grp FROM {tbl}", False),
    ("count_distinct", "SELECT grp, count(DISTINCT i4) AS cd FROM {tbl} GROUP BY grp", False),
    ("top_n_expr", "SELECT customer_id, i4, num FROM {tbl} ORDER BY coalesce(i4, -1000) DESC, customer_id ASC LIMIT 12 OFFSET 3", True),
    ("group_by_key_avg", "SELECT customer_id, avg(num) AS a_num FROM {tbl} GROUP BY customer_id", False),
    ("collate_c_sorted", 'SELECT customer_id, grp FROM {tbl} ORDER BY grp COLLATE "C" ASC NULLS FIRST, customer_id ASC LIMIT 15', True),
]


@pytest.mark.parametrize("tbl", ["one_empty_shard", "single_shard_only"])
@pytest.mark.parametrize("name,template,ordered", SKEW_QUERY_TEMPLATES, ids=[t[0] for t in SKEW_QUERY_TEMPLATES])
def test_shard_skew_merge_paths(cluster, tbl, name, template, ordered):
    cluster.check(template.format(tbl=tbl), ordered=ordered)


# ---------------------------------------------------------------------------
# 4. 0-row results, LIMIT 0, huge OFFSET
# ---------------------------------------------------------------------------

ZERO_LIMIT_OFFSET_CASES = [
    pytest.param(
        "SELECT avg(i4) AS a_i4, avg(num) AS a_num, count(*) AS cnt FROM empty_tbl",
        None,
        False,
        id="empty_tbl_ungrouped_avg",
    ),
    pytest.param(
        "SELECT grp, avg(i4) AS a_i4, avg(num) AS a_num FROM empty_tbl GROUP BY grp HAVING count(*) > 0",
        None,
        False,
        id="empty_tbl_grouped_avg_having",
    ),
    pytest.param(
        "SELECT DISTINCT grp, num FROM empty_tbl",
        None,
        False,
        id="empty_tbl_distinct",
    ),
    pytest.param(
        "SELECT customer_id, i4 FROM empty_tbl ORDER BY i4 * 2 DESC NULLS LAST, customer_id ASC LIMIT 10",
        None,
        True,
        id="empty_tbl_top_n_expr",
    ),
    pytest.param(
        "SELECT avg(i2) AS a_i2, avg(f4) AS a_f4, avg(num) AS a_num, avg(num_var) AS a_nv "
        "FROM metrics WHERE i4 > 999999",
        None,
        False,
        id="filtered_zero_rows_ungrouped_avg_all_types",
    ),
    pytest.param(
        "SELECT grp, avg(i2) AS a_i2, avg(f4) AS a_f4, avg(num) AS a_num "
        "FROM metrics WHERE i4 > 999999 GROUP BY grp",
        None,
        False,
        id="filtered_zero_rows_grouped_avg_all_types",
    ),
    pytest.param(
        "SELECT DISTINCT grp, i2 FROM metrics WHERE i4 > 999999",
        None,
        False,
        id="filtered_zero_rows_distinct",
    ),
    pytest.param(
        "SELECT customer_id, i4 FROM metrics ORDER BY i4 + 1 DESC NULLS LAST, customer_id ASC LIMIT 0",
        None,
        True,
        id="top_n_expr_limit_0",
    ),
    pytest.param(
        'SELECT DISTINCT grp COLLATE "C" AS grp FROM metrics '
        'ORDER BY grp COLLATE "C" ASC NULLS LAST LIMIT 0',
        None,
        True,
        id="distinct_limit_0",
    ),
    pytest.param(
        "SELECT grp, avg(num) AS a_num FROM metrics GROUP BY grp HAVING count(*) > 1 "
        'ORDER BY avg(num) DESC NULLS LAST, grp COLLATE "C" ASC LIMIT 0 OFFSET 5',
        None,
        True,
        id="grouped_having_limit_0_offset_5",
    ),
    pytest.param(
        "SELECT customer_id, i4 FROM metrics ORDER BY abs(i4) DESC NULLS LAST, customer_id ASC "
        "LIMIT 10 OFFSET 1000000",
        None,
        True,
        id="top_n_expr_huge_offset",
    ),
    pytest.param(
        'SELECT DISTINCT grp COLLATE "C" AS grp FROM metrics '
        'ORDER BY grp COLLATE "C" ASC NULLS LAST OFFSET 1000000',
        None,
        True,
        id="distinct_huge_offset",
    ),
    pytest.param(
        "SELECT grp, avg(i4) AS a_i4 FROM metrics GROUP BY grp HAVING count(*) > 0 "
        'ORDER BY avg(i4) DESC NULLS LAST, grp COLLATE "C" ASC LIMIT 5 OFFSET 1000000',
        None,
        True,
        id="grouped_having_huge_offset",
    ),
]


@pytest.mark.parametrize("sql,params,ordered", ZERO_LIMIT_OFFSET_CASES)
def test_zero_rows_limit_zero_and_huge_offset(cluster, sql, params, ordered):
    cluster.check(sql, params, ordered=ordered)


# ---------------------------------------------------------------------------
# 5. Duplicate column names
# ---------------------------------------------------------------------------

DUPLICATE_COL_CASES = [
    pytest.param(
        "SELECT i2 AS x, i4 AS x FROM metrics ORDER BY customer_id ASC LIMIT 12",
        None,
        True,
        id="dup_col_sorted_int2_int4",
    ),
    pytest.param(
        "SELECT customer_id, i4 AS v, (i4 + 1) AS v FROM metrics "
        "ORDER BY coalesce(i4, -999) DESC, customer_id ASC LIMIT 12",
        None,
        True,
        id="dup_col_top_n_expr",
    ),
    pytest.param(
        "SELECT DISTINCT i2 AS x, i2 AS x FROM metrics",
        None,
        False,
        id="dup_col_distinct_same_expr",
    ),
    pytest.param(
        "SELECT DISTINCT i2 AS x, i4 AS x FROM metrics",
        None,
        False,
        id="dup_col_distinct_diff_types",
    ),
    pytest.param(
        "SELECT avg(i2) AS x, avg(i4) AS x, avg(num) AS x FROM metrics",
        None,
        False,
        id="dup_col_ungrouped_avg",
    ),
    pytest.param(
        "SELECT grp AS x, avg(i4) AS x FROM metrics GROUP BY grp HAVING count(*) > 1",
        None,
        False,
        id="dup_col_grouped_avg_having",
    ),
    pytest.param(
        "SELECT grp AS x, count(*) AS x, avg(num) AS x FROM metrics "
        'GROUP BY grp ORDER BY grp COLLATE "C" ASC NULLS LAST LIMIT 6',
        None,
        True,
        id="dup_col_grouped_ordered_limit",
    ),
]


@pytest.mark.parametrize("sql,params,ordered", DUPLICATE_COL_CASES)
def test_duplicate_column_names(cluster, sql, params, ordered):
    cluster.check(sql, params, ordered=ordered)


# ---------------------------------------------------------------------------
# 6. Parameters in every position
# ---------------------------------------------------------------------------

PARAM_EVERY_POSITION_CASES = [
    pytest.param(
        "SELECT customer_id, i4 + %s AS shifted, num + %s AS num_shifted "
        "FROM metrics WHERE i4 > %s "
        "ORDER BY (i4 + %s) DESC, customer_id ASC LIMIT %s OFFSET %s",
        (7, Decimal("0.5000"), -400, 3, 12, 4),
        True,
        id="params_in_select_where_orderby_limit_offset",
    ),
    pytest.param(
        "SELECT grp, avg(i4) AS a_i4, avg(num) AS a_num "
        "FROM metrics WHERE customer_id >= %s AND customer_id <= %s "
        "GROUP BY grp HAVING count(*) >= %s AND avg(num) > %s "
        'ORDER BY avg(num) DESC NULLS LAST, grp COLLATE "C" ASC LIMIT %s OFFSET %s',
        (1, 100, 2, Decimal("-5.00"), 5, 1),
        True,
        id="params_in_where_having_limit_offset",
    ),
    pytest.param(
        'SELECT DISTINCT grp COLLATE "C" AS grp, i2 + %s AS adj FROM metrics '
        "WHERE i2 IS NOT NULL AND i2 >= %s "
        'ORDER BY adj DESC, grp COLLATE "C" ASC NULLS LAST LIMIT %s OFFSET %s',
        (100, -30, 10, 2),
        True,
        id="params_in_distinct_select_where_limit_offset",
    ),
    pytest.param(
        "SELECT customer_id, i4 FROM metrics "
        "ORDER BY i4 DESC NULLS LAST, customer_id ASC LIMIT %s OFFSET %s",
        (0, 10),
        True,
        id="param_limit_zero",
    ),
    pytest.param(
        "SELECT customer_id, i4 FROM metrics "
        "ORDER BY i4 DESC NULLS LAST, customer_id ASC LIMIT %s OFFSET %s",
        (10, 999999),
        True,
        id="param_huge_offset",
    ),
    pytest.param(
        "SELECT customer_id, label FROM metrics "
        'WHERE label > %s COLLATE "C" '
        'ORDER BY label COLLATE "C" ASC, customer_id ASC LIMIT %s OFFSET %s',
        ("Alpha", 15, 2),
        True,
        id="param_collate_c_where_and_limit_offset",
    ),
]


@pytest.mark.parametrize("sql,params,ordered", PARAM_EVERY_POSITION_CASES)
def test_parameters_in_every_position(cluster, sql, params, ordered):
    cluster.check(sql, params, ordered=ordered)


# ---------------------------------------------------------------------------
# 7. Multibyte UTF-8 text and COLLATE "C"
# ---------------------------------------------------------------------------

UTF8_COLLATE_CASES = [
    pytest.param(
        'SELECT customer_id, label FROM metrics '
        'ORDER BY label COLLATE "C" ASC NULLS FIRST, customer_id ASC',
        None,
        True,
        id="utf8_collate_c_asc_nulls_first",
    ),
    pytest.param(
        'SELECT customer_id, label FROM metrics '
        'ORDER BY label COLLATE "C" DESC NULLS LAST, customer_id ASC LIMIT 25 OFFSET 5',
        None,
        True,
        id="utf8_collate_c_desc_nulls_last_limit_offset",
    ),
    pytest.param(
        'SELECT DISTINCT label COLLATE "C" AS label FROM metrics '
        'ORDER BY label COLLATE "C" ASC NULLS LAST LIMIT 10 OFFSET 1',
        None,
        True,
        id="utf8_distinct_collate_c_limit_offset",
    ),
    pytest.param(
        "SELECT grp, count(*) AS cnt, avg(num) AS a_num FROM metrics "
        'GROUP BY grp HAVING count(*) >= 2 '
        'ORDER BY grp COLLATE "C" ASC NULLS LAST',
        None,
        True,
        id="utf8_grouped_having_order_by_collate_c",
    ),
    pytest.param(
        'SELECT customer_id, label FROM metrics '
        'ORDER BY lower(label) COLLATE "C" ASC NULLS LAST, customer_id ASC LIMIT 20',
        None,
        True,
        id="utf8_order_by_lower_collate_c",
    ),
]


@pytest.mark.parametrize("sql,params,ordered", UTF8_COLLATE_CASES)
def test_multibyte_utf8_and_collate_c(cluster, sql, params, ordered):
    cluster.check(sql, params, ordered=ordered)


# ---------------------------------------------------------------------------
# 8. Binary result format across all new merge paths and types
# ---------------------------------------------------------------------------

BINARY_MERGE_CASES = [
    pytest.param(
        "SELECT avg(i2) AS a_i2, avg(i4) AS a_i4, avg(f4) AS a_f4, "
        "avg(num) AS a_num FROM metrics",
        None,
        False,
        id="binary_ungrouped_avg_fixed_types",
    ),
    pytest.param(
        "SELECT avg(i2) AS a_i2, avg(i4) AS a_i4, avg(f4) AS a_f4, "
        "avg(num) AS a_num, avg(num_var) AS a_nv FROM metrics",
        None,
        False,
        id="binary_ungrouped_avg_all_types",
    ),
    pytest.param(
        "SELECT grp, avg(i2) AS a_i2, avg(f4) AS a_f4, avg(num) AS a_num "
        "FROM metrics GROUP BY grp HAVING count(*) >= %s "
        'ORDER BY avg(num) DESC NULLS LAST, grp COLLATE "C" ASC',
        (2,),
        True,
        id="binary_grouped_avg_having_ordered",
    ),
    pytest.param(
        "SELECT DISTINCT grp, i2, num FROM metrics",
        None,
        False,
        id="binary_distinct_utf8_int2_numeric",
    ),
    pytest.param(
        "SELECT customer_id, i2, i4, f4, num, label FROM metrics "
        "ORDER BY coalesce(i4, -9999) DESC, customer_id ASC LIMIT %s OFFSET %s",
        (20, 5),
        True,
        id="binary_top_n_expr_fixed_types",
    ),
    pytest.param(
        "SELECT customer_id, i2, i4, f4, num, num_var, label FROM metrics "
        "ORDER BY coalesce(i4, -9999) DESC, customer_id ASC LIMIT %s OFFSET %s",
        (20, 5),
        True,
        id="binary_top_n_expr_all_types",
    ),
    pytest.param(
        "SELECT avg(i4) AS a_i4, avg(num) AS a_num FROM one_empty_shard",
        None,
        False,
        id="binary_one_empty_shard_avg",
    ),
    pytest.param(
        "SELECT DISTINCT grp, num FROM single_shard_only",
        None,
        False,
        id="binary_single_shard_distinct",
    ),
    pytest.param(
        "SELECT grp, avg(i2) AS a_i2, avg(f4) AS a_f4, avg(num) AS a_num "
        "FROM metrics WHERE i4 > 999999 GROUP BY grp",
        None,
        False,
        id="binary_zero_row_grouped_avg",
    ),
    pytest.param(
        "SELECT customer_id, i2, f4, num, label FROM metrics "
        "ORDER BY i4 DESC NULLS LAST, customer_id ASC LIMIT 0",
        None,
        True,
        id="binary_limit_0",
    ),
]


@pytest.mark.parametrize("sql,params,ordered", BINARY_MERGE_CASES)
def test_binary_result_format_merge_paths(cluster, sql, params, ordered):
    _check_binary(cluster, sql, params, ordered=ordered)
