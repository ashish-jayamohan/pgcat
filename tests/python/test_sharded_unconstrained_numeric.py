"""Reference-checked tests for unconstrained numeric columns in DataFusion."""

from decimal import Decimal

import psycopg
import pytest

from sharded import Sharded, _answer, _same, _show, running


SCHEMA = """
CREATE TABLE nums (
    customer_id bigint PRIMARY KEY,
    grp text,
    rank_key integer,
    val numeric
);
"""

# Includes trailing-zero variants (1 vs 1.00, 0 vs -0.00), specials (NaN,
# Infinity, -Infinity), high scale, and >38-digit values.
ROWS = [
    (1, "a", 10, Decimal("1")),
    (2, "a", 20, Decimal("1.00")),
    (3, "a", 30, Decimal("1.2500")),
    (4, "a", 40, Decimal("1.25")),
    (5, "a", 50, Decimal("0")),
    (6, "a", 60, Decimal("-0.00")),
    (7, "a", 70, None),
    (8, "b", 15, Decimal("-0.000001")),
    (9, "b", 25, Decimal("-0.00000100")),
    (10, "b", 35, Decimal("NaN")),
    (11, "b", 45, Decimal("NaN")),
    (12, "b", 55, Decimal("Infinity")),
    (13, "b", 65, Decimal("Infinity")),
    (14, "b", 75, Decimal("-Infinity")),
    (15, "b", 85, Decimal("123456789012345678901234567890123456789012345.00100")),
    (16, "b", 95, Decimal("123456789012345678901234567890123456789012345.001")),
]


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("unconstrained_numeric", port=6554)
    sharded.create(SCHEMA).load(
        {"nums": (["customer_id", "grp", "rank_key", "val"], ROWS)}
    )
    with running(sharded):
        yield sharded


def test_passthrough_text_and_binary_preserves_exact_values(cluster):
    # Non-shard-key join forces DataFusion; val is only carried through.
    sql = (
        "SELECT a.customer_id, a.val FROM nums a "
        "JOIN nums b ON a.rank_key = b.rank_key "
        "ORDER BY a.customer_id ASC LIMIT 12"
    )
    cluster.check(sql, ordered=True)

    with cluster.ref() as ref:
        expected = _answer(ref, sql, None, binary=True)
    for protocol in ("extended", "prepared"):
        with cluster.connect(protocol) as conn:
            got = _answer(conn, sql, None, binary=True)
            assert _same(got, expected, ordered=True), (
                f"binary {protocol}:\npgcat:     {_show(got)}\n"
                f"reference: {_show(expected)}"
            )


def test_count_and_count_distinct_unconstrained_numeric(cluster):
    # A grouped count(DISTINCT), which pgcat merges; verifies 1 == 1.00,
    # 0 == -0.00, NaN == NaN, Infinity == Infinity, and >38-digit equality.
    cluster.check(
        "SELECT grp, count(val) AS c, count(DISTINCT val) AS cd "
        "FROM nums GROUP BY grp"
    )
    cluster.check(
        "SELECT grp, count(DISTINCT val) AS cd "
        "FROM nums WHERE val IS NOT NULL GROUP BY grp"
    )


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT val, count(DISTINCT grp) FROM nums GROUP BY val",
        "SELECT grp, min(val), count(DISTINCT rank_key) FROM nums GROUP BY grp",
        "SELECT grp, max(val), count(DISTINCT rank_key) FROM nums GROUP BY grp",
        "SELECT grp, sum(val), count(DISTINCT rank_key) FROM nums GROUP BY grp",
    ],
)
def test_grouped_count_distinct_merges_without_datafusion(cluster, sql):
    # Of equal numbers, such as 1 and 1.00, Postgres shows the one it reads
    # first, and so does pgcat, as for any merged GROUP BY: so compare them
    # as numbers.
    def rows(conn):
        return sorted(
            tuple(str(v.normalize() if isinstance(v, Decimal) else v) for v in row)
            for row in conn.execute(sql).fetchall()
        )

    with cluster.ref() as ref, cluster.connect("simple") as conn:
        assert rows(conn) == rows(ref)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT a.customer_id, a.val FROM nums a JOIN nums b ON a.rank_key = b.rank_key ORDER BY a.val ASC LIMIT 5",
        "SELECT a.customer_id, a.val FROM nums a JOIN nums b ON a.rank_key = b.rank_key WHERE a.val > 0 LIMIT 5",
        "SELECT a.customer_id, a.val + 1 FROM nums a JOIN nums b ON a.rank_key = b.rank_key LIMIT 5",
        "SELECT a.customer_id FROM nums a JOIN nums b ON a.val = b.val",
        # Subqueries must also be guarded (scalar, IN, derived table).
        "SELECT (SELECT max(val) FROM nums) FROM nums a JOIN nums b ON a.rank_key = b.rank_key LIMIT 1",
        "SELECT (SELECT val FROM nums ORDER BY val DESC LIMIT 1) FROM nums a JOIN nums b ON a.rank_key = b.rank_key LIMIT 1",
        "SELECT a.customer_id FROM nums a JOIN nums b ON a.rank_key = b.rank_key WHERE a.customer_id < (SELECT max(val) FROM nums)",
        "SELECT (SELECT count(*) FROM (SELECT DISTINCT val FROM nums) d) FROM nums a JOIN nums b ON a.rank_key = b.rank_key LIMIT 1",
        "SELECT a.customer_id FROM nums a JOIN nums b ON a.rank_key = b.rank_key WHERE a.customer_id = (SELECT customer_id FROM nums ORDER BY val LIMIT 1)",
        "SELECT a.customer_id FROM nums a JOIN nums b ON a.rank_key = b.rank_key WHERE a.customer_id < (SELECT val FROM nums WHERE customer_id = 1 LIMIT 1)",
        "SELECT a.customer_id FROM nums a JOIN nums b ON a.rank_key = b.rank_key WHERE a.customer_id IN (SELECT val FROM nums)",
    ],
)
def test_unsafe_datafusion_ops_on_unconstrained_numeric_are_refused(cluster, sql):
    with cluster.connect("simple") as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            conn.execute(sql).fetchall()
