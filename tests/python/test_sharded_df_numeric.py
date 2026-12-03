"""Reference-checked tests for numeric arithmetic in DataFusion."""

from decimal import Decimal

import psycopg
import pytest

from sharded import Sharded, running


SCHEMA = """
CREATE TABLE vals (
    customer_id bigint PRIMARY KEY,
    grp text,
    k integer,
    i integer,
    r real,
    d double precision,
    n2 numeric(10, 2)
);
"""

ROWS = [
    (1, "a", 10, 7, 0.33333334, 0.25, Decimal("0.33")),
    (2, "a", 20, 11, 1.5, -2.5, Decimal("12.75")),
    (3, "a", 30, -5, -0.125, 3.125, Decimal("-4.50")),
    (4, "b", 10, 100, 2.25, 0.5, Decimal("100.00")),
    (5, "b", 20, 0, 0.0, 0.0, Decimal("0.00")),
    (6, "b", 30, None, None, None, None),
]


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("df_numeric_arith", port=6554)
    sharded.create(SCHEMA).load(
        {"vals": (["customer_id", "grp", "k", "i", "r", "d", "n2"], ROWS)}
    )
    with running(sharded):
        yield sharded


@pytest.mark.parametrize(
    "sql",
    [
        # Exact decimal +, -, * match Postgres in DataFusion.
        "SELECT a.customer_id, a.n2 + 1.25 AS s, a.n2 - 0.50 AS d, a.n2 * 3 AS m "
        "FROM vals a JOIN vals b ON a.k = b.k ORDER BY a.customer_id ASC, b.customer_id ASC LIMIT 10",
        "SELECT a.customer_id, a.n2 * 1.5 AS m "
        "FROM vals a JOIN vals b ON a.k = b.k ORDER BY a.customer_id ASC, b.customer_id ASC LIMIT 10",
    ],
)
def test_exact_numeric_add_sub_mul_match_reference(cluster, sql):
    cluster.check(sql, ordered=True)


# A float next to a numeric is a double precision, as on Postgres.
@pytest.mark.parametrize(
    "select",
    [
        "a.r * 1e-10",
        "a.r * a.n2",
        "a.r + a.n2",
        "a.d * a.n2",
        "(SELECT r * 1e-10 FROM vals WHERE customer_id = 1 LIMIT 1)",
    ],
)
def test_float_next_to_numeric_matches_reference(cluster, select):
    cluster.check(
        f"SELECT a.customer_id, {select} FROM vals a JOIN vals b ON a.k = b.k "
        "ORDER BY a.customer_id ASC, b.customer_id ASC LIMIT 10",
        ordered=True,
    )


@pytest.mark.parametrize(
    "sql",
    [
        # Numeric division loses scale in DataFusion -> must refuse with 0A000.
        "SELECT a.customer_id, 1.0 / 3 FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, 2.0 / 3 * 3 FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, a.n2 / 7 * 7 FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        "SELECT grp, sum(i) / 7.0, count(DISTINCT k) FROM vals GROUP BY grp",
        "SELECT grp, sum(n2) / 7, count(DISTINCT k) FROM vals GROUP BY grp",
        # Subqueries must also refuse numeric division.
        "SELECT a.customer_id, (SELECT 2.0 / 3 * 3) FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, a.n2 * (SELECT 1.0 / 3) FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        # sum(bigint) widens to numeric, so dividing it must also be refused.
        "SELECT grp, sum(customer_id) / 3, count(DISTINCT k) FROM vals GROUP BY grp",
        # round() / trunc() on numeric with a non-constant scale cannot match per-row PG scale.
        "SELECT a.customer_id, round(a.n2 * 2, a.i) FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, trunc(a.n2, a.i) FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        # CASE mixing int and numeric (or differing numeric scales) widens scale in DataFusion.
        "SELECT a.customer_id, CASE WHEN a.k > 10 THEN 1 ELSE 1.5 END FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        # Unconstrained ::numeric cast gets fixed scale 10 in DataFusion.
        "SELECT a.customer_id, '2.5'::numeric * 2 FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
        # Math functions on numeric run in float64 in DataFusion instead of PG numeric.
        "SELECT a.customer_id, power(a.k, 0.5) FROM vals a JOIN vals b ON a.k = b.k LIMIT 3",
    ],
)
def test_numeric_division_and_float_numeric_mix_are_refused(cluster, sql):
    with cluster.connect("simple") as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            conn.execute(sql).fetchall()
