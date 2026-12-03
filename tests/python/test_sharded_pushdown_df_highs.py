"""Reference-checked tests for DataFusion cast rounding, outer JOIN USING,
DISTINCT ON without the sharding key, and repeated DISTINCT ORDER BY expressions.
"""

from decimal import Decimal
import pytest

from sharded import Sharded, running


SCHEMA = """
CREATE TABLE items (
    item_id bigint NOT NULL,
    customer_id bigint NOT NULL,
    region text,
    tag text,
    score integer,
    amt numeric(10, 2),
    f8 double precision,
    f4 real,
    PRIMARY KEY (customer_id, item_id)
);

CREATE TABLE partners (
    partner_id bigint NOT NULL,
    customer_id bigint NOT NULL,
    tag text,
    label text NOT NULL,
    PRIMARY KEY (customer_id, partner_id)
);
"""

ITEMS_ROWS = [
    (1, 1, "north", "both", 50, Decimal("2.50"), 2.5, 2.5),
    (2, 2, "north", "left_only", 90, Decimal("3.50"), 3.5, 3.5),
    (3, 3, "south", "both", 10, Decimal("-2.50"), -2.5, -2.5),
    (4, 4, "south", None, 40, Decimal("-3.50"), -3.5, -3.5),
    (5, 5, "east", "left_a", 70, Decimal("1.40"), 1.5, 1.5),
    (6, 6, "east", "left_b", 70, Decimal("1.60"), 0.5, 0.5),
    (7, 7, None, "both", 15, Decimal("-1.40"), -0.5, -0.5),
    (8, 8, None, "left_only", 35, Decimal("-1.60"), -1.5, -1.5),
    (9, 9, "west", None, None, Decimal("0.50"), 4.5, 4.5),
    (10, 10, "west", "left_c", 25, Decimal("-0.50"), -4.5, -4.5),
    (11, 11, "North", "both", 80, Decimal("2.49"), 2.49, 2.49),
    (12, 12, "alpha", "left_d", 60, Decimal("2.51"), 2.51, 2.51),
]

PARTNERS_ROWS = [
    (101, 1, "both", "p1"),
    (102, 2, "right_only", "p2"),
    (103, 3, "right_only", "p3"),
    (104, 4, None, "p4"),
    (105, 5, "right_z", "p5"),
]


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("pushdown_df_highs", port=6553)
    sharded.create(SCHEMA).load(
        {
            "items": (
                ["item_id", "customer_id", "region", "tag", "score", "amt", "f8", "f4"],
                ITEMS_ROWS,
            ),
            "partners": (
                ["partner_id", "customer_id", "tag", "label"],
                PARTNERS_ROWS,
            ),
        }
    )
    with running(sharded):
        yield sharded


@pytest.mark.parametrize(
    "sql,ordered",
    [
        # Numeric -> int2/int4/int8 rounds half away from zero.
        (
            "SELECT item_id, amt::smallint AS s, amt::int AS i, amt::bigint AS b "
            "FROM items ORDER BY item_id",
            True,
        ),
        (
            "SELECT item_id, (amt * 1)::int AS pos, (-amt)::int AS neg "
            "FROM items ORDER BY item_id",
            True,
        ),
        # Float4/Float8 -> int rounds half to even (rint).
        (
            "SELECT item_id, f8::int AS i8, f8::bigint AS b8, f4::int AS i4 "
            "FROM items ORDER BY item_id",
            True,
        ),
        # Aggregate numeric -> int cast in DataFusion.
        (
            'SELECT region, avg(amt)::int AS a_int, avg(f8)::int AS f_int '
            'FROM items GROUP BY region ORDER BY region COLLATE "C" NULLS LAST',
            True,
        ),
        # Cast inside WHERE filter.
        (
            "SELECT item_id FROM items WHERE (amt * 1)::int = 3 ORDER BY item_id",
            True,
        ),
    ],
)
def test_numeric_and_float_int_casts_round_like_postgres(cluster, sql, ordered):
    cluster.check(sql, ordered=ordered)


@pytest.mark.parametrize(
    "sql,ordered",
    [
        (
            "SELECT tag, count(*) AS cnt "
            "FROM items i FULL JOIN partners p USING (tag) GROUP BY tag",
            False,
        ),
        (
            "SELECT tag FROM items i FULL JOIN partners p USING (tag)",
            False,
        ),
        (
            "SELECT tag, i.item_id, p.partner_id "
            "FROM items i FULL JOIN partners p USING (tag)",
            False,
        ),
        (
            "SELECT tag FROM items i RIGHT JOIN partners p USING (tag)",
            False,
        ),
        (
            "SELECT tag, count(*) AS cnt "
            "FROM items i RIGHT JOIN partners p USING (tag) "
            "WHERE tag IS NOT NULL GROUP BY tag ORDER BY tag COLLATE \"C\"",
            True,
        ),
    ],
)
def test_right_and_full_join_using_merges_join_column(cluster, sql, ordered):
    cluster.check(sql, ordered=ordered)


@pytest.mark.parametrize(
    "sql,ordered",
    [
        (
            "SELECT DISTINCT ON (region COLLATE \"C\") region, item_id, score "
            "FROM items ORDER BY region COLLATE \"C\" ASC NULLS LAST, score DESC NULLS LAST, item_id ASC",
            True,
        ),
        (
            "SELECT DISTINCT ON (region COLLATE \"C\") region, item_id, score "
            "FROM items ORDER BY region COLLATE \"C\" ASC NULLS LAST, score DESC NULLS LAST, item_id ASC "
            "LIMIT 3 OFFSET 1",
            True,
        ),
        (
            "SELECT DISTINCT ON (tag COLLATE \"C\") tag, item_id "
            "FROM items ORDER BY tag COLLATE \"C\" ASC NULLS FIRST, item_id DESC",
            True,
        ),
        (
            "SELECT DISTINCT ON (region COLLATE \"C\", score) region, score, item_id "
            "FROM items ORDER BY score DESC NULLS LAST, region COLLATE \"C\" ASC NULLS LAST, item_id ASC",
            True,
        ),
        (
            "SELECT DISTINCT ON (score) score, item_id "
            "FROM items ORDER BY score ASC NULLS LAST, item_id ASC LIMIT 4",
            True,
        ),
        # Repeated expression in SELECT DISTINCT ... ORDER BY (ast location regression).
        (
            "SELECT DISTINCT score, coalesce(score, -99999) AS ord "
            "FROM items ORDER BY coalesce(score, -99999) ASC LIMIT 6 OFFSET 1",
            True,
        ),
        (
            "SELECT DISTINCT region COLLATE \"C\" AS region, score + 10 AS adj "
            "FROM items WHERE score IS NOT NULL "
            "ORDER BY adj DESC, region COLLATE \"C\" ASC NULLS LAST LIMIT 5 OFFSET 1",
            True,
        ),
    ],
)
def test_distinct_on_and_distinct_order_by_expr(cluster, sql, ordered):
    cluster.check(sql, ordered=ordered)
