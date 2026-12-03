"""Integer arithmetic in a statement that DataFusion answers in pgcat is
Postgres's: what is out of range fails with 22003, as on Postgres, and never
wraps around. An integer literal is an integer when it fits one, as in
Postgres, so `score * 50000000` overflows as Postgres's does, and the sum of
a bigint is a numeric. The columns keep the types the shards describe.
"""

import psycopg
import pytest

from sharded import PROTOCOLS, SCHEMA, Sharded, _answer, _same, _show, rows, running

PORT = 6515

# A subquery that a shard can't answer alone, so DataFusion does.
CUSTOMERS = "c.customer_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)"

INT2_MAX, INT4_MAX, INT8_MAX = 2**15 - 1, 2**31 - 1, 2**63 - 1

# Each row's value of each width: zero plus the constant.
INT2 = "(c.score * 0)::smallint + {}::smallint"
INT4 = "c.score * 0 + {}"
INT8 = "c.customer_id * 0 + {}"


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded("df_overflow", port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


def answer(conn, sql, params, binary=False):
    """The reply to `sql`, or the SQLSTATE of its error."""
    try:
        return _answer(conn, sql, params, binary=binary)
    except psycopg.Error as error:
        return error.sqlstate


def check(cluster, select, params=None):
    """pgcat answers `select` from the customers DataFusion reads as the
    reference does, in text and in binary, or fails as it does."""
    sql = f"SELECT {select} FROM customers c WHERE {CUSTOMERS}"
    with cluster.ref() as ref:
        expected = answer(ref, sql, params)
    runs = [(p, False) for p in PROTOCOLS] + [(p, True) for p in PROTOCOLS if p != "simple"]
    for protocol, binary in runs:
        with cluster.connect(protocol) as conn:
            got = answer(conn, sql, params, binary)
        same = got == expected if isinstance(expected, str) else _same(got, expected, False)
        shown = [x if isinstance(x, str) else _show(x) for x in (got, expected)]
        assert same, f"{protocol} {binary=}: {sql}\npgcat:     {shown[0]}\nreference: {shown[1]}"
    return expected


@pytest.mark.parametrize(
    "select, params",
    [
        ("max(c.score * c.score * c.score * c.score * c.score)", None),
        ("sum(c.score * 50000000)", None),
        ("max(c.score + 2147483647)", None),
        ("min(c.score - 2147483647 - 10)", None),
        ("max(c.customer_id::bigint * 9223372036854775807)", None),
        ("max(-c.score * 2147483647 - 2147483647)", None),
        # One past each end of each width.
        (f"max({INT2.format(INT2_MAX)} + 1::smallint)", None),
        (f"min({INT2.format(-INT2_MAX)} - 2::smallint)", None),
        (f"max({INT4.format(INT4_MAX)} + 1)", None),
        (f"min({INT4.format(-INT4_MAX)} - 2)", None),
        (f"max({INT8.format(INT8_MAX)} + 1)", None),
        (f"min({INT8.format(-INT8_MAX)} - 2)", None),
        # A minus sign on the lowest value of a width.
        (f"max(-({INT2.format(-INT2_MAX)} - 1::smallint))", None),
        (f"max(-({INT4.format(-INT4_MAX)} - 1))", None),
        (f"max(-({INT8.format(-INT8_MAX)} - 1))", None),
        # Mixed widths: the wider type's range.
        ("max(c.score::smallint + 2147483647)", None),
        ("max(c.score * 9223372036854775807)", None),
        ("max(c.score::smallint * 9223372036854775807)", None),
        # Parameters, of the types the shard describes.
        ("max(c.score + %s)", (INT4_MAX,)),
        ("max(c.customer_id * %s)", (INT8_MAX,)),
        ("max(c.score + %s::int)", (INT4_MAX,)),
    ],
)
def test_out_of_range_fails_as_on_postgres(cluster, select, params):
    assert check(cluster, select, params) == "22003"


@pytest.mark.parametrize(
    "select, params",
    [
        ("sum(c.score * 5), max(c.score + 1), min(c.score - 1)", None),
        ("sum(c.score * 3000000000), max(c.score * 3000000000)", None),
        ("sum(c.score * 2.5), max(c.score / 2), max(c.score % 7)", None),
        ("sum(c.score::bigint * 50000000), sum(c.score::bigint + 9223372036854775000)", None),
        ("max(c.score * 1), max(1 + c.score), count(*) * 2", None),
        # Each end of each width.
        (f"max({INT2.format(INT2_MAX - 1)} + 1::smallint)", None),
        (f"min({INT2.format(-INT2_MAX)} - 1::smallint)", None),
        (f"max({INT4.format(INT4_MAX - 1)} + 1), min({INT4.format(-INT4_MAX)} - 1)", None),
        (f"max({INT8.format(INT8_MAX - 1)} + 1), min({INT8.format(-INT8_MAX)} - 1)", None),
        (f"max(-{INT4.format(-INT4_MAX)}), max(-({INT8.format(-INT8_MAX)}))", None),
        # Types: a literal is an integer, a bigint, or a numeric by its size.
        ("count(*) FILTER (WHERE c.customer_id = 5), max(c.score / 2), max(c.score * 2)", None),
        ("max(c.score + 3000000000), max(c.score - 9223372036854775807)", None),
        ("max(c.score + 9223372036854775808), max(c.customer_id + 9223372036854775808)", None),
        ("count(*) FILTER (WHERE c.score IN (1, 2, 3000000000))", None),
        ("max(CASE WHEN c.score > 5 THEN c.score ELSE 3000000000 END)", None),
        ("max(CASE WHEN c.score > 5 THEN 1 ELSE 2 END), max(c.score::smallint + 1)", None),
        ("sum(c.score), sum(c.customer_id)", None),
        ("sum(c.score::smallint)", None),
        ("sum(c.customer_id) * 2 + 1, sum(c.customer_id) % 7", None),
        # Postgres says the remainder of the lowest integer by -1 is 0.
        (f"max(({INT4.format(-INT4_MAX)} - 1) % -1)", None),
        ("max(c.score + %s), max(c.customer_id * %s)", (5, 3000000000)),
        ("max(c.score * %s), max(c.score + %s::bigint)", (5, INT4_MAX)),
    ],
)
def test_in_range_is_answered_as_on_postgres(cluster, select, params):
    assert check(cluster, select, params) != "22003"


def test_sum_of_a_bigint_over_a_window_is_a_numeric(cluster):
    check(cluster, "c.customer_id, sum(c.customer_id + 9223372036854775000) OVER ()")


@pytest.mark.parametrize(
    "select, sqlstate",
    [
        (f"max(({INT4.format(-INT4_MAX)} - 1) / -1)", "22003"),
        (f"max(({INT8.format(-INT8_MAX)} - 1) / -1)", "22003"),
        ("max(c.score / (c.score * 0))", "22012"),
        ("max(c.score % (c.score * 0))", "22012"),
    ],
)
def test_leftovers_fail_as_on_postgres(cluster, select, sqlstate):
    assert check(cluster, select) == sqlstate


# What pgcat refuses, with the SQLSTATE it gives, where Postgres answers
# (None) or fails with another: loud, never a wrong value.
LOUD = [
    # The sum of a bigint is a numeric, whose division isn't Postgres's.
    ("sum(c.customer_id) / 3", None, "0A000"),
    ("c.customer_id, sum(c.customer_id) OVER () / 3", None, "0A000"),
    (f"max(abs({INT4.format(-INT4_MAX)} - 1))", "22003", "0A000"),
    (f"max(abs({INT8.format(-INT8_MAX)} - 1))", "22003", "0A000"),
    # A cast past the type's range, which pgcat can't tell from a shard's
    # value that isn't of the type the shard describes.
    ("max((c.customer_id + 3000000000)::int)", "22003", "0A000"),
    ("max((c.score + 40000)::smallint)", "22003", "0A000"),
]


@pytest.mark.parametrize("select, postgres, pgcat", LOUD)
def test_leftovers_pgcat_refuses(cluster, select, postgres, pgcat):
    sql = f"SELECT {select} FROM customers c WHERE {CUSTOMERS}"
    with cluster.ref() as ref:
        expected = answer(ref, sql, None)
    assert (expected if isinstance(expected, str) else None) == postgres
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            assert answer(conn, sql, None) == pgcat, protocol
