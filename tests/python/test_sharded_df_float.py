"""Floating-point arithmetic in a statement that DataFusion answers in pgcat
is Postgres's: `round` rounds half to even, a division by zero fails with
22012 and a result past the type's range with 22003, a `real` next to an
integer is a `double precision`, and a float's text is Postgres's. A
`char(n)` value, which DataFusion reads as text, is refused.
"""

import psycopg
import pytest

from sharded import PROTOCOLS, SCHEMA, Sharded, _answer, _same, _show, rows, running

PORT = 6517

# A subquery that a shard can't answer alone, so DataFusion does.
CUSTOMERS = "c.customer_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)"


# Each row's value as a double precision or a real.
def f8(value):
    return f"('{value}'::float8 + c.score * 0)"


# -0 in even rows, 0 in odd ones.
ZERO = "(((c.score % 2) * 2 - 1) * '0'::float8)"


def f4(value):
    return f"('{value}'::float4 + (c.score * 0)::float4)"


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded("df_float", port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


def answer(conn, sql, binary=False):
    """The reply to `sql`, or the SQLSTATE of its error."""
    try:
        return _answer(conn, sql, None, binary=binary)
    except psycopg.Error as error:
        return error.sqlstate


def check(cluster, select):
    """pgcat answers `select` from the customers DataFusion reads as the
    reference does, in text and in binary, or fails as it does. A real in
    binary is all its digits, which its text rounds."""
    sql = f"SELECT {select} FROM customers c WHERE {CUSTOMERS}"
    with cluster.ref() as ref:
        expected, in_binary = answer(ref, sql), answer(ref, sql, binary=True)
    runs = [(p, False) for p in PROTOCOLS] + [(p, True) for p in PROTOCOLS if p != "simple"]
    for protocol, binary in runs:
        with cluster.connect(protocol) as conn:
            got = answer(conn, sql, binary)
        want = in_binary if binary else expected
        same = got == want if isinstance(want, str) else _same(got, want, False)
        shown = [x if isinstance(x, str) else _show(x) for x in (got, want)]
        assert same, f"{protocol} {binary=}: {sql}\npgcat:     {shown[0]}\nreference: {shown[1]}"
    return expected


@pytest.mark.parametrize(
    "select",
    [
        # Half to even.
        "c.customer_id, round(c.score::float8 / 2)",
        f"round({f8(2.5)}), round({f8(0.5)}), round({f8(-2.5)}), round({f8(3.5)})",
        f"round({f4(2.5)}), round({f4(-0.5)}), round({f8('NaN')}), round({f8('-Infinity')})",
        # A real next to an integer is a double precision; next to a real, a real.
        f"{f4(1.1)} * 3, {f4(1.1)} + c.score, {f4(1.1)} - 1, {f4(1.1)} / 3",
        f"{f4(1.1)} * {f4(3)}, {f4(1.1)} * 3::float4, 3 * {f4(1.1)}",
        f"count(*) FILTER (WHERE {f4(16777217)} = 16777217), max(c.score + {f4(0.1)})",
        # In range, and the infinities and NaN, which aren't out of range.
        f"{f8(1)} / 3, {f8(-7)} / 2, {f8(1e308)} * 1, {f8(1e-308)} * 1",
        f"{f8('Infinity')} * 2, {f8('Infinity')} + {f8('-Infinity')}, {f8('NaN')} * 0",
        f"{f8('Infinity')} / {f8('Infinity')}, {f8(1)} / {f8('Infinity')}",
        f"{f8(0)} * {f8(1e-308)}, {f8(0)} / 5, {f4(0)} * {f4(1e-38)}",
        # A float's text.
        f"{f8(1e10)}::text, {f8(1e15)}::text, {f8(0.1)}::text, {f8(-0.0)}::text",
        f"{f8('NaN')}::text, {f8('-Infinity')}::text, {f8(1e-5)}::text, {f8(1.5)}::varchar",
        f"{f4(1e6)}::text, {f4(1.1)}::text, {f4(123456)}::text, {f4(0.0001)}::text",
        f"{f8(1.5)} || 'x', 'x' || {f8(1e20)}, {f4(1.1)} || ''",
    ],
)
def test_floats_are_answered_as_on_postgres(cluster, select):
    assert not isinstance(check(cluster, select), str)


@pytest.mark.parametrize(
    "select, sqlstate",
    [
        (f"max({f8(1)} / 0)", "22012"),
        (f"max({f8(0)} / 0)", "22012"),
        (f"max({f8('Infinity')} / 0)", "22012"),
        (f"max({f8(1)} / (c.score * 0))", "22012"),
        (f"max({f8(1)} / {f8(-0.0)})", "22012"),
        (f"max({f4(1)} / {f4(0)})", "22012"),
        (f"max({f8(1e308)} * 10)", "22003"),
        (f"max({f8(1e308)} + {f8(1e308)})", "22003"),
        (f"max({f8(-1e308)} - {f8(1e308)})", "22003"),
        (f"max({f8(1e308)} / {f8(0.1)})", "22003"),
        (f"max({f8(1e-308)} * {f8(1e-308)})", "22003"),
        (f"max({f8(1e-308)} / {f8(1e308)})", "22003"),
        (f"max({f4(3e38)} * {f4(10)})", "22003"),
        (f"max({f4(1e-38)} * {f4(1e-38)})", "22003"),
    ],
)
def test_floats_fail_as_on_postgres(cluster, select, sqlstate):
    assert check(cluster, select) == sqlstate


# What pgcat refuses with 0A000 where Postgres answers: loud, never a wrong
# value. DataFusion reads a char(n) as text, without its padding's rules. It
# gives a power of floats NaN where Postgres fails. It names sum(x::int) as
# sum(x), so two such sums clash.
@pytest.mark.parametrize(
    "select",
    [
        f"power({f8(2)}, {f8(3)})",
        "sum(c.score), sum(c.score::smallint)",
        "sum(c.score) OVER (), sum(c.score::smallint) OVER ()",
        "'ab '::char(5) = 'ab'::char(5)",
        "length('ab '::char(5)), octet_length(cast('ab' AS character(5)))",
        "'ab'::char(5) || '|'",
        "'ab '::bpchar = 'ab'",
        "c.name::char(3)",
    ],
)
def test_is_refused(cluster, select):
    sql = f"SELECT {select} FROM customers c WHERE {CUSTOMERS}"
    with cluster.ref() as ref:
        assert not isinstance(answer(ref, sql), str)
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            assert answer(conn, sql) == "0A000", protocol


# Batch 11.


@pytest.mark.parametrize(
    "select, sqlstate",
    [
        (f"max(ln({f8(0)}))", "2201E"),
        (f"max(ln({f8(-1)}))", "2201E"),
        (f"max(log({f8(-1)}))", "2201E"),
        (f"max(log10({f8(0)}))", "2201E"),
        (f"max(sqrt({f8(-1)}))", "2201F"),
        (f"max(exp({f8(1000)}))", "22003"),
        (f"max(exp({f8(-1000)}))", "22003"),
    ],
)
def test_float_functions_fail_as_on_postgres(cluster, select, sqlstate):
    assert check(cluster, select) == sqlstate


@pytest.mark.parametrize(
    "select",
    [
        f"ln({f8(2)}), log({f8(1000)}), log10({f8(0.001)}), sqrt({f8(2)}), exp({f8(1)})",
        f"ln({f8('Infinity')}), sqrt({f8('NaN')}), exp({f8('-Infinity')}), cbrt({f8(-8)})",
        # -0 is 0: compared, sorted, counted distinct, ranked. ZERO is -0 or 0.
        f"count(*) FILTER (WHERE {ZERO} = 0), count(*) FILTER (WHERE {ZERO} < 0)",
        f"count(DISTINCT {ZERO}), max(c.score + 0 * {ZERO})",
        f"rank() OVER (ORDER BY {ZERO}), dense_rank() OVER (ORDER BY {ZERO} DESC)",
        f"count(*) OVER (PARTITION BY {ZERO})",
        # A float next to a numeric is a double precision.
        f"{f8(0.7)} > 0.5, {f8(0.7)} * 1.5, {f8(0.7)} + 1.1, {f8(1e20)} - 1.5, {f8(7)} / 2.5",
        f"{f4(0.7)} * 1.5, 1.5 * {f4(1.1)}, {f8(0.7)} = 0.7",
        f"count(*) FILTER (WHERE {f4(0.7)} > 0.7), count(*) FILTER (WHERE {f4(0.5)} = 0.5)",
        f"{f8(0.1)} * c.score::numeric(5,2), {f8(2.5)} + (c.score * 1.25)",
        # Two columns of one name.
        "c.score, c.score",
        "c.score::int, c.score::bigint",
    ],
)
def test_floats_and_names_are_answered_as_on_postgres(cluster, select):
    assert not isinstance(check(cluster, select), str)
