"""Aggregates that every shard computes a part of, and pgcat merges: avg,
HAVING, DISTINCT, count(DISTINCT), and ORDER BY an aggregate. Each answer
has to be the unsharded reference's, over every protocol."""

import decimal

import psycopg
import pytest

from sharded import PIPELINED, PROTOCOLS, SCHEMA, Sharded, _answer, _same, _show, rows

PORT = 6540

# Floats and integers of every width, for the types avg returns.
READINGS = """
CREATE TABLE readings (
    customer_id bigint NOT NULL,
    kind text NOT NULL,
    reading float8,
    small smallint,
    big bigint,
    tiny float8,
    huge float8
);
"""


def readings():
    """Floats that sum exactly whatever the order: quarters."""
    kinds = ["a", "b", "c"]
    values = [
        (
            c,
            kinds[c % 3],
            None if c % 7 == 0 else (c % 13) * 0.25 - 1,
            None if c % 5 == 0 else c % 9 - 4,
            c * 1_000_000_007,
            (c % 5) * 2.0**-20,
            (c % 4) * 2.0**60,
        )
        for c in range(1, 241)
    ]
    return {"readings": (["customer_id", "kind", "reading", "small", "big", "tiny", "huge"], values)}


# NaN and the infinities, which Postgres sums and orders and never fails.
SPECIALS = """
CREATE TABLE specials (
    customer_id bigint NOT NULL,
    grp text NOT NULL,
    num numeric,
    f8 float8
);
"""


def specials():
    """Each group has rows on every shard: customer_id 1 to 12, 4 a group."""
    n = decimal.Decimal
    values = {
        "nan": ["1.5", "NaN", "-2", "7"],
        "inf": ["Infinity", "1.25", "3", "-1"],
        "neg": ["-Infinity", "5", "Infinity", "2"],
        "both": ["-Infinity", "-Infinity", "NaN", "Infinity"],
    }
    data = [
        (c * 4 + i + 1, grp, n(v), float(v))
        for c, (grp, vs) in enumerate(values.items())
        for i, v in enumerate(vs)
    ]
    return {"specials": (["customer_id", "grp", "num", "f8"], data)}


# Times and text, whose min and max pgcat picks by their bytes.
MOMENTS = """
CREATE TABLE moments (
    customer_id bigint NOT NULL,
    grp text NOT NULL,
    d date,
    ts timestamp,
    tz timestamptz,
    t text
);
"""


REALS = """
CREATE TABLE reals (
    customer_id bigint NOT NULL,
    kind text NOT NULL,
    r real,
    n numeric(10, 3),
    nv numeric,
    wide real
);
"""


def reals():
    """Reals of 0.1 to 1.9, whose sums in float8 are exact in any order, and
    `wide` ones of all sizes, whose aren't. `nv` is a numeric that pgcat
    has no type of DataFusion's for."""
    kinds = ["a", "b", "c", "d"]
    data = [
        (
            c,
            kinds[c % 4],
            None if c % 11 == 0 else (c % 19 + 1) / 10,
            (c % 23) / 8,
            c / 7 if c % 5 else None,
            (-1) ** c * 10.0 ** (c % 30 - 15) * 1.1,
        )
        for c in range(1, 201)
    ]
    return {"reals": (["customer_id", "kind", "r", "n", "nv", "wide"], data)}


NUMS = """
CREATE TABLE nums (
    customer_id bigint NOT NULL,
    g text,
    v numeric,
    t text COLLATE "en_US",
    f float8
);
"""


def nums():
    """For count(DISTINCT): 1, 1.0 and 1.00 on all the shards, the same
    values on each, NULLs, a group `n` of NULLs only, texts that are equal
    but for case or accents, and -0 and 0."""
    texts = ["a", "A", "ä", "a ", "b", None]
    values = ["1", "1.0", "1.00", "2.5", None, "-3"]
    floats = [0.0, -0.0, 1.5, None, float("nan"), 2.0]
    data = [
        (c, ["x", "y", "z"][c % 3], values[c % 6], texts[c % 6 if c % 7 else 1], floats[c % 6])
        for c in range(1, 61)
    ]
    data += [(c, "n", None, None, None) for c in range(61, 71)]
    return {"nums": (["customer_id", "g", "v", "t", "f"], data)}


WORDS = """
CREATE TABLE words (
    customer_id bigint NOT NULL,
    grp text NOT NULL,
    w text COLLATE "en-x-icu"
);
"""


def words():
    """Mixed case in a locale's order: there a shard's min can be 'a' and
    hide the 'A' or 'B' that is least by bytes."""
    each = ["apple", "Banana", "banana", "Apple", "b", "B", "a", "A", "z", "Z", None, "_"]
    data = [
        (g * len(each) + i + 1, grp, w)
        for g, grp in enumerate(["one", "two"])
        for i, w in enumerate(each[g:] + each[:g])
    ]
    return {"words": (["customer_id", "grp", "w"], data)}


def moments():
    """Each group has rows on every shard: customer_id 1 to 12, 4 a group.
    01:30-07 is before 01:10-08, though its text sorts after it."""
    values = {
        "dst": [
            ("2026-11-01", "2026-11-01 01:30:00", "2026-11-01 01:30:00-07", "Zurich"),
            ("2026-10-31", "2026-11-01 01:10:00", "2026-11-01 01:10:00-08", "Zürich"),
            ("1999-12-31", "1999-12-31 23:59:59.5", "1999-12-31 23:59:59.25+00", "zurich"),
            (None, None, None, None),
        ],
        "case": [
            ("2000-01-01", "2000-01-01 00:00:00.000001", "2000-01-01 00:00:00+05:30", "a"),
            ("0001-01-01", "0001-01-01 00:00:00", "0001-01-02 00:00:00+00", "B"),
            ("9999-12-31", "9999-12-31 23:59:59.999999", "9999-12-31 00:00:00+00", ""),
            ("2024-02-29", "2024-02-29 12:00:00", "2024-02-29 12:00:00-12", "b"),
        ],
        "none": [(None, None, None, None)] * 4,
    }
    data = [
        (c * 4 + i + 1, grp, *v)
        for c, (grp, vs) in enumerate(values.items())
        for i, v in enumerate(vs)
    ]
    return {"moments": (["customer_id", "grp", "d", "ts", "tz", "t"], data)}


@pytest.fixture(scope="module")
def cluster():
    cluster = Sharded("pushagg", port=PORT).create(SCHEMA + READINGS + SPECIALS + MOMENTS + WORDS + REALS + NUMS)
    cluster.load(rows()).load(readings()).load(specials()).load(moments()).load(words()).load(reals()).load(nums()).start()
    yield cluster
    cluster.stop()


@pytest.mark.parametrize(
    "sql",
    [
        # integer, numeric, bigint and float inputs
        "SELECT region, avg(score) FROM customers GROUP BY region",
        "SELECT region, avg(balance) FROM customers GROUP BY region",
        "SELECT status, avg(amount), count(*) FROM orders GROUP BY status",
        "SELECT kind, avg(big), avg(small), avg(reading) FROM readings GROUP BY kind",
        # an alias, FILTER, other aggregates around it, a key not shown
        "SELECT region AS r, avg(score) AS mean, sum(score), max(balance) FROM customers GROUP BY region",
        "SELECT region, avg(score) FILTER (WHERE score > 50) FROM customers GROUP BY region",
        "SELECT avg(balance) FROM customers GROUP BY region",
        # groups whose rows are all NULL, and no groups at all
        "SELECT region, avg(score) FROM customers WHERE score IS NULL GROUP BY region",
        "SELECT region, avg(score) FROM customers WHERE score > 1000 GROUP BY region",
        # without a GROUP BY: one row, NULL of no rows
        "SELECT avg(score) FROM customers",
        "SELECT avg(score), count(*), avg(balance) FROM customers",
        "SELECT avg(reading), avg(big), avg(small) FROM readings",
        "SELECT avg(score) FROM customers WHERE score > 1000",
        "SELECT avg(amount) FROM orders o JOIN customers c USING (customer_id) WHERE c.region = 'north'",
    ],
)
def test_avg(cluster, sql):
    cluster.check(sql)


@pytest.mark.parametrize(
    "sql, params",
    [
        ("SELECT region, avg(score) FROM customers WHERE score > %s GROUP BY region", (40,)),
        ("SELECT avg(balance) FROM customers WHERE score < %s", (30,)),
        ("SELECT avg(reading) FROM readings WHERE kind = %s", ("b",)),
    ],
)
def test_avg_with_parameters(cluster, sql, params):
    cluster.check(sql, params)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT joined, avg(score) FROM customers GROUP BY joined ORDER BY joined DESC LIMIT 6",
        "SELECT score, avg(balance) FROM customers GROUP BY score ORDER BY score DESC LIMIT 5",
        "SELECT score, avg(balance) FROM customers GROUP BY score ORDER BY score LIMIT 4 OFFSET 3",
    ],
)
def test_avg_in_order(cluster, sql):
    cluster.check(sql, ordered=True)


def test_avg_in_binary(cluster):
    """A client that asks for binary values gets avg's as Postgres sends them."""
    sql = "SELECT kind, avg(small), avg(big), avg(reading) FROM readings GROUP BY kind ORDER BY kind"
    with cluster.ref() as ref:
        expected = ref.cursor(binary=True).execute(sql).fetchall()
    with cluster.connect("extended") as conn:
        for _ in range(2):
            assert conn.cursor(binary=True).execute(sql).fetchall() == expected


@pytest.mark.parametrize(
    "sql",
    [
        # Postgres writes these with an exponent: 1.9073486328125e-06, 1.152921504606847e+18.
        "SELECT kind, avg(tiny), avg(huge) FROM readings GROUP BY kind",
        "SELECT avg(tiny), avg(huge) FROM readings",
        "SELECT kind, sum(tiny), sum(huge) FROM readings GROUP BY kind",
    ],
)
def test_floats_of_any_size(cluster, sql):
    cluster.check(sql)



@pytest.mark.parametrize(
    "sql",
    [
        "SELECT kind, avg(tiny), avg(huge), sum(huge), sum(tiny) FROM readings GROUP BY kind",
        "SELECT avg(tiny), avg(huge), sum(huge), min(tiny), max(huge) FROM readings",
        # The scale of a numeric avg: 0.48000000000000000000, not 0.480000.
        "SELECT avg(amount) FROM orders",
        "SELECT status, avg(amount), avg(customer_id) FROM orders GROUP BY status",
        "SELECT kind, avg(small), avg(big) FROM readings GROUP BY kind",
    ],
)
def test_values_are_written_as_postgres_writes_them(cluster, sql):
    """The text on the wire, not what a driver reads it as: 1e+18, 1.9073486328125e-06, the
    scale of a numeric."""

    def written(conn, mode):
        pgconn = conn.pgconn
        if mode == "simple":
            result = pgconn.exec_(sql.encode())
        elif mode == "extended":
            result = pgconn.exec_params(sql.encode(), [])
        else:
            pgconn.prepare(b"written", sql.encode())
            result = pgconn.exec_prepared(b"written", [])
        rows = [[result.get_value(row, column) for column in range(result.nfields)] for row in range(result.ntuples)]
        types = [result.ftype(column) for column in range(result.nfields)]
        return types, sorted(rows, key=repr)

    for mode in ("simple", "extended", "prepared"):
        with cluster.ref() as ref:
            expected = written(ref, mode)
        with cluster.connect("simple") as conn:
            assert written(conn, mode) == expected, mode


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT region, count(*) FROM customers GROUP BY region HAVING count(*) > 35",
        "SELECT status, sum(amount) FROM orders GROUP BY status HAVING sum(amount) >= 1000 AND count(*) < 400",
        "SELECT region, avg(score) FROM customers GROUP BY region HAVING avg(score) > 50",
        "SELECT region FROM customers GROUP BY region HAVING 45 <= avg(balance)",
        "SELECT score, count(*) FROM customers GROUP BY score HAVING score <> 3 AND max(balance) > 100",
        "SELECT kind, sum(reading) FROM readings GROUP BY kind HAVING sum(reading) > 10.5",
        # a NULL is never true
        "SELECT region, avg(score) FROM customers WHERE score IS NULL GROUP BY region HAVING avg(score) > 0",
        # without a GROUP BY: the one group, or none
        "SELECT count(*) FROM customers HAVING count(*) > 0",
        "SELECT count(*), avg(score) FROM customers HAVING count(*) > 1000000",
        "SELECT region, count(*) FROM customers GROUP BY region HAVING count(*) >= 30::int8",
    ],
)
def test_having(cluster, sql):
    cluster.check(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT kind, avg(nv) FROM reals GROUP BY kind HAVING count(*) > 50 OR avg(n) < 1.4",
        "SELECT kind, avg(nv) FROM reals GROUP BY kind HAVING NOT (avg(n) > 1.4) AND kind IS NOT NULL",
        "SELECT kind, avg(nv) FROM reals GROUP BY kind HAVING NOT (avg(n) > 1.45 OR sum(r) < 9)",
        "SELECT kind, avg(nv) FROM reals GROUP BY kind "
        "HAVING (avg(n) > 1.4 AND sum(r) > 9) OR (avg(n) <= 1.4 AND sum(r) <= 9)",
        "SELECT kind, avg(nv) FROM reals GROUP BY kind HAVING kind IS NULL",
        # A NULL is neither true nor false, and NOT of it neither.
        "SELECT kind, avg(nv) FROM reals WHERE customer_id % 5 = 0 GROUP BY kind "
        "HAVING NOT (avg(nv) > 0)",
        "SELECT kind, avg(nv) FROM reals WHERE customer_id % 5 = 0 GROUP BY kind "
        "HAVING avg(nv) > 0 OR count(*) > 0",
        "SELECT kind, avg(nv) FROM reals WHERE customer_id % 5 = 0 GROUP BY kind "
        "HAVING avg(nv) IS NULL AND NOT (avg(nv) IS NOT NULL)",
        "SELECT kind, avg(nv) FROM reals WHERE customer_id % 5 = 0 GROUP BY kind "
        "HAVING avg(nv) > 0 AND count(*) > 0",
        "SELECT kind, count(*), max(nv) FROM reals WHERE customer_id < 30 GROUP BY kind "
        "HAVING max(nv) IS NULL OR count(r) = 7",
        "SELECT avg(nv) FROM reals HAVING NOT (count(*) < 10) OR avg(r) IS NULL",
        "SELECT kind, avg(nv) FROM reals GROUP BY kind "
        "HAVING avg(n) > 1.4 OR avg(r) IS NULL ORDER BY avg(nv) DESC LIMIT 3",
    ],
)
def test_having_with_or_not_and_is_null(cluster, sql):
    """SQL's three values: a comparison with a NULL is neither true nor
    false, and the group is kept only if the HAVING is true."""
    cluster.check(sql, ordered="ORDER BY" in sql)


@pytest.mark.parametrize(
    "sql, params",
    [
        ("SELECT region, count(*) FROM customers GROUP BY region HAVING count(*) > %s", (40,)),
        ("SELECT region, avg(score) FROM customers GROUP BY region HAVING avg(score) > %s", (50.5,)),
        ("SELECT region, avg(score) FROM customers GROUP BY region HAVING avg(score) > %s::numeric", (50.5,)),
        ("SELECT kind, count(*) FROM readings WHERE big > %s GROUP BY kind HAVING min(small) < %s", (10, 0)),
    ],
)
def test_having_with_parameters(cluster, sql, params):
    cluster.check(sql, params)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT score, count(*) FROM customers GROUP BY score ORDER BY count(*) DESC, score",
        "SELECT score, count(*) FROM customers GROUP BY score ORDER BY 2 DESC, 1 LIMIT 5",
        "SELECT score, count(*) AS n FROM customers GROUP BY score ORDER BY n, score DESC LIMIT 3 OFFSET 2",
        "SELECT score, sum(balance) AS total FROM customers GROUP BY score ORDER BY total DESC, score LIMIT 4",
        "SELECT kind, avg(reading) FROM readings GROUP BY kind ORDER BY avg(reading) NULLS FIRST",
        "SELECT kind, sum(reading) FROM readings GROUP BY kind ORDER BY sum(reading) DESC",
        # an aggregate the client doesn't get
        "SELECT kind, max(small) FROM readings GROUP BY kind ORDER BY min(big) DESC",
        # top-N of what a HAVING keeps
        "SELECT score, count(*) FROM customers GROUP BY score HAVING count(*) > 5 ORDER BY count(*) DESC, score LIMIT 3",
        "SELECT kind, count(*) FROM readings GROUP BY kind HAVING count(*) > 0 ORDER BY kind DESC LIMIT 2",
    ],
)
def test_order_by_aggregate(cluster, sql):
    cluster.check(sql, ordered=True)


@pytest.mark.parametrize("column", ["num", "f8"])
@pytest.mark.parametrize("aggregate", ["sum", "min", "max", "avg"])
def test_nan_and_infinity_as_postgres(cluster, aggregate, column):
    """NaN is the greatest, Infinity and -Infinity sum to NaN, and an avg of
    an infinity is it."""
    cluster.check(f"SELECT grp, {aggregate}({column}) FROM specials GROUP BY grp")
    cluster.check(f"SELECT {aggregate}({column}) FROM specials")
    cluster.check(f"SELECT {aggregate}({column}) FROM specials WHERE grp <> 'both'")
    order = f"SELECT grp, {aggregate}({column}) FROM specials GROUP BY grp ORDER BY 2 DESC, 1"
    cluster.check(order, ordered=True)


def _check_ref(cluster, sql, ref_sql, params=None, ordered=False):
    """Like `cluster.check`, but runs `ref_sql` (with explicit COLLATE "C")
    on the reference DB so text min/max/ORDER BY comparisons are locale-independent."""
    with cluster.ref() as ref:
        expected = _answer(ref, ref_sql, params)
    simple_expected = None
    if params is not None:
        with cluster.ref(cursor_factory=psycopg.ClientCursor) as ref:
            simple_expected = _answer(ref, ref_sql, params)
    for protocol in PROTOCOLS:
        want = simple_expected if protocol == "simple" and simple_expected is not None else expected
        with cluster.connect(protocol) as conn:
            for run in ("first", "second"):
                got = _answer(conn, sql, params, protocol == PIPELINED)
                assert _same(got, want, ordered), (
                    f"{protocol} protocol, {run} run of: {sql}\nparams: {params}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(want)}"
                )


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT min(joined) FROM customers",
        "SELECT max(name) FROM customers",
        "SELECT min(placed) FROM orders WHERE amount > 1",
        "SELECT region, min(joined), max(name) FROM customers GROUP BY region",
        "SELECT grp, min(d), max(d), min(ts), max(ts), min(tz), max(tz), min(t), max(t) "
        "FROM moments GROUP BY grp",
        "SELECT min(d), max(ts), min(tz), max(tz), min(t), max(t), count(*) FROM moments",
        "SELECT max(tz) FILTER (WHERE grp <> 'dst'), min(t) FILTER (WHERE t > 'a') FROM moments",
        "SELECT grp, max(tz), avg(customer_id) FROM moments GROUP BY grp ORDER BY grp",
        "SELECT grp, min(tz), max(t) FROM moments GROUP BY grp ORDER BY count(t) DESC, grp",
        "SELECT min(tz), max(d) FROM moments WHERE grp = 'none'",
    ],
)
def test_min_and_max_of_times_and_text(cluster, sql):
    ref_sql = (
        sql.replace("max(name)", 'max(name COLLATE "C")')
        .replace("min(t)", 'min(t COLLATE "C")')
        .replace("max(t)", 'max(t COLLATE "C")')
    )
    _check_ref(cluster, sql, ref_sql, ordered="ORDER BY" in sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT grp, min(w), max(w) FROM words GROUP BY grp",
        "SELECT min(w), max(w) FROM words",
        "SELECT max(w) FILTER (WHERE w <> 'z') FROM words",
    ],
)
def test_min_and_max_of_text_are_by_bytes(cluster, sql):
    """pgcat merges text byte by byte, so the min and max of a column with a
    locale's collation are COLLATE "C"'s, not the locale's."""
    by_bytes = sql.replace("(w)", '(w COLLATE "C")')
    with cluster.ref() as ref:
        expected = sorted(ref.execute(by_bytes).fetchall())
        assert expected != sorted(ref.execute(sql).fetchall()), "the test needs a locale order"
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            assert sorted(conn.execute(sql).fetchall()) == expected, protocol


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT region, avg(balance) FROM customers GROUP BY region "
        "ORDER BY region NULLS FIRST LIMIT %s OFFSET %s",
        "SELECT region, avg(balance) FROM customers GROUP BY region "
        "ORDER BY avg(balance) DESC, region LIMIT %s OFFSET %s",
        "SELECT region, avg(balance) FROM customers GROUP BY region ORDER BY region LIMIT %s",
        "SELECT region, avg(balance) FROM customers GROUP BY region ORDER BY region OFFSET %s",
        "SELECT region, avg(balance) FROM customers GROUP BY region ORDER BY region LIMIT 3 OFFSET %s",
        "SELECT region, avg(balance) FROM customers GROUP BY region ORDER BY region LIMIT %s OFFSET 2",
        "SELECT order_id, amount FROM orders ORDER BY amount DESC, order_id, customer_id "
        "LIMIT %s OFFSET %s",
    ],
)
@pytest.mark.parametrize(
    "params", [(3, 2), (0, 1), (None, 2), (2, None), (100, 10**6), (2**62, 2**62), (2**63 - 1, 5)]
)
def test_limit_and_offset_parameters(cluster, sql, params):
    """A LIMIT or an OFFSET that is a parameter: shards send what the client
    may get, pgcat skips and stops as Postgres does. avg(numeric) has
    Postgres's digits only when the shards group."""
    ref_sql = sql.replace("ORDER BY region", 'ORDER BY region COLLATE "C"').replace(
        ", region LIMIT", ', region COLLATE "C" LIMIT'
    )
    _check_ref(cluster, sql, ref_sql, params[: sql.count("%s")], ordered=True)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT kind, avg(r) FROM reals GROUP BY kind",
        "SELECT kind, avg(r), avg(n), avg(nv), count(*) FROM reals GROUP BY kind ORDER BY kind",
        "SELECT avg(r), sum(n), avg(nv) FROM reals",
        "SELECT avg(r) FILTER (WHERE customer_id > 50), avg(nv) FROM reals",
        "SELECT kind, avg(r) FROM reals GROUP BY kind HAVING avg(r) > 0.9 ORDER BY avg(r) DESC",
        "SELECT avg(r), avg(nv) FROM reals WHERE kind = 'none'",
    ],
)
def test_the_avg_of_a_real_is_of_its_float8_sum(cluster, sql):
    """Postgres adds reals up as float8s, and so do the shards: a statement
    with one merges, here with a numeric that only the shards read."""
    cluster.check(sql, ordered="ORDER BY" in sql)


def test_the_avg_of_reals_of_all_sizes_may_differ_in_its_last_digit(cluster):
    """Each shard adds up its own reals, and pgcat their sums: in another
    order than Postgres, so a sum that rounds may round otherwise."""
    sql = "SELECT kind, avg(wide), avg(nv) FROM reals GROUP BY kind ORDER BY kind"
    with cluster.ref() as ref:
        expected = ref.execute(sql).fetchall()
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            got = conn.execute(sql).fetchall()
        assert [(k, nv) for k, _, nv in got] == [(k, nv) for k, _, nv in expected], protocol
        for (_, avg, _), (_, want, _) in zip(got, expected):
            assert avg == pytest.approx(want, rel=1e-15, abs=1e-30), protocol


@pytest.mark.parametrize(
    "sql, params",
    [
        ("SELECT g, count(DISTINCT v), avg(v) FROM nums GROUP BY g", None),
        ("SELECT count(DISTINCT v), count(*) FROM nums", None),
        ("SELECT count(DISTINCT v), count(*) FROM nums WHERE g = 'none'", None),
        ("SELECT g, count(DISTINCT t), avg(v) FROM nums GROUP BY g", None),
        ("SELECT g, count(DISTINCT t) FROM nums GROUP BY g ORDER BY g", None),
        ("SELECT count(DISTINCT t), count(DISTINCT t) FILTER (WHERE g = 'x') FROM nums", None),
        ("SELECT g, count(DISTINCT f), sum(f), avg(v) FROM nums GROUP BY g", None),
        ("SELECT g, count(DISTINCT v), min(v), max(f), count(*), sum(v) FROM nums GROUP BY g", None),
        ("SELECT kind, count(DISTINCT n), avg(nv), sum(n), min(r) FROM reals GROUP BY kind", None),
        (
            "SELECT g, count(DISTINCT v) AS c, avg(v) FROM nums GROUP BY g "
            "HAVING count(DISTINCT v) > 2 ORDER BY count(DISTINCT v) DESC, g LIMIT 2",
            None,
        ),
        (
            "SELECT kind, count(DISTINCT n), avg(nv) FROM reals WHERE customer_id > %s "
            "GROUP BY kind ORDER BY 2 DESC, kind LIMIT %s OFFSET %s",
            (20, 2, 1),
        ),
        ("SELECT g, count(DISTINCT v) FILTER (WHERE customer_id > %s), avg(v) FROM nums GROUP BY g", (30,)),
    ],
)
def test_count_distinct_merges(cluster, sql, params):
    """Each shard groups by x too, and pgcat counts each x once: 1, 1.0 and
    1.00 are one, -0 and 0 are one, text is equal by its bytes, and NULL
    isn't counted. With an unconstrained numeric only the shards read."""
    cluster.check(sql, params, ordered="ORDER BY" in sql)


def test_count_distinct_sends_binary(cluster):
    """In binary, as the client asks."""
    sql = "SELECT g, count(DISTINCT v), avg(v) FROM nums GROUP BY g ORDER BY g"
    with cluster.ref() as ref:
        expected = ref.execute(sql, binary=True).fetchall()
    with cluster.connect("extended") as conn:
        assert conn.execute(sql, binary=True).fetchall() == expected


@pytest.mark.parametrize("limit", [0, 3, 50, None, 2**62])
def test_a_limit_parameter_without_an_order_stops_the_rows(cluster, limit):
    """Any rows, as many as the LIMIT says: the shards' first, appended."""
    sql = "SELECT customer_id FROM customers WHERE customer_id <= 40 LIMIT %s"
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            rows = conn.execute(sql, (limit,)).fetchall()
        assert len(rows) == min(limit if limit is not None else 40, 40), protocol
        assert len(set(rows)) == len(rows) and all(1 <= id <= 40 for (id,) in rows), protocol


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT order_id, amount FROM orders ORDER BY amount DESC, order_id, customer_id "
        "LIMIT %(n)s OFFSET %(o)s",
        # $1 is a numeric, as the WHERE says first.
        "SELECT order_id, amount FROM orders WHERE amount > %(n)s "
        "ORDER BY amount DESC, order_id, customer_id LIMIT %(n)s OFFSET %(o)s",
        "SELECT region, avg(balance) FROM customers GROUP BY region "
        "ORDER BY region LIMIT %(n)s OFFSET %(o)s",
    ],
)
@pytest.mark.parametrize(
    "n, o",
    [
        (decimal.Decimal("5.5"), 1),
        (decimal.Decimal("5"), decimal.Decimal("1.5")),
        (5.5, 1),
        (2, 1),
        (decimal.Decimal("NaN"), 1),
        (" 4 ", "1"),
    ],
)
def test_a_limit_parameter_that_is_no_integer_is_the_shards_or_refused(cluster, sql, n, o):
    """Postgres rounds a numeric or a float LIMIT. pgcat reads it as the
    shards will, or refuses the statement: it never sends other rows."""
    params = {"n": n, "o": o}
    ref_sql = sql.replace("ORDER BY region", 'ORDER BY region COLLATE "C"')
    with cluster.ref() as ref:
        try:
            expected = ref.execute(ref_sql, params).fetchall()
        except psycopg.Error as error:
            expected = error.sqlstate
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn:
            try:
                got = conn.execute(sql, params).fetchall()
            except psycopg.errors.FeatureNotSupported:
                continue
            except psycopg.Error as error:
                got = error.sqlstate
        assert got == expected, protocol


@pytest.mark.parametrize("params", [(-1, 0), (1, -1), (-1, -1), (None, -1)])
def test_negative_limit_and_offset_parameters_fail_as_postgres(cluster, params):
    sql = (
        "SELECT region, avg(balance) FROM customers GROUP BY region "
        "ORDER BY region LIMIT %s OFFSET %s"
    )
    with cluster.ref() as ref, pytest.raises(psycopg.Error) as expected:
        ref.execute(sql, params)
    for protocol in PROTOCOLS:
        with cluster.connect(protocol) as conn, pytest.raises(psycopg.Error) as got:
            conn.execute(sql, params)
        assert (got.value.sqlstate, str(got.value)) == (
            expected.value.sqlstate,
            str(expected.value),
        ), protocol


@pytest.fixture(scope="module")
def small_cluster():
    """A pgcat with 4 kB to hold the groups it sorts in."""
    cluster = Sharded("pushaggmem", port=PORT + 3, pool="scatter_memory_limit = 4096")
    cluster.create(SCHEMA).load(rows()).start()
    yield cluster
    cluster.stop()


def test_order_by_aggregate_holds_the_groups_in_scatter_memory_limit(small_cluster):
    """600 groups are more than 4 kB. With a LIMIT, pgcat only holds the best
    few of them."""
    sql = "SELECT order_id, count(*) FROM orders GROUP BY order_id ORDER BY count(*) DESC, order_id"
    small_cluster.check(sql + " LIMIT 5", ordered=True)
    for protocol in PROTOCOLS:
        with small_cluster.connect(protocol) as conn:
            with pytest.raises(psycopg.errors.ProgramLimitExceeded):
                conn.execute(sql).fetchall()


def test_order_by_aggregate_in_binary(cluster):
    """Binary values are compared as the numbers they are."""
    sql = (
        "SELECT kind, avg(small) FROM readings GROUP BY kind"
        " HAVING avg(small) > -1 AND sum(reading) > 0 ORDER BY avg(big) DESC"
    )
    with cluster.ref() as ref:
        expected = ref.cursor(binary=True).execute(sql).fetchall()
    with cluster.connect("extended") as conn:
        for _ in range(2):
            assert conn.cursor(binary=True).execute(sql).fetchall() == expected
