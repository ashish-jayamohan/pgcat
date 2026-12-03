"""Times DataFusion answers on the rows of every shard are in the
session's TimeZone, as Postgres's are: a timestamptz's date, time of
day, truncation and parts, and the timestamptz itself as written. A
TimeZone pgcat can't read, and to_char, are refused.
"""

import time

import psycopg
import pytest

from sharded import PIPELINED, PROTOCOLS, SCHEMA, Sharded, _answer, _same, _show, rows, running

PORT = 6508

# A subquery that a shard can't answer alone, so DataFusion does.
ORDERS = "o.customer_id NOT IN (SELECT c.customer_id FROM customers c WHERE c.score > 50)"
CUSTOMERS = "c.customer_id NOT IN (SELECT o.customer_id FROM orders o WHERE o.amount > 20)"

# Postgres writes `SET TIME ZONE -8` as `<-08>+08`; and one with :30. It
# keeps `+05:30` as written, as POSIX does: 5:30 behind UTC.
ZONES = ["America/Los_Angeles", "Asia/Kolkata", "-8", "+05:30", "UTC"]


# Instants from before zones had whole minutes: Los Angeles was 7:52:58
# behind UTC until 1883, and Monrovia 0:44:30 until 1972.
ERAS = """
CREATE TABLE eras (
    customer_id bigint PRIMARY KEY,
    at timestamptz
);
"""


def eras():
    import datetime

    utc = datetime.timezone.utc
    at = [datetime.datetime(1880, 1, 1, 12, tzinfo=utc), datetime.datetime(1960, 1, 1, 12, tzinfo=utc)]
    at += [datetime.datetime(2024, 6, 1, 12, 30, 15, 250000, tzinfo=utc), None]
    return {"eras": (["customer_id", "at"], [(i, a) for i, a in enumerate(at, 1)])}


@pytest.fixture(scope="module")
def cluster():
    cluster = Sharded("df_timezone", port=PORT)
    cluster.pgcat.log_level = "debug"
    with running(cluster.create(SCHEMA + ERAS).load(rows()).load(eras())) as cluster:
        yield cluster


def set_zone(conn, zone):
    conn.execute(f"SET TIME ZONE {zone}" if zone.startswith("-") else f"SET TIME ZONE '{zone}'")


def check(cluster, zone, sql, ordered, binary=False, params=None):
    """pgcat, in DataFusion, answers `sql` in a session of the TimeZone
    as the reference does, over every protocol, twice."""
    with cluster.ref() as ref:
        set_zone(ref, zone)
        expected = _answer(ref, sql, params, binary=binary)
    protocols = ("extended", "prepared") if binary else PROTOCOLS
    for protocol in protocols:
        with cluster.connect(protocol) as conn:
            set_zone(conn, zone)
            for run in ("first", "second"):
                since = len(cluster.pgcat.logs())
                got = _answer(conn, sql, params, protocol == PIPELINED, binary=binary)
                assert _same(got, expected, ordered), (
                    f"{zone}, {protocol} protocol, {run} run{', binary' if binary else ''} of: {sql}\n"
                    f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
                )
                # pgcat writes its log a moment after.
                deadline = time.monotonic() + 2
                while "datafusion execute" not in cluster.pgcat.logs()[since:]:
                    assert time.monotonic() < deadline, "not run in DataFusion"
                    time.sleep(0.05)


@pytest.mark.parametrize("zone", ZONES)
@pytest.mark.parametrize(
    "sql,ordered",
    [
        # As written, and its date, time of day and wall clock time.
        (
            "SELECT o.order_id, o.placed, o.placed::date AS d, o.placed::time AS t,"
            f" o.placed::timestamp AS n FROM orders o WHERE {ORDERS} ORDER BY o.order_id LIMIT 40",
            True,
        ),
        # Truncated and grouped by.
        (
            "SELECT date_trunc('day', o.placed) AS day, date_trunc('month', o.placed) AS month,"
            f" count(*) FROM orders o WHERE {ORDERS} GROUP BY 1, 2",
            False,
        ),
        # Parts.
        (
            "SELECT extract(hour FROM o.placed)::int AS h, date_part('dow', o.placed)::int AS dow,"
            f" count(*) FROM orders o WHERE {ORDERS} GROUP BY 1, 2",
            False,
        ),
        # In another zone.
        (
            "SELECT o.order_id, o.placed AT TIME ZONE 'Asia/Tokyo' AS tokyo"
            f" FROM orders o WHERE {ORDERS} ORDER BY o.order_id LIMIT 40",
            True,
        ),
        # A time without a zone is the session's.
        (
            f"SELECT count(*) FROM orders o WHERE {ORDERS}"
            " AND o.placed >= '2024-03-10' AND o.placed < '2024-03-11 12:00'",
            False,
        ),
        # A date truncated is the timestamptz of its midnight.
        (
            "SELECT c.customer_id, date_trunc('week', c.joined) AS w, date_trunc('month', c.joined) AS m,"
            f" date_trunc('quarter', c.joined) AS q FROM customers c WHERE {CUSTOMERS} ORDER BY 1 LIMIT 40",
            True,
        ),
        # And so is a date's midnight.
        (
            "SELECT count(*) FROM orders o JOIN customers c ON c.customer_id = o.customer_id"
            f" WHERE {ORDERS} AND o.placed < c.joined",
            False,
        ),
        # And a timestamp's wall clock time.
        (
            "SELECT count(*) FROM orders o JOIN customers c ON c.customer_id = o.customer_id"
            f" WHERE {ORDERS} AND o.placed < c.joined + time '12:00'",
            False,
        ),
    ],
)
def test_times_are_in_the_session_zone(cluster, zone, sql, ordered):
    check(cluster, zone, sql, ordered)


@pytest.mark.parametrize("zone", ["America/Los_Angeles", "Asia/Kolkata"])
def test_binary_times_are_in_the_session_zone(cluster, zone):
    sql = (
        "SELECT o.order_id, o.placed, o.placed::date AS d, o.placed::timestamp AS n"
        f" FROM orders o WHERE {ORDERS} ORDER BY o.order_id LIMIT 40"
    )
    check(cluster, zone, sql, True, binary=True)


@pytest.mark.parametrize("zone", ["America/Los_Angeles", "Africa/Monrovia", "Asia/Kolkata"])
def test_an_offset_in_seconds_is_read(cluster, zone):
    sql = (
        "SELECT e.customer_id, e.at, e.at::date AS d FROM eras e WHERE e.customer_id NOT IN"
        " (SELECT c.customer_id FROM customers c WHERE c.score > 50) ORDER BY 1"
    )
    check(cluster, zone, sql, True)
    check(cluster, zone, sql, True, binary=True)


@pytest.mark.parametrize("zone", ZONES)
def test_a_parameter_without_a_zone_is_in_the_session_zone(cluster, zone):
    # Three hours after the first order, as the session's clock reads it.
    with cluster.ref() as ref:
        set_zone(ref, zone)
        (placed,) = ref.execute(
            f"SELECT (min(o.placed) + interval '3 hours')::timestamp::text FROM orders o WHERE {ORDERS}"
        ).fetchone()
    sql = f"SELECT o.placed < %s AS before, count(*) FROM orders o WHERE {ORDERS} GROUP BY 1"
    check(cluster, zone, sql, False, params=[placed])


@pytest.mark.parametrize(
    "zone, sql",
    [
        # A POSIX rule pgcat can't read: every statement it would answer.
        ("EST5EDT,M3.2.0,M11.1.0", f"SELECT o.placed::date FROM orders o WHERE {ORDERS}"),
        # Its format isn't Postgres's.
        ("UTC", f"SELECT to_char(o.placed, 'YYYY') FROM orders o WHERE {ORDERS}"),
        ("UTC", f"SELECT to_char(c.joined, 'YYYY-MM') FROM customers c WHERE {CUSTOMERS}"),
        ("UTC", f"SELECT to_char(o.placed::timestamp, 'YYYY') FROM orders o WHERE {ORDERS}"),
        ("UTC", f"SELECT to_char(o.amount, '999.99') FROM orders o WHERE {ORDERS}"),
        ("UTC", f"SELECT to_char(interval '1 day', 'DD') FROM orders o WHERE {ORDERS}"),
        # And neither is Arrow's text of a time, nor of a date.
        ("UTC", f"SELECT o.placed::varchar FROM orders o WHERE {ORDERS}"),
        ("UTC", f"SELECT o.placed::timestamp::text FROM orders o WHERE {ORDERS}"),
        ("UTC", f"SELECT o.placed::time::text FROM orders o WHERE {ORDERS}"),
        ("UTC", f"SELECT 'on ' || o.placed::date FROM orders o WHERE {ORDERS}"),
    ],
)
def test_what_pgcat_cant_answer_is_refused(cluster, zone, sql):
    with cluster.connect("simple") as conn:
        set_zone(conn, zone)
        with pytest.raises(psycopg.Error) as refused:
            conn.execute(sql)
        assert refused.value.sqlstate == "0A000", str(refused.value)
        # The connection goes on.
        assert conn.execute("SELECT 1").fetchall() == [(1,)]
