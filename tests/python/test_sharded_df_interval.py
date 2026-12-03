"""Reference-checked tests for intervals and numeric scale in DataFusion."""

from datetime import datetime, timezone
from decimal import Decimal

import psycopg
import pytest

from sharded import Sharded, running


SCHEMA = """
CREATE TABLE events (
    customer_id bigint PRIMARY KEY,
    grp text,
    k integer,
    placed timestamp,
    balance numeric(12, 2)
);
"""

ROWS = [
    (1, "a", 10, datetime(2023, 1, 1, 10, 0, 0), Decimal("79.45")),
    (2, "a", 20, datetime(2023, 6, 15, 12, 30, 15, 123456), Decimal("120.75")),
    (3, "a", 30, datetime(2024, 2, 20, 8, 15, 0), Decimal("-4.50")),
    (4, "b", 10, datetime(2024, 9, 1, 0, 0, 0), Decimal("100.00")),
    (5, "b", 20, datetime(2025, 1, 10, 23, 59, 59), Decimal("0.00")),
    (6, "b", 30, None, None),
]


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("df_interval_scale", port=6554)
    sharded.create(SCHEMA).load(
        {"events": (["customer_id", "grp", "k", "placed", "balance"], ROWS)}
    )
    with running(sharded):
        yield sharded


@pytest.mark.parametrize(
    "sql",
    [
        # Timestamp +/- interval producing timestamp (not interval) still works.
        "SELECT a.customer_id, a.placed + interval '1 day' "
        "FROM events a JOIN events b ON a.k = b.k "
        "WHERE a.placed > timestamp '2023-01-01 00:00:00' + interval '1 day' "
        "ORDER BY a.customer_id ASC, b.customer_id ASC LIMIT 5",
        # least / greatest with matching numeric scale still match Postgres.
        "SELECT a.customer_id, least(a.balance, 100.00), greatest(a.balance, 0.00) "
        "FROM events a JOIN events b ON a.k = b.k "
        "ORDER BY a.customer_id ASC, b.customer_id ASC LIMIT 5",
    ],
)
def test_safe_interval_and_numeric_queries_match_reference(cluster, sql):
    cluster.check(sql, ordered=True)


@pytest.mark.parametrize(
    "sql",
    [
        # HIGH: interval comparison compares (months, days, nanos) field by field.
        "SELECT a.customer_id, interval '25 hours' > interval '1 day' "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id FROM events a JOIN events b ON a.k = b.k "
        "WHERE now()::timestamp - a.placed > interval '1 day'",
        "SELECT a.customer_id FROM events a JOIN events b ON a.k = b.k "
        "ORDER BY (now()::timestamp - a.placed) LIMIT 3",
        # MEDIUM: interval text output and interval output columns differ from Postgres.
        "SELECT a.customer_id, (now()::timestamp - a.placed)::text "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, now()::timestamp - a.placed "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        # MEDIUM: numeric scale mismatches on trunc(numeric), least/greatest, stddev/variance(int).
        "SELECT a.customer_id, trunc(a.balance) "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, round(a.balance) "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, ceil(a.balance) "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, floor(a.balance) "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, least(a.balance, 100) "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT a.customer_id, greatest(a.balance, 100) "
        "FROM events a JOIN events b ON a.k = b.k LIMIT 3",
        "SELECT grp, stddev(k), count(DISTINCT customer_id) FROM events GROUP BY grp",
        "SELECT grp, var_samp(k), count(DISTINCT customer_id) FROM events GROUP BY grp",
        "SELECT grp, variance(k), count(DISTINCT customer_id) FROM events GROUP BY grp",
        "SELECT grp, stddev_pop(balance), count(DISTINCT customer_id) FROM events GROUP BY grp",
        # Subqueries must also be guarded.
        "SELECT a.customer_id FROM events a JOIN events b ON a.k = b.k "
        "WHERE (SELECT interval '25 hours' > interval '1 day') LIMIT 3",
    ],
)
@pytest.mark.parametrize("protocol", ["simple", "extended", "prepared"])
def test_unsafe_interval_and_numeric_scale_are_refused(cluster, sql, protocol):
    with cluster.connect(protocol) as conn:
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            conn.execute(sql).fetchall()
