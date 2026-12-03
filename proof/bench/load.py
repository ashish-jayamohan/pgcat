#!/usr/bin/env python3
"""Load the benchmark schema and deterministic dataset into N shard databases
and one unsharded reference database.

Rows are placed on shards by Postgres hash partitioning (matching pgcat's
`pg_bigint_hash` routing). Safe to re-run: drops and recreates the databases.
"""

import argparse
import os
import time

import psycopg

SCHEMA = """
CREATE TABLE customers (
    customer_id bigint PRIMARY KEY,
    name text NOT NULL,
    region text,
    score integer,
    balance numeric(12, 2) NOT NULL DEFAULT 0,
    joined date
);
CREATE TABLE orders (
    order_id bigint NOT NULL,
    customer_id bigint NOT NULL,
    amount numeric(12, 2) NOT NULL,
    status text NOT NULL,
    placed timestamptz NOT NULL,
    PRIMARY KEY (customer_id, order_id)
);
CREATE TABLE regions (
    region text PRIMARY KEY,
    country text NOT NULL
);
"""

REGIONS_SQL = """
INSERT INTO regions (region, country) VALUES
    ('north', 'country of north'),
    ('south', 'country of south'),
    ('east', 'country of east'),
    ('west', 'country of west'),
    ('Zürich', 'country of Zürich'),
    ('apac', 'country of apac'),
    ('EMEA', 'country of EMEA'),
    ('unused', 'nowhere');
"""


def _connect(host, port, dbname, user, password):
    return psycopg.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        autocommit=True,
    )


def _load_db(conn, n_customers, orders_each, shard_count=None, shard_idx=None):
    conn.execute(SCHEMA)
    conn.execute(REGIONS_SQL)

    if shard_count is not None:
        conn.execute("CREATE TEMP TABLE _hash_route (k bigint) PARTITION BY HASH (k);")
        shard_filter = (
            f"WHERE satisfies_hash_partition('_hash_route'::regclass, "
            f"{shard_count}, {shard_idx}, c)"
        )
    else:
        shard_filter = ""

    conn.execute(
        f"""
        INSERT INTO customers (customer_id, name, region, score, balance, joined)
        SELECT
            c,
            CASE
                WHEN c %% 11 = 0 THEN 'Customer ' || c::text
                WHEN c < 1000 THEN 'customer ' || lpad(c::text, 4, '0')
                ELSE 'customer ' || c::text
            END,
            (ARRAY['north', 'south', 'east', 'west', 'Zürich', 'apac', 'EMEA', NULL])[(c %% 8) + 1],
            CASE WHEN c %% 17 = 0 THEN NULL ELSE ((c * 37) %% 101)::integer END,
            (((c * 7919) %% 100000)::numeric / 100)::numeric(12, 2),
            DATE '2024-01-01' + (c %% 400)::integer
        FROM generate_series(1, %s::bigint) AS c
        {shard_filter};
        """,
        (n_customers,),
    )

    if orders_each > 0:
        conn.execute(
            f"""
            INSERT INTO orders (order_id, customer_id, amount, status, placed)
            SELECT
                c * 100 + o,
                c,
                (((c * 31 + o * 17) %% 50000)::numeric / 100)::numeric(12, 2),
                (ARRAY['new', 'paid', 'shipped', 'refunded'])[((c + o) %% 4) + 1],
                TIMESTAMPTZ '2024-01-01 00:00:00+00'
                    + (((c * 13 + o * 7) %% 5000) * INTERVAL '1 hour')
            FROM (
                SELECT c
                FROM generate_series(1, %s::bigint) AS c
                {shard_filter}
            ) AS cs
            CROSS JOIN LATERAL generate_series(1, (cs.c %% %s)::integer) AS o;
            """,
            (n_customers, orders_each + 1),
        )

    conn.execute("VACUUM ANALYZE;")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "-n",
        "--rows",
        type=int,
        default=600_000,
        help="number of customer rows (default: 600000)",
    )
    p.add_argument(
        "--orders-each",
        type=int,
        default=4,
        help="max orders per customer; average is half (default: 4)",
    )
    p.add_argument("--shards", type=int, default=3, help="number of shards (default: 3)")
    p.add_argument(
        "--prefix",
        default="bench",
        help="database name prefix: <prefix>_ref and <prefix>_shard0..N-1 (default: bench)",
    )
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PGCAT_TEST_PG_PORT", "5432")),
    )
    p.add_argument("--user", default="sharding_user")
    p.add_argument("--password", default="sharding_user")
    p.add_argument(
        "--superuser",
        default=os.environ.get("PGCAT_TEST_PG_SUPERUSER", "postgres"),
    )
    p.add_argument(
        "--superuser-password",
        default=os.environ.get("PGCAT_TEST_PG_SUPERUSER_PASSWORD", "postgres"),
    )
    args = p.parse_args()

    ref_db = f"{args.prefix}_ref"
    shard_dbs = [f"{args.prefix}_shard{i}" for i in range(args.shards)]
    all_dbs = [ref_db] + shard_dbs

    t0 = time.monotonic()
    with _connect(args.host, args.port, "postgres", args.superuser, args.superuser_password) as admin:
        for db in all_dbs:
            admin.execute(f'DROP DATABASE IF EXISTS "{db}" WITH (FORCE)')
            admin.execute(f'CREATE DATABASE "{db}" OWNER "{args.user}"')

    print(
        f"Loading {args.rows:,} customers (up to {args.orders_each} orders each) "
        f"into {ref_db} and {args.shards} shards on {args.host}:{args.port}..."
    )

    with _connect(args.host, args.port, ref_db, args.user, args.password) as conn:
        _load_db(conn, args.rows, args.orders_each)
        ref_c = conn.execute("SELECT count(*) FROM customers").fetchone()[0]
        ref_o = conn.execute("SELECT count(*) FROM orders").fetchone()[0]
    print(f"  {ref_db}: {ref_c:,} customers, {ref_o:,} orders")

    total_c, total_o = 0, 0
    for i, db in enumerate(shard_dbs):
        with _connect(args.host, args.port, db, args.user, args.password) as conn:
            _load_db(conn, args.rows, args.orders_each, shard_count=args.shards, shard_idx=i)
            sc = conn.execute("SELECT count(*) FROM customers").fetchone()[0]
            so = conn.execute("SELECT count(*) FROM orders").fetchone()[0]
            total_c += sc
            total_o += so
        print(f"  {db}: {sc:,} customers, {so:,} orders")

    assert total_c == ref_c, f"customer count mismatch: shards={total_c} vs ref={ref_c}"
    assert total_o == ref_o, f"order count mismatch: shards={total_o} vs ref={ref_o}"
    print(f"Done in {time.monotonic() - t0:.1f}s.")


if __name__ == "__main__":
    main()
