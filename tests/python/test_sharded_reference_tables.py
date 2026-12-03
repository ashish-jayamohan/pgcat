"""Writes to a reference table (one without the sharding key's column, whole
on every shard) through pgcat (`default_shard = "all"`).

pgcat runs such a write on every shard, in two phases, and checks that they
wrote as many rows and returned the same ones (CONFIG.md, "Reference
tables"). After every write each shard's copy must be the reference's, with
no prepared transaction left behind."""

import psycopg
import pytest

from sharded import PROTOCOLS, _answer, SCHEMA, SHARDS, Sharded, rows, running

NAME = "reftables"
PORT = 6582
PORT_WITHOUT_2PC = 6583

NOT_FOR_SEVERAL_SHARDS = "0A000"
SHARDS_DIFFER = "XX001"


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded(NAME, port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


@pytest.fixture(scope="module")
def cluster_without_2pc(cluster):
    """The same databases, behind a pgcat without `two_phase_commit`."""
    with running(Sharded(NAME, port=PORT_WITHOUT_2PC, two_phase_commit=False)) as other:
        yield other


def refused(cluster, sql, params=None, protocol="simple"):
    """Runs `sql` through pgcat, which must refuse it. Returns the error."""
    with cluster.connect(protocol) as conn:
        with pytest.raises(psycopg.Error) as error:
            _answer(conn, sql, params, pipelined=protocol == "extended")
    return error.value


def regions(conn):
    return sorted(conn.execute("SELECT region, country FROM regions").fetchall())


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_writes_reach_every_copy(cluster, protocol):
    region = f"region {protocol}"
    cluster.check_write(
        "INSERT INTO regions (region, country) VALUES (%s, %s), (%s, %s) RETURNING *",
        (region, "first", region + " 2", "second"),
        protocol=protocol,
    )
    cluster.check_write(
        "UPDATE regions SET country = upper(country) || %s WHERE region LIKE %s RETURNING region, country",
        ("!", region + "%"),
        protocol=protocol,
    )
    cluster.check_write("UPDATE regions SET country = 'none' WHERE region = %s", ("no such region",), protocol=protocol)
    cluster.check_write(
        "INSERT INTO regions VALUES (%s, 'again') ON CONFLICT (region) DO UPDATE SET country = excluded.country",
        (region,),
        protocol=protocol,
    )
    cluster.check_write("DELETE FROM regions WHERE region LIKE %s RETURNING region", (region + "%",), protocol=protocol)


@pytest.mark.parametrize("protocol", ["extended", "prepared"])
def test_writes_take_binary_parameters(cluster, protocol):
    cluster.check_write(
        "INSERT INTO regions VALUES (%b, %b) RETURNING *", (f"binary {protocol}", "b"), protocol=protocol
    )
    cluster.check_write("DELETE FROM regions WHERE region = %b", (f"binary {protocol}",), protocol=protocol)


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_merge(cluster, protocol):
    """Postgres 14 has no MERGE: then every shard refuses it as the
    reference does."""
    sql = (
        "MERGE INTO regions r USING (VALUES ('merged', 'm'), ('north', 'n')) v (region, country)"
        " ON r.region = v.region WHEN MATCHED THEN UPDATE SET country = v.country"
        " WHEN NOT MATCHED THEN INSERT VALUES (v.region, v.country)"
    )
    with cluster.ref() as ref:
        has_merge = ref.info.server_version >= 150000
    if has_merge:
        cluster.check_write(sql, protocol=protocol)
        return
    assert refused(cluster, sql, protocol=protocol).sqlstate == "42601"
    cluster.check_data()


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_truncate_and_copy(cluster, protocol):
    before = cluster.check("SELECT region, country FROM regions")
    cluster.check_write("TRUNCATE regions", protocol=protocol)
    with cluster.connect() as conn:
        with conn.cursor().copy("COPY regions (region, country) FROM STDIN") as copy:
            for row in before:
                copy.write_row(row)
    with cluster.ref() as ref:
        with ref.cursor().copy("COPY regions (region, country) FROM STDIN") as copy:
            for row in before:
                copy.write_row(row)
    cluster.check_data()


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO regions VALUES ('without 2pc', 'x')",
        "UPDATE regions SET country = 'x'",
        "DELETE FROM regions",
        "TRUNCATE regions",
    ],
)
def test_a_write_is_refused_without_two_phase_commit(cluster, cluster_without_2pc, sql):
    assert refused(cluster_without_2pc, sql).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


def test_copy_is_refused_without_two_phase_commit(cluster, cluster_without_2pc):
    with cluster_without_2pc.connect() as conn:
        with pytest.raises(psycopg.Error) as error:
            with conn.cursor().copy("COPY regions (region, country) FROM STDIN") as copy:
                copy.write_row(("copied without 2pc", "x"))
    assert error.value.sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO regions VALUES ('random', random()::text) RETURNING *",
        "INSERT INTO regions VALUES ('clock', clock_timestamp()::text) RETURNING country",
        "UPDATE regions SET country = random()::text WHERE region = 'north' RETURNING country",
        "INSERT INTO regions VALUES ('pid', pg_backend_pid()::text) RETURNING *",
    ],
)
def test_a_write_returning_different_rows_per_shard_is_rolled_back(cluster, sql):
    assert refused(cluster, sql).sqlstate == SHARDS_DIFFER
    cluster.check_data()


def test_a_sequence_that_differs_per_shard_is_caught(cluster):
    """Each shard's sequence is its own: one that is ahead on one shard
    returns another value there."""
    for shard in range(SHARDS):
        with cluster.shard(shard) as conn:
            conn.execute(f"CREATE SEQUENCE IF NOT EXISTS region_numbers START {shard + 1}")
    try:
        sql = "INSERT INTO regions VALUES ('numbered', nextval('region_numbers')::text) RETURNING *"
        assert refused(cluster, sql).sqlstate == SHARDS_DIFFER
        cluster.check_data()
    finally:
        for shard in range(SHARDS):
            with cluster.shard(shard) as conn:
                conn.execute("DROP SEQUENCE region_numbers")


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO regions SELECT 'count', count(*)::text FROM customers",
        "UPDATE regions SET country = 'has customers' WHERE region IN (SELECT region FROM customers)",
        "DELETE FROM regions r USING orders o WHERE o.status = r.region",
        "UPDATE regions r SET country = c.name FROM customers c WHERE c.customer_id = 1 AND c.region = r.region",
    ],
)
def test_a_write_reading_a_sharded_table_is_refused(cluster, sql):
    assert refused(cluster, sql).sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


@pytest.mark.parametrize("shard", range(SHARDS))
def test_a_write_one_copy_takes_differently_rolls_back_every_copy(cluster, shard):
    """One shard's copy has a row more, so the UPDATE writes more rows there."""
    with cluster.shard(shard) as conn:
        conn.execute("INSERT INTO regions VALUES ('only here', 'x')")
    try:
        error = refused(cluster, "UPDATE regions SET country = country || '?' WHERE region LIKE 'only%'")
        assert error.sqlstate == SHARDS_DIFFER
        with cluster.shard(shard) as conn:
            assert regions(conn).count(("only here", "x")) == 1
    finally:
        with cluster.shard(shard) as conn:
            conn.execute("DELETE FROM regions WHERE region = 'only here'")
    cluster.check_data()


@pytest.mark.parametrize("shard", range(SHARDS))
def test_a_write_failing_on_one_copy_rolls_back_every_copy(cluster, shard):
    with cluster.shard(shard) as conn:
        conn.execute("ALTER TABLE regions ADD CONSTRAINT not_forbidden CHECK (country <> 'forbidden')")
    try:
        error = refused(cluster, "INSERT INTO regions VALUES ('checked', 'forbidden'), ('fine', 'ok')")
        assert error.sqlstate == "23514"
    finally:
        with cluster.shard(shard) as conn:
            conn.execute("ALTER TABLE regions DROP CONSTRAINT not_forbidden")
    cluster.check_data()


def test_a_client_that_chose_its_shard_writes_that_copy_only(cluster):
    with cluster.ref() as ref:
        expected = regions(ref)
    with cluster.connect() as conn:
        conn.execute("SET SHARD TO '1'")
        conn.execute("INSERT INTO regions VALUES ('shard 1 only', 'x')")
    try:
        for shard in range(SHARDS):
            with cluster.shard(shard) as conn:
                assert regions(conn) == sorted(expected + [("shard 1 only", "x")] * (shard == 1))
    finally:
        with cluster.shard(1) as conn:
            conn.execute("DELETE FROM regions WHERE region = 'shard 1 only'")
    cluster.check_data()
