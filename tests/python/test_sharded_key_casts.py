"""Casts that change a sharding key: a subquery on a key cut or padded by a
cast reads rows of other shards, and so does a key cut to group by."""

import psycopg
import pytest

from sharded import SCHEMA, Sharded, _answer, rows, running

PORT = 6601
PORT_OF_INTS = 6602

TEXT_KEY = "CREATE TABLE t (id text PRIMARY KEY, v text);"
KEYS = ["a", "ab", "ab ", "b", "c", "d", "e"]


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("sharded_text_key", port=PORT, key="id", pool='sharding_key_type = "text"')
    sharded.create(TEXT_KEY).load({"t": (["id", "v"], [(key, f"v of {key!r}") for key in KEYS])})
    with running(sharded) as running_cluster:
        yield running_cluster


@pytest.fixture(scope="module")
def cluster_of_ints():
    with running(Sharded("sharded_int_key_casts", port=PORT_OF_INTS).create(SCHEMA).load(rows(customers=60))) as cluster:
        yield cluster


def answers_as_the_reference_or_refuses(cluster, sql, protocol):
    """pgcat answers `sql` as the reference does, or refuses it (0A000):
    either way it doesn't answer from the rows of fewer shards."""
    with cluster.ref() as ref:
        expected = ref.execute(sql).fetchall()
    with cluster.connect(protocol) as conn:
        try:
            got = _answer(conn, sql, None)
        except psycopg.Error as error:
            assert error.sqlstate == "0A000", error
            return
    assert sorted(got[2]) == sorted(expected), f"{protocol}: {sql}"


def test_the_shards_hold_the_rows_of_their_keys(cluster):
    # The keys below are on more than one shard.
    with cluster.ref() as ref:
        shard_of = cluster._shards_of(ref, "t", set(KEYS))
    assert shard_of["ab"] != shard_of["a"] and shard_of["ab"] != shard_of["ab "]
    cluster.check("SELECT * FROM t WHERE id = 'ab'")


@pytest.mark.parametrize("protocol", ["simple", "extended"])
@pytest.mark.parametrize(
    "sql",
    [
        # 'ab'::varchar(1) is 'a', and bpchar ignores the trailing space.
        "UPDATE t SET v = (SELECT v FROM t t2 WHERE t2.id = 'ab'::varchar(1)) WHERE id = 'ab'",
        "UPDATE t SET v = (SELECT v FROM t t2 WHERE t2.id = 'ab '::bpchar) WHERE id = 'ab '",
        "INSERT INTO t VALUES ('ab2', (SELECT v FROM t t2 WHERE t2.id = 'ab2'::varchar(1)))",
    ],
)
def test_a_write_whose_subquery_reads_a_key_a_cast_changes_is_refused(cluster, sql, protocol):
    with cluster.connect(protocol) as conn:
        with pytest.raises(psycopg.Error) as error:
            conn.execute(sql)
    assert error.value.sqlstate == "0A000"
    cluster.check_data()


@pytest.mark.parametrize("protocol", ["simple", "extended"])
@pytest.mark.parametrize(
    "condition",
    [
        "t2.id::varchar(1) = 'a'",
        "t2.id::bpchar = 'ab'",
        "t2.id = 'ab'::varchar(1)",
        # Casts that keep a text key as it is.
        "t2.id = 'ab'::text",
        "t2.id::varchar = 'ab'",
    ],
)
def test_a_select_whose_subquery_reads_a_key_a_cast_changes_reads_every_shard(cluster, condition, protocol):
    sql = f"SELECT (SELECT count(*) FROM t t2 WHERE {condition}) FROM t WHERE id = 'ab'"
    answers_as_the_reference_or_refuses(cluster, sql, protocol)


@pytest.mark.parametrize("protocol", ["simple", "extended"])
def test_a_select_whose_subquery_cuts_an_integer_key_reads_every_shard(cluster_of_ints, protocol):
    sql = (
        "SELECT (SELECT count(*) FROM customers c2 WHERE c2.customer_id::varchar(1) = '1')"
        " FROM customers WHERE customer_id = 1"
    )
    answers_as_the_reference_or_refuses(cluster_of_ints, sql, protocol)


@pytest.mark.parametrize("protocol", ["simple", "extended"])
def test_rows_grouped_by_a_key_cut_by_a_cast_are_grouped_across_shards(cluster_of_ints, protocol):
    sql = "SELECT customer_id::varchar(1) AS first, count(*) FROM customers GROUP BY 1"
    answers_as_the_reference_or_refuses(cluster_of_ints, sql, protocol)


@pytest.mark.parametrize("protocol", ["simple", "extended"])
@pytest.mark.parametrize(
    "sql",
    [
        # Shorter than, as long as and longer than n, in characters of more than one byte.
        "SELECT CAST(id || 'éß' AS varchar(3)) AS c, count(*) FROM t GROUP BY 1 ORDER BY 1",
        "SELECT CAST(id || 'éß' AS VARCHAR(255)) AS c, count(*) FROM t GROUP BY 1 ORDER BY 1",
        "SELECT DISTINCT id::varchar(1) AS c FROM t ORDER BY 1",
        "SELECT CAST(NULLIF(id, 'a') AS varchar(1)) AS c, count(*) FROM t GROUP BY c ORDER BY c NULLS FIRST",
        "SELECT count(DISTINCT CAST(v AS character varying(6))) FROM t",
        "SELECT id FROM t ORDER BY CAST('é' || id AS varchar(2)) DESC, id",
        "SELECT CAST(t1.v AS varchar(7)) AS c, count(*) FROM t t1 JOIN t t2 ON t1.v = t2.v GROUP BY 1 ORDER BY 1",
        "SELECT t1.id FROM t t1 JOIN t t2 ON t1.v = t2.v WHERE CAST(t1.id AS varchar(2)) = 'ab' ORDER BY 1",
    ],
)
def test_a_cast_to_varchar_of_a_length_is_cut_to_it_across_shards(cluster, sql, protocol):
    with cluster.ref() as ref:
        expected = ref.execute(sql).fetchall()
    with cluster.connect(protocol) as conn:
        assert _answer(conn, sql, None)[2] == expected, f"{protocol}: {sql}"


@pytest.mark.parametrize("protocol", ["simple", "extended"])
def test_rows_grouped_by_an_integer_key_cut_by_a_cast_are_grouped_across_shards(cluster_of_ints, protocol):
    sql = "SELECT customer_id::varchar(1) AS first, count(*) FROM customers GROUP BY 1 ORDER BY 1"
    with cluster_of_ints.ref() as ref:
        expected = ref.execute(sql).fetchall()
    with cluster_of_ints.connect(protocol) as conn:
        assert _answer(conn, sql, None)[2] == expected, protocol
