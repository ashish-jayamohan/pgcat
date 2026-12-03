"""A statement that a client's `DEALLOCATE ALL` or `DISCARD ALL` drops from a
server isn't on it any more: pgcat prepares it there again before another
client runs it. psycopg sends `DEALLOCATE ALL` itself after a ROLLBACK, once
it has prepared a statement of its own.

Each case first has six clients prepare an all-shard statement on most of
the pool's servers, then drops it from one of them, then has the six run it
again, as psycopg does by default (prepared from its sixth run on)."""

import struct
import threading
from collections import Counter

import psycopg
import pytest

from sharded import SHARDS, Sharded, SCHEMA, rows, running
from utils import error_fields, frontend, raw_connection

PORT = 6500
CLIENTS = 6
RUNS = 200
SQL = "SELECT sum(score) FROM customers"

# Drops every prepared statement where pgcat can't see it: its reply is SELECT's.
DROP_ALL = """
CREATE FUNCTION drop_all() RETURNS int LANGUAGE plpgsql
AS $$BEGIN EXECUTE 'DEALLOCATE ALL'; RETURN 1; END$$;
"""


@pytest.fixture(scope="module")
def cluster():
    cluster = Sharded("prepared_cache", port=PORT).create(SCHEMA + DROP_ALL).load(rows())
    with running(cluster):
        yield cluster


def run_together(cluster, runs):
    """Every client's answers to `SQL`, `runs` each, and every error, as six
    clients that prepare it as psycopg does by default send it at once."""
    answers, errors = Counter(), Counter()

    def client():
        with cluster.connect("default") as conn:
            for _ in range(runs):
                try:
                    answers[tuple(conn.execute(SQL).fetchall())] += 1
                except psycopg.Error as error:
                    errors[str(error).splitlines()[0]] += 1

    clients = [threading.Thread(target=client) for _ in range(CLIENTS)]
    for thread in clients:
        thread.start()
    for thread in clients:
        thread.join()
    return answers, errors


def answers_as_the_reference(cluster):
    with cluster.ref() as ref:
        expected = tuple(ref.execute(SQL).fetchall())
    answers, errors = run_together(cluster, RUNS)
    assert errors == Counter(), f"errors of {CLIENTS * RUNS} runs: {dict(errors)}"
    assert answers == Counter({expected: CLIENTS * RUNS})


@pytest.mark.parametrize("drop", ["DEALLOCATE ALL", "DISCARD ALL"])
def test_a_statement_dropped_from_a_server_is_prepared_again(cluster, drop):
    run_together(cluster, 10)
    for _ in range(3):
        with cluster.connect("simple") as conn:
            conn.execute(drop)
    answers_as_the_reference(cluster)


def test_a_statement_a_function_drops_fails_once_on_each_server(cluster):
    run_together(cluster, 10)
    for _ in range(3):
        with cluster.connect("simple") as conn:
            conn.execute("SELECT drop_all()")
    with cluster.ref() as ref:
        expected = tuple(ref.execute(SQL).fetchall())
    answers, errors = run_together(cluster, RUNS)
    # Each of the 3 runs drops the statements of one server on every shard.
    assert set(errors) <= {f'prepared statement "PGCAT_{n}" does not exist' for n in range(10)}
    assert sum(errors.values()) <= 3 * SHARDS, f"errors: {dict(errors)}"
    assert answers == Counter({expected: CLIENTS * RUNS - sum(errors.values())})


def test_a_statement_is_prepared_again_after_a_transaction_rolls_back(cluster):
    run_together(cluster, 10)
    for _ in range(3):
        with cluster.connect("prepared") as conn:
            conn.execute("BEGIN", prepare=False)
            for customer in (1, 2, 3):
                conn.execute("UPDATE customers SET score = score WHERE customer_id = %s", (customer,))
            conn.execute("ROLLBACK", prepare=False)
    answers_as_the_reference(cluster)
    cluster.check_data()


@pytest.fixture(scope="module")
def one_connection():
    """One server for each shard: every client's statement meets what the
    one before it left there."""
    cluster = Sharded("prepared_cache_one", port=PORT + 1, pool_size=1)
    cluster.create(SCHEMA).load(rows())
    with running(cluster):
        yield cluster


def test_a_statement_prepared_after_deallocate_all_in_its_batch_stays(one_connection):
    keyed = "SELECT name FROM customers WHERE customer_id = %s"
    with one_connection.ref() as ref:
        expected = [ref.execute(keyed, (key,)).fetchall() for key in (1, 2)]
    with one_connection.connect("prepared") as conn:
        with conn.pipeline():
            conn.execute("DEALLOCATE ALL")
            first = conn.execute(keyed, (1,))
        assert first.fetchall() == expected[0]
        assert conn.execute(keyed, (2,)).fetchall() == expected[1]
    # psycopg itself loses track of its statements after a DEALLOCATE ALL in
    # a pipeline, on Postgres too, past that run: the next client goes on.
    with one_connection.connect("prepared") as conn:
        for key, rows_of_key in zip((2, 1), expected[::-1]):
            assert conn.execute(keyed, (key,)).fetchall() == rows_of_key


def test_a_statement_the_server_has_is_prepared_again_after_deallocate_all_in_its_batch(
    one_connection,
):
    keyed = "SELECT name, %s::int FROM customers WHERE customer_id = %s"
    with one_connection.ref() as ref:
        expected = ref.execute(keyed, (0, 3)).fetchall()
    with one_connection.connect("prepared") as conn:
        assert conn.execute(keyed, (0, 3)).fetchall() == expected
    # The server has the statement: this client's Parse of it comes after the
    # DEALLOCATE ALL that drops it there.
    with one_connection.connect("prepared") as conn:
        with conn.pipeline():
            conn.execute("DEALLOCATE ALL")
            got = conn.execute(keyed, (0, 3))
        assert got.fetchall() == expected


def parse(name, sql, types):
    body = name + b"\0" + sql.encode() + b"\0" + struct.pack("!h", len(types))
    return frontend(b"P", body + b"".join(struct.pack("!i", oid) for oid in types))


def bind(statement, values):
    body = b"\0" + statement + b"\0" + struct.pack("!hh", 0, len(values))
    body += b"".join(struct.pack("!i", len(value)) + value for value in values)
    return frontend(b"B", body + struct.pack("!h", 0))


EXECUTE = frontend(b"E", b"\0" + struct.pack("!i", 0))
SYNC = frontend(b"S", b"")


def query(sql):
    return frontend(b"Q", sql.encode() + b"\0")


def replies(message):
    """The rows' first values, and each error's SQLSTATE, up to ReadyForQuery."""
    got = []
    while True:
        code, body = message()
        if code == b"D":
            (length,) = struct.unpack("!i", body[2:6])
            got.append(body[6 : 6 + length].decode())
        elif code == b"E":
            got.append(error_fields(body)["C"])
        elif code == b"Z":
            return got


PAGE = "SELECT customer_id FROM customers ORDER BY customer_id LIMIT $1 OFFSET $2"


@pytest.mark.parametrize("held", [False, True], ids=["alone", "in_a_transaction"])
def test_a_statement_parsed_in_a_refused_batch_stays(cluster, held):
    # A batch for every shard pgcat refuses, as it has two Executes, alone or
    # in a transaction: Postgres would have run its Parse, so s1 stays.
    with cluster.ref() as ref:
        page = [str(row[0]) for row in ref.execute(PAGE.replace("$1", "3").replace("$2", "7"))]
    sock, message = raw_connection(PORT, cluster.name, timeout=10)
    if held:
        # The transaction holds the server of one shard.
        sock.sendall(query("BEGIN"))
        assert replies(message) == []
        sock.sendall(query("SELECT customer_id FROM customers WHERE customer_id = 1"))
        assert replies(message) == ["1"]
    twice = bind(b"s1", [b"2", b"0"]) + EXECUTE
    sock.sendall(parse(b"s1", PAGE, [20, 20]) + twice + twice + SYNC)
    assert replies(message) == ["0A000"]
    if held:
        sock.sendall(query("ROLLBACK"))
        assert replies(message) == []
    sock.sendall(bind(b"s1", [b"3", b"7"]) + EXECUTE + SYNC)
    assert replies(message) == page
    sock.sendall(query("SELECT 1"))
    assert replies(message) == ["1"]
    sock.close()
