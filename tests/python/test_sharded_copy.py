"""COPY through pgcat (`default_shard = "all"`), checked against an
unsharded reference holding the same rows.

A COPY FROM STDIN into a sharded table is split row by row as the data comes
(CONFIG.md, `default_shard`), and one into a reference table runs on every
shard. The client sends the same bytes to pgcat and to the reference: both
must say the same, and afterwards hold the same data."""

import psycopg
import pytest

import utils
from sharded import SCHEMA, SHARDS, Sharded, rows, running
from utils import frontend

NAME = "copies"
PORT = 6587
PORT_WITHOUT_2PC = 6588

NOT_FOR_SEVERAL_SHARDS = "0A000"


@pytest.fixture(scope="module")
def cluster():
    with running(Sharded(NAME, port=PORT).create(SCHEMA).load(rows())) as cluster:
        yield cluster


@pytest.fixture(scope="module")
def cluster_without_2pc(cluster):
    """The same databases, behind a pgcat without `two_phase_commit`."""
    with running(Sharded(NAME, port=PORT_WITHOUT_2PC, two_phase_commit=False)) as other:
        yield other


def copy_in(conn, sql, data, chunk=None):
    """Sends `data` to `sql` (a COPY FROM STDIN), `chunk` bytes at a time
    (all at once if None). Returns the rows the server says it copied."""
    chunk = chunk or len(data) or 1
    with conn.cursor() as cur:
        with cur.copy(sql) as copy:
            for at in range(0, len(data), chunk):
                copy.write(data[at : at + chunk])
        return cur.rowcount


def check_copy(cluster, sql, data, chunk=None, through=None):
    """The COPY copies as many rows through pgcat (`through` another pgcat
    of the cluster's) as on the reference, and leaves the same data."""
    with cluster.ref() as ref:
        expected = copy_in(ref, sql, data)
    with (through or cluster).connect() as conn:
        assert copy_in(conn, sql, data, chunk) == expected
    cluster.check_data()


def fails_as_on_the_reference(cluster, sql, data, chunk=None):
    with cluster.ref() as ref:
        with pytest.raises(psycopg.Error) as expected:
            copy_in(ref, sql, data)
    with cluster.connect() as conn:
        with pytest.raises(psycopg.Error) as error:
            copy_in(conn, sql, data, chunk)
    assert error.value.sqlstate == expected.value.sqlstate
    cluster.check_data()


def refused(cluster, sql, data=b""):
    with cluster.connect() as conn:
        with pytest.raises(psycopg.Error) as error:
            copy_in(conn, sql, data)
    return error.value


COPY_CUSTOMERS = "COPY customers (customer_id, name, region, score) FROM STDIN"


def customers(first, count):
    """Rows for COPY_CUSTOMERS, with an escaped tab and non-ASCII text."""
    return b"".join(
        f"{key}\tcopied\\t{key}\tZürich {key % 7}\t{key % 101}\n".encode() for key in range(first, first + count)
    )


# Into a sharded table


@pytest.mark.parametrize("chunk", [None, 1, 7, 4096])
def test_copy_into_a_sharded_table_is_split(cluster, chunk):
    """Chunks end anywhere: inside a row, a key, a UTF-8 character."""
    first = 100000 + 10000 * [None, 1, 7, 4096].index(chunk)
    check_copy(cluster, COPY_CUSTOMERS, customers(first, 2000), chunk)


@pytest.mark.parametrize(
    "sql, data",
    [
        ("COPY customers (name, customer_id) FROM STDIN", b"key last\t200001\nkey last\t200002\n"),
        ("COPY customers (customer_id, name, region) FROM STDIN", b"200011\tnulls\t\\N\n200012\t\\\\\tback\\\\slash\n"),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT text, DELIMITER '|')", b"200021|piped\n200022|x\n"),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT csv)", b'200031,"quoted, comma"\n"200032",b\n'),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT csv)", b'200041,"two\nlines"\n200042,"""q"""\n'),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT csv, HEADER)", b"customer_id,name\n200051,h\n"),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT csv, HEADER true)", b"id,n\n200056,h\n"),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT csv, DELIMITER ';', QUOTE '''')", b"200061;'a;b'\n"),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT csv, ESCAPE '\\')", b'200071,"a\\"b"\n'),
        ("COPY customers (customer_id, name) FROM STDIN WITH CSV", b"200081,old syntax\n"),
        ("COPY customers (customer_id, name) FROM STDIN", b"200091\tcrlf\r\n200092\tcrlf\r\n"),
        ("COPY customers (customer_id, name) FROM STDIN", b"200093\tno newline at the end"),
        ("COPY customers (customer_id, name) FROM STDIN", b""),
        (
            "COPY orders (order_id, customer_id, amount, status, placed) FROM STDIN",
            b"200001\t5\t1.25\tnew\t2024-06-01 00:00:00+00\n200002\t6\t2.50\tpaid\t2024-06-02 00:00:00+00\n",
        ),
    ],
)
@pytest.mark.parametrize("chunk", [None, 3])
def test_copy_formats_into_a_sharded_table(cluster, sql, data, chunk):
    """Every new key starts with 2000, or 2001 when sent in chunks."""
    check_copy(cluster, sql, data.replace(b"2000", b"2001") if chunk else data, chunk)


@pytest.mark.parametrize(
    "data",
    [
        b"300001\ta\t1\n300002\tb\tnot a number\n300003\tc\t3\n",
        b"300011\ta\t1\n300012\tb\n300013\tc\t3\n",
        b"300021\ta\t1\n300022\tb\t2\textra\n",
        b"300031\ta\t1\n5\talready there\t2\n",
        b"300041\ta\t1\n300041\ttwice\t2\n",
    ],
)
@pytest.mark.parametrize("chunk", [None, 5])
def test_a_bad_row_mid_copy_copies_nothing(cluster, data, chunk):
    fails_as_on_the_reference(cluster, "COPY customers (customer_id, name, score) FROM STDIN", data, chunk)


def test_a_bad_row_far_into_a_copy_copies_nothing(cluster):
    data = customers(310000, 3000) + b"5\talready there\tnorth\t1\n" + customers(320000, 100)
    fails_as_on_the_reference(cluster, COPY_CUSTOMERS, data, 1000)


@pytest.mark.parametrize(
    "sql, data",
    [
        ("COPY customers (customer_id, name) FROM STDIN", b"330001\tfine\n\\N\tno key\n"),
        ("COPY customers (customer_id, name) FROM STDIN (FORMAT csv)", b"330002,fine\n,no key\n"),
    ],
)
def test_a_row_without_a_key_value_copies_nothing(cluster, sql, data):
    """The reference refuses it (NOT NULL), and pgcat can't place it:
    either way nothing is copied."""
    with cluster.connect() as conn:
        with pytest.raises(psycopg.Error):
            copy_in(conn, sql, data)
    cluster.check_data()


@pytest.mark.parametrize(
    "sql",
    [
        "COPY customers (name) FROM STDIN",
        "COPY customers FROM STDIN",
        "COPY customers (customer_id, name) FROM STDIN (FORMAT binary)",
        "COPY customers (customer_id, name) FROM STDIN (FREEZE)",
        "COPY customers (customer_id, name) FROM STDIN (FORMAT csv, FORCE_NULL (name))",
        "COPY customers (customer_id, name) FROM STDIN (ENCODING 'LATIN1')",
        "COPY customers (customer_id, name) FROM '/tmp/no such file'",
        "COPY customers (customer_id, name) FROM PROGRAM 'true'",
    ],
)
def test_a_copy_pgcat_cant_split_is_refused(cluster, sql):
    assert refused(cluster, sql, b"340001\tx\n").sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


def test_a_client_that_chose_its_shard_copies_there(cluster):
    with cluster.connect() as conn:
        conn.execute("SET SHARD TO '2'")
        copy_in(conn, "COPY customers (customer_id, name) FROM STDIN", b"350001\tchosen\n")
    with cluster.shard(2) as conn:
        assert conn.execute("SELECT name FROM customers WHERE customer_id = 350001").fetchall() == [("chosen",)]
        conn.execute("DELETE FROM customers WHERE customer_id = 350001")
    cluster.check_data()


# In a transaction on several shards


def test_copy_in_a_transaction_commits_with_it(cluster):
    statements = [
        (COPY_CUSTOMERS, customers(400000, 50)),
        ("UPDATE customers SET score = score + 1 WHERE customer_id >= 400000", None),
        ("COPY regions (region, country) FROM STDIN", b"copied in a transaction\tx\n"),
    ]
    for conn in (cluster.ref(), cluster.connect()):
        with conn:
            conn.execute("BEGIN")
            for sql, data in statements:
                if data:
                    copy_in(conn, sql, data)
                else:
                    conn.execute(sql)
            conn.execute("COMMIT")
    cluster.check_data()


def test_copy_in_a_transaction_rolls_back_with_it(cluster):
    with cluster.connect() as conn:
        conn.execute("BEGIN")
        copy_in(conn, COPY_CUSTOMERS, customers(410000, 50))
        copy_in(conn, "COPY regions (region, country) FROM STDIN", b"rolled back\tx\n")
        conn.execute("ROLLBACK")
    cluster.check_data()


def test_a_bad_row_in_a_transaction_fails_the_transaction(cluster):
    with cluster.connect() as conn:
        conn.execute("BEGIN")
        conn.execute("UPDATE customers SET score = 0 WHERE score > 95")
        with pytest.raises(psycopg.errors.InvalidTextRepresentation):
            copy_in(conn, "COPY customers (customer_id, name, score) FROM STDIN", b"420001\ta\t1\n420002\tb\tx\n")
        with pytest.raises(psycopg.errors.InFailedSqlTransaction):
            conn.execute("SELECT count(*) FROM customers")
        assert conn.execute("COMMIT").statusmessage == "ROLLBACK"
    cluster.check_data()


# Into a reference table


@pytest.mark.parametrize(
    "sql, data",
    [
        ("COPY regions (region, country) FROM STDIN", b"copied 1\tx\ncopied 2\ty\n"),
        ("COPY regions FROM STDIN", b"copied 3\tno column list\n"),
        ("COPY regions (country, region) FROM STDIN (FORMAT csv, HEADER)", b"country,region\nz,copied 4\n"),
        ("COPY regions (region, country) FROM STDIN", b""),
    ],
)
@pytest.mark.parametrize("chunk", [None, 2])
def test_copy_into_a_reference_table_reaches_every_copy(cluster, sql, data, chunk):
    check_copy(cluster, sql, data.replace(b"copied", f"copied {chunk}".encode()), chunk)


def test_a_bad_row_copies_nothing_into_a_reference_table(cluster):
    fails_as_on_the_reference(cluster, "COPY regions (region, country) FROM STDIN", b"copied 5\tx\nnorth\tagain\n")


@pytest.mark.parametrize("shard", range(SHARDS))
def test_a_copy_failing_on_one_copy_copies_nothing(cluster, shard):
    with cluster.shard(shard) as conn:
        conn.execute("ALTER TABLE regions ADD CONSTRAINT not_forbidden CHECK (country <> 'forbidden')")
    try:
        with cluster.connect() as conn:
            with pytest.raises(psycopg.errors.CheckViolation):
                copy_in(conn, "COPY regions (region, country) FROM STDIN", b"fine\tok\nchecked\tforbidden\n")
    finally:
        with cluster.shard(shard) as conn:
            conn.execute("ALTER TABLE regions DROP CONSTRAINT not_forbidden")
    cluster.check_data()


def test_copy_into_a_reference_table_is_refused_without_two_phase_commit(cluster, cluster_without_2pc):
    error = refused(cluster_without_2pc, "COPY regions (region, country) FROM STDIN", b"no 2pc\tx\n")
    assert error.sqlstate == NOT_FOR_SEVERAL_SHARDS
    cluster.check_data()


def test_copy_into_a_sharded_table_without_two_phase_commit(cluster, cluster_without_2pc):
    check_copy(cluster, COPY_CUSTOMERS, customers(430000, 300), through=cluster_without_2pc)


# Out of the tables


def copy_out(conn, sql):
    with conn.cursor() as cur:
        with cur.copy(sql) as copy:
            return b"".join(bytes(data) for data in copy)


@pytest.mark.parametrize(
    "sql",
    [
        "COPY regions TO STDOUT",
        "COPY regions (country) TO STDOUT (FORMAT csv, HEADER)",
        "COPY (SELECT region, upper(country) FROM regions ORDER BY region COLLATE \"C\") TO STDOUT",
        "COPY (SELECT count(*) FROM regions) TO STDOUT (FORMAT binary)",
    ],
)
def test_copy_out_of_a_reference_table(cluster, sql):
    with cluster.ref() as ref:
        expected = copy_out(ref, sql)
    with cluster.connect() as conn:
        assert copy_out(conn, sql) == expected


@pytest.mark.parametrize(
    "sql",
    [
        "COPY customers TO STDOUT",
        "COPY orders (order_id, amount) TO STDOUT (FORMAT csv)",
        "COPY (SELECT customer_id, name FROM customers) TO STDOUT",
        "COPY (SELECT count(*) FROM orders) TO STDOUT",
    ],
)
def test_copy_out_of_a_sharded_table_is_refused(cluster, sql):
    """CONFIG.md lists no COPY TO among the statements for every shard: any
    other is refused with 0A000."""
    with cluster.connect() as conn:
        with pytest.raises(psycopg.Error) as error:
            copy_out(conn, sql)
    assert error.value.sqlstate == NOT_FOR_SEVERAL_SHARDS


def test_copy_out_of_one_customers_shard(cluster):
    sql = "COPY (SELECT * FROM customers WHERE customer_id = 7) TO STDOUT"
    with cluster.ref() as ref:
        expected = copy_out(ref, sql)
    with cluster.connect() as conn:
        assert copy_out(conn, sql) == expected


# Over the extended protocol


def extended(cluster, sql, data=b"", flush=False):
    """Sends `sql` as Parse, Bind, Describe and Execute, then Sync, or a
    Flush and the Sync after the COPY's data, as drivers do. `data` goes
    when the server asks for it. Returns the messages up to ReadyForQuery,
    as (code, body), and the connection's next simple query's reply."""
    sock, message = utils.raw_connection(cluster.port, cluster.name, timeout=10)
    with sock:
        sock.sendall(
            frontend(b"P", b"\0" + sql.encode() + b"\0\0\0")
            + frontend(b"B", b"\0\0" + b"\0" * 6)
            + frontend(b"D", b"P\0")
            + frontend(b"E", b"\0" + b"\0" * 4)
            + frontend(b"H" if flush else b"S", b"")
        )
        sync = frontend(b"S", b"") if flush else b""
        replies = []
        while not replies or replies[-1][0] != b"Z":
            replies.append(message())
            code = replies[-1][0]
            if code == b"G":
                sock.sendall(frontend(b"d", data) + frontend(b"c", b"") + sync)
            elif code in (b"E", b"C"):
                sock.sendall(sync)
        sock.sendall(frontend(b"Q", b"SELECT 1\0"))
        after = []
        while not after or after[-1][0] != b"Z":
            after.append(message())
    return replies, after


@pytest.mark.parametrize("flush", [False, True])
@pytest.mark.parametrize(
    "sql, data",
    [
        ("COPY customers (customer_id, name) FROM STDIN", b"500001\ta\n500002\tb\n500003\tc\n"),
        ("COPY customers (customer_id, name, score) FROM STDIN", b"500011\ta\t1\n500012\tb\tx\n"),
        ("COPY regions (region, country) FROM STDIN", b"extended 1\tx\nextended 2\ty\n"),
        ("COPY regions (region, country) FROM STDIN", b"extended 3\tx\nnorth\tagain\n"),
    ],
)
def test_copy_from_over_the_extended_protocol_is_refused(cluster, sql, data, flush):
    """CONFIG.md: a COPY that pgcat splits, or runs on every shard, is a
    simple query."""
    replies, after = extended(cluster, sql, data, flush)
    errors = [utils.error_fields(body)["C"] for code, body in replies if code == b"E"]
    assert errors == [NOT_FOR_SEVERAL_SHARDS], replies
    assert [code for code, _ in after] == [b"T", b"D", b"C", b"Z"], after
    cluster.check_data()


@pytest.mark.parametrize("flush", [False, True])
def test_copy_out_of_a_reference_table_over_the_extended_protocol(cluster, flush):
    sql = "COPY regions TO STDOUT"
    with cluster.ref() as ref:
        expected = copy_out(ref, sql)
    replies, after = extended(cluster, sql, flush=flush)
    assert b"".join(body for code, body in replies if code == b"d") == expected
    assert [code for code, _ in after] == [b"T", b"D", b"C", b"Z"], after


@pytest.mark.parametrize("flush", [False, True])
def test_copy_out_of_a_sharded_table_over_the_extended_protocol_is_refused(cluster, flush):
    replies, after = extended(cluster, "COPY customers TO STDOUT", flush=flush)
    errors = [utils.error_fields(body)["C"] for code, body in replies if code == b"E"]
    assert errors == [NOT_FOR_SEVERAL_SHARDS], replies
    assert [code for code, _ in after] == [b"T", b"D", b"C", b"Z"], after
