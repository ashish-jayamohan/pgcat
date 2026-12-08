"""Three shards behind pgcat (`default_shard = "all"`) and one unsharded
reference database holding the same rows. A statement is right when what
pgcat answers, and what it leaves in the shards, is what the reference does.

    cluster = Sharded("joins").create(SCHEMA).load(ROWS).start()
    cluster.check("SELECT region, count(*) FROM customers GROUP BY region")
    cluster.check_write("UPDATE customers SET score = 0 WHERE score < %s", (5,))

Rows are put on their shards by Postgres itself (a table partitioned by hash
says where each key goes), not through pgcat.
"""

import fcntl
import os
import tempfile
from collections import Counter
from contextlib import contextmanager

import psycopg

from utils import (
    PG_HOST,
    PG_PORT,
    PG_SUPERUSER as SUPERUSER,
    PG_SUPERUSER_PASSWORD as SUPERUSER_PASSWORD,
    PgcatProcess,
    free_port,
)

USER = "sharding_user"
SHARDS = 3

# How a client sends a statement: as a simple query with its parameters
# written in, as an unnamed statement (Parse, Bind, Execute every time), or
# as a named statement it prepares once.
PROTOCOLS = ("simple", "extended", "prepared")

# psycopg sends a statement without parameters as a simple query, unless it
# prepares it or is in a pipeline: so an unnamed statement goes in a pipeline
# of its own, which is Parse, Bind, Describe, Execute and Sync.
PIPELINED = "extended"


def _connect(dbname, port=PG_PORT, user=USER, password=USER, **kwargs):
    kwargs.setdefault("autocommit", True)
    return psycopg.connect(
        host=PG_HOST, port=port, user=user, password=password, dbname=dbname, **kwargs
    )


_reserved = {}


def _reserve(name):
    """Waits until no other test run on this machine uses the databases for `name`.
    Two runs sharing them would drop each other's databases."""
    if name not in _reserved:
        lock = open(os.path.join(tempfile.gettempdir(), f"pgcat-test-{name}.lock"), "w")
        fcntl.flock(lock, fcntl.LOCK_EX)
        _reserved[name] = [lock, 1]
    else:
        _reserved[name][1] += 1


def _release(name):
    """Lets the next run have `name`: held any longer, two runs that each
    wait for a cluster the other has would never end."""
    entry = _reserved.get(name)
    if entry:
        entry[1] -= 1
        if entry[1] <= 0:
            _reserved.pop(name)
            entry[0].close()


class Sharded:
    def __init__(
        self,
        name,
        port=None,
        key="customer_id",
        two_phase_commit=True,
        pool="",
        pool_size=10,
        cache_size=500,
    ):
        """`name` prefixes the databases, `port` is pgcat's (a free port if omitted),
        `key` the sharding key's column, `pool` is more settings for the pool, as TOML,
        `pool_size` how many connections of each shard it has, and
        `cache_size` how many prepared statements pgcat keeps."""
        port = free_port() if port is None else port
        self.name = name
        self.port = port
        self._has_lock = False
        self.key = key
        self.shard_dbs = [f"{name}_shard{i}" for i in range(SHARDS)]
        self.ref_db = f"{name}_ref"
        shards = "".join(
            f'\n[pools.{name}.shards.{i}]\nservers = [["{PG_HOST}", {PG_PORT}, "primary"]]\n'
            f'database = "{db}"\n'
            for i, db in enumerate(self.shard_dbs)
        )
        self.config = f"""
[general]
host = "127.0.0.1"
port = {port}
admin_username = "admin_user"
admin_password = "admin_pass"

[pools.{name}]
pool_mode = "transaction"
default_shard = "all"
automatic_sharding_key = "*.{key}"
query_parser_enabled = true
query_parser_read_write_splitting = true
primary_reads_enabled = true
prepared_statements_cache_size = {cache_size}
two_phase_commit = {str(two_phase_commit).lower()}
{pool}

[pools.{name}.users.0]
username = "{USER}"
password = "{USER}"
pool_size = {pool_size}
statement_timeout = 0
{shards}"""
        self.pgcat = PgcatProcess(self.config, port)

    # Setup

    def _lock(self):
        if not self._has_lock:
            _reserve(self.name)
            self._has_lock = True

    def create(self, schema):
        """Makes the databases anew, each with `schema` (DDL). The cluster name is
        reserved from here to `stop`: another run of the same test would
        drop these databases under this one."""
        self._lock()
        with _connect("postgres", user=SUPERUSER, password=SUPERUSER_PASSWORD) as admin:
            for db in self.shard_dbs + [self.ref_db]:
                admin.execute(f'DROP DATABASE IF EXISTS "{db}" WITH (FORCE)')
                admin.execute(f'CREATE DATABASE "{db}" OWNER {USER}')
        for db in self.shard_dbs + [self.ref_db]:
            with _connect(db) as conn:
                conn.execute(schema)
        return self

    def load(self, rows):
        """`rows` is `{table: (columns, [row, ...])}`. The reference gets all
        of them. A table with the sharding key has each row on its key's
        shard, and any other table is whole on every shard."""
        with self.ref() as ref:
            for table, (columns, values) in rows.items():
                self._copy(ref, table, columns, values)
                if self.key not in columns:
                    for shard in range(SHARDS):
                        with self.shard(shard) as conn:
                            self._copy(conn, table, columns, values)
                    continue
                at = columns.index(self.key)
                shard_of = self._shards_of(ref, table, {row[at] for row in values})
                for shard in range(SHARDS):
                    with self.shard(shard) as conn:
                        mine = [row for row in values if shard_of[row[at]] == shard]
                        self._copy(conn, table, columns, mine)
        return self

    @staticmethod
    def _copy(conn, table, columns, values):
        with conn.cursor() as cur:
            with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
                for row in values:
                    copy.write_row(row)

    def _shards_of(self, ref, table, keys):
        """Which shard each key is on: the partition Postgres puts it in, of
        a table partitioned by hash, as `pg_bigint_hash` does."""
        ref.execute(
            f"CREATE TEMP TABLE route AS SELECT {self.key} AS key FROM {table} LIMIT 0;"
            "CREATE TEMP TABLE placed (LIKE route) PARTITION BY HASH (key);"
            + "".join(
                f"CREATE TEMP TABLE placed_{i} PARTITION OF placed"
                f" FOR VALUES WITH (MODULUS {SHARDS}, REMAINDER {i});"
                for i in range(SHARDS)
            )
        )
        with ref.cursor() as cur:
            with cur.copy("COPY placed (key) FROM STDIN") as copy:
                for key in keys:
                    copy.write_row((key,))
            cur.execute("SELECT key, right(tableoid::regclass::text, 1)::int FROM placed")
            shard_of = dict(cur.fetchall())
        ref.execute("DROP TABLE placed, route")
        return shard_of

    def start(self):
        self._lock()
        self.pgcat.start()
        return self

    def stop(self):
        self.pgcat.stop()
        if self._has_lock:
            _release(self.name)
            self._has_lock = False

    # Connections

    def connect(self, protocol="simple", **kwargs):
        """A client of pgcat's, sending statements as `protocol` says, or, for
        "default", as psycopg does by default: prepared from their sixth run."""
        if protocol == "simple":
            kwargs["cursor_factory"] = psycopg.ClientCursor
        elif protocol != "default":
            kwargs["prepare_threshold"] = 0 if protocol == "prepared" else None
        return _connect(self.name, port=self.port, **kwargs)

    def ref(self, **kwargs):
        return _connect(self.ref_db, **kwargs)

    def shard(self, shard, **kwargs):
        return _connect(self.shard_dbs[shard], **kwargs)

    # Checks

    def check(self, sql, params=None, ordered=False, protocols=PROTOCOLS):
        """pgcat answers `sql` as the reference does, over every protocol:
        the same columns, and the same rows (in the same order if `ordered`).
        Returns the reference's rows."""
        with self.ref() as ref:
            expected = _answer(ref, sql, params)
        simple_expected = None
        if params is not None and "simple" in protocols:
            with self.ref(cursor_factory=psycopg.ClientCursor) as ref:
                simple_expected = _answer(ref, sql, params)
        for protocol in protocols:
            want = (
                simple_expected
                if protocol == "simple" and simple_expected is not None
                else expected
            )
            with self.connect(protocol) as conn:
                # Twice: a statement's second run can take another path (a
                # cached route, a statement the server already has).
                for run in ("first", "second"):
                    got = _answer(conn, sql, params, protocol == PIPELINED)
                    assert _same(got, want, ordered), (
                        f"{protocol} protocol, {run} run of: {sql}\nparams: {params}\n"
                        f"pgcat:     {_show(got)}\nreference: {_show(want)}"
                    )
        return expected[2]

    def check_write(self, sql, params=None, protocol="simple"):
        """Runs `sql` through pgcat and on the reference: both say the same
        (rows written, rows returned), and afterwards hold the same data.
        Returns the reference's reply: (columns, row count, rows)."""
        with self.ref() as ref:
            expected = _answer(ref, sql, params)
        with self.connect(protocol) as conn:
            got = _answer(conn, sql, params, protocol == PIPELINED)
        assert _same(got, expected, ordered=False), (
            f"{protocol} protocol: {sql}\nparams: {params}\n"
            f"pgcat:     {_show(got)}\nreference: {_show(expected)}"
        )
        self.check_data()
        return expected

    def check_data(self):
        """Every table holds what the reference's does: a sharded table's
        rows each on their key's shard, any other table whole on every
        shard. No shard is left with a prepared transaction."""
        with self.ref() as ref:
            tables = [
                row[0]
                for row in ref.execute(
                    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                    " WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY 1"
                )
            ]
            for table in tables:
                columns = [d.name for d in ref.execute(f"SELECT * FROM {table} LIMIT 0").description]
                expected = Counter(ref.execute(f"SELECT * FROM {table}").fetchall())
                shards = []
                for shard in range(SHARDS):
                    with self.shard(shard) as conn:
                        shards.append(Counter(conn.execute(f"SELECT * FROM {table}").fetchall()))
                if self.key not in columns:
                    for shard, rows in enumerate(shards):
                        assert rows == expected, (
                            f"{table} on shard {shard} isn't the reference's:\n"
                            f"only on the shard: {list((rows - expected).elements())[:5]}\n"
                            f"only in the reference: {list((expected - rows).elements())[:5]}"
                        )
                    continue
                together = sum(shards, Counter())
                assert together == expected, (
                    f"the shards' {table} isn't the reference's:\n"
                    f"only on the shards: {list((together - expected).elements())[:5]}\n"
                    f"only in the reference: {list((expected - together).elements())[:5]}"
                )
                at = columns.index(self.key)
                keys = {row[at] for row in expected if row[at] is not None}
                shard_of = self._shards_of(ref, table, keys)
                for shard, rows in enumerate(shards):
                    wrong = [row for row in rows if row[at] is not None and shard_of[row[at]] != shard]
                    assert not wrong, f"{table} rows on shard {shard} that belong elsewhere: {wrong[:5]}"
        assert self.prepared_transactions() == [], "a shard is left with a prepared transaction"

    def prepared_transactions(self):
        """The transactions left prepared (`PREPARE TRANSACTION`) on any
        shard, as (shard, gid)."""
        left = []
        for shard in range(SHARDS):
            with self.shard(shard) as conn:
                left += [
                    (shard, gid)
                    for (gid,) in conn.execute(
                        "SELECT gid FROM pg_prepared_xacts WHERE database = current_database()"
                    )
                ]
        return left


def _answer(conn, sql, params, pipelined=False, binary=False):
    """(columns as (name, type OID), rows written or read, rows) of a
    statement's reply."""
    if pipelined:
        with conn.pipeline():
            cur = conn.execute(sql, params, binary=binary)
    else:
        cur = conn.execute(sql, params, binary=binary)
    if cur.description is None:
        return ([], cur.rowcount, [])
    return ([(d.name, d.type_code) for d in cur.description], cur.rowcount, cur.fetchall())


def _same(got, expected, ordered):
    """Equal as a client prints them: 0.48 isn't 0.480000, and 1 isn't
    True. `repr` keeps a value's type and a numeric's scale, and makes NaN
    equal to itself."""
    if got[:2] != expected[:2]:
        return False
    got, expected = ([tuple(map(repr, row)) for row in rows] for rows in (got[2], expected[2]))
    return got == expected if ordered else Counter(got) == Counter(expected)


def _show(answer, most=12):
    columns, count, rows = answer
    more = f" ... {len(rows) - most} more" if len(rows) > most else ""
    return f"{columns} ({count} rows) {rows[:most]}{more}"


@contextmanager
def running(cluster):
    """Starts the cluster's pgcat for a `with` block, or a fixture."""
    cluster.start()
    try:
        yield cluster
    finally:
        cluster.stop()


# A small schema that every kind of statement can be asked of: two sharded
# tables that join on the sharding key, and a reference table.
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


def rows(customers=300, orders_each=4):
    """Rows for SCHEMA, the same every time: NULLs, ties, empty groups and
    text that sorts differently by byte than by a locale."""
    import datetime
    import decimal

    regions = ["north", "south", "east", "west", "Zürich", "apac", "EMEA", None]
    statuses = ["new", "paid", "shipped", "refunded"]
    day = datetime.date(2024, 1, 1)
    start = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)
    customer_rows, order_rows = [], []
    for c in range(1, customers + 1):
        customer_rows.append((
            c,
            f"customer {c:04d}" if c % 11 else f"Customer {c}",
            regions[c % len(regions)],
            None if c % 17 == 0 else (c * 37) % 101,
            decimal.Decimal((c * 7919) % 100000) / 100,
            day + datetime.timedelta(days=c % 400),
        ))
        for o in range(1, (c % (orders_each + 1)) + 1):
            order_rows.append((
                c * 100 + o,
                c,
                decimal.Decimal((c * 31 + o * 17) % 50000) / 100,
                statuses[(c + o) % len(statuses)],
                start + datetime.timedelta(hours=(c * 13 + o * 7) % 5000),
            ))
    return {
        "customers": (
            ["customer_id", "name", "region", "score", "balance", "joined"],
            customer_rows,
        ),
        "orders": (["order_id", "customer_id", "amount", "status", "placed"], order_rows),
        "regions": (
            ["region", "country"],
            [(r, f"country of {r}") for r in regions if r is not None] + [("unused", "nowhere")],
        ),
    }
