"""Statements that run in pgcat (DataFusion) spill to disk instead of failing
with 54000 when they need more memory than `scatter_memory_limit`.

Temp files are removed when a statement finishes, fails, or the client leaves.
A statement that needs more disk than `scatter_disk_limit` fails with 54000.
"""

import threading
import time

import psutil
import psycopg
import pytest

from sharded import Sharded, running
from utils import frontend, raw_connection

SCHEMA = """
CREATE TABLE customers (
    customer_id bigint PRIMARY KEY,
    name text NOT NULL,
    tag text NOT NULL,
    region text,
    score integer NOT NULL
);
CREATE TABLE items (
    item_id bigint NOT NULL,
    customer_id bigint NOT NULL,
    tag text NOT NULL,
    payload text NOT NULL,
    PRIMARY KEY (customer_id, item_id)
);
"""

# A CTE over a sharded table cannot be pushed down or merged across shards,
# so sorting it must execute in DataFusion.
CTE_SORT_SQL = (
    "WITH c AS (SELECT customer_id, name, score FROM customers) "
    "SELECT customer_id, name, score FROM c "
    "ORDER BY (score * 7 + customer_id) % 997, customer_id"
)


def dataset(n_customers=4000, n_items=4000, pad=180):
    """Enough rows (~2 MiB across both tables) to exceed a small
    `scatter_memory_limit` several times over."""
    regions = ["north", "south", "east", "west", "apac", "emea", None]
    filler = "x" * pad
    customers = [
        (
            c,
            f"Customer-{c:05d}-{filler}",
            f"tag-{(c * 37) % 1500:04d}",
            regions[c % len(regions)],
            (c * 13) % 1000,
        )
        for c in range(1, n_customers + 1)
    ]
    items = [
        (
            i,
            ((i * 19) % n_customers) + 1,
            f"tag-{(i * 53) % 1500:04d}",
            f"item-{i:05d}-{filler}",
        )
        for i in range(1, n_items + 1)
    ]
    return {
        "customers": (["customer_id", "name", "tag", "region", "score"], customers),
        "items": (["item_id", "customer_id", "tag", "payload"], items),
    }


def log_mark(cluster):
    return len(cluster.pgcat.logs())


def assert_datafusion(cluster, since, *, spilled):
    """Prove the statement ran in DataFusion and whether it spilled to disk."""
    tail = cluster.pgcat.logs()[since:]
    assert "datafusion execute" in tail, "statement bypassed DataFusion"
    if spilled:
        assert "datafusion spill:" in tail, "statement ran in DataFusion but did not spill"
    else:
        assert "datafusion spill:" not in tail, "statement unexpectedly spilled to disk"


def assert_no_temp_files(tmp_dir, timeout=2.0):
    """Wait briefly for async drop on disconnect, then assert `tmp_dir` is empty."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not list(tmp_dir.iterdir()):
            return
        time.sleep(0.05)
    assert list(tmp_dir.iterdir()) == [], f"leftover temp entries: {list(tmp_dir.iterdir())}"


@pytest.fixture(scope="module")
def spill_cluster(tmp_path_factory):
    tmp_dir = tmp_path_factory.mktemp("pgcat_spill")
    cluster = Sharded(
        "spill",
        port=6560,
        pool="scatter_memory_limit = 524288",
    )
    cluster.pgcat.log_level = "debug"
    cluster.pgcat.env["TMPDIR"] = str(tmp_dir)
    cluster.create(SCHEMA).load(dataset())
    with running(cluster):
        yield cluster, tmp_dir


def test_sort_by_expression_spills(spill_cluster):
    cluster, tmp_dir = spill_cluster
    mark = log_mark(cluster)
    rows = cluster.check(CTE_SORT_SQL, ordered=True)
    assert len(rows) == 4000
    assert_datafusion(cluster, mark, spilled=True)
    assert_no_temp_files(tmp_dir)


def test_group_by_many_groups_spills(spill_cluster):
    cluster, tmp_dir = spill_cluster
    sql = (
        "SELECT lower(name) AS lname, count(DISTINCT tag) AS tags, sum(score) AS total "
        "FROM customers GROUP BY lower(name)"
    )
    mark = log_mark(cluster)
    rows = cluster.check(sql)
    assert len(rows) == 4000
    assert_datafusion(cluster, mark, spilled=True)
    assert_no_temp_files(tmp_dir)


def test_distinct_expression_spills(spill_cluster):
    cluster, tmp_dir = spill_cluster
    sql = (
        "SELECT DISTINCT lower(c.name) AS lname, i.tag "
        "FROM customers c JOIN items i ON c.tag = i.tag "
        "WHERE c.score < 250"
    )
    mark = log_mark(cluster)
    rows = cluster.check(sql)
    assert len(rows) > 0
    assert_datafusion(cluster, mark, spilled=True)
    assert_no_temp_files(tmp_dir)


def test_join_on_non_key_column_spills(spill_cluster):
    cluster, tmp_dir = spill_cluster
    sql = (
        "SELECT c.customer_id, i.item_id, c.tag, i.payload "
        "FROM customers c JOIN items i ON c.tag = i.tag "
        "WHERE c.score < 250"
    )
    mark = log_mark(cluster)
    rows = cluster.check(sql)
    assert len(rows) > 0
    assert_datafusion(cluster, mark, spilled=True)
    assert_no_temp_files(tmp_dir)


def test_temp_files_removed_on_client_disconnect(spill_cluster):
    cluster, tmp_dir = spill_cluster
    mark = log_mark(cluster)
    sock, read_msg = raw_connection(cluster.port, cluster.name, timeout=10.0)
    try:
        sock.sendall(frontend(b"Q", CTE_SORT_SQL.encode() + b"\0"))
        # Read a few messages (RowDescription + first DataRows), then drop the socket.
        for _ in range(5):
            code, _ = read_msg()
            if code in (b"E", b"Z"):
                break
    finally:
        sock.close()
    assert_datafusion(cluster, mark, spilled=True)
    assert_no_temp_files(tmp_dir)


def test_rss_stays_bounded_when_spilling(tmp_path):
    """A result many times `scatter_memory_limit` keeps pgcat's RSS bounded."""
    tmp_dir = tmp_path / "rss_tmp"
    tmp_dir.mkdir()
    limit = 1024 * 1024  # 1 MiB
    cluster = Sharded(
        "spill_rss",
        port=6561,
        pool=f"scatter_memory_limit = {limit}",
    )
    cluster.pgcat.log_level = "debug"
    cluster.pgcat.env["TMPDIR"] = str(tmp_dir)
    # 20,000 rows * ~600 bytes ≈ 12 MiB of raw row data (12x the 1 MiB limit).
    cluster.create(SCHEMA).load(dataset(n_customers=20000, n_items=100, pad=560))

    with running(cluster):
        proc = psutil.Process(cluster.pgcat.process.pid)
        # Warm up connection pools and DataFusion's one-time runtime/function
        # registry with a tiny 5-row query before measuring baseline RSS.
        with cluster.connect("simple") as conn:
            conn.execute(
                "WITH c AS (SELECT customer_id, name, score FROM customers WHERE customer_id <= 5) "
                "SELECT customer_id, name, score FROM c ORDER BY (score * 7 + customer_id) % 997"
            ).fetchall()
        baseline_rss = proc.memory_info().rss

        peak_rss = baseline_rss
        stop_sampling = threading.Event()

        def sample():
            nonlocal peak_rss
            while not stop_sampling.is_set():
                try:
                    rss = proc.memory_info().rss
                    if rss > peak_rss:
                        peak_rss = rss
                except psutil.NoSuchProcess:
                    break
                time.sleep(0.01)

        mark = log_mark(cluster)
        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        t0 = time.monotonic()
        try:
            with cluster.connect("simple") as conn:
                got = conn.execute(CTE_SORT_SQL).fetchall()
        finally:
            stop_sampling.set()
            sampler.join(timeout=2.0)
        elapsed = time.monotonic() - t0
        after_rss = proc.memory_info().rss

        assert len(got) == 20000
        assert_datafusion(cluster, mark, spilled=True)
        assert_no_temp_files(tmp_dir)

        delta_mib = (peak_rss - baseline_rss) / (1024 * 1024)
        print(
            f"\nRSS spill measurement (limit=1 MiB, ~12 MiB data): "
            f"baseline={baseline_rss / (1024 * 1024):.1f} MiB, "
            f"peak={peak_rss / (1024 * 1024):.1f} MiB, "
            f"after={after_rss / (1024 * 1024):.1f} MiB, "
            f"delta={delta_mib:.1f} MiB, elapsed={elapsed:.2f}s"
        )
        # Peak RSS growth must stay well below holding the whole 12 MiB dataset
        # plus sort buffers in memory (and bounded relative to the 1 MiB limit).
        # Allow headroom for allocator/Arrow batch overhead, but catch full buffering.
        assert delta_mib < 24.0, f"RSS grew by {delta_mib:.1f} MiB"


def test_disk_limit_fails_with_54000_and_cleans_up(tmp_path):
    """Exceeding `scatter_disk_limit` fails cleanly with SQLSTATE 54000 and
    leaves no temporary files behind."""
    tmp_dir = tmp_path / "disk_cap_tmp"
    tmp_dir.mkdir()
    cluster = Sharded(
        "spill_diskcap",
        port=6562,
        pool=(
            "scatter_memory_limit = 262144\n"
            "scatter_disk_limit = 262144\n"
        ),
    )
    cluster.pgcat.log_level = "debug"
    cluster.pgcat.env["TMPDIR"] = str(tmp_dir)
    cluster.create(SCHEMA).load(dataset(n_customers=4000, n_items=100, pad=180))

    with running(cluster):
        mark = log_mark(cluster)
        with cluster.connect("simple") as conn:
            with pytest.raises(psycopg.errors.ProgramLimitExceeded) as exc:
                conn.execute(CTE_SORT_SQL).fetchall()
            assert exc.value.sqlstate == "54000"
            assert "scatter_disk_limit" in str(exc.value)
        tail = cluster.pgcat.logs()[mark:]
        assert "datafusion spill:" in tail, "disk limit failure did not occur via spill"
        assert_no_temp_files(tmp_dir)


def test_unspillable_operator_fails_with_54000(spill_cluster):
    """An operator that cannot spill in DataFusion (CrossJoin) fails cleanly
    with SQLSTATE 54000 instead of exhausting memory or crashing."""
    cluster, tmp_dir = spill_cluster
    # CrossJoin buffers the entire left input in memory without spilling;
    # selecting c.name keeps customers at ~800 KiB > 512 KiB scatter_memory_limit.
    sql = "SELECT c.customer_id, c.name, i.item_id FROM customers c CROSS JOIN items i"
    mark = log_mark(cluster)
    with cluster.connect("simple") as conn:
        with pytest.raises(psycopg.errors.ProgramLimitExceeded) as exc:
            conn.execute(sql).fetchall()
        assert exc.value.sqlstate == "54000"
        assert "scatter_memory_limit" in str(exc.value)
    assert_datafusion(cluster, mark, spilled=True)
    assert_no_temp_files(tmp_dir)


@pytest.mark.parametrize(
    "label,port,pool",
    [
        ("spilling", 6563, "scatter_memory_limit = 524288"),
        ("default", 6564, ""),
    ],
)
def test_filtered_outer_semi_anti_joins_match_reference(tmp_path, label, port, pool):
    """LEFT, RIGHT, FULL, SEMI, and ANTI non-key joins with an extra non-equi
    filter, NULL keys, and duplicates match the unsharded reference both when
    spilling (SortMergeJoin) and at the default memory limit (HashJoin)."""
    tmp_dir = tmp_path / f"join_corr_{label}"
    tmp_dir.mkdir()
    schema = """
    CREATE TABLE customers (
        customer_id integer PRIMARY KEY,
        tag text,
        val integer NOT NULL,
        pad text NOT NULL
    );
    CREATE TABLE items (
        item_id integer PRIMARY KEY,
        customer_id integer NOT NULL,
        tag text,
        val integer NOT NULL,
        pad text NOT NULL
    );
    """
    pad = "p" * 220
    # 1,000 rows per table * ~240 bytes ≈ 240 KiB per side (> 128 KiB spill
    # threshold at 512 KiB), with NULL keys and ~5 duplicates per tag.
    tags = [None] + [f"t{i:03d}" for i in range(199)]
    customers = [
        (cid, tags[cid % len(tags)], (cid * 7) % 50, pad)
        for cid in range(1, 1001)
    ]
    items = [
        (iid, ((iid * 13) % 1000) + 1, tags[(iid * 3) % len(tags)], (iid * 11) % 50, pad)
        for iid in range(1, 1001)
    ]
    cluster = Sharded(f"spill_join_{label}", port=port, pool=pool)
    cluster.pgcat.log_level = "debug"
    cluster.pgcat.env["TMPDIR"] = str(tmp_dir)
    cluster.create(schema).load(
        {
            "customers": (("customer_id", "tag", "val", "pad"), customers),
            "items": (("item_id", "customer_id", "tag", "val", "pad"), items),
        }
    )

    queries = [
        # LEFT JOIN with non-equi filter
        "SELECT c.customer_id, i.item_id, c.tag, i.tag, c.pad "
        "FROM customers c LEFT JOIN items i ON c.tag = i.tag AND c.val < i.val",
        # RIGHT JOIN with non-equi filter
        "SELECT c.customer_id, i.item_id, c.tag, i.tag, i.pad "
        "FROM customers c RIGHT JOIN items i ON c.tag = i.tag AND c.val < i.val",
        # FULL OUTER JOIN with non-equi filter
        "SELECT c.customer_id, i.item_id, c.tag, i.tag, coalesce(c.pad, i.pad) AS pad "
        "FROM customers c FULL OUTER JOIN items i ON c.tag = i.tag AND c.val < i.val",
        # SEMI JOIN (EXISTS) with non-equi filter
        "SELECT c.customer_id, c.tag, c.val, c.pad FROM customers c "
        "WHERE EXISTS (SELECT 1 FROM items i WHERE i.tag = c.tag AND c.val < i.val)",
        # ANTI JOIN (NOT EXISTS) with non-equi filter
        "SELECT c.customer_id, c.tag, c.val, c.pad FROM customers c "
        "WHERE NOT EXISTS (SELECT 1 FROM items i WHERE i.tag = c.tag AND c.val < i.val)",
    ]

    with running(cluster):
        for sql in queries:
            mark = log_mark(cluster)
            cluster.check(sql)
            assert_datafusion(cluster, mark, spilled=(label == "spilling"))
        assert_no_temp_files(tmp_dir)
