"""A uuid column cast to text, compared with text in a statement DataFusion
answers in pgcat: Postgres compares it as text, so pgcat asks a shard for
no comparison that Postgres would read as one of uuids."""

import pytest

from sharded import Sharded, running

PORT = 6612

UUIDS = "CREATE TABLE t (id bigint PRIMARY KEY, u uuid);"
ROWS = [
    (1, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
    (2, "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
    (3, "a0eebc99-0000-4ef8-bb6d-6bb9bd380a11"),
    (4, None),
]


@pytest.fixture(scope="module")
def cluster():
    sharded = Sharded("sharded_df_uuid", port=PORT, key="id").create(UUIDS).load({"t": (["id", "u"], ROWS)})
    with running(sharded) as running_cluster:
        yield running_cluster


@pytest.mark.parametrize(
    "condition",
    [
        "u::text = 'abc'",
        "u::text IN ('abc')",
        "u::text LIKE 'a0ee%'",
        "u::text = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'",
        "u::text = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
        "u::text <> 'abc'",
    ],
)
def test_a_uuid_cast_to_text_is_compared_as_text(cluster, condition):
    # A window function takes DataFusion.
    cluster.check(f"SELECT id, row_number() OVER (ORDER BY id) FROM t WHERE {condition} ORDER BY id", ordered=True)
