"""Right after pgcat starts, a write with a sharding key can go to the wrong
shard: pgcat takes clients before it has read which tables are sharded.

    python repro_startup_routing.py [TRIES]

Each try starts pgcat, and as soon as it listens, inserts accounts 1..60,
then the update and the ledger row of one transfer, as run.py does; then
looks where each row went. Prints, per try, the shard of each row that is
not on its key's shard (as Postgres hashes it, PARTITION BY HASH).
"""

import os
import sys

from cluster import HERE, Cluster, home_shards
from run import SCHEMA

def main(tries):
    cluster = Cluster(os.environ.get("PGCAT_BINARY", "target/debug/pgcat"), os.environ.get("JEPSEN_DATA", "/tmp/pgcat-jepsen"),
                      os.path.join(HERE, "results", "repro"))
    cluster.create(SCHEMA)
    for forwarder in cluster.forwarders:
        forwarder.start()
    wrong_tries = 0
    try:
        for attempt in range(tries):
            for shard in cluster.shards:
                with shard.connect() as conn:
                    conn.execute("TRUNCATE accounts, ledger")
            cluster.pgcat.start()
            with cluster.pgcat.connect() as conn:
                conn.execute("INSERT INTO accounts (account_id, balance) VALUES "
                             + ", ".join(f"({a}, 1000)" for a in range(1, 61)))
                conn.execute("UPDATE accounts SET balance = balance - 5 WHERE account_id = 7")
                conn.execute("INSERT INTO ledger (account_id, transfer_id, amount) VALUES (7, 1, -5)")
            cluster.pgcat.kill()
            wrong = []
            with cluster.shards[0].connect() as conn:
                home = home_shards(conn, range(1, 61))
            for shard, server in enumerate(cluster.shards):
                with server.connect() as conn:
                    for table in ("accounts", "ledger"):
                        for (key,) in conn.execute(f"SELECT account_id FROM {table}"):
                            if home[key] != shard:
                                wrong.append((table, key, shard, home[key]))
                    if shard == home[7]:
                        (balance,) = conn.execute("SELECT balance FROM accounts WHERE account_id = 7").fetchone() or (None,)
            wrong_tries += bool(wrong)
            print(f"try {attempt}: {len(wrong)} rows on the wrong shard"
                  + (f", e.g. (table, key, on shard, belongs on) {wrong[:3]}" if wrong else "")
                  + f"; account 7's balance on its shard: {balance}")
    finally:
        cluster.stop()
    print(f"{wrong_tries} of {tries} tries put rows on the wrong shard")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 10)
