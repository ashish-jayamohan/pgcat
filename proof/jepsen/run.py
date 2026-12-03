"""A bank under faults: concurrent cross-shard transfers through pgcat, and
readers of the bank's total, while a nemesis kills pgcat, kills shards and
cuts the network between pgcat and a shard. Then it heals everything, waits,
and writes down what the shards hold for check.py.

    python run.py --schedule mixed --seconds 600 --out results/mixed-1

writes, in the --out directory (a relative one is under this directory):

    history.jsonl.xz  every transfer, read and fault, one JSON object a line
    final.json.xz     what each shard holds at the end, and the prepared
                      transactions seen while waiting
    meta.json         the run's settings, accounts and the shard of each
    summary.json      check.py's verdict (it runs at the end)
    pgcat.log, pgcat.toml, forwarder<i>.log
"""

import argparse
import hashlib
import itertools
import json
import lzma
import os
import random
import re
import shutil
import threading
import time

import psycopg

import check
from cluster import HERE, SHARDS, Cluster, home_shards

SCHEMA = """
CREATE TABLE accounts (account_id bigint PRIMARY KEY, balance bigint NOT NULL);
CREATE TABLE ledger (
    account_id bigint NOT NULL,
    transfer_id bigint NOT NULL,
    amount bigint NOT NULL,
    PRIMARY KEY (account_id, transfer_id)
);
"""

# What a fault in the commit window waits for on its way to the shard: the
# first phase, the deciding shard's commit, the second phase.
COMMIT_WINDOW = ("PREPARE TRANSACTION", "COMMIT", "COMMIT PREPARED")


class History:
    def __init__(self, path):
        self.file = open(path, "w")
        self.lock = threading.Lock()
        self.start = time.monotonic()

    def now(self):
        return round(time.monotonic() - self.start, 6)

    def add(self, **event):
        with self.lock:
            self.file.write(json.dumps(event) + "\n")
            self.file.flush()


def error_of(error):
    return {
        "error": type(error).__name__,
        "sqlstate": getattr(error, "sqlstate", None),
        "message": str(error).strip().splitlines()[0] if str(error).strip() else "",
    }


def simple(conn, statement):
    """Runs `statement` as a simple query."""
    psycopg.ClientCursor(conn).execute(statement)


class Bank:
    def __init__(self, cluster, history, shard_of, stop, protocol):
        self.cluster = cluster
        # `simple`: one Query with the values in it. `extended`: every
        # statement prepared (Parse/Bind/Execute), its values sent apart, but
        # BEGIN, COMMIT and ROLLBACK simple. `extended-all`: those prepared too.
        self.connect_options = {} if protocol == "simple" else {"cursor_factory": psycopg.Cursor, "prepare_threshold": 0}
        self.control = (lambda conn, statement: conn.execute(statement)) if protocol == "extended-all" else simple
        self.history = history
        self.shard_of = shard_of
        self.by_shard = [[a for a, s in shard_of.items() if s == shard] for shard in range(SHARDS)]
        self.stop = stop
        self.ids = itertools.count(1)
        # What each client is doing, for those still waiting at the end.
        self.pending = {}

    def connection(self):
        while not self.stop.is_set():
            try:
                return self.cluster.pgcat.connect(**self.connect_options)
            except psycopg.Error:
                # Soon, to be there as pgcat comes back.
                time.sleep(0.02)
        return None

    def transfer(self, client):
        rng = random.Random(client)
        conn = None
        while not self.stop.is_set():
            conn = conn or self.connection()
            if conn is None:
                return
            source, target = rng.sample(range(SHARDS), 2)
            debit, credit = rng.choice(self.by_shard[source]), rng.choice(self.by_shard[target])
            amount = rng.randint(1, 50)
            op = {"type": "transfer", "client": client, "id": next(self.ids),
                  "from": debit, "to": credit, "amount": amount, "invoke": self.history.now()}
            self.pending[client] = op
            # In the order of the accounts, so that two transfers never wait
            # for each other on two shards.
            writes = sorted([(debit, -amount), (credit, amount)])
            phase = "begin"
            try:
                self.control(conn, "BEGIN")
                phase = "write"
                for account, change in writes:
                    updated = conn.execute("UPDATE accounts SET balance = balance + %s WHERE account_id = %s",
                                           (change, account)).rowcount
                    if updated != 1:
                        op.setdefault("updated", []).append([account, updated])
                    conn.execute("INSERT INTO ledger (account_id, transfer_id, amount) VALUES (%s, %s, %s)",
                                 (account, op["id"], change))
                phase = "commit"
                self.control(conn, "COMMIT")
                op.update(outcome="ok")
            except psycopg.Error as error:
                # Before COMMIT, nothing can commit: it failed. During it,
                # who knows.
                op.update(outcome="unknown" if phase == "commit" else "fail", phase=phase, **error_of(error))
                conn = self.after_error(conn)
            op["complete"] = self.history.now()
            del self.pending[client]
            self.history.add(**op)
        if conn:
            conn.close()

    def after_error(self, conn):
        """The connection, rolled back, or None if it's no use."""
        if conn.closed or conn.broken:
            return None
        try:
            self.control(conn, "ROLLBACK")
            return conn
        except psycopg.Error:
            conn.close()
            return None

    def read(self, client):
        conn = None
        while not self.stop.is_set():
            conn = conn or self.connection()
            if conn is None:
                return
            op = {"type": "read", "client": client, "invoke": self.history.now()}
            self.pending[client] = op
            try:
                (total,) = conn.execute("SELECT sum(balance) FROM accounts").fetchone()
                op.update(outcome="ok", total=int(total))
            except psycopg.Error as error:
                op.update(outcome="fail", **error_of(error))
                conn = self.after_error(conn)
            op["complete"] = self.history.now()
            del self.pending[client]
            self.history.add(**op)
        if conn:
            conn.close()


class Nemesis:
    """Faults, one at a time, with quiet between them. Each is recorded with
    when it began and when it was healed."""

    KINDS = {
        "none": [],
        "proxy": ["kill_proxy", "kill_proxy_in_commit"],
        "shard": ["kill_shard", "kill_shard_in_commit", "kill_decider_in_commit"],
        "partition": ["blackhole", "blackhole_then_drop", "drop", "blackhole_in_commit", "drop_in_commit"],
    }
    KINDS["mixed"] = KINDS["proxy"] + KINDS["shard"] + KINDS["partition"]

    def __init__(self, cluster, history, schedule, stop, seed, quiet=(5, 25), hold=(1, 6)):
        self.cluster = cluster
        self.history = history
        self.kinds = self.KINDS[schedule]
        self.stop = stop
        self.rng = random.Random(seed)
        self.quiet = quiet
        self.hold = hold

    def run(self):
        while self.kinds and not self.stop.wait(self.rng.uniform(*self.quiet)):
            kind = self.rng.choice(self.kinds)
            shard = self.rng.randrange(SHARDS)
            text = self.rng.choice(COMMIT_WINDOW)
            event = {"type": "fault", "kind": kind, "start": self.history.now()}
            try:
                event.update(getattr(self, kind)(shard, text, self.rng.uniform(*self.hold)))
            except Exception as error:  # A fault that failed is recorded, and healed.
                event.update(nemesis_error=repr(error))
                self.heal()
            event["end"] = self.history.now()
            self.history.add(**event)

    def heal(self):
        for forwarder in self.cluster.forwarders:
            forwarder.send("heal")
        for shard in self.cluster.shards:
            if not shard.postmaster():
                shard.start()
        if self.cluster.pgcat.process is None:
            self.cluster.pgcat.start()

    def armed(self, shard, text, action):
        """Arms shard's forwarder to cut after `text` passes; the message it
        cut after, if it did within 10 s."""
        forwarder = self.cluster.forwarders[shard]
        forwarder.send(f"arm {text} {action}")
        return forwarder.send("matched") if forwarder.send("wait 10") == "triggered" else None

    def kill_proxy(self, shard, text, hold):
        self.cluster.pgcat.kill()
        time.sleep(hold / 2)
        started = self.history.now()
        self.cluster.pgcat.start()
        return {"pgcat_started": started}

    def kill_proxy_in_commit(self, shard, text, hold):
        """pgcat dies while `text` is on its way to the shard, before it
        hears back."""
        matched = self.armed(shard, text, "blackhole")
        self.cluster.pgcat.kill()
        self.cluster.forwarders[shard].send("heal")
        time.sleep(hold / 2)
        started = self.history.now()
        self.cluster.pgcat.start()
        return {"shard": shard, "after": text, "triggered": matched is not None, "matched": matched, "pgcat_started": started}

    def kill_shard(self, shard, text, hold):
        self.cluster.shards[shard].kill()
        time.sleep(hold)
        self.cluster.shards[shard].start()
        return {"shard": shard}

    def kill_shard_in_commit(self, shard, text, hold):
        """The shard crashes once `text` has reached it, before pgcat hears
        what it did."""
        matched = self.armed(shard, text, "blackhole")
        self.cluster.shards[shard].kill()
        forwarder = self.cluster.forwarders[shard]
        forwarder.send("drop")
        forwarder.send("heal")
        time.sleep(hold)
        self.cluster.shards[shard].start()
        return {"shard": shard, "after": text, "triggered": matched is not None, "matched": matched}

    def kill_decider_in_commit(self, shard, text, hold):
        """The deciding shard crashes once `shard` has been told to prepare
        (the prepared transaction's name says which shard decides), before
        pgcat can send the decider COMMIT."""
        forwarder = self.cluster.forwarders[shard]
        matched = self.armed(shard, "PREPARE TRANSACTION", "blackhole")
        name = re.search(r"pgcat_(\d+)_", matched or "")
        decider = int(name[1]) if name else shard
        self.cluster.shards[decider].kill()
        forwarder.send("heal")
        time.sleep(hold)
        self.cluster.shards[decider].start()
        return {"shard": shard, "decider": decider, "after": "PREPARE TRANSACTION", "triggered": matched is not None, "matched": matched}

    def blackhole(self, shard, text, hold):
        forwarder = self.cluster.forwarders[shard]
        forwarder.send("blackhole")
        time.sleep(hold)
        forwarder.send("heal")
        return {"shard": shard}

    def blackhole_then_drop(self, shard, text, hold):
        forwarder = self.cluster.forwarders[shard]
        forwarder.send("blackhole")
        time.sleep(hold)
        forwarder.send("drop")
        forwarder.send("heal")
        return {"shard": shard}

    def drop(self, shard, text, hold):
        self.cluster.forwarders[shard].send("drop")
        return {"shard": shard}

    def blackhole_in_commit(self, shard, text, hold):
        matched = self.armed(shard, text, "blackhole")
        time.sleep(hold)
        self.cluster.forwarders[shard].send("heal")
        return {"shard": shard, "after": text, "triggered": matched is not None, "matched": matched}

    def drop_in_commit(self, shard, text, hold):
        matched = self.armed(shard, text, "drop")
        self.cluster.forwarders[shard].send("heal")
        return {"shard": shard, "after": text, "triggered": matched is not None, "matched": matched}


def load(cluster, accounts, balance):
    """Opens the accounts, each on its shard, straight on the shards (not
    through pgcat), and returns the shard of each."""
    with cluster.shards[0].connect() as conn:
        shard_of = home_shards(conn, range(1, accounts + 1))
    for shard, server in enumerate(cluster.shards):
        with server.connect() as conn:
            mine = [(a, balance) for a, s in shard_of.items() if s == shard]
            conn.cursor().executemany("INSERT INTO accounts (account_id, balance) VALUES (%s, %s)", mine)
    return shard_of


def final_state(cluster, history, wait):
    """Waits `wait` seconds after healing, noting the prepared transactions
    left on the shards each second, then reads what every shard holds."""
    prepared_seen = []
    deadline = time.monotonic() + wait
    while time.monotonic() < deadline:
        left = prepared(cluster)
        prepared_seen.append({"t": history.now(), "prepared": left})
        time.sleep(1)
    shards = []
    for server in cluster.shards:
        with server.connect() as conn:
            shards.append({
                "accounts": conn.execute("SELECT account_id, balance FROM accounts ORDER BY 1").fetchall(),
                "ledger": conn.execute("SELECT account_id, transfer_id, amount FROM ledger ORDER BY 1, 2").fetchall(),
            })
    with cluster.pgcat.connect() as conn:
        (total,) = conn.execute("SELECT sum(balance) FROM accounts").fetchone()
    return {"shards": shards, "prepared": prepared(cluster), "prepared_seen": prepared_seen,
            "total_through_pgcat": int(total), "decisions": decisions(cluster)}


def decisions(cluster):
    """How many rows each shard has in pgcat's table of two-phase decisions.
    pgcat deletes a decision once its transaction committed everywhere, but
    leaves those that recovery used: some are expected after faults."""
    counts = []
    for server in cluster.shards:
        with server.connect() as conn:
            (exists,) = conn.execute("SELECT to_regclass('public.pgcat_decisions') IS NOT NULL").fetchone()
            counts.append(conn.execute("SELECT count(*) FROM public.pgcat_decisions").fetchone()[0] if exists else 0)
    return counts


def prepared(cluster):
    left = []
    for shard, server in enumerate(cluster.shards):
        with server.connect(user="postgres", password="postgres") as conn:
            rows = conn.execute("SELECT gid, prepared::text, owner, database FROM pg_prepared_xacts").fetchall()
            left += [[shard, *row] for row in rows]
    return left


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pgcat", default=os.environ.get("PGCAT_BINARY", "target/debug/pgcat"),
                        help="pgcat's binary (default: PGCAT_BINARY, or target/debug/pgcat)")
    parser.add_argument("--schedule", choices=sorted(Nemesis.KINDS), default="none")
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--out", required=True)
    parser.add_argument("--protocol", choices=("simple", "extended", "extended-all"), default="simple",
                        help="how clients send statements: extended prepares all but BEGIN, COMMIT and ROLLBACK; extended-all those too")
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--readers", type=int, default=2)
    parser.add_argument("--accounts", type=int, default=60)
    parser.add_argument("--balance", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--settle", type=float, default=30, help="seconds to wait after healing")
    parser.add_argument("--data", default=os.environ.get("JEPSEN_DATA", "/tmp/pgcat-jepsen"))
    parser.add_argument("--port", type=int, default=6600, help="pgcat's; forwarders take +10..+22")
    parser.add_argument("--pg-port", type=int, default=5460, help="shard 0's Postgres; shards take +0..+2")
    args = parser.parse_args()

    out = os.path.join(HERE, args.out) if not os.path.isabs(args.out) else args.out
    os.makedirs(out, exist_ok=True)
    cluster = Cluster(args.pgcat, args.data, out, base=args.port, pg_base=args.pg_port)
    built = os.stat(args.pgcat)
    with open(args.pgcat, "rb") as f:
        sha256 = hashlib.file_digest(f, "sha256").hexdigest()
    binary = {"path": os.path.abspath(args.pgcat), "size": built.st_size, "sha256": sha256,
              "built": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(built.st_mtime))}
    cluster.create(SCHEMA)
    cluster.start()
    try:
        shard_of = load(cluster, args.accounts, args.balance)
        meta = dict(vars(args), shard_of=shard_of, total=args.accounts * args.balance,
                    pgcat_binary=binary, started=time.strftime("%Y-%m-%dT%H:%M:%S%z"))
        with open(os.path.join(out, "meta.json"), "w") as f:
            json.dump(meta, f, indent=1)

        history = History(os.path.join(out, "history.jsonl"))
        stop = threading.Event()
        bank = Bank(cluster, history, shard_of, stop, args.protocol)
        nemesis = Nemesis(cluster, history, args.schedule, stop, args.seed)
        threads = [threading.Thread(target=bank.transfer, args=(c,), daemon=True) for c in range(args.writers)]
        threads += [threading.Thread(target=bank.read, args=(args.writers + c,), daemon=True)
                    for c in range(args.readers)]
        threads.append(threading.Thread(target=nemesis.run, daemon=True))
        for thread in threads:
            thread.start()
        time.sleep(args.seconds)
        stop.set()
        threads[-1].join()
        nemesis.heal()
        history.add(type="healed", t=history.now())
        for thread in threads:
            thread.join(timeout=60)
        # Whoever is still waiting for an answer never got one.
        for op in list(bank.pending.values()):
            history.add(**op, outcome="unknown" if op["type"] == "transfer" else "fail",
                        phase="no reply by the end", complete=None)
        history.add(type="stopped", t=history.now(), stuck_clients=len(bank.pending))
        final = final_state(cluster, history, args.settle)
        with open(os.path.join(out, "final.json"), "w") as f:
            json.dump(final, f)
    finally:
        cluster.stop()
    summary = check.check(out)
    for name in ("history.jsonl", "final.json"):
        path = os.path.join(out, name)
        with open(path, "rb") as plain, lzma.open(path + ".xz", "wb") as packed:
            shutil.copyfileobj(plain, packed)
        os.remove(path)
    print(json.dumps(summary["verdict"], indent=1))


if __name__ == "__main__":
    main()
