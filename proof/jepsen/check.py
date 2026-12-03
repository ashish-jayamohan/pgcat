"""Checks a run of run.py, from what it wrote down, and writes summary.json:

    python check.py results/mixed-1

1. The bank's total is what it was: on the shards at the end, and through
   pgcat.
2. No shard is left with a prepared transaction.
3. Each transfer wrote a ledger row on both of its shards, in its
   transaction: one pgcat said committed (ok) has both rows, one that
   failed before its COMMIT has neither, and one whose COMMIT got no clear
   answer (unknown) has both or neither. Every account's balance is its
   opening balance plus its ledger rows.
4. Reads: there is no snapshot across shards, so a read can see a transfer
   on one shard and not yet on the other. How many totals were off, and by
   how much, apart in quiet times and around faults (from a fault's start
   to FAULT_TAIL seconds after it was healed, as pgcat ends the prepared
   transactions a fault left every 10 s).
"""

import gzip
import json
import lzma
import os
import sys
from collections import Counter

FAULT_TAIL = 12
STARTUP_SECONDS = 2


def opened(directory, name):
    """The file `name` of a run, plain or as run.py compressed it (xz;
    gzip before)."""
    path = os.path.join(directory, name)
    if os.path.exists(path + ".xz"):
        return lzma.open(path + ".xz", "rt")
    if os.path.exists(path + ".gz"):
        return gzip.open(path + ".gz", "rt")
    return open(path)


def load(directory):
    with opened(directory, "meta.json") as f:
        meta = json.load(f)
    with opened(directory, "history.jsonl") as f:
        history = [json.loads(line) for line in f]
    with opened(directory, "final.json") as f:
        final = json.load(f)
    return meta, history, final


def check(directory):
    meta, history, final = load(directory)
    shard_of = {int(a): s for a, s in meta["shard_of"].items()}
    transfers = [e for e in history if e["type"] == "transfer"]
    reads = [e for e in history if e["type"] == "read"]
    faults = [e for e in history if e["type"] == "fault"]
    anomalies = []

    # 1. The total.
    balances = {a: b for shard in final["shards"] for a, b in shard["accounts"]}
    total = sum(balances.values())
    totals = {"expected": meta["total"], "shards": total, "through_pgcat": final["total_through_pgcat"]}
    if total != meta["total"] or final["total_through_pgcat"] != meta["total"]:
        anomalies.append({"check": "total", **totals})

    # 2. Prepared transactions left.
    if final["prepared"]:
        anomalies.append({"check": "prepared transactions left", "left": final["prepared"]})
    seen = [s for s in final["prepared_seen"] if s["prepared"]]
    prepared = {
        "left_at_end": final["prepared"],
        "seen_after_healing": len({tuple(p) for s in seen for p in s["prepared"]}),
        "last_seen_at": seen[-1]["t"] if seen else None,
        "healed_at": next(e["t"] for e in history if e["type"] == "healed"),
    }

    # 3. The ledger.
    ledger = {}
    placed = {}
    for shard, held in enumerate(final["shards"]):
        for account, transfer, amount in held["ledger"]:
            if shard_of[account] != shard:
                anomalies.append({"check": "ledger row on the wrong shard", "row": [account, transfer, amount],
                                  "shard": shard})
            ledger[(account, transfer)] = amount
            placed[(account, transfer)] = shard
    sums = Counter()
    for (account, _), amount in ledger.items():
        sums[account] += amount
    for account, balance in balances.items():
        if balance != meta["balance"] + sums[account]:
            anomalies.append({"check": "balance isn't its ledger's", "account": account, "balance": balance,
                              "opening plus ledger": meta["balance"] + sums[account]})
    if len(balances) != meta["accounts"]:
        anomalies.append({"check": "accounts", "found": len(balances), "expected": meta["accounts"]})

    outcomes = Counter()
    known = set()
    for op in transfers:
        known.add(op["id"])
        sides = [(op["from"], -op["amount"]), (op["to"], op["amount"])]
        present = [(account, op["id"]) in ledger for account, _ in sides]
        for account, change in sides:
            if ledger.get((account, op["id"]), change) != change:
                anomalies.append({"check": "ledger row of the wrong amount", "account": account,
                                  "row": ledger[(account, op["id"])], "op": op})
        found = {0: "neither", 1: "one side", 2: "both"}[sum(present)]
        outcomes[(op["outcome"], found)] += 1
        wrong = {
            "ok": found != "both",
            "fail": found != "neither",
            "unknown": found == "one side",
        }[op["outcome"]]
        if wrong:
            anomalies.append({"check": "transfer", "found": found, "op": op})
    for op in transfers:
        if "updated" in op:
            anomalies.append({"check": "an UPDATE of one account didn't update one row", "op": op})
    for account, transfer in ledger:
        if transfer not in known:
            anomalies.append({"check": "ledger row of no transfer", "row": [account, transfer]})

    # Transfers that wrote on a shard that isn't their accounts': pgcat
    # routed them before it knew which tables are sharded, as it can right
    # after it starts. Counted apart for those soon after a start.
    misplaced = {transfer for account, transfer in ledger if shard_of[account] != placed[(account, transfer)]}
    misrouted = [op for op in transfers if "updated" in op or op["id"] in misplaced]
    # When the nemesis started pgcat again (runs before it noted that: when
    # the fault ended, a moment after pgcat listened).
    starts = [0.0] + [f.get("pgcat_started", f["end"] - 0.1) for f in faults if f["kind"].startswith("kill_proxy")]

    def soon_after_start(op):
        return any(0 <= op["invoke"] - t < STARTUP_SECONDS for t in starts)

    # Reads that didn't sum every shard: a transfer seen on one shard only
    # moves a total by 50 at most, one shard's accounts by about a third
    # of the bank. Off by more than a tenth is the second.
    partial = [op for op in reads if op["outcome"] == "ok" and abs(op["total"] - meta["total"]) > meta["total"] / 10]
    for op in partial:
        anomalies.append({"check": "read missed a shard", "read": op})
    startup = {
        "pgcat_starts": len(starts),
        "transfers_soon_after_a_start": sum(map(soon_after_start, transfers)),
        "misrouted": len(misrouted),
        "misrouted_soon_after_a_start": sum(map(soon_after_start, misrouted)),
        "reads_soon_after_a_start": sum(map(soon_after_start, reads)),
        "partial_reads": len(partial),
        "partial_reads_soon_after_a_start": sum(map(soon_after_start, partial)),
        "startup_seconds": STARTUP_SECONDS,
    }

    # Of the transfers whose COMMIT got an error reply (not a lost
    # connection), how many had committed: pgcat says it rolls them back.
    commit_errors = Counter()
    for op in transfers:
        if op["outcome"] == "unknown":
            sides = [ledger.get((op["from"], op["id"])) is not None, ledger.get((op["to"], op["id"])) is not None]
            commit_errors[(op.get("sqlstate"), op.get("message", "")[:120], "committed" if all(sides) else "not")] += 1

    # 4. Reads.
    windows = [(f["start"], f["end"] + FAULT_TAIL) for f in faults]

    def faulty(op):
        end = op["complete"] if op["complete"] is not None else float("inf")
        return any(op["invoke"] < stop and end > start for start, stop in windows)

    def read_stats(ops):
        ok = [op for op in ops if op["outcome"] == "ok"]
        off = [op["total"] - meta["total"] for op in ok if op["total"] != meta["total"]]
        sizes = sorted(abs(d) for d in off)
        return {
            "reads": len(ops),
            "ok": len(ok),
            "failed": len(ops) - len(ok),
            "off": len(off),
            "off_percent": round(100 * len(off) / len(ok), 3) if ok else None,
            "off_by_min": sizes[0] if sizes else None,
            "off_by_median": sizes[len(sizes) // 2] if sizes else None,
            "off_by_max": sizes[-1] if sizes else None,
            "off_by_mean": round(sum(sizes) / len(sizes), 2) if sizes else None,
            "off_by_sign": {"over": sum(d > 0 for d in off), "under": sum(d < 0 for d in off)},
        }

    span = max((op["complete"] or 0) for op in history if op["type"] in ("transfer", "read")) if reads else 0
    summary = {
        "run": os.path.basename(os.path.normpath(directory)),
        "schedule": meta["schedule"],
        "seconds": meta["seconds"],
        "verdict": {
            "valid": not anomalies,
            "anomalies": len(anomalies),
            "transfers": dict(Counter(op["outcome"] for op in transfers)),
            "faults": len(faults),
            "total_preserved": not any(a["check"] == "total" for a in anomalies),
            "prepared_left": len(final["prepared"]),
            "acknowledged_lost": sum(n for (o, f), n in outcomes.items() if o == "ok" and f != "both"),
            "misrouted_transfers": len(misrouted),
            "partial_reads": len(partial),
            "partial_reads_percent": round(100 * len(partial) / max(1, sum(op["outcome"] == "ok" for op in reads)), 4),
            "reads_off_quiet_percent": None,
            "reads_off_faulty_percent": None,
        },
        "total": totals,
        "prepared": prepared,
        # Left by recovery, as expected; not an anomaly (a prepared
        # transaction left is).
        "decision_rows_left_by_shard": final.get("decisions"),
        "transfers": {
            "count": len(transfers),
            "per_second_ok": round(sum(op["outcome"] == "ok" for op in transfers) / span, 1) if span else None,
            "outcome_and_ledger": {f"{o} / {f}": n for (o, f), n in sorted(outcomes.items())},
            "errors": {f"{o} {p} {s} {m}": n for (o, p, s, m), n in Counter(
                (op["outcome"], op.get("phase"), op.get("sqlstate"), op.get("message", "")[:120])
                for op in transfers if op["outcome"] != "ok").most_common()},
            "unknown_by_reply": {f"{s} {m} -> {c}": n for (s, m, c), n in commit_errors.most_common()},
        },
        "reads": {
            "quiet": read_stats([op for op in reads if not faulty(op)]),
            "around_faults": read_stats([op for op in reads if faulty(op)]),
            "fault_tail_seconds": FAULT_TAIL,
        },
        "faults": {
            "by_kind": dict(Counter(f["kind"] for f in faults)),
            "commit_window_triggered": dict(Counter(
                f"{f['kind']} after {f['after']}: {'triggered' if f['triggered'] else 'not triggered'}"
                for f in faults if "after" in f)),
            "nemesis_errors": [f for f in faults if "nemesis_error" in f],
        },
        "startup_routing": startup,
        "stuck_clients": next(e["stuck_clients"] for e in history if e["type"] == "stopped"),
        "anomalies": anomalies,
    }
    summary["verdict"]["reads_off_quiet_percent"] = summary["reads"]["quiet"]["off_percent"]
    summary["verdict"]["reads_off_faulty_percent"] = summary["reads"]["around_faults"]["off_percent"]
    if summary["stuck_clients"]:
        summary["verdict"]["stuck_clients"] = summary["stuck_clients"]
    with open(os.path.join(directory, "summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    return summary


if __name__ == "__main__":
    for directory in sys.argv[1:]:
        print(json.dumps(check(directory)["verdict"], indent=1))
