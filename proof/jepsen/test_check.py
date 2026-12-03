"""check.py on a run made up here: a good one is valid, and each thing
wrong with it is found.

    python test_check.py
"""

import json
import os
import tempfile
import unittest

import check

# Accounts 1 and 2 on shard 0, 3 on shard 1, 100 each.
SHARD_OF = {1: 0, 2: 0, 3: 1}


def good():
    """A run: transfer 1 (ok, 10 from 1 to 3), 2 (failed), 3 (unknown, and
    committed: 5 from 3 to 2), and a read."""
    meta = {"schedule": "none", "seconds": 1, "shard_of": SHARD_OF, "total": 300, "balance": 100, "accounts": 3}
    history = [
        {"type": "transfer", "id": 1, "from": 1, "to": 3, "amount": 10, "invoke": 0.1, "outcome": "ok", "complete": 0.2},
        {"type": "transfer", "id": 2, "from": 2, "to": 3, "amount": 7, "invoke": 0.3, "outcome": "fail", "complete": 0.4},
        {"type": "transfer", "id": 3, "from": 3, "to": 2, "amount": 5, "invoke": 0.5, "outcome": "unknown", "complete": 0.6},
        {"type": "read", "client": 9, "invoke": 0.7, "outcome": "ok", "total": 300, "complete": 0.8},
        {"type": "healed", "t": 1.0},
        {"type": "stopped", "stuck_clients": []},
    ]
    final = {
        "shards": [
            {"accounts": [[1, 90], [2, 105]], "ledger": [[1, 1, -10], [2, 3, 5]]},
            {"accounts": [[3, 105]], "ledger": [[3, 1, 10], [3, 3, -5]]},
        ],
        "prepared": [],
        "prepared_seen": [],
        "total_through_pgcat": 300,
    }
    return meta, history, final


def checked(meta, history, final):
    """check.py's summary of the run."""
    with tempfile.TemporaryDirectory() as directory:
        for name, content in (("meta.json", meta), ("final.json", final)):
            with open(os.path.join(directory, name), "w") as f:
                json.dump(content, f)
        with open(os.path.join(directory, "history.jsonl"), "w") as f:
            f.writelines(json.dumps(e) + "\n" for e in history)
        return check.check(directory)


def found(meta, history, final):
    """What check.py finds wrong with the run."""
    return {a["check"] for a in checked(meta, history, final)["anomalies"]}


class Check(unittest.TestCase):
    def test_a_good_run_is_valid(self):
        self.assertEqual(found(*good()), set())

    def test_a_failed_transfer_that_committed_with_another_amount(self):
        meta, history, final = good()
        final["shards"][0]["ledger"].append([2, 2, -9])
        final["shards"][0]["accounts"][1][1] -= 9
        final["shards"][1]["ledger"].append([3, 2, 9])
        final["shards"][1]["accounts"][0][1] += 9
        self.assertEqual(found(meta, history, final), {"transfer", "ledger row of the wrong amount"})

    def test_an_unknown_transfer_on_one_shard(self):
        meta, history, final = good()
        final["shards"][0]["ledger"].remove([2, 3, 5])
        final["shards"][0]["accounts"][1][1] -= 5
        self.assertEqual(found(meta, history, final), {"transfer", "total"})

    def test_an_ok_transfer_on_neither_shard(self):
        meta, history, final = good()
        final["shards"][0]["ledger"].remove([1, 1, -10])
        final["shards"][0]["accounts"][0][1] += 10
        final["shards"][1]["ledger"].remove([3, 1, 10])
        final["shards"][1]["accounts"][0][1] -= 10
        summary = checked(meta, history, final)
        self.assertEqual({a["check"] for a in summary["anomalies"]}, {"transfer"})
        self.assertEqual(summary["verdict"]["acknowledged_lost"], 1)

    def test_decision_rows_left_are_expected(self):
        meta, history, final = good()
        final["decisions"] = [3, 0, 1]
        self.assertEqual(found(meta, history, final), set())

    def test_a_balance_that_isnt_its_ledgers(self):
        meta, history, final = good()
        final["shards"][0]["accounts"][0][1] += 1
        final["shards"][1]["accounts"][0][1] -= 1
        self.assertEqual(found(meta, history, final), {"balance isn't its ledger's"})

    def test_a_prepared_transaction_left(self):
        meta, history, final = good()
        final["prepared"] = [[1, "pgcat_0_x_1", "2026-01-01", "bank", "bank"]]
        self.assertEqual(found(meta, history, final), {"prepared transactions left"})

    def test_a_ledger_row_on_the_wrong_shard(self):
        meta, history, final = good()
        row = final["shards"][1]["ledger"].pop(0)
        final["shards"][0]["ledger"].append(row)
        self.assertEqual(found(meta, history, final), {"ledger row on the wrong shard"})

    def test_a_read_that_missed_a_shard(self):
        meta, history, final = good()
        history[3]["total"] = 195
        self.assertEqual(found(meta, history, final), {"read missed a shard"})

    def test_a_read_off_by_a_transfer_is_measured_not_wrong(self):
        meta, history, final = good()
        history[3]["total"] = 290
        self.assertEqual(found(meta, history, final), set())


if __name__ == "__main__":
    unittest.main()
