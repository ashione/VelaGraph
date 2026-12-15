"""Synthetic checks for the bounded write evidence. No network calls."""
import unittest
from copy import deepcopy

from fixed_writes import UNAVAILABLE, command, verify_attempts


def fixture():
    attempts = []
    for i, key in enumerate([20, 21, 22, 21, 21, 22, 23, 24, 20, 21, 22, 23, 24]):
        result = dict(type="write", external_id=bytes([key]*16).hex(),
                      transaction_id=f"{key+1:02x}"*16,
                      status=dict(type="committed", ordinal=str(key-11), visible=i != 1))
        attempts.append(dict(start=100*i+10, end=100*i+90, request=command(key),
                             endpoint="old" if i < 3 else "new",
                             response=deepcopy(UNAVAILABLE) if i == 2 else dict(http=200, result=result)))
    events = {name: dict(monotonic_ns=t) for name, t in [
        ("original_leader", 1), ("read_proof_held", 99), ("target_prepared_reply_held", 120),
        ("kill_begin", 145), ("leader_exited", 155), ("original_responses", 195),
        ("replacement_leader", 300), ("original_id_visible", 395), ("minority_rejected", 1300)]}
    events["target_prepared_reply_held"].update(endpoint="old", witness=dict(transaction=[22]*16))
    events["original_responses"]["write"] = deepcopy(attempts[1]["response"])
    events["original_id_visible"]["receipt"] = deepcopy(attempts[3]["response"]["result"])
    return attempts, events


class WriteEvidence(unittest.TestCase):
    def test_five_decisions_including_uncertain_first_attempt(self):
        receipts = verify_attempts(*fixture())
        self.assertEqual({k: v["status"]["ordinal"] for k, v in receipts.items()},
                         {20: "9", 21: "10", 22: "11", 23: "12", 24: "13"})

    def test_false_evidence(self):
        for case in ("ended_before_kill", "after_rebind", "partial", "swapped", "duplicate",
                     "missing", "new_tx", "wrong_prepare", "new_ordinal"):
            attempts, events = fixture()
            with self.subTest(case=case), self.assertRaises(ValueError):
                if case == "ended_before_kill":
                    attempts[1]["end"] = 130
                elif case == "after_rebind":
                    attempts[2].update(start=301, end=305)
                elif case == "partial":
                    attempts[2]["response"]["error"]["rows"] = []
                elif case == "swapped":
                    attempts[5]["request"] = command(23)
                elif case == "duplicate":
                    attempts[6]["response"]["result"]["transaction_id"] = "15"*16
                elif case == "missing":
                    attempts.pop()
                elif case == "new_tx":
                    attempts[-1]["response"]["result"]["transaction_id"] = "ff"*16
                elif case == "wrong_prepare":
                    events["target_prepared_reply_held"]["witness"]["transaction"][0] = 1
                else:
                    attempts[5]["response"]["result"]["status"]["ordinal"] = "12"
                verify_attempts(attempts, events)
