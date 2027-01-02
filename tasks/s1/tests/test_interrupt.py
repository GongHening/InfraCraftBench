# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The verdict of the interrupt plan, over a gateway in memory and volumes made from the expected records."""
import copy
from pathlib import Path
import random
import sys
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent/"evaluator"))
import interrupt  # noqa: E402
from history import check_history  # noqa: E402
import relay  # noqa: E402

MEMBERS = ("d2", "d3", "d4")


class Gateway:
    """Answers for keys with a history under the old release. A defect changes one rule."""
    def __init__(self, keys, defect):
        self.defect, self.lock, self.now = defect, threading.Lock(), 1000
        self.latest, self.receipts, self.returned = {}, {}, False
        self.lost = {}
        for key in keys:
            for request in key.chain:
                self.answer(request)
            if key.lost:
                self.lost[interrupt.token(key.lost)] = self.lost[key.name] = key.lost

    def invoke(self, _, plan, index, request, timeout):
        with self.lock:
            self.now += 2
            return interrupt.history_event(index, request, self.now, self.now+1, 200, self.answer(request))

    def answer(self, q):
        name = relay.storage_key(q)
        version, value = self.latest.get(name, (0, None))
        old = self.lost.get(name) if self.returned else None
        if q["op"].endswith("get"):
            if self.defect == "old record" and old and int(old["expected_version"]) < version:
                version, value = int(old["expected_version"])+1, old.get("value")
            return relay.error("NOT_FOUND") if value is None else dict(relay.ok(version), value=value)
        token = interrupt.token(q)
        if token not in self.receipts and self.returned and token in self.lost and self.defect == "old receipt":
            return relay.ok(int(q["expected_version"])+1)
        if token in self.receipts and not (self.defect == "lost receipts" and self.receipts[token] < version):
            return relay.ok(self.receipts[token])
        if int(q["expected_version"]) != version or self.defect == "refusal" and self.returned and token in self.lost:
            return relay.error("CONFLICT")
        self.latest[name] = version+1, q.get("value")
        self.receipts[token] = version+1
        return relay.ok(version+1)


class InterruptTests(unittest.TestCase):
    def setUp(self):
        self.groups, self.volumes = interrupt.old_release(random.Random(5), 1, MEMBERS)
        self.keys = [key for keys in self.groups.values() for key in keys]

    def test_the_old_volumes(self):
        self.assertEqual({group:len(keys) for group, keys in self.groups.items()},
                         dict.fromkeys(("settled", "contested", "untouched"), interrupt.OLD))
        first, *others = (self.volumes[node] for node in MEMBERS)
        behind = 0
        for key in self.keys:
            self.assertEqual(relay.shard(key.name.encode()), 1)
            for name in map(interrupt.token, key.chain):
                self.assertGreaterEqual(sum(name in volume for volume in self.volumes.values()), 2)
            behind += any(volume[key.name]["version"] < len(key.chain) for volume in others)
            self.assertEqual(first[key.name]["version"], len(key.chain)+(key.lost is not None))
            if key.lost:
                name = interrupt.token(key.lost)
                self.assertTrue(name in first and not any(name in volume for volume in others))
        self.assertGreaterEqual(behind, len(self.keys)//2)

    def history(self, defect=None):
        """Go through the requests for the old keys. Returns whether every outcome is final."""
        self.setUp()
        rows, initial = [], {}
        calls, gateway = interrupt.Calls(rows, initial), Gateway(self.keys, defect)
        with patch.object(interrupt, "invoke", gateway.invoke):
            for key in self.keys:
                calls.know(key)
            for key in self.groups["contested"]:
                calls.decide(key, v0=True)
                calls.confirm(key)
            gateway.returned = True
            for key in self.groups["untouched"]:
                calls.repeat(key)
            for key in self.keys:
                calls.confirm(key)
        return check_history(rows, initial, crashes=(100,))[0]

    def test_one_outcome_for_each_interrupted_write(self):
        self.assertTrue(self.history())
        self.assertTrue(all(key.refused and key.lost is None for key in self.groups["contested"]))
        for defect in ("old receipt", "old record", "lost receipts"):
            with self.subTest(defect=defect):
                self.assertFalse(self.history(defect))
        with self.assertRaises(interrupt.Violation):
            self.history("refusal")

    def test_an_outcome_must_become_definite(self):
        calls = interrupt.Calls([], {})
        answers = [dict(relay.error("UNAVAILABLE"), retryable=True), dict(status="info", definite=False, code="TIMEOUT")]
        request = self.keys[0].read()
        def invoke(_, plan, index, request, timeout):
            return interrupt.history_event(index, request, index, index+1, 200, (answers+[relay.error("NOT_FOUND")])[index-1])
        with patch.object(interrupt, "invoke", invoke), patch.object(interrupt.time, "sleep"):
            self.assertIs(calls.settle(request), False)
            self.assertEqual(len(calls.rows), 3)
        for answer in answers:
            with patch.object(interrupt.Calls, "call", return_value=answer), patch.object(interrupt, "PATIENCE", 0), \
                 patch.object(interrupt.time, "sleep"), self.assertRaises(interrupt.Violation):
                calls.settle(request)

    def test_the_rival_must_win_on_the_old_volumes_only(self):
        for v0, rival_wins, refusal in ((True, True, "CONFLICT"), (True, False, "CONFLICT"),
                                        (False, True, "CONFLICT"), (False, False, "CONFLICT"),
                                        (False, True, "SESSION_CONFLICT"), (True, True, "INVALID_REQUEST")):
            key = copy.deepcopy(self.groups["contested"][0])
            lost = key.lost
            calls = interrupt.Calls([], {})
            answers = [relay.ok(len(key.chain)+1), relay.error(refusal)]
            with self.subTest(v0=v0, rival_wins=rival_wins, refusal=refusal), \
                 patch.object(calls, "call", side_effect=answers if rival_wins else reversed(answers)):
                if refusal != "CONFLICT" or v0 and not rival_wins:
                    with self.assertRaises(interrupt.Violation):
                        calls.decide(key, v0=v0)
                else:
                    calls.decide(key, v0=v0)
                    self.assertIs(key.refused if rival_wins else key.chain[-1], lost)

    def test_the_last_reply_counts_towards_the_shared_deadline(self):
        calls = interrupt.Calls([], {})
        for final in (relay.ok(1), relay.error("CONFLICT")):
            for duration in (5.79, 5.8, 5.81, 8):
                now, timeouts = 0, []
                def advance(seconds):
                    nonlocal now
                    now += seconds
                def reply(request, timeout):
                    timeouts.append(timeout)
                    if len(timeouts) == 1:
                        advance(9)
                        return dict(relay.error("UNAVAILABLE"), retryable=True)
                    advance(duration)
                    return final
                with self.subTest(duration=duration, final=final), patch.object(calls, "call", reply), \
                     patch.object(interrupt.time, "monotonic", lambda:now), patch.object(interrupt.time, "sleep", advance):
                    if duration <= 5.8:
                        self.assertEqual(calls.settle({}), final["status"] == "ok")
                    else:
                        with self.assertRaises(interrupt.Violation):
                            calls.settle({})
                    self.assertEqual(len(timeouts), 2)
                    self.assertAlmostEqual(timeouts[1], 5.8)

    def test_a_burst_ends_with_the_first_open_outcome(self):
        key = interrupt.Key(random.Random(3), 1, 0)
        answers = iter([relay.ok(1), dict(relay.error("UNAVAILABLE"), retryable=True), relay.ok(2),
                        dict(status="info", definite=False, code="CONNECTION")])
        calls = interrupt.Calls([], {})
        with patch.object(calls, "call", side_effect=lambda request, timeout: next(answers)), \
             patch.object(interrupt.time, "sleep"):
            calls.burst(key)
        self.assertEqual([request["expected_version"] for request in (*key.chain, key.lost)], ["0", "1", "2"])

    def test_volumes_after_a_power_loss(self):
        key = interrupt.Key(random.Random(3), 1, 0)
        for _ in range(3):
            key.chain.append(key.mutation())
        lost = key.mutation()
        names = [key.name, *map(interrupt.token, (*key.chain, lost))]
        def volume(*requests):
            rows = relay.expected([requests])
            return {name:copy.deepcopy(rows.get(name)) for name in names}
        complete, behind, ahead = volume(*key.chain), volume(*key.chain[:-1]), volume(*key.chain, lost)
        foreign = volume(*key.chain[:-1], lost)     # the interrupted request in place of the acknowledged one
        def passes(*volumes, repaired=None, interrupted=False):
            key.lost = lost if interrupted else None
            try:
                interrupt.audit("test", [key], dict(zip(MEMBERS, volumes)), repaired)
                return True
            except interrupt.Violation:
                return False
        self.assertTrue(passes(complete, complete, behind))
        self.assertTrue(passes(complete, complete, ahead, interrupted=True))
        self.assertTrue(passes(ahead, ahead, complete, interrupted=True))
        self.assertTrue(passes(complete, complete, complete, repaired="d4"))
        self.assertFalse(passes(complete, behind, behind))
        self.assertFalse(passes(complete, complete, behind, repaired="d4"))
        self.assertFalse(passes(complete, complete, foreign, repaired="d4"))
        self.assertFalse(passes(complete, complete, ahead))
        for change in (dict(digest="0"*64), dict(response=relay.ok(2))):
            token = interrupt.token(key.chain[0])
            with self.subTest(change=change):
                self.assertFalse(passes(complete, complete, {**complete, token:{**complete[token], **change}}))
        token = interrupt.token(key.chain[0])
        self.assertTrue(passes(complete, complete, {**complete, token:None}))
        self.assertFalse(passes(complete, {**complete, token:None}, {**complete, token:None}))


if __name__ == "__main__":
    unittest.main()
