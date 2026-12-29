# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small synthetic traces for the split-update reducers, independent of Docker."""
import copy
import unittest

from checks_local import _cohort, _updates, _payloads, _audit
from evidence import Failure


class LocalRecovery(unittest.TestCase):
    def setUp(self):
        self.plan = {"spec": {"max_steps": 3, "micro_batches": 1, "seq_len": 128,
                              "checkpoint": {"interval_steps": 3}},
                     "faults": [{"stage": 0, "trigger_step": 1, "released": [0, 3]}]}
        self.fault = {"stage": 0, "pid": 10, "attempt_id": "a", "node": "worker-0", "at_ns": 100}
        self.rosters = [("old", {0: 10, 1: 11, 2: 12, 3: 13}), ("new", {0: 20, 1: 11, 2: 12, 3: 13})]
        self.reference = [{"stages": [{"state": {"optimizer": f"moment{s}"}} for s in range(4)]}]
        self.processes, self.groups, self.hooks, self.audit, self.messages = [], [], [], [], []
        for i, (url, roster) in enumerate(self.rosters):
            for s, pid in roster.items():
                if not i or s == 0:
                    self.processes.append({"stage": s, "pid": pid, "attempt_id": "a", "node": f"worker-{s}",
                                           "start_ns": 110 if i else 1, "end_ns": 101 if pid == 10 else 500,
                                           "exit_signal": 9 if pid == 10 else None})
                    self.audit.append({"stage": s, "pid": pid, "event": "process_start"})
                self.groups.append({"stage": s, "pid": pid, "attempt_id": "a", "rank": s, "backend": "gloo",
                                    "world_size": 4, "timeout_seconds": 600, "rendezvous_id": url,
                                    "completed_ns": 140 if i else 10})
                base = {"stage": s, "pid": pid, "channel": pid, "rendezvous_id": url}
                if not i and s:
                    self.hooks.append({**base, "kind": "group_retired", "clock_ns": 130})
                self.audit.extend([{**base, "event": "group_ready"},
                                   {**base, "event": "restore", "at_ns": 145 if i else 12,
                                    "source_step": 0 if i else None, "next_step": i}])
                for j in range(2):
                    t = i + j
                    begin = 20 + 40 * j + 140 * i
                    end = 105 if not i and t == 1 and s in (1, 2) else begin + 10
                    self.hooks.extend([{**base, "kind": "adam_enter", "step": t, "clock_ns": begin,
                                        "at_ns": begin + 1, "optimizer": f"moment{s}", "inputs": f"input{s}"},
                                       {**base, "kind": "adam_return", "step": t, "clock_ns": end}])
                    if not i and t == 1 and s in (0, 3):
                        self.hooks.append({**base, "kind": "split_hold", "step": t, "clock_ns": 75, "at_ns": 76})
                    for op in ("fwd_begin", "fwd_end", "bwd_begin", "bwd_end"):
                        self.audit.append({**base, "event": op, "step": t, "mb": 0})
                    self.audit.append({**base, "event": "step_end", "step": t, "at_ns": end + 2})
                    for dst in (s - 1, s + 1):
                        if dst not in roster:
                            continue
                        sizes = [32, 8] if dst > s and t == 2 else [32]
                        for k, size in enumerate(sizes):
                            self.messages.append({"src_stage": s, "dst_stage": dst, "src_pid": pid,
                                                  "dst_pid": roster[dst], "rendezvous_id": url,
                                                  "bytes": size * 128 * 1024, "shape": [size, 128, 256],
                                                  "dtype": "torch.float32", "contiguous": True,
                                                  "first_byte_ns": begin - 5 + k, "last_byte_ns": begin - 4 + k})
                if i:
                    for kind in ("eval_end", "checkpoint_ready", "checkpoint_staged"):
                        self.audit.append({**base, "event": kind, "step": 2})
                    self.audit.append({**base, "event": "process_end", "next_step": 3})

    def reduce_trace(self):
        groups = _cohort(self.processes, self.fault, self.groups, self.hooks)
        barrier = _updates(self.hooks, groups, self.fault, self.plan["faults"][0], 2, self.reference)
        _payloads(self.messages, groups, self.plan["spec"], 1, barrier)
        _audit(self.audit, groups, self.plan, self.fault)

    def test_valid_split(self):
        self.reduce_trace()

    def test_extra_restart(self):
        self.processes.append({**self.processes[1], "pid": 21, "start_ns": 120})
        with self.assertRaises(Failure):
            self.reduce_trace()

    def test_reused_group(self):
        for row in self.groups:
            row["rendezvous_id"] = "old"
        with self.assertRaises(Failure):
            self.reduce_trace()

    def test_missing_replay_payload(self):
        self.messages.pop()
        with self.assertRaises(Failure):
            self.reduce_trace()

    def test_wrong_cut(self):
        next(row for row in self.audit if row.get("source_step") == 0)["source_step"] = None
        with self.assertRaises(Failure):
            self.reduce_trace()

    def test_stale_moment_or_different_gradient(self):
        original = copy.deepcopy(self.hooks)
        for field in ("optimizer", "inputs"):
            self.hooks = copy.deepcopy(original)
            next(row for row in self.hooks if row["kind"] == "adam_enter" and row["pid"] == 20)[field] = "stale"
            with self.assertRaises(Failure):
                self.reduce_trace()

    def test_missing_replayed_backward(self):
        self.audit.remove(next(r for r in self.audit if r["event"] == "bwd_end" and r["pid"] == 20))
        with self.assertRaises(Failure):
            self.reduce_trace()

    def test_all_four_updated_before_signal(self):
        for row in self.hooks:
            if row["kind"] == "adam_return" and row["clock_ns"] == 105:
                row["clock_ns"] = 82
        with self.assertRaises(Failure):
            self.reduce_trace()


if __name__ == "__main__":
    unittest.main()
