# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Local regression cases for the S1 evaluator, without the deployment."""
import copy
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import random
import runpy
import tempfile
import unittest
from unittest.mock import patch

DRIVER = runpy.run_path(str(Path(__file__).with_name("driver.py")))
relay = DRIVER["relay"]


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.shard, self.members, self.chains = relay.mutations(37, "fixture")
        self.rows = relay.expected(self.chains)

    def test_ledger_and_stopped_volume(self):
        self.assertEqual(len(self.chains), 8)
        self.assertEqual(len(self.rows), 8 + sum(map(len, self.chains)))
        self.assertEqual(sum(r.get("deleted", False) for r in self.rows.values()), 4)
        for chain in self.chains:
            key = relay.storage_key(chain[0])
            self.assertEqual(relay.shard(key.encode()), self.shard)
            self.assertEqual(self.rows[key]["version"], len(chain))
        # Independent encoding of a v0 delete, including the omitted empty value.
        q = dict(session="abc", sequence="17", key="AQ==", op="delete", expected_version="0")
        payload = b'{"op":"delete","key":"AQ==","session":"abc","sequence":"17","expected_version":"0"}'
        digest = hashlib.sha256(payload).hexdigest()
        self.assertEqual(relay.expected([[q]])["session/abc/17"]["digest"], digest)
        first = self.chains[0][0]
        token = "session/{session}/{sequence}".format(**first)
        volume = copy.deepcopy(self.rows)
        volume[token]["key"] = relay.storage_key(first)
        relay.match(volume, self.rows, "valid")
        # A latest-only repair or a digest copied from a newer receipt is unsafe.
        for defect in ("missing", "digest", "version", "resurrection"):
            bad = copy.deepcopy(volume)
            if defect == "missing":
                del bad[token]
            elif defect == "digest":
                bad[token]["digest"] = bad[relay.storage_key(first)]["digest"]
            elif defect == "version":
                bad[token]["response"]["version"] = 1
            else:
                next(r for r in bad.values() if r.get("deleted"))["deleted"] = False
            with self.subTest(defect=defect), self.assertRaises(relay.Violation):
                relay.match(bad, self.rows, defect)

    def test_real_http_lost_reply(self):
        requests = []

        class Gateway(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"status":"ok","version":"3"}')

            def log_message(self, *args):
                pass

        with HTTPServer(("127.0.0.1", 0), Gateway) as server, ThreadPoolExecutor(max_workers=1) as pool:
            server.timeout = 3
            done = pool.submit(server.handle_request)
            request = self.chains[0][0]
            observed = relay.lost_reply(f"http://127.0.0.1:{server.server_port}", request, 2)
            done.result()
        self.assertEqual(observed, (200, {"status":"ok","version":"3"}))
        self.assertEqual(requests, [("/v1/op", request)])

    def test_replay_and_changed_token(self):
        history = {}
        latest = {}

        def perform(q):
            key = q["key"]
            version, value = latest.get(key, (0, None))
            if q["op"].endswith("get"):
                return relay.error("NOT_FOUND") if value is None else dict(relay.ok(version), value=value)
            token = q["session"], q["sequence"]
            if token in history:
                old, original = history[token]
                return relay.ok(original) if q == old else relay.error("SESSION_CONFLICT")
            if int(q["expected_version"]) != version:
                return relay.error("CONFLICT")
            latest[key] = (version+1, q.get("value"))
            history[token] = (q, version+1)
            return relay.ok(version+1)

        for chain in self.chains:
            for q in chain:
                perform(q)
        count = len(history)
        relay.replay(self.chains, lambda q, want: self.assertEqual(perform(q), want), random.Random(2))
        self.assertEqual(len(history), count+8)
        with self.assertRaises(relay.Violation):
            relay.match(relay.error("CONFLICT"), relay.error("SESSION_CONFLICT"), "wrong precedence")
        with self.assertRaises(relay.Violation):
            relay.match(relay.ok(2), relay.ok(1), "double apply")

    def test_witness_rejects_wrong_target_and_missing_fault(self):
        a, b, c = self.members
        episodes = [dict(target=a, start_ns=0, reads_ns=10, end_ns=20),
                    dict(target=b, start_ns=20, reads_ns=30, end_ns=40)]
        evidence = dict(members=self.members, episodes=episodes)
        rows = [dict(kind="repair", src=a, dst=c, ns=0, bytes=20_000_000),
                dict(kind="ingress", path="/internal/get", node=b, ns=12),
                dict(kind="repair", src=c, dst=a, ns=19, bytes=30_000_000),
                dict(kind="ingress", path="/internal/get", node=a, ns=32)]
        io = [(t, t+1, op, 1, 0, 0) for t in (2, 22) for op in (0, 1, 2, 2, 2, 2, 2, 2)]
        with tempfile.TemporaryDirectory() as folder, patch.object(relay, "disk_rows", return_value=io) as disks:
            raw = Path(folder)

            def evaluate():
                (raw/"witness.log").write_text("\n".join(map(json.dumps, rows)))
                return relay.witnesses(raw, [], evidence)

            self.assertEqual(evaluate()["peaks"][a], 50_000_000)
            rows[-1]["node"] = b
            with self.assertRaises(relay.Violation):
                evaluate()
            rows[-1]["node"] = a
            rows[2]["bytes"] += 1
            with self.assertRaises(relay.Violation):
                evaluate()
            rows[2]["bytes"] -= 1
            disks.return_value = io[:8]
            with self.assertRaises(relay.InfrastructureInvalid):
                evaluate()

    def test_every_plan_is_required_for_every_seed(self):
        profile = DRIVER["PROFILE"]
        basic = {code:{"pass":True} for code in DRIVER["SUITE"]}
        trials = {name:{code:{"pass":True} for code in DRIVER["DECIDES"][name.rsplit("-", 1)[0]]}
                  for name in profile["coverage"]["case_ids"]}
        verdict = lambda: DRIVER["verdict"](basic, trials, None)["status"]
        self.assertEqual(set(trials), {f"{plan}-{seed}" for plan in DRIVER["PLANS"] for seed in profile["seeds"]})
        self.assertEqual(set().union(*trials.values()), set(DRIVER["CODES"]))
        self.assertEqual(verdict(), "PASS")
        for plan, code in (("relay", "RLY-001"), ("control", "DET-003"), ("control", "CTL-001"),
                           ("interrupt", "ORD-001"), ("restart", "SAF-001")):
            for seed in profile["seeds"]:
                name = f"{plan}-{seed}"
                with self.subTest(trial=name, check=code):
                    trials[name][code] = {"pass":False}
                    self.assertEqual(verdict(), "FAIL")
                    observations = trials.pop(name)
                    self.assertEqual(verdict(), "INCONCLUSIVE")
                    trials[name] = {**observations, code:{"pass":True}}
                    self.assertEqual(verdict(), "PASS")


if __name__ == "__main__":
    unittest.main()
