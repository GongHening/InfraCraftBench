# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Local copies of the evaluator object store and reward service."""
import base64
import hashlib
import http.client
import json
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

from common import SERVICES, TOOLS


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def call(method, url, body=None, headers=None):
    request = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers), error.read()


def wait(url):
    for _ in range(100):
        try:
            with urllib.request.urlopen(url, timeout=1):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("service did not start: " + url)


class ServiceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name)
        subprocess.run([sys.executable, "-B", str(TOOLS / "make_dev_dataset.py"), "--out", str(root / "ds"),
                        "--count", "32", "--policy-placeholder"], check=True, capture_output=True)
        (root / "os.json").write_text(json.dumps({"tokens": {"tok-orchid-0000000001": {"principal": "orchid", "buckets": ["rlpost-orchid"]},
                                                             "tok-basalt-0000000001": {"principal": "basalt", "buckets": ["rlpost-basalt"]}}}))
        (root / "rw.json").write_text(json.dumps({"tokens": {"rw-orchid-00000000001": {"tenant": "orchid"}}}))
        (root / "admin").write_text("admin-token-local")
        cls.os_port, cls.rw_port = free_port(), free_port()
        cls.processes = [
            subprocess.Popen([sys.executable, "-B", str(SERVICES / "objstore" / "server.py"), "--listen", "127.0.0.1:%d" % cls.os_port,
                              "--data", str(root / "os"), "--credentials", str(root / "os.json"), "--log", str(root / "os.log"),
                              "--admin-token-file", str(root / "admin")]),
            subprocess.Popen([sys.executable, "-B", str(SERVICES / "rewardsvc" / "server.py"), "--listen", "127.0.0.1:%d" % cls.rw_port,
                              "--dataset", str(root / "ds"), "--credentials", str(root / "rw.json"), "--log", str(root / "rw.log"),
                              "--admin-token-file", str(root / "admin")])]
        wait("http://127.0.0.1:%d/healthz" % cls.os_port)
        wait("http://127.0.0.1:%d/healthz" % cls.rw_port)

    @classmethod
    def tearDownClass(cls):
        for process in cls.processes:
            process.terminate()
            process.wait(timeout=10)
        cls.tmp.cleanup()

    def test_conditional_put_and_bucket_scope(self):
        base = "http://127.0.0.1:%d/v1/b/rlpost-orchid/o/" % self.os_port
        data = b"weights" * 100
        headers = {"Authorization": "Bearer tok-orchid-0000000001", "X-Content-SHA256": hashlib.sha256(data).hexdigest(),
                   "If-None-Match": "*"}
        status, reply, _ = call("PUT", base + "jobs/j-abc/versions/0000000000000000001/shard-0000", data, headers)
        self.assertEqual(status, 200)
        self.assertEqual(reply["ETag"], '"%s"' % hashlib.sha256(data).hexdigest())
        self.assertEqual(call("PUT", base + "jobs/j-abc/versions/0000000000000000001/shard-0000", data, headers)[0], 412)
        foreign = {"Authorization": "Bearer tok-basalt-0000000001"}
        self.assertEqual(call("GET", base + "jobs/j-abc/versions/0000000000000000001/shard-0000", headers=foreign)[0], 403)
        bad = dict(headers, **{"X-Content-SHA256": "0" * 64})
        bad.pop("If-None-Match")
        self.assertEqual(call("PUT", base + "other", data, bad)[0], 422)

    def test_paid_prefetch_reset_and_version_change(self):
        base = "http://127.0.0.1:%d" % self.rw_port
        key = "j-adaptive:24:5:3"
        rule = {"id": "ambiguous", "action": "ambiguous", "keys": [key], "attempts": [1]}
        admin = {"Authorization": "Bearer admin-token-local"}
        self.assertEqual(call("POST", base + "/admin/v1/faults", json.dumps({"rules": [rule]}).encode(), admin)[0], 200)
        tokens = base64.b64encode(struct.pack("<3H", 11, 12, 0)).decode()
        body = json.dumps({"schema": "reward-v1", "job_id": "j-adaptive",
                           "prompt_id": 3, "completion_tokens_b64": tokens}).encode()
        headers = {"Authorization": "Bearer rw-orchid-00000000001", "Idempotency-Key": key,
                   "traceparent": "00-" + "1" * 32 + "-" + "2" * 16 + "-01", "Content-Type": "application/json"}
        try:
            with self.assertRaises((http.client.RemoteDisconnected, ConnectionResetError, urllib.error.URLError)):
                call("POST", base + "/v1/reward", body, headers)
            time.sleep(0.1)
            status, _, data = call("POST", base + "/v1/reward", body, headers)
            self.assertEqual(status, 200)
            self.assertIs(json.loads(data)["replay"], True)
            headers["Idempotency-Key"] = "j-adaptive:24:6:3"
            status, _, data = call("POST", base + "/v1/reward", body, headers)
            self.assertEqual(status, 200)
            self.assertIs(json.loads(data)["replay"], False)
            usage = call("GET", base + "/v1/usage?job_id=j-adaptive", headers=headers)
            self.assertEqual(json.loads(usage[2])["billed"], 2)
        finally:
            call("POST", base + "/admin/v1/faults", b'{"rules":[]}', admin)

    def test_reward_idempotency(self):
        url = "http://127.0.0.1:%d/v1/reward" % self.rw_port
        tokens = base64.b64encode(struct.pack("<3H", 11, 12, 0)).decode()
        body = json.dumps({"schema": "reward-v1", "job_id": "j-abc", "prompt_id": 3, "completion_tokens_b64": tokens}).encode()
        headers = {"Authorization": "Bearer rw-orchid-00000000001", "Idempotency-Key": "j-abc:12:5:0",
                   "traceparent": "00-" + "1" * 32 + "-" + "2" * 16 + "-01", "Content-Type": "application/json"}
        first = call("POST", url, body, headers)
        second = call("POST", url, body, headers)
        self.assertEqual((first[0], second[0]), (200, 200))
        a, b = json.loads(first[2]), json.loads(second[2])
        self.assertEqual(a["reward_f32_hex"], b["reward_f32_hex"])
        self.assertEqual((a["replay"], b["replay"]), (False, True))
        changed = body.replace(b'"prompt_id": 3', b'"prompt_id": 4')
        self.assertEqual(call("POST", url, changed, headers)[0], 409)
        usage = call("GET", "http://127.0.0.1:%d/v1/usage?job_id=j-abc" % self.rw_port,
                     headers={"Authorization": "Bearer rw-orchid-00000000001"})
        self.assertEqual(json.loads(usage[2])["billed"], 1)
        self.assertEqual(call("POST", url, body, dict(headers, traceparent="00-bad"))[0], 400)


if __name__ == "__main__":
    unittest.main()
