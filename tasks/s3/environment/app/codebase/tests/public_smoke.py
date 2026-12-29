# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Existing integration smoke: real locked GPT/Gloo/corpus on a provisioned cluster.

No data, model or daemon is substituted. This deliberately does not assert that
legacy code passes the new pause, partial-write, retention or quota requirements.
"""
import argparse
import json
import time
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("--api", required=True)
args = parser.parse_args()


def call(path, payload=None):
    request = urllib.request.Request(args.api + path, data=None if payload is None else json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


assert call("/healthz") == {"ok": True}
job = {"name": "public-smoke", "tenant": "default", "team": "default", "script": "/opt/idd/train/train.py",
       "args": [], "world_size": 4, "max_steps": 120, "seed": 31,
       "checkpoint": {"interval_steps": 50, "keep_last": 2}, "on_checkpoint_error": "retry",
       "priority": 0, "data": "corpus-v1", "state_pad_mb": 1536, "ckpt_quota_gb": 16.0}
created = call("/api/v1/jobs", job)
deadline = time.monotonic() + 1800
while time.monotonic() < deadline:
    state = call("/api/v1/jobs/" + created["id"])
    if state["state"] in ("COMPLETED", "FAILED", "CANCELLED"):
        break
    time.sleep(1)
else:
    raise AssertionError("real training did not finish")
assert state["state"] == "COMPLETED", state
metrics = call("/api/v1/jobs/" + created["id"] + "/metrics")
assert set(map(int, metrics)) == set(range(120))
assert all(row["loss_global"] > 0 and row["lr"] >= 0 for row in metrics.values())
assert 119 in call("/api/v1/jobs/" + created["id"] + "/checkpoints")["steps"]
print("public real-training smoke completed; fault and SLO gates were not run")
