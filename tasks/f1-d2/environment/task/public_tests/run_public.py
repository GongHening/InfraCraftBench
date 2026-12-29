#!/usr/bin/env python3
"""Public tests for the KV service (standard library only)."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import kvp  # noqa: E402

TASK = HERE.parent


def unhex(dump):
    return bytes.fromhex("".join(line[6:] for line in dump.splitlines()))


def cluster(eps):
    """True for a replicated service: the endpoints file lists several nodes (kvp.md Section 1.10)."""
    return len(eps["kv"]) > 1


def pub_001(schema, eps, vec):
    """Card examples: HELLO, conditional PUT with TTL, unconditional PUT with an empty value."""
    ex = {e["title"]: unhex(e["hex"]) for e in vec["examples"]}
    pick = lambda prefix: next(v for k, v in ex.items() if k.startswith(prefix))  # noqa: E731
    addrs, target = eps["kv"], eps["kv"][0]
    for _ in range(100):
        with kvp.Conn(schema, target) as c:
            c.send(pick("HELLO request"))
            r = c.recv_response()
            assert r.ok and r.request_id == 1 and r["Version"] == 1, f"HELLO example: {r.status}"
            c.send(pick("PUT user:42"))
            r = c.recv_response()
            if r.status == "NOT_LEADER" and cluster(eps):
                # Definite: resend the same frames to the leader (or the next node if no hint).
                hint = r.fields.get("LeaderHint", b"").decode()
                target = hint if hint in addrs else addrs[(addrs.index(target) + 1) % len(addrs)]
                time.sleep(0.1)
                continue
            assert r.request_id == 7 and r.status in ("OK", "VERSION_MISMATCH"), f"PUT example: {r.status}"
            c.send(pick("Unconditional PUT cfg"))
            r = c.recv_response()
            assert r.ok and r.request_id == 8, f"PUT cfg example: {r.status}"
            return None
    raise AssertionError("every node answered the PUT example with NOT_LEADER for 10 s")


def pub_002(schema, eps, vec):
    """PUT, PUT, DELETE, GET on a fresh key."""
    key = b"public/%d" % int(time.time() * 1e6)
    # A cluster client follows NOT_LEADER and retries indefinite answers (kvp.md Section 5).
    client = kvp.ClusterClient(schema, eps["kv"]) if cluster(eps) else kvp.connect(schema, eps["kv"][0])
    with client as c:
        r = c.put(key, b"one")
        assert r.ok and r["Version"] == 1, f"first PUT: {r.status} {r.fields}"
        r = c.put(key, b"two")
        assert r.ok and r["Version"] == 2, f"second PUT: {r.status} {r.fields}"
        r = c.get(key)
        assert r.ok and r["Value"] == b"two" and r["Version"] == 2, f"GET: {r.status} {r.fields}"
        r = c.delete(key)
        assert r.ok and r["Version"] == 3, f"DELETE: {r.status} {r.fields}"
        r = c.get(key)
        assert r.status == "NOT_FOUND", f"GET after DELETE: {r.status}"


def pub_003(schema, eps, vec, endpoints_file):
    """10 s concurrent history, checked with idcheck (kv-versioned; kv-session for a cluster)."""
    if not (shutil.which("idload") and shutil.which("idcheck")):
        return "skipped (idload/idcheck not on PATH)"
    with tempfile.TemporaryDirectory() as d:
        hist = os.path.join(d, "h.jsonl")
        prefix = "pub3-%d-" % int(time.time())
        if cluster(eps):
            # Session clients that follow NOT_LEADER, one history entry per logical operation.
            load = ["cluster-history", "--clients", "8", "--sessions"]
            model = "kv-session"
        else:
            load = ["history", "--connections", "8", "--depth", "2"]
            model = "kv-versioned"
        subprocess.run(["idload", *load, "--kvp", str(TASK / "interfaces" / "kvp.json"),
                        "--endpoints", endpoints_file, "--keys", "20", "--duration", "10s", "--seed", "1",
                        "--key-prefix", prefix, "--out", hist], check=True, capture_output=True)
        out = subprocess.run(["idcheck", "linearizability", "--model", model, "--history", hist,
                              "--timeout", "120s"], check=True, capture_output=True, text=True).stdout
        res = json.loads(out)
        assert res["result"] == "Ok", f"history not linearizable: {res}"


def pub_004(schema, eps, vec):
    """Required metric names are present."""
    with urllib.request.urlopen(f"http://{eps['metrics'][0]}/metrics", timeout=5) as r:
        text = r.read().decode()
    prefix = vec["metric_prefix"]
    for name in ("requests_total", "request_duration_seconds_count", "keys", "bytes", "connections"):
        assert any(line.startswith(prefix + name) for line in text.splitlines()), f"metric {prefix}{name} missing"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--endpoints", required=True)
    a = ap.parse_args()
    eps = json.loads(Path(a.endpoints).read_text())["services"]
    schema = kvp.Schema.load(TASK / "interfaces" / "kvp.json")
    vec = json.loads((HERE / "vectors.json").read_text())
    failed = 0
    tests = [("PUB-001", pub_001), ("PUB-002", pub_002), ("PUB-003", pub_003), ("PUB-004", pub_004)]
    for tid, fn in tests:
        try:
            note = fn(schema, eps, vec, a.endpoints) if fn is pub_003 else fn(schema, eps, vec)
            print(f"{tid} PASS {note or ''}".rstrip())
        except Exception as e:  # noqa: BLE001
            failed += 1
            print(f"{tid} FAIL {type(e).__name__}: {e}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
