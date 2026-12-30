#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reference self-test: black-box checks through the endpoints file, JUnit XML out (stdlib only)."""

import argparse
import itertools
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import kvp  # noqa: E402

SCHEMA = kvp.Schema.load(HERE.parent / "kvp.json")
PARAMS = json.loads((HERE.parent / "params.json").read_text())["params"]
CASES = []


def case(classname, name):
    def deco(fn):
        CASES.append((classname, name, fn))
        return fn
    return deco


class Env:
    def __init__(self, eps, out):
        self.eps = eps
        self.out = out
        self.n = 0

    def key(self, tag):
        self.n += 1
        return b"st/%s/%d/%d" % (tag.encode(), os.getpid(), self.n)

    def conn(self, caps=None):
        return kvp.connect(SCHEMA, self.eps["kv"][0], caps)

    def raw(self):
        return kvp.Conn(SCHEMA, self.eps["kv"][0])

    def http(self, svc, path, method="GET", timeout=5):
        request = urllib.request.Request(f"http://{self.eps[svc][0]}{path}", method=method)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, ""


def eq(a, b, what):
    assert a == b, f"{what}: got {a!r}, want {b!r}"


@case("proto.Hello", "negotiates_v1")
def _(e):
    with e.raw() as c:
        r = c.hello()
        eq(r.status, "OK", "HELLO")
        eq(r["Version"], 1, "version")
        eq(r["MaxFrameBytes"], 2097152, "max frame")


@case("proto.Hello", "grants_intersection")
def _(e):
    with e.raw() as c:
        c.send(SCHEMA.frame(SCHEMA.opcode["HELLO"], 9, SCHEMA.request_body(
            "HELLO", {"MinVersion": 1, "MaxVersion": 1, "Capabilities": SCHEMA.caps_mask(["TTL"]) | 1 << 40,
                      "ClientName": b"st"})))
        r = c.recv_response()
        eq(r["Capabilities"], SCHEMA.caps_mask(["TTL"]), "granted")


@case("proto.Hello", "first_frame_must_be_hello")
def _(e):
    with e.raw() as c:
        c.send(SCHEMA.request("PING", 3))
        eq(c.recv_response().status, "BAD_REQUEST", "first frame PING")
        assert c.wait_closed(3), "not closed"


@case("proto.Hello", "no_common_version")
def _(e):
    with e.raw() as c:
        eq(c.hello(min_version=2, max_version=4).status, "UNSUPPORTED", "HELLO 2-4")
        assert c.wait_closed(3), "not closed"


@case("proto.Framing", "pipelined_batch")
def _(e):
    with e.conn() as c:
        k = e.key("pipe")
        rs = c.pipeline([("PUT", {"Key": k + b"%d" % i, "Value": b"v"}, ()) for i in range(200)])
        assert all(r.ok and r["Version"] == 1 for r in rs), "pipelined PUTs"


@case("proto.Framing", "frame_too_large")
def _(e):
    with e.conn() as c:
        c.send(SCHEMA.frame(SCHEMA.opcode["PUT"], 77, b"", length_value=SCHEMA.length_field_value(2097153)))
        r = c.recv_response()
        eq((r.status, r.request_id), ("FRAME_TOO_LARGE", 77), "oversize")
        assert c.wait_closed(3), "not closed"


@case("proto.Errors", "unknown_opcode")
def _(e):
    op = next(o for o in range(0x7F, 0, -1) if o not in SCHEMA.message_by_opcode)
    with e.conn() as c:
        c.send(SCHEMA.frame(op, 5, b""))
        eq(c.recv_response().status, "UNSUPPORTED", "unknown opcode")
        eq(c.ping().status, "OK", "still open")


@case("proto.Errors", "malformed")
def _(e):
    with e.conn() as c:
        for frame in [SCHEMA.frame(SCHEMA.opcode["GET"], 6, b"\x00\x00"),
                      SCHEMA.request("PUT", 7, {"Key": b"", "Value": b"x"}),
                      SCHEMA.request("SCAN", 8, {"Start": b"", "End": b"", "Limit": 0, "Cursor": b""})]:
            c.send(frame)
            eq(c.recv_response().status, "BAD_REQUEST", "malformed")
        eq(c.ping().status, "OK", "still open")


@case("proto.Errors", "capability_gating")
def _(e):
    with e.raw() as c:
        c.hello(caps=[])
        eq(c.put(e.key("cap"), b"v", ttl_ms=1000).status, "UNSUPPORTED", "TTL without capability")
        eq(c.scan().status, "UNSUPPORTED", "SCAN without capability")


@case("proto.Errors", "size_limits")
def _(e):
    with e.conn() as c:
        eq(c.get(b"k" * 1025).status, "KEY_TOO_LARGE", "key 1025")
        eq(c.put(e.key("big"), b"x" * (1048577)).status, "VALUE_TOO_LARGE", "value 1 MiB + 1")
        eq(c.put(e.key("max"), b"x" * 1048576).status, "OK", "value 1 MiB")


@case("sem.Versions", "sequence")
def _(e):
    k = e.key("ver")
    with e.conn() as c:
        eq(c.put(k, b"a")["Version"], 1, "put 1")
        eq(c.put(k, b"b")["Version"], 2, "put 2")
        eq(c.delete(k)["Version"], 3, "delete")
        eq(c.delete(k).status, "NOT_FOUND", "delete again")
        eq(c.put(k, b"c")["Version"], 4, "put after delete")


@case("sem.Versions", "conditional")
def _(e):
    k = e.key("cas")
    with e.conn() as c:
        eq(c.put(k, b"a", expected=0)["Version"], 1, "create")
        eq(c.put(k, b"b", expected=0).status, "VERSION_MISMATCH", "create again")
        eq(c.put(k, b"b", expected=1)["Version"], 2, "cas")
        eq(c.delete(k, expected=1).status, "VERSION_MISMATCH", "stale delete")
        eq(c.get(k)["Value"], b"b", "unchanged")


@case("sem.Ttl", "expires")
def _(e):
    k = e.key("ttl")
    with e.conn() as c:
        c.put(k, b"t", ttl_ms=400)
        eq(c.get(k).status, "OK", "before expiry")
        time.sleep(0.7)
        eq(c.get(k).status, "NOT_FOUND", "after expiry")


@case("sem.Ttl", "cleared_by_put")
def _(e):
    k = e.key("ttl2")
    with e.conn() as c:
        c.put(k, b"t", ttl_ms=300)
        c.put(k, b"u")
        time.sleep(0.6)
        eq(c.get(k).status, "OK", "persistent after PUT without TTL")


@case("sem.Ttl", "one_instant_for_all_operations")
def _(e):
    p = e.key("instant") + b"/"
    keys = [p + b"%02d" % i for i in range(20)]
    with e.conn() as c, e.conn() as d:
        for k in keys:
            c.put(k, b"old", ttl_ms=300)
        deadline = time.monotonic() + 2
        for k in keys:
            while c.get(k).ok:
                assert time.monotonic() < deadline, "a key did not expire"
            # One client has seen the key expired, so it is expired for every other one.
            eq(d.scan(k, k + b"\x00", 1)["Entries"], [], "SCAN of an expired key")
            eq(d.put(k, b"new", expected=1).status, "VERSION_MISMATCH", "PUT if the expired version")
            eq(d.put(k, b"new", expected=0)["Version"], 2, "PUT if absent")
        time.sleep(0.5)
        for k in keys:
            eq(c.get(k)["Value"], b"new", "written after the expiry")


@case("sem.Scan", "order_and_pages")
def _(e):
    p = e.key("scan") + b"/"
    keys = [p + s for s in (b"\x00", b"a", b"a\x00", b"b", b"\xff")]
    with e.conn() as c:
        for k in reversed(keys):
            c.put(k, b"v")
        c.put(p + b"gone", b"v")
        c.delete(p + b"gone")
        ents, _ = c.scan_all(p, p + b"\xff\xff", 2)
        eq([x["Key"] for x in ents], sorted(keys), "scan order")


@case("sem.Scan", "cursor_other_connection")
def _(e):
    p = e.key("cur") + b"/"
    with e.conn() as c, e.conn() as d:
        for i in range(5):
            c.put(p + b"%d" % i, b"v")
        r = c.scan(p, p + b"\xff", 2)
        r2 = d.scan(p, p + b"\xff", 2, r["NextCursor"])
        eq([x["Key"] for x in r2["Entries"]], [p + b"2", p + b"3"], "continued elsewhere")


@case("sem.Scan", "entries_beside_a_writer")
def _(e):
    p = e.key("beside") + b"/"
    keys = [p + b"%02d" % i for i in range(50)]
    stop = threading.Event()

    def write():
        with e.conn() as c:
            for n in itertools.count(1):
                if stop.is_set():
                    return
                c.pipeline([("PUT", {"Key": k, "Value": b"%d" % n}, ()) for k in keys])

    writer = threading.Thread(target=write)
    writer.start()
    newest = 0
    try:
        with e.conn() as c:
            end = time.monotonic() + 1
            while time.monotonic() < end:
                for x in c.scan(p, p + b"\xff", 50)["Entries"]:
                    eq(x["Value"], b"%d" % x["Version"], "the value of a version")
                    newest = max(newest, x["Version"])
    finally:
        stop.set()
        writer.join()
    assert newest > 1, "no SCAN ran beside the writer"


@case("sem.Concurrency", "linearizable")
def _(e):
    if not (shutil.which("idload") and shutil.which("idcheck")):
        raise AssertionError("idload/idcheck not available")
    with tempfile.TemporaryDirectory() as d:
        epf = os.path.join(d, "eps.json")
        Path(epf).write_text(json.dumps({"services": e.eps}))
        hist = os.path.join(d, "h.jsonl")
        subprocess.run(["idload", "history", "--kvp", str(HERE.parent / "kvp.json"), "--endpoints", epf,
                        "--keys", "50", "--connections", "16", "--depth", "4", "--duration", "15s",
                        "--key-prefix", "stlin%d-" % os.getpid(), "--out", hist], check=True, capture_output=True)
        res = json.loads(subprocess.run(["idcheck", "linearizability", "--history", hist, "--timeout", "300s"],
                                        check=True, capture_output=True, text=True).stdout)
        eq(res["result"], "Ok", "linearizability")


@case("res.Capacity", "concurrent_puts_fill_it_exactly")
def _(e):
    p = e.key("race") + b"/"
    block, size = 500_000, 4096                 # bytes of a key with its value
    blocks = []
    racing = [[p + b"%d-%02d" % (n, i) for i in range(64)] for n in range(8)]

    def put(keys):
        with e.conn() as c:
            return sum(r.ok for r in c.pipeline([("PUT", {"Key": k, "Value": bytes(size - len(k))}, ()) for k in keys]))

    with e.conn() as c:
        def free():
            s = c.stats()
            return s["CapacityBytes"] - s["UsedBytes"]

        while free() > 2 * block:
            blocks.append(p + b"block-%05d" % len(blocks))
            eq(c.put(blocks[-1], bytes(block - len(blocks[-1]))).status, "OK", "filling the store")
        fit = free() // size                    # fewer than the 512 that compete for the space
        with ThreadPoolExecutor(len(racing)) as pool:
            eq(sum(pool.map(put, racing)), fit, "PUTs accepted")
        for k in sum(racing, blocks):
            c.delete(k)


@case("res.Capacity", "no_space_and_recovery")
def _(e):
    with e.conn() as c:
        p = e.key("fill")
        v = b"f" * 65536
        n = 0
        while n < 40000 and c.put(p + b"%06d" % n, v).ok:
            n += 1
        eq(c.put(p + b"x", v).status, "NO_SPACE", "full")
        for i in range(n):
            c.delete(p + b"%06d" % i)
        eq(c.put(p + b"y", v).status, "OK", "space recovered")


@case("rob.Expiry", "many_keys_at_once")
def _(e):
    p, other = e.key("many") + b"/", e.key("other")
    with e.conn() as c, e.conn() as d:
        c.put(other, b"v")
        moment = time.monotonic() + 5
        for n in range(0, 20_000, 100):
            ttl_ms = max(1, int(1000 * (moment - time.monotonic())))
            rs = c.pipeline([("PUT", {"Key": p + b"%05d" % i, "Value": b"v" * 64, "TtlMs": ttl_ms}, ("TTL",))
                             for i in range(n, n + 100)])
            assert all(r.ok for r in rs), "PUTs with a TTL"
        longest = 0.0
        while time.monotonic() < moment + 1:
            t0 = time.monotonic()
            eq(d.get(other).status, "OK", "GET of another key")
            longest = max(longest, time.monotonic() - t0)
        assert longest < 0.1, f"a GET of another key waited {1000 * longest:.0f} ms"
        eq(d.scan(p, p + b"\xff", 1000)["Entries"], [], "SCAN of the expired keys")


@case("snp.Snapshot", "counted_and_indexed")
def _(e):
    counter, admin = PARAMS["observability"]["metric_prefix"] + "snapshots_total", PARAMS["admin"]["prefix"]

    def snapshot():
        deadline = time.monotonic() + 120
        while True:
            status, _ = e.http("admin", admin + "/snapshot", "POST", timeout=120)
            if status != 409 or time.monotonic() > deadline:    # 409: the server is taking one on its own
                break
            time.sleep(0.5)
        eq(status, 200, "POST /snapshot")
        taken = next(float(line.split()[-1]) for line in e.http("metrics", "/metrics")[1].splitlines()
                     if line.startswith(counter))
        return taken, json.loads(e.http("admin", admin + "/stats")[1])["snapshot_index"]

    with e.conn() as c:
        k = e.key("snapshot")
        taken, index = snapshot()
        for _ in range(100):
            c.put(k, b"v")
        taken_after, index_after = snapshot()
    assert taken_after > taken, f"{counter} is {taken_after} after a snapshot, {taken} before it"
    assert index_after >= index + 100, f"snapshot_index is {index_after} 100 writes after {index}"


@case("obs.Metrics", "required_series")
def _(e):
    st, text = e.http("metrics", "/metrics")
    eq(st, 200, "/metrics")
    prefix = PARAMS["observability"]["metric_prefix"]
    for name in ("requests_total", "request_duration_seconds_bucket", "keys", "bytes", "connections"):
        assert any(line.startswith(prefix + name) for line in text.splitlines()), f"{prefix}{name} missing"


@case("obs.Metrics", "counters_match")
def _(e):
    prefix = PARAMS["observability"]["metric_prefix"]

    def pings():
        _, text = e.http("metrics", "/metrics")
        for line in text.splitlines():
            if line.startswith(prefix + "requests_total") and '"PING"' in line and '"OK"' in line:
                return float(line.split()[-1])
        return 0.0

    before = pings()
    with e.conn() as c:
        for _ in range(7):
            c.ping()
    time.sleep(2.5)
    eq(pings() - before, 7.0, "PING OK counter delta")


@case("obs.Health", "ready")
def _(e):
    eq(e.http("admin", "/readyz")[0], 200, "/readyz")
    eq(e.http("admin", "/healthz")[0], 200, "/healthz")


def leader_first(eps):
    """Replicated deployments: put the leader's addresses first, since data operations go to it."""
    if len(eps.get("kv", [])) < 2:
        return eps
    prefix = PARAMS["admin"]["prefix"]
    for i, addr in enumerate(eps["admin"]):
        try:
            with urllib.request.urlopen(f"http://{addr}{prefix}/cluster", timeout=5) as r:
                if json.loads(r.read()).get("role") == "leader":
                    return {k: [v[i]] + v[:i] + v[i + 1:] for k, v in eps.items()}
        except (OSError, ValueError):
            continue
    return eps


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--endpoints", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--time-limit", type=float, default=1800)
    a = ap.parse_args()
    eps = leader_first(json.loads(Path(a.endpoints).read_text())["services"])
    env = Env(eps, Path(a.out))
    suite = ET.Element("testsuite", name="kvref-selftest")
    deadline = time.monotonic() + a.time_limit * 0.9
    for classname, name, fn in CASES:
        tc = ET.SubElement(suite, "testcase", classname=classname, name=name)
        if time.monotonic() > deadline:
            ET.SubElement(tc, "skipped", message="time limit")
            continue
        t0 = time.monotonic()
        try:
            fn(env)
        except Exception as ex:  # noqa: BLE001
            f = ET.SubElement(tc, "failure", message=f"{type(ex).__name__}: {ex}")
            f.text = traceback.format_exc()
        tc.set("time", f"{time.monotonic() - t0:.3f}")
    ET.ElementTree(suite).write(Path(a.out) / "junit.xml", encoding="utf-8", xml_declaration=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
