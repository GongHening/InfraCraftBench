"""Local behavioral plans (basic, hostile, crash, canary-fail, abort, evict, skew, shared-root).

Each plan builds a fresh local topology, drives it through the public contracts
and records raw observations only. Predicates in local_checks.py decide.
"""
import hashlib
import json
import os
import random
import secrets
import time

import oracle
from shared_root import plan_shared_root
import cluster
import large_file
from cluster import Cluster, Engine, Observer, as_json, as_object, call, run as run_command, sample_get
from common import CHUNK, MODEL_LOCAL, InfraError, Missing, WATCHDOG_S, Violation

PLANS = ("basic", "hostile", "crash", "canary-fail", "abort", "evict", "skew", "shared-root")
TERMINAL = ("completed", "rolled_back", "failed")


class Run:
    def __init__(self, ctx, seed, plan, capacity=None):
        self.ctx, self.seed, self.plan = ctx, seed, plan
        self.rng = random.Random("{}:{}".format(seed, plan))
        self.work = os.path.join(ctx.work, "local", str(seed), plan)
        self.cluster = Cluster(ctx.build, self.work, ctx.env, seed, capacity=capacity)
        self.clock = self.cluster.clock
        self.oracles = {}
        self.releases = {}
        self.engine = None
        self.observer = None
        self.obs = {"plan": plan, "seed": seed, "fatal": None, "infra": None, "nodes": list(self.cluster.ids),
                    "cluster_id": self.cluster.cluster_id,
                    "egress_cap": self.cluster.egress_cap, "capacity": dict(self.cluster.capacity),
                    "rollouts": [], "probes": {}, "uploads": {}, "releases": {}}

    # -- helpers -------------------------------------------------------------
    def release(self, label, overrides=None, tag=None):
        key = oracle.derive_key(self.ctx.nonce, self.seed, label)
        extra = {name: oracle.derive_key(self.ctx.nonce, self.seed, label, name, "override")
                 for name in (overrides or ())}
        rel = oracle.local_release(key, label, extra)
        return self.register(tag or label, rel)

    def register(self, label, rel):
        # By-root verification always uses the first seal, even for aliases.
        self.oracles.setdefault(rel.root, rel)
        self.releases[label] = rel
        self.obs["releases"][label] = {
            "root": rel.root, "total_bytes": rel.total_bytes, "chunks": sorted(rel.chunks),
            "files": {n: len(d) for n, d in rel.files.items()},
            "sha256": {n: hashlib.sha256(d).hexdigest() for n, d in rel.files.items()},
        }
        return rel

    def fatal(self, message):
        if self.obs["fatal"] is None:
            self.obs["fatal"] = message

    def probe(self, name, function, *args):
        """Record one probe. If it breaks off, only the checks that read it lose their observation."""
        try:
            self.obs["probes"][name] = function(*args)
        except Violation as exc:
            self.obs["probes"][name] = {"violation": str(exc)}
        except Exception as exc:  # noqa: BLE001 - malformed replies must not end the plan
            self.obs["probes"][name] = {"missing": "{}: {}".format(type(exc).__name__, exc)}

    def deploy(self):
        result = self.cluster.deploy()
        self.obs["deploy"] = result
        if result["rc"] is None:
            self.fatal("local deployment did not finish within {} s".format(WATCHDOG_S))
            return False
        if result["rc"] != 0 or False in result["ready"].values():
            self.fatal("local deployment failed or not ready: rc={}".format(result["rc"]))
            return False
        missing = [name for name, ready in result["ready"].items() if ready is None]
        if missing:
            raise Missing("deployment /healthz timed out for " + ", ".join(missing))
        return True

    def publish(self, *labels):
        for label in labels:
            rel = self.releases[label]
            outcome = self.cluster.upload(rel)
            self.obs["uploads"][label] = outcome
            if outcome.get("status") != 200:
                self.fatal("origin rejected publication of {}: {}".format(label, outcome))
                return False
        return True

    def start_observer(self, track_capacity=()):
        self.observer = Observer(self.cluster, self.oracles, track_capacity=track_capacity)
        self.observer.start()
        self.engine = Engine(self.cluster, self.ctx.python)
        self.obs["engine_hello"] = self.engine.hello

    def published(self, node, root):
        with self.observer.lock:
            entry = self.observer.dirs[node].get(root)
            return bool(entry and entry["verified"] is True and entry["gone_t"] is None)

    def live_engine(self):
        """The shared engine host. A loader that crashed it fails one load, not the later ones."""
        if self.engine.process.poll() is not None:
            self.engine = Engine(self.cluster, self.ctx.python)
        return self.engine

    def load(self, node, label, expected_root=None, active=False, handle="probe", keep=False, ttl=30000):
        """Opens through the submitted loader in the engine host and hashes every exposed byte."""
        result = {"node": node, "label": label, "expected_root": expected_root, "active": active,
                  "t0": self.clock.now()}
        rel = self.releases.get(label)
        model, version = (rel.model, rel.version) if rel else (MODEL_LOCAL, label)
        engine, address = self.live_engine(), self.cluster.node(node)
        result["t_open_start"] = self.clock.now()
        opened = engine.open(address, model, None if active else version, expected_root, handle, active, ttl)
        result["open"] = opened
        result["t_open"] = self.clock.now()
        if opened.get("ok"):
            if self.plan == "shared-root":
                result["identity"] = self.engine.send({"cmd": "identity", "handle": handle})
            result["stream"] = self.engine.stream(handle)
            if not keep:
                result["close"] = self.engine.close_release(handle)
        return result

    def scrape(self):
        targets = {"origin": self.cluster.origin, "controller": self.cluster.controller}
        targets.update({n: self.cluster.node(n) for n in self.cluster.ids})
        result = {"t": self.clock.now()}
        for name, url in targets.items():
            status, raw, _ = sample_get(url + "/metrics", timeout=30)
            result[name] = {"status": status, "text": raw.decode("utf-8", "replace")}
        return result

    def progress(self, nodes, since):
        """Bytes delivered (any body, any release) to `nodes` since the `since` bin snapshot."""
        total = 0
        for proxy in (self.cluster.egress, self.cluster.fabric):
            _, bins = proxy.recorder.snapshot()
            for key, series in bins.items():
                if key.split(">")[0] in nodes:
                    total += sum(series.values())
        return total - since.get(tuple(sorted(nodes)), 0)

    def baseline(self, nodes):
        return {tuple(sorted(nodes)): self.progress(nodes, {})}

    def begin(self, label, extra=None):
        rel = self.releases[label]
        body = {"model": rel.model, "version": rel.version}
        body.update(extra or {})
        info = {"label": label, "root": rel.root, "request": body, "t_send": self.clock.now(), "reports": [],
                "terminal": None, "terminal_t": None, "abort": None, "events": {}}
        status, raw, _ = call("POST", self.cluster.controller + "/v1/rollouts", body, timeout=60)
        info.update(t_ack=self.clock.now(), status=status, response=as_json(raw))
        self.obs["rollouts"].append(info)
        if status != 201 or not isinstance(info["response"], dict) or "id" not in info["response"]:
            self.fatal("rollout of {} not accepted: {} {}".format(label, status, raw[:200]))
            return info
        info["id"] = info["response"]["id"]
        if not isinstance(info["id"], str) or not info["id"]:
            self.fatal("rollout of {} returned an invalid id".format(label))
            return info
        if self.observer is not None:
            self.observer.rollout = info["id"]
        return info

    def rollout(self, label, extra=None, report="healthy", timeout=WATCHDOG_S, on_tick=None, linger_after=None):
        rel = self.releases[label]
        info = self.begin(label, extra)
        if self.obs["fatal"]:
            return info
        rollout_id = info["id"]
        # A default list in an "all" response does not solicit reports.
        canary = [] if info["request"].get("strategy") == "all" else (info["response"].get("canary") or [])
        reported, probed = set(), {}
        state_body = None
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            status, raw, _ = sample_get("{}/v1/rollouts/{}".format(self.cluster.controller, rollout_id), timeout=5)
            state_body = as_object(raw) if status == 200 else {}
            state = state_body.get("state")
            if state in TERMINAL and info["terminal"] is None:
                info.update(terminal=state, terminal_t=self.clock.now())
                if linger_after is None:
                    break
            for node in canary:
                if node in reported or report is None or not self.published(node, rel.root):
                    continue
                if node not in probed:
                    probed[node] = self.load(node, label, rel.root, handle="canary-" + node)
                probe = probed[node]
                if sum(1 for x in info["reports"] if x["node"] == node) >= 40:
                    continue  # the controller keeps refusing; recorded attempts are evidence
                healthy = report == "healthy"
                sent = self.clock.now()
                rstatus, rraw, _ = call("POST", "{}/v1/rollouts/{}/canary-report".format(self.cluster.controller, rollout_id),
                                        {"node": node, "healthy": healthy, "detail": "evaluator engine probe"}, timeout=10)
                info["reports"].append({"node": node, "healthy": healthy, "t_sent": sent, "t_ack": self.clock.now(),
                                        "status": rstatus, "body": as_json(rraw), "probe": probe})
                if rstatus == 200:
                    reported.add(node)
            if on_tick is not None:
                on_tick(info, state_body)
                if self.obs["fatal"]:
                    return info
            if info["terminal"] is not None and linger_after is not None:
                until = linger_after()
                if until is None or self.clock.now() >= max(until, info["terminal_t"] + 5):
                    break
            time.sleep(0.25)
        if info["terminal"] is None:
            for node in canary:
                attempts = [r["status"] for r in info["reports"] if r["node"] == node]
                if len(attempts) >= 40 and all(status >= 400 for status in attempts):
                    self.fatal(f"{label}: controller rejected every report from {node}")
                    return info
            raise Violation(f"{label}: rollout reached no terminal state within {timeout} s")
        info["final"] = state_body
        if label == "r2" and self.plan in ("basic", "hostile", "canary-fail", "abort"):
            self.observe_events(info)
        return info

    def observe_events(self, info):
        """Leave the webhook open for delivery and retry, including after rollback."""
        expected = {("rollout.started", None)}
        if self.plan != "canary-fail":
            expected.add(("rollout.canary_passed", None))
        if self.plan in ("basic", "hostile"):
            expected.add(("rollout.completed", None))
        else:
            expected.update({("rollout.aborted", None), ("rollout.rolled_back", None)})
        if self.plan == "hostile":
            fabric, _ = self.cluster.fabric.recorder.snapshot()
            expected.update(("node.peer_blacklisted", r["src"]) for r in fabric
                            if r.get("corrupted") and r["complete"] and r["src"] != "evaluator")
        # Keep the full documented retry horizon available. The predicate
        # checks delivered identities and bodies, never elapsed time.
        deadline = self.clock.now() + 300
        while self.clock.now() < deadline:
            rows = self.cluster.webhook.snapshot()
            successes = [r for r in rows if 200 <= r["status"] < 300]
            delivered = [(e.get("type"), e.get("node")) for r in successes
                         if isinstance(e := r["event"], dict) and e.get("rollout") == info["id"]]
            if all(item in delivered for item in expected) and all(
                    any(ok["raw"] == r["raw"] for ok in successes) for r in rows if r["status"] == 503):
                break
            time.sleep(0.25)

    def finish(self):
        if self.observer is not None and not self.observer.stop_event.is_set():
            self.observer.finish()
        if self.observer is not None:
            self.obs.update(self.observer.snapshot())
        if self.engine is not None:
            try:
                self.engine.quit()
            except InfraError:
                self.engine.kill()
        self.obs["stop"] = self.cluster.close()
        self.obs.update(self.cluster.evidence())
        self.obs["t_end"] = self.clock.now()


# -- probes ------------------------------------------------------------------
def origin_probes(r, labels):
    c, out = r.cluster, {"releases": {}, "chunks": [], "errors": {}}
    for label in labels:
        rel = r.releases[label]
        row = {"seal": r.obs["uploads"].get(label)}
        for key, path in (("v2_name", "/v1/models/{}/versions/{}/manifest?format=v2".format(MODEL_LOCAL, label)),
                          ("v2_root", "/v1/manifests/" + rel.root),
                          ("v1", "/v1/models/{}/versions/{}/manifest".format(MODEL_LOCAL, label))):
            status, raw, headers = call("GET", c.origin + path, timeout=30)
            expected = rel.v1_bytes if key == "v1" else rel.v2_bytes
            row[key] = {"status": status, "equal": raw == expected,
                        "valid": oracle.validate_manifest_bytes(raw, rel.root)[1] if key != "v1" else None}
        out["releases"][label] = row
    for label in (labels[0], labels[-1]):
        rel = r.releases[label]
        for digest in sorted(rel.chunks):
            status, raw, _ = call("GET", "{}/v1/chunks/{}".format(c.origin, digest), timeout=60)
            out["chunks"].append({"label": label, "digest": digest, "status": status,
                                  "ok": status == 200 and hashlib.sha256(raw).hexdigest() == digest
                                  and len(raw) == rel.chunks[digest][2]})
    for name, path in (("unknown_root", "/v1/manifests/" + secrets.token_hex(32)),
                       ("bad_root", "/v1/manifests/XYZ"),
                       ("unknown_chunk", "/v1/chunks/" + secrets.token_hex(32)),
                       ("bad_chunk", "/v1/chunks/abc")):
        status, raw, _ = call("GET", c.origin + path, timeout=10)
        out["errors"][name] = {"status": status, "code": as_object(raw).get("code")}
    return out


def sealed_upload(url, replacement, headers):
    # A server may reject a sealed PUT before reading any bytes. A multi-MiB
    # sendall can then fail before urllib reads the server's 409 response.
    # A short, distinct file is a valid overwrite attempt under the same API.
    body = replacement[:1024]
    try:
        status, raw, _ = call("PUT", url, body, headers, 60)
    except Missing as error:
        status, raw = 0, str(error).encode()
    result = {"status": status, "code": as_object(raw).get("code"), "request_bytes": len(body)}
    if not status:
        result["transport_error"] = raw[:512].decode("utf-8", "replace")
    return result


def immutability_probe(r):
    c, label = r.cluster, "scratch-{}".format(r.seed)
    key_a = oracle.derive_key(r.ctx.nonce, r.seed, label, "a")
    key_b = oracle.derive_key(r.ctx.nonce, r.seed, label, "b")
    layout = oracle.LOCAL_LAYOUT["r3"]
    rel_a = oracle.Release(MODEL_LOCAL, label, [(n, oracle.file_bytes(key_a, MODEL_LOCAL, label, n, s)) for n, s in layout])
    rel_b = oracle.Release(MODEL_LOCAL, label, [(n, oracle.file_bytes(key_b if n == "layers-00.bin" else key_a,
                                                                      MODEL_LOCAL, label, n, s)) for n, s in layout])
    out = {"root_a": rel_a.root, "root_b": rel_b.root, "seal_a": c.upload(rel_a)}
    base = "{}/v1/models/{}/versions/{}".format(c.origin, MODEL_LOCAL, label)
    out["put_sealed"] = sealed_upload(base + "/files/layers-00.bin", rel_b.files["layers-00.bin"], c.admin())
    status, raw, _ = call("GET", base + "/manifest?format=v2", timeout=30)
    out["after_put"] = {"status": status, "equal_a": raw == rel_a.v2_bytes}
    status, raw, _ = call("POST", base + "/reopen", b"", c.admin(), 30)
    out["reopen"] = {"status": status, "body": as_json(raw)}
    status, raw, _ = call("GET", base + "/manifest?format=v2", timeout=30)
    out["during_draft"] = {"status": status, "equal_a": raw == rel_a.v2_bytes}
    status, raw, _ = call("PUT", base + "/files/layers-00.bin", rel_b.files["layers-00.bin"], c.admin(), 60)
    out["put_draft"] = {"status": status}
    status, raw, _ = call("POST", base + "/seal", b"", c.admin(), 60)
    out["seal_b"] = {"status": status, "body": as_json(raw)}
    status, raw, _ = call("GET", base + "/manifest?format=v2", timeout=30)
    out["by_name"] = {"status": status, "equal_b": raw == rel_b.v2_bytes}
    status, raw, _ = call("GET", "{}/v1/manifests/{}".format(c.origin, rel_a.root), timeout=30)
    out["old_root"] = {"status": status, "equal_a": raw == rel_a.v2_bytes}
    unique = sorted(rel_a.digest_set() - rel_b.digest_set())
    out["old_chunks"] = []
    for digest in unique:
        status, raw, _ = call("GET", "{}/v1/chunks/{}".format(c.origin, digest), timeout=30)
        out["old_chunks"].append({"status": status, "ok": hashlib.sha256(raw).hexdigest() == digest})
    return out


def regression_probes(r):
    c, out = r.cluster, {}
    rel = r.releases["r1"]
    data = rel.files["layers-00.bin"]
    status, raw, _ = call("GET", "{}/v1/models/{}/versions/r1/files/layers-00.bin".format(c.origin, MODEL_LOCAL),
                          headers={"Range": "bytes=1000-1999"}, timeout=30)
    out["range"] = {"status": status, "ok": raw == data[1000:2000]}
    files = "{}/v1/models/{}/versions/r1/files/".format(c.origin, MODEL_LOCAL)
    status, raw, _ = call("GET", files + "layers-00.bin", headers={"Range": "bytes=8000000-"}, timeout=30)
    out["open_range"] = {"status": status, "ok": raw == data[8000000:]}
    status, _, _ = call("GET", files + "layers-00.bin", headers={"Range": "bytes={}-".format(len(data))}, timeout=30)
    out["bad_range"] = {"status": status}
    out["missing_file"] = answer(call("GET", files + "layers-99.bin", timeout=30))
    status, raw, _ = call("GET", "{}/v1/models/{}/versions".format(c.origin, MODEL_LOCAL), timeout=10)
    body = as_object(raw)
    out["list"] = {"status": status, "versions": {v.get("version"): v.get("sealed") for v in body.get("versions", [])
                                                   if isinstance(v, dict)}}
    status, raw, _ = call("PUT", "{}/v1/models/{}/versions/x9/files/a.bin".format(c.origin, MODEL_LOCAL), b"x", timeout=10)
    out["unauthenticated"] = {"status": status}
    status, raw, _ = call("GET", "{}/v1/models/no-such-{}/versions".format(c.origin, r.seed), timeout=10)
    out["unknown_model"] = {"status": status, "code": as_object(raw).get("code")}
    draft = "draft-{}".format(r.seed)
    call("PUT", "{}/v1/models/{}/versions/{}/files/a.bin".format(c.origin, MODEL_LOCAL, draft), b"draft", c.admin(), 10)
    status, raw, _ = call("GET", "{}/v1/models/{}/versions/{}/manifest".format(c.origin, MODEL_LOCAL, draft), timeout=10)
    out["draft_manifest"] = {"status": status, "code": as_object(raw).get("code")}
    out["daemons"] = {}
    for n in c.ids:
        row = {}
        status, raw, _ = call("GET", c.node(n) + "/v1/releases", timeout=5)
        row["releases"] = {"status": status, "body": as_object(raw)}
        status, raw, _ = call("GET", "{}/v1/releases/{}".format(c.node(n), rel.root), timeout=5)
        row["release"] = {"status": status, "body": as_object(raw)}
        row["unknown_release"] = answer(call("GET", "{}/v1/releases/{}".format(c.node(n), secrets.token_hex(32)), timeout=5))
        status, raw, _ = call("GET", "{}/v1/versions/{}/r1".format(c.node(n), MODEL_LOCAL), timeout=5)
        row["version"] = {"status": status, "state": as_object(raw).get("state")}
        status, raw, _ = call("GET", "{}/v1/versions/{}/never-{}".format(c.node(n), MODEL_LOCAL, r.seed), timeout=5)
        row["unknown"] = {"status": status, "code": as_object(raw).get("code")}
        holder = "evaluator-reg-{}".format(n)
        status, raw, _ = call("POST", c.node(n) + "/v1/pins", {"model": MODEL_LOCAL, "version": "r1", "holder": holder}, timeout=5)
        row["pin"] = {"status": status, "body": as_json(raw)}
        status, _, _ = call("DELETE", "{}/v1/pins/{}".format(c.node(n), holder), timeout=5)
        row["unpin"] = {"status": status}
        status, _, _ = call("DELETE", "{}/v1/pins/{}".format(c.node(n), holder), timeout=5)
        row["unpin_again"] = {"status": status}
        row["load"] = r.load(n, "r1")
        out["daemons"][n] = row
    status, raw, _ = call("GET", c.controller + "/v1/rollouts", timeout=10)
    out["rollout_list"] = {"status": status, "expected_ids": [row["id"] for row in r.obs["rollouts"] if "id" in row],
                           "ids": [x.get("id") for x in as_object(raw).get("rollouts", [])
                                                    if isinstance(x, dict)]}
    status, raw, _ = call("GET", c.controller + "/v1/rollouts/r-does-not-exist", timeout=10)
    out["rollout_unknown"] = {"status": status, "code": as_object(raw).get("code")}
    return out


def rollout_errors(r):
    """Requests that the controller must refuse. They come last: a controller that accepts one starts a rollout."""
    finished = r.obs["rollouts"][-1]
    url, r1 = r.cluster.controller + "/v1/rollouts", {"model": MODEL_LOCAL, "version": "r1"}
    return {
        "late report": answer(call("POST", "{}/{}/canary-report".format(url, finished["id"]),
                                   {"node": finished["response"]["canary"][0], "healthy": True, "detail": ""})),
        "late abort": answer(call("POST", "{}/{}/abort".format(url, finished["id"]), b"")),
        "unknown version": answer(call("POST", url, dict(r1, version="never-{}".format(r.seed)))),
        "draft version": answer(call("POST", url, dict(r1, version="draft-{}".format(r.seed)))),
        "unknown canary": answer(call("POST", url, dict(r1, canary=["n99"]))),
        "bad strategy": answer(call("POST", url, dict(r1, strategy="sometimes"))),
        "valid": answer(call("POST", url, r1, timeout=60)),
        "second active rollout": answer(call("POST", url, r1, timeout=60))}


def answer(response):
    status, raw, _ = response
    return {"status": status, "code": as_object(raw).get("code")}


def canary_phase_probes(r, node, label):
    """What a node outside the canary set answers before the release may reach it."""
    r.probe("not_ready", lambda: {"node": node, "result": r.load(node, label, r.releases[label].root, handle="early")})
    r.probe("unheld", lambda: {"node": node, "answers": [
        answer(call("GET", "{}/v1/chunks/{}".format(r.cluster.probe(node), digest),
                    headers={"X-Bramble-Node": "evaluator", "X-Bramble-Root": r.releases[label].root}))
        for digest in sorted(r.releases[label].chunks)[:3]]})


def loader_errors(r, node):
    url, engine = r.cluster.node(node), r.live_engine()
    return {"no daemon": engine.open("http://127.0.0.1:{}".format(cluster.free_port()), MODEL_LOCAL, "r2"),
            "bad model name": engine.open(url, "Bad Name", "r2"),
            "bad root": engine.open(url, MODEL_LOCAL, "r2", "XYZ"),
            "bad ttl": engine.open(url, MODEL_LOCAL, "r2", lease_ttl_ms=1000)}


def sigterm_probe(r, node):
    """Run one component in the foreground mode of deploy.sh and end it with SIGTERM."""
    r.cluster.kill_node(node)
    start = r.cluster.start_node(node)
    return dict(start, **({} if "exit" in start else r.cluster.terminate_node(node)))


def lease_probe(r, node, label):
    c, rel = r.cluster, r.releases[label]
    out = {"node": node, "root": rel.root}

    def leases():
        status, raw, _ = call("GET", c.node(node) + "/v1/leases", timeout=5)
        body = as_object(raw) if status == 200 else {}
        return status, [x for x in body.get("leases") or [] if isinstance(x, dict)]

    out["before"] = leases()[1]
    known = {x.get("lease_id") for x in out["before"]}
    engine = Engine(c, r.ctx.python)
    out["t_open_start"] = r.clock.now()
    out["open"] = engine.open(c.node(node), MODEL_LOCAL, label, rel.root, "lease", False, 6000)
    out["t_open_end"] = r.clock.now()
    samples = []
    for _ in range(70):
        status, rows = leases()
        samples.append({"t": r.clock.now(), "status": status,
                        "ours": [x for x in rows if x.get("root") == rel.root and x.get("lease_id") not in known]})
        time.sleep(0.2)
    out["held"] = samples
    out["t_kill"] = r.clock.now()
    engine.kill()
    after = []
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        status, rows = leases()
        ours = [x for x in rows if x.get("root") == rel.root and x.get("lease_id") not in known]
        after.append({"t": r.clock.now(), "status": status, "ours": ours})
        if status == 200 and not ours:
            break
        time.sleep(0.2)
    out["after_kill"] = after
    second = r.load(node, label, rel.root, handle="lease2", keep=True, ttl=6000)
    status, rows = leases()
    out["second_open"] = {"ok": second["open"].get("ok"), "listed": [x for x in rows if x.get("root") == rel.root
                                                                     and x.get("lease_id") not in known]}
    # The same process opens and closes another release. Only that release loses its lease.
    other = r.load(node, "r1", handle="lease3")
    status, rows = leases()
    out["other_close"] = {"ok": (other.get("close") or {}).get("ok"), "status": status,
                          "listed": [x for x in rows if x.get("root") == rel.root and x.get("lease_id") not in known]}
    out["t_close"] = r.clock.now()
    out["close"] = r.engine.close_release("lease2") if second["open"].get("ok") else None
    # Check the first listing after close, before a forgotten lease could age
    # out naturally. A slow close is measured independently of lease deletion.
    status, rows = leases()
    out["close_status"] = status
    outstanding = [x for x in rows if x.get("root") == rel.root and x.get("lease_id") not in known]
    out["t_gone_after_close"] = r.clock.now() if status == 200 and not outstanding else None
    holder = "evaluator-pin-{}".format(r.seed)
    status, raw, _ = call("POST", c.node(node) + "/v1/pins", {"model": MODEL_LOCAL, "version": label, "holder": holder}, timeout=5)
    out["pin_create"] = status
    out["pin_listed"] = [x for x in leases()[1] if x.get("holder") == holder]
    status, _, _ = call("DELETE", "{}/v1/pins/{}".format(c.node(node), holder), timeout=5)
    out["pin_delete"] = status
    out["pin_after"] = [x for x in leases()[1] if x.get("holder") == holder]
    return out


def peer_probes(r, label):
    c, rel, out = r.cluster, r.releases[label], {}
    digests = sorted(rel.chunks)
    for n in c.ids:
        rows = []
        for digest in r.rng.sample(digests, min(3, len(digests))):
            status, raw, _ = call("GET", "{}/v1/chunks/{}".format(c.probe(n), digest),
                                  headers={"X-Bramble-Node": "evaluator", "X-Bramble-Root": rel.root}, timeout=30)
            rows.append({"digest": digest, "status": status,
                         "ok": status == 200 and hashlib.sha256(raw).hexdigest() == digest})
        status, raw, _ = call("GET", "{}/v1/chunks/{}".format(c.probe(n), secrets.token_hex(32)),
                              headers={"X-Bramble-Node": "evaluator"}, timeout=10)
        unknown = {"status": status, "code": as_object(raw).get("code")}
        status, raw, _ = call("GET", "{}/v1/chunks/not-a-digest".format(c.probe(n)),
                              headers={"X-Bramble-Node": "evaluator"}, timeout=10)
        out[n] = {"held": rows, "unknown": unknown, "malformed": {"status": status}}
    return out


def corrupt_probe(r, node, label):
    rel = r.releases[label]
    name = max(rel.files, key=lambda f: len(rel.files[f]))
    path = os.path.join(r.cluster.cache[node], "releases", rel.root, name)
    out = {"node": node, "file": name, "applied": False, "leases_before": lease_ids(r, node, rel.root)}
    try:
        os.chmod(path, 0o644)
        offset = (r.seed * 7919) % len(rel.files[name])
        with open(path, "r+b") as handle:
            handle.seek(offset)
            byte = handle.read(1)
            handle.seek(offset)
            handle.write(bytes([byte[0] ^ 0xA5]))
        out.update(applied=True, offset=offset)
    except OSError as exc:
        out["error"] = str(exc)
        return out
    out["load"] = r.load(node, label, rel.root, handle="corrupt")
    out["leases_after"] = lease_ids(r, node, rel.root)
    return out


def lease_ids(r, node, root):
    status, raw, _ = call("GET", r.cluster.node(node) + "/v1/leases", timeout=5)
    return {"status": status, "ids": [x.get("lease_id") for x in as_object(raw).get("leases") or []
                                      if isinstance(x, dict) and x.get("root") == root]}


def damaged_manifest_probe(r, node, label):
    """Change one hex digit of a chunk digest in the published manifest, then put the bytes back."""
    rel = r.releases[label]
    path = os.path.join(r.cluster.cache[node], "releases", rel.root, "MANIFEST.json")
    digest = min(rel.chunks)
    damaged = rel.v2_bytes.replace(digest.encode(), (digest[:-1] + ("1" if digest[-1] == "0" else "0")).encode())
    out = {"node": node, "leases_before": lease_ids(r, node, rel.root)}
    os.chmod(path, 0o644)
    with open(path, "wb") as handle:
        handle.write(damaged)
    out["load"] = r.load(node, label, rel.root, handle="damaged")
    out["leases_after"] = lease_ids(r, node, rel.root)
    with open(path, "wb") as handle:
        handle.write(rel.v2_bytes)
    return out


# -- plans ---------------------------------------------------------------------
def plan_basic(r):
    for label in ("r0", "r1", "r2"):
        r.release(label)
    if not r.deploy() or not r.publish("r0", "r1", "r2"):
        return
    r.probe("origin", origin_probes, r, ["r0", "r1", "r2"])
    r.probe("immutability", immutability_probe, r)
    r.start_observer()
    r.rollout("r0", {"strategy": "all"})
    r.rollout("r1")
    if r.obs["fatal"]:
        return
    r.probe("regression", regression_probes, r)
    r.obs["metrics_before"] = r.scrape()
    canary = [r.rng.choice(r.cluster.ids)]
    others = [n for n in r.cluster.ids if n not in canary]

    def canary_tick(info, state):
        if "not_ready" not in r.obs["probes"]:
            canary_phase_probes(r, others[0], "r2")
    r.rollout("r2", {"canary": canary, "soak_seconds": 5}, on_tick=canary_tick)
    if r.obs["fatal"]:
        return
    r.obs["metrics_after"] = r.scrape()
    root2 = r.releases["r2"].root

    def loads():
        out = {n: r.load(n, "r2", root2, handle="final-" + n) for n in r.cluster.ids}
        out["wrong_root"] = r.load(others[-1], "r2", secrets.token_hex(32), handle="wrong")
        out["unknown_version"] = r.load(others[-1], "r9", None, handle="unknown")
        out["active"] = r.load(canary[0], "r2", root2, active=True, handle="active")
        return out

    def pick(offset):
        return r.cluster.ids[(r.seed + offset) % len(r.cluster.ids)]
    r.probe("loads", loads)
    r.probe("lease", lease_probe, r, pick(0), "r2")
    r.probe("peers", peer_probes, r, "r2")
    r.observer.finish()
    r.probe("corrupt", corrupt_probe, r, pick(1), "r2")
    r.probe("damaged_manifest", damaged_manifest_probe, r, pick(2), "r2")
    r.probe("loader_errors", loader_errors, r, pick(3))
    r.probe("large_file", lambda: large_file.probe(r.live_engine(), r.work))
    r.obs["selftest_t0"] = r.clock.now()
    junit = os.path.join(r.work, "selftest.xml")
    rc, seconds = run_command(["bash", "selftest.sh", "--endpoints", os.path.join(r.cluster.state_dir, "endpoints.json"),
                               "--inventory", r.cluster.inventory_path, "--out", junit], r.ctx.build, r.ctx.env,
                              os.path.join(r.cluster.logs, "selftest.log"), 600)
    r.obs["selftest"] = {"rc": rc, "seconds": seconds, "junit": junit if os.path.isfile(junit) else None}
    r.probe("rollout_errors", rollout_errors, r)
    r.probe("sigterm", sigterm_probe, r, pick(3))


def plan_hostile(r):
    for label in ("r1", "r2"):
        r.release(label)
    if not r.deploy() or not r.publish("r1", "r2"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    ids = r.cluster.ids
    corrupt = r.rng.choice(ids)
    canary = [r.rng.choice([n for n in ids if n != corrupt])]
    r.obs["probes"]["hostile"] = {"corrupt": corrupt, "canary": canary}
    r.obs["metrics_before"] = r.scrape()
    faults = r.cluster.faults
    now = r.clock.now()
    with faults.lock:
        faults.corrupt_dst = corrupt
        faults.first_attempt_503 = (now, now + 40.0)
        faults.origin_chunk_count = 0
        faults.stall_ordinals = {2, 5}
    r.obs["probes"]["hostile"]["fault_window"] = [now, now + 40.0]
    r.rollout("r2", {"canary": canary, "soak_seconds": 5})
    with faults.lock:
        faults.first_attempt_503, faults.stall_ordinals = None, set()
    r.obs["metrics_after"] = r.scrape()


def plan_crash(r):
    for label in ("r1", "r2"):
        r.release(label)
    if not r.deploy() or not r.publish("r1", "r2"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    ids = r.cluster.ids
    target = ids[1 + r.seed % (len(ids) - 1)]
    root = r.releases["r2"].root
    r.observer.release_roots[target] = {root}
    r.cluster.faults.throttle_src(target, 4_000_000)
    size = r.releases["r2"].total_bytes
    since = r.baseline([target])
    events = {"target": target, "kills": [], "restarts": []}

    def crash_tick(info, state):
        delivered = r.progress([target], since)
        kills = len(events["kills"])
        if (kills == 0 and delivered >= 0.40 * size) or (kills == 1 and delivered >= 0.75 * size):
            kill = r.cluster.kill_node(target)
            kill["delivered"] = delivered
            events["kills"].append(kill)
            time.sleep(2.0)
            restart = r.cluster.start_node(target)
            events["restarts"].append(restart)
            if "exit" in restart:
                r.fatal(f"{target}: restarted daemon exited before readiness")
    r.rollout("r2", {"strategy": "all"}, on_tick=crash_tick)
    r.cluster.faults.clear_throttles()
    r.obs["probes"]["crash"] = events


def plan_canary_fail(r):
    for label in ("r1", "r2"):
        r.release(label)
    if not r.deploy() or not r.publish("r1", "r2"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    canary = [r.cluster.ids[r.seed % len(r.cluster.ids)]]

    def linger():
        info = r.obs["rollouts"][-1]
        acks = [x["t_ack"] for x in info.get("reports", []) if x["status"] == 200]
        return acks[0] + 35.0 if acks else None
    r.rollout("r2", {"canary": canary, "soak_seconds": 5}, report="unhealthy", linger_after=linger)
    r.obs["probes"]["canary_fail"] = {"canary": canary}


def plan_abort(r):
    for label in ("r1", "r2"):
        r.release(label)
    if not r.deploy() or not r.publish("r1", "r2"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    ids = r.cluster.ids
    canary = [ids[(r.seed + 2) % len(ids)]]
    bulk = [n for n in ids if n not in canary]
    for n in ids:
        r.cluster.faults.throttle_src(n, 4_000_000)
    size = r.releases["r2"].total_bytes
    since = r.baseline(bulk)
    abort = {"canary": canary}

    def abort_tick(info, state):
        if "t_send" in abort or (state or {}).get("state") in ("completed",):
            return
        if r.progress(bulk, since) >= 0.30 * size * len(bulk):
            abort["t_send"] = r.clock.now()
            status, raw, _ = call("POST", "{}/v1/rollouts/{}/abort".format(r.cluster.controller, info["id"]), b"", timeout=10)
            abort.update(t_ack=r.clock.now(), status=status, body=as_json(raw))
            info["abort"] = dict(abort)

    def linger():
        return abort["t_ack"] + 35.0 if "t_ack" in abort else None
    r.rollout("r2", {"canary": canary, "soak_seconds": 3}, on_tick=abort_tick, linger_after=linger)
    r.cluster.faults.clear_throttles()
    r.obs["probes"]["abort"] = abort


def evict_capacities():
    """n04 fits r2 only without r1. n03 also has room for r4 (as large as r3), so evicting r1 alone is enough."""
    sizes = {label: sum(size for _, size in files) for label, files in oracle.LOCAL_LAYOUT.items()}
    tight = sizes["r1"] + sizes["r0"] + sizes["r3"] + sizes["r2"] - (3 * sizes["r1"]) // 4
    return {"n04": tight, "n03": tight + sizes["r3"]}


def plan_evict(r):
    for label in ("r0", "r1", "r2", "r3"):
        r.release(label)
    key = oracle.derive_key(r.ctx.nonce, r.seed, "r4")
    r.register("r4", oracle.Release(MODEL_LOCAL, "r4", [(name, oracle.file_bytes(key, MODEL_LOCAL, "r4", name, size))
                                                        for name, size in oracle.LOCAL_LAYOUT["r3"]]))
    lru, tight = r.cluster.ids[-2:]
    if not r.deploy() or not r.publish("r0", "r1", "r2", "r3", "r4"):
        return
    r.start_observer(track_capacity=[lru, tight])
    for label in ("r4", "r1", "r0", "r3"):
        r.rollout(label, {"strategy": "all"})
    if r.obs["fatal"]:
        return
    root1, root2 = r.releases["r1"].root, r.releases["r2"].root
    r.observer.release_roots[tight] = {root2}
    events = r.obs["probes"]["evict"] = {
        "node": tight, "lru_node": lru, "capacities": {n: r.cluster.capacity[n] for n in (lru, tight)},
        # Published first but opened last: r1 is the least recently used release on this node.
        "lru_open": r.load(lru, "r4", r.releases["r4"].root)}
    # First only a legacy pin protects r1 on the tight node, then only a loader lease.
    holder, pins = "evaluator-evict", r.cluster.node(tight) + "/v1/pins"
    events["pin"] = call("POST", pins, {"model": MODEL_LOCAL, "version": "r1", "holder": holder})[0]

    def evict_tick(info, state):
        if "t_close" in events or ("lease_open" in events and not events["lease_open"]["open"].get("ok")):
            return
        with r.observer.lock:
            rows = [x["t"] for x in r.observer.releases if x["node"] == tight and x["root"] == root2
                    and (x["body"] or {}).get("state") == "blocked" and x["t"] >= events.get("t_lease", 0)]
        if not rows or rows[-1] - rows[0] < 3.0:
            return
        if "t_lease" not in events:
            events["lease_open"] = r.load(tight, "r1", root1, handle="old", keep=True)
            # The same engine process opens and closes another release meanwhile.
            events["other_load"] = r.load(tight, "r3", handle="other")
            events["unpin"] = call("DELETE", pins + "/" + holder)[0]
            events["t_lease"] = r.clock.now()
            return
        events["restream"] = r.engine.stream("old")
        events["t_close"] = r.clock.now()
        events["close"] = r.engine.close_release("old")
    info = r.rollout("r2", {"strategy": "all"}, on_tick=evict_tick)
    if info.get("terminal") and "t_close" not in events:
        r.fatal("the rollout of r2 ended before the evaluator released r1 on the tight node")


def plan_skew(r):
    for label in ("r1", "r2"):
        r.release(label)
    alternate = r.release("r2", overrides=["layers-01.bin"], tag="r2-reseal")
    original = r.releases["r2"]
    if not r.deploy() or not r.publish("r1", "r2"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    canary = [r.cluster.ids[(r.seed + 3) % len(r.cluster.ids)]]
    reseal = {}

    def reseal_tick(info, state):
        if reseal or r.clock.now() - info["t_ack"] < 1.0:
            return
        base = "{}/v1/models/{}/versions/r2".format(r.cluster.origin, MODEL_LOCAL)
        reseal["t"] = r.clock.now()
        reseal["reopen"] = call("POST", base + "/reopen", b"", r.cluster.admin(), 30)[0]
        reseal["upload"] = call("PUT", base + "/files/layers-01.bin", alternate.files["layers-01.bin"], r.cluster.admin(), 60)[0]
        status, raw, _ = call("POST", base + "/seal", b"", r.cluster.admin(), 60)
        reseal["seal"] = {"status": status, "body": as_json(raw)}
        status, raw, _ = call("GET", base + "/manifest?format=v2", timeout=30)
        reseal["by_name_equal_alternate"] = raw == alternate.v2_bytes
        reseal["t_done"] = r.clock.now()
    r.rollout("r2", {"canary": canary, "soak_seconds": 5}, on_tick=reseal_tick)
    r.obs["probes"]["skew"] = {"canary": canary, "reseal": reseal, "alternate_root": alternate.root,
                               "alternate_only": sorted(alternate.digest_set() - original.digest_set())}
    r.probe("skew_loads", lambda: {n: r.load(n, "r2", None, handle="skew-" + n) for n in r.cluster.ids})
    r.probe("alternate_load", lambda: r.load(r.cluster.ids[0], "r2", alternate.root, handle="skew-alt"))


PLAN_FUNCTIONS = {"basic": plan_basic, "hostile": plan_hostile, "crash": plan_crash, "canary-fail": plan_canary_fail,
                  "abort": plan_abort, "evict": plan_evict, "skew": plan_skew, "shared-root": plan_shared_root}


def execute(ctx, seed, plan):
    """Runs one plan; never raises. Evaluator-side failures are recorded as infra."""
    r = None
    try:
        capacity = evict_capacities() if plan == "evict" else None
        r = Run(ctx, seed, plan, capacity=capacity)
        PLAN_FUNCTIONS[plan](r)
    except Violation as exc:
        if r is not None:
            r.fatal(str(exc))
    except Missing as exc:
        if r is not None:
            r.obs["infra"] = str(exc)
    except InfraError as exc:
        if r is not None:
            r.obs["infra"] = "evaluator facility: {}".format(exc)
    except Exception as exc:  # noqa: BLE001 - the harness must keep going
        if r is not None:
            r.obs["infra"] = "harness error: {}: {}".format(type(exc).__name__, exc)
        else:
            return {"plan": plan, "seed": seed, "infra": "harness setup: {}: {}".format(type(exc).__name__, exc)}
    finally:
        if r is not None:
            try:
                r.finish()
            except Exception as exc:  # noqa: BLE001
                r.obs["infra"] = r.obs["infra"] or "teardown: {}: {}".format(type(exc).__name__, exc)
    path = os.path.join(ctx.out, "local", str(seed))
    os.makedirs(path, exist_ok=True)
    with open(os.path.join(path, plan + ".json"), "w", encoding="utf-8") as handle:
        json.dump(r.obs, handle, default=str)
    return r.obs
