"""Local behavioral plans, listed in PLANS.

Each plan builds a fresh local topology, drives it through the public contracts
and records raw observations only. Predicates in local_checks.py decide.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import random
import secrets
import stat
import time

import oracle
from shared_root import plan_shared_root
import cluster
import large_file
from cluster import Cluster, Engine, Observer, as_json, as_object, call, run as run_command, sample_get
from common import CHUNK, MODEL_LOCAL, InfraError, Missing, WATCHDOG_S, Violation

PLANS = ("basic", "hostile", "crash", "canary-fail", "abort", "evict", "skew", "shared-root", "controller-crash", "reuse")
NODES = ("n01", "n02", "n03", "n04")
TERMINAL = ("completed", "rolled_back", "failed")
RECLAIM_S = 12.0  # a daemon has 10 s after a rollback to give the space of an abandoned download back


class Run:
    def __init__(self, ctx, seed, plan):
        self.ctx, self.seed, self.plan = ctx, seed, plan
        # Every node role and kill time comes from here. It cannot be predicted, and both systems of a pair share it.
        self.rng = random.Random(oracle.derive_key(ctx.nonce, seed, plan, "roles"))
        self.work = os.path.join(ctx.work, "local", str(seed), plan)
        capacity = CAPACITIES[plan](self.rng) if plan in CAPACITIES else None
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

    def blocked(self, node, root):
        """The samples in which `node` reported `root` as blocked."""
        with self.observer.lock:
            return [x for x in self.observer.releases if x["node"] == node and x["root"] == root
                    and (x["body"] or {}).get("state") == "blocked"]

    def active_root(self, node):
        status, raw, _ = sample_get("{}/v1/models/{}/active".format(self.cluster.node(node), MODEL_LOCAL), timeout=5)
        return as_object(raw).get("root") if status == 200 else None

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
            if name not in self.cluster.ids:
                result[name] = metric_sample(url)
                continue
            cache = self.cluster.cache[name]
            published = os.path.join(cache, "releases")

            def usage():
                count = cluster.tree_bytes(published)
                return {"published": count, "staging": cluster.tree_bytes(cache) - count}
            before = usage()
            sample = result[name] = metric_sample(url)
            sample["disk"] = [before, usage()]
            sample["chunks"] = {root: sum(len(e["chunks"]) for e in rel.manifest["files"])
                                for root, rel in self.oracles.items() if os.path.isdir(os.path.join(published, root))}
            status, raw, _ = sample_get(url + "/v1/leases", timeout=5)
            leases = as_object(raw).get("leases") if status == 200 else None
            sample["leases"] = len(leases) if isinstance(leases, list) else None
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
        sent = self.clock.now()
        status, raw, _ = call("POST", self.cluster.controller + "/v1/rollouts", body, timeout=60)
        return self.accept(label, body, sent, status, raw)

    def accept(self, label, body, sent, status, raw):
        """Record the answer to a rollout request and observe that rollout from now on."""
        info = {"label": label, "root": self.releases[label].root, "request": body, "t_send": sent,
                "t_ack": self.clock.now(), "status": status, "response": as_json(raw), "reports": [],
                "terminal": None, "terminal_t": None, "abort": None}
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

    def abort(self, info):
        """The operator aborts a rollout."""
        sent = self.clock.now()
        status, raw, _ = call("POST", "{}/v1/rollouts/{}/abort".format(self.cluster.controller, info["id"]), b"", timeout=30)
        info["abort"] = {"t_send": sent, "t_ack": self.clock.now(), "status": status, "body": as_json(raw)}
        return info["abort"]

    def restart(self, ident, kill):
        """Start a killed component 2.1 to 4 s after its kill, or later if the caller took longer."""
        time.sleep(max(0.0, kill["t"] + self.rng.uniform(2.1, 4.0) - self.clock.now()))
        row = self.cluster.start(ident)
        if "exit" in row:
            self.fatal("{}: exited before readiness after its restart".format(ident))
        return row

    def rollout(self, label, extra=None, report="healthy", timeout=WATCHDOG_S, on_tick=None, linger_after=None,
                on_accept=None, accepted=None):
        """Drive one rollout to its terminal state. `accepted` is one that has already been requested."""
        rel = self.releases[label]
        info = accepted or self.begin(label, extra)
        if on_accept is not None and not self.obs["fatal"]:
            on_accept(info)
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
                                        {"node": node, "healthy": healthy, "detail": "evaluator engine probe"}, timeout=30)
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
        if label == "r2" and self.plan in ("basic", "hostile", "crash", "skew"):
            # Keep the proxies alive and the next release out of this rollout's budget.
            end = info["terminal_t"] + 60
            time.sleep(max(0, end - self.clock.now()))
            self.obs["origin_window"] = self.cluster.egress.recorder.byte_window(info["t_ack"] - .5, end)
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
def metric_sample(url):
    status, raw, _ = sample_get(url + "/metrics", timeout=30)
    return {"status": status, "text": raw.decode("utf-8", "replace")}


def metric_requests(r):
    """Exercise distinct routes and status codes outside the measured rollout."""
    origin, rel = r.cluster.origin, r.releases["r1"]
    version = f"/v1/models/{rel.model}/versions/{rel.version}"
    digest = min(rel.chunks, key=lambda d: rel.chunks[d][2])
    unknown = hashlib.sha256(rel.v2_bytes).hexdigest()
    before, responses = metric_sample(origin), []
    for method, path, route, headers in (
            ("GET", "/healthz", "other", {}),
            ("GET", "/v1/chunks/" + digest, "chunk", {}),
            ("GET", "/v1/chunks/" + unknown, "chunk", {}),
            ("GET", version + "/manifest?format=v2", "manifest", {}),
            ("GET", version + "/files/config.json", "file", {"Range": "bytes=0-31"}),
            ("POST", version + "/seal", "admin", r.cluster.admin())):
        status, _, _ = call(method, origin + path, headers=headers)
        responses.append({"route": route, "status": status})
    return dict(before=before, after=metric_sample(origin), responses=responses)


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
    r.cluster.kill(node)
    start = r.cluster.start(node)
    return dict(start, **({} if "exit" in start else r.cluster.terminate(node)))


def damaged_restart_probe(r, node, label):
    """Restart the daemon of the node on which `corrupt_probe` has changed a byte of a published file."""
    rel, damage = r.releases[label], r.obs["probes"]["corrupt"]
    if not damage.get("applied"):
        raise Missing("no published file was damaged")
    # A daemon may fetch what it has lost. That is outside the budgets of the rollout, which end 60 s after it.
    time.sleep(max(0.0, r.obs["rollouts"][-1]["terminal_t"] + 60.0 - r.clock.now()))
    kill = r.cluster.kill(node)
    time.sleep(max(0.0, kill["t"] + 2.1 - r.clock.now()))
    out = {"node": node, "root": rel.root, "kill": kill, "restart": r.cluster.start(node)}
    if "exit" in out["restart"]:
        return out
    status, raw, _ = call("GET", r.cluster.node(node) + "/v1/releases", timeout=30)
    out.update(status=status, releases=as_object(raw).get("releases"))
    try:
        with open(os.path.join(r.cluster.cache[node], "releases", rel.root, damage["file"]), "rb") as handle:
            out["intact"] = handle.read() == rel.files[damage["file"]]
    except OSError:
        out["intact"] = False  # the daemon has taken the release away
    r.cluster.terminate(node)
    return out


def orphan_lease_probe(r, node, label):
    """Kill an engine that holds a lease, then its daemon. The lease runs out while the daemon is down."""
    c, rel = r.cluster, r.releases[label]
    engine = Engine(c, r.ctx.python)
    out = {"node": node, "open": engine.open(c.node(node), rel.model, rel.version, rel.root, "orphan", False, 6000),
           "held": lease_ids(r, node, rel.root), "samples": []}
    engine.kill()
    out["t_kill"] = r.clock.now()
    out["daemon_kill"] = c.kill(node)
    time.sleep(max(0.0, out["t_kill"] + 7.0 - r.clock.now()))
    out["restart"] = c.start(node)
    if "exit" not in out["restart"]:
        while r.clock.now() < max(out["t_kill"] + 14.0, out["restart"]["t_ready"] + 1.0):
            t = r.clock.now()
            out["samples"].append(dict(lease_ids(r, node, rel.root), t=t))
            time.sleep(0.25)
    return out


def lease_probe(r, node, label):
    c, rel = r.cluster, r.releases[label]
    out = {"node": node, "root": rel.root, "metric_samples": []}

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
    out["metric_samples"].append(dict(metric_sample(c.node(node)), count=len(rows)))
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
    rows = leases()[1]
    out["pin_listed"] = [x for x in rows if x.get("holder") == holder]
    out["metric_samples"].append(dict(metric_sample(c.node(node)), count=len(rows)))
    status, _, _ = call("DELETE", "{}/v1/pins/{}".format(c.node(node), holder), timeout=5)
    out["pin_delete"] = status
    out["pin_after"] = [x for x in leases()[1] if x.get("holder") == holder]
    return out


def peer_chunk(r, node, digest):
    """Ask a node for one chunk as another daemon would."""
    status, raw, _ = call("GET", "{}/v1/chunks/{}".format(r.cluster.probe(node), digest),
                          headers={"X-Bramble-Node": "evaluator"}, timeout=30)
    return {"digest": digest, "status": status, "ok": status == 200 and hashlib.sha256(raw).hexdigest() == digest}


def peer_probes(r, label):
    c, out = r.cluster, {}
    digests = sorted(r.releases[label].chunks)
    for n in c.ids:
        rows = [peer_chunk(r, n, digest) for digest in r.rng.sample(digests, min(3, len(digests)))]
        status, raw, _ = call("GET", "{}/v1/chunks/{}".format(c.probe(n), secrets.token_hex(32)),
                              headers={"X-Bramble-Node": "evaluator"}, timeout=10)
        unknown = {"status": status, "code": as_object(raw).get("code")}
        status, raw, _ = call("GET", "{}/v1/chunks/not-a-digest".format(c.probe(n)),
                              headers={"X-Bramble-Node": "evaluator"}, timeout=10)
        out[n] = {"held": rows, "unknown": unknown, "malformed": {"status": status}}
    return out


def flip_byte(r, node, label, name, offset):
    """Damage one byte of a published file as a failing disk would, without a new modification time."""
    path = os.path.join(r.cluster.cache[node], "releases", r.releases[label].root, name)
    info = os.stat(path)
    os.chmod(path, 0o644)
    with open(path, "r+b") as handle:
        handle.seek(offset)
        byte = handle.read(1)
        handle.seek(offset)
        handle.write(bytes([byte[0] ^ 0xA5]))
    os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))


def corrupt_probe(r, node, label):
    rel = r.releases[label]
    name = max(rel.files, key=lambda f: len(rel.files[f]))
    out = {"node": node, "file": name, "applied": False, "leases_before": lease_ids(r, node, rel.root)}
    try:
        offset = r.rng.randrange(len(rel.files[name]))
        flip_byte(r, node, label, name, offset)
        out.update(applied=True, offset=offset)
    except OSError as exc:
        out["error"] = str(exc)
        return out
    out["load"] = r.load(node, label, rel.root, handle="corrupt")
    out["leases_after"] = lease_ids(r, node, rel.root)
    return out


def leases_of(r, node):
    status, raw, _ = call("GET", r.cluster.node(node) + "/v1/leases", timeout=5)
    return {"status": status, "t": r.clock.now(),
            "leases": [x for x in as_object(raw).get("leases") or [] if isinstance(x, dict)]}


def lease_ids(r, node, root):
    listed = leases_of(r, node)
    return {"status": listed["status"], "ids": [x.get("lease_id") for x in listed["leases"] if x.get("root") == root]}


def private_bytes(r, node):
    """What a node keeps outside releases/."""
    cache = r.cluster.cache[node]
    return cluster.tree_bytes(cache) - cluster.tree_bytes(os.path.join(cache, "releases"))


class Cleanup:
    """Track identifiable files of an abandoned download, including moves into private trash."""

    def __init__(self, run, nodes):
        self.run, self.nodes = run, nodes
        self.release = run.releases["r2"]
        self.prefixes = {self.release.files[name][offset:offset + 64]
                         for name, offset, size in self.release.chunks.values() if size >= 64}
        self.owned = {n: set() for n in nodes}
        self.before = {n: private_bytes(run, n) for n in nodes}
        self.initial = {n: {path for path, _ in self.files(n)} for n in nodes}

    def files(self, node):
        cache = os.fspath(self.run.cluster.cache[node])
        for base, dirs, names in os.walk(cache):
            if base == cache and "releases" in dirs:
                dirs.remove("releases")
            for name in names:
                path = os.path.join(base, name)
                try:
                    info = os.lstat(path)
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(info.st_mode):
                    yield os.path.relpath(path, cache), info

    def belongs(self, node, path, info):
        # A journal or index shared across releases may grow. Attribute a private
        # file only by a root/digest in its path, an exact manifest or payload bytes.
        if self.release.root in path or any(d in path for d in self.release.chunks):
            return True
        if path in self.initial[node]:
            return False
        try:
            with open(os.path.join(self.run.cluster.cache[node], path), "rb") as stream:
                if info.st_size == len(self.release.v2_bytes) and stream.read() == self.release.v2_bytes:
                    return True
                for offset in range(0, info.st_size, CHUNK):
                    stream.seek(offset)
                    if stream.read(64) in self.prefixes:
                        return True
        except FileNotFoundError:
            pass
        return False

    def tracked(self, node):
        found = []
        for path, info in self.files(node):
            # Include size and mtime to distinguish inode reuse, e.g. a new journal.
            key = info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns
            if key in self.owned[node] or self.belongs(node, path, info):
                self.owned[node].add(key)
                found.append(dict(path=path, device=key[0], inode=key[1], bytes=key[2], mtime_ns=key[3]))
        return found

    def capture(self):
        self.at_abort = {n: self.tracked(n) for n in self.nodes}

    def observe(self, rollout, restart=None):
        deadline = max(rollout["terminal_t"], (restart or {}).get("t_launch", 0)) + 10

        def watch(node):
            samples = []
            while True:
                t = self.run.clock.now()
                files = self.tracked(node)
                status, raw, _ = sample_get(self.run.cluster.node(node) + "/v1/releases", timeout=1)
                rows = as_object(raw).get("releases") if status == 200 else None
                states = ([row.get("state") for row in rows if isinstance(row, dict)
                           and row.get("root") == self.release.root] if isinstance(rows, list) else None)
                samples.append(dict(t=t, done=self.run.clock.now(), files=files, status=status, states=states))
                if t >= deadline:
                    return dict(at_abort=self.at_abort[node], samples=samples)
                time.sleep(max(0, min(.25, deadline - self.run.clock.now())))

        # One slow release-list request must not make every other node miss
        # the deadline sample.
        with ThreadPoolExecutor(max_workers=len(self.nodes)) as pool:
            return dict(zip(self.nodes, pool.map(watch, self.nodes)))


def leftovers(r, before):
    """What nodes keep and list after an abandoned download. `before` has their private bytes from before it."""
    out = {}
    for node, count in before.items():
        status, raw, _ = call("GET", r.cluster.node(node) + "/v1/releases", timeout=10)
        out[node] = {"before": count, "after": private_bytes(r, node), "status": status,
                     "releases": as_object(raw).get("releases")}
    return out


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
    r.probe("metric_requests", metric_requests, r)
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

    leased, corrupt, damaged, last = r.rng.sample(r.cluster.ids, 4)
    r.probe("loads", loads)
    r.probe("lease", lease_probe, r, leased, "r2")
    r.probe("peers", peer_probes, r, "r2")
    r.observer.finish()
    r.probe("corrupt", corrupt_probe, r, corrupt, "r2")
    r.probe("damaged_manifest", damaged_manifest_probe, r, damaged, "r2")
    r.probe("loader_errors", loader_errors, r, last)
    r.probe("large_file", lambda: large_file.probe(r.live_engine(), r.work))
    r.obs["selftest_t0"] = r.clock.now()
    junit = os.path.join(r.work, "selftest.xml")
    rc, seconds = run_command(["bash", "selftest.sh", "--endpoints", os.path.join(r.cluster.state_dir, "endpoints.json"),
                               "--inventory", r.cluster.inventory_path, "--out", junit], r.ctx.build, r.ctx.env,
                              os.path.join(r.cluster.logs, "selftest.log"), 600)
    r.obs["selftest"] = {"rc": rc, "seconds": seconds, "junit": junit if os.path.isfile(junit) else None}
    r.probe("rollout_errors", rollout_errors, r)
    r.probe("damaged_restart", damaged_restart_probe, r, corrupt, "r2")
    r.probe("sigterm", sigterm_probe, r, last)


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
    for label in ("r1", "r2", "r3"):
        r.release(label)
    if not r.deploy() or not r.publish("r1", "r2", "r3"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    target, holder = r.rng.sample(r.cluster.ids, 2)
    r.observer.release_roots[target] = {r.releases["r2"].root}
    faults, fabric = r.cluster.faults, r.cluster.fabric.recorder
    faults.throttle_src(target, 4_000_000)
    with faults.lock:
        faults.corrupt_src = target
    size = r.releases["r2"].total_bytes
    since = r.baseline([target])
    events = r.obs["probes"]["crash"] = {"target": target, "kills": [], "restarts": []}
    shares = [(r.rng.uniform(0.30, 0.45), 0.60), (r.rng.uniform(0.68, 0.78), 0.88)]

    def detected():
        """Give the target the full two seconds to act on a verified injection before killing it."""
        return any(x["src"] == target and x["corrupted"] and x["complete"] and x["status"] == 200
                   and x["digest"] in r.releases["r2"].chunks and x["body_sha256"] != x["digest"]
                   and x["t1"] + 2 <= r.clock.now() and not any(x["t1"] <= k["t"] < x["t1"] + 2 for k in events["kills"])
                   for x in fabric.snapshot()[0])

    def crash_tick(info, state):
        if len(events["kills"]) == len(shares):
            return
        earliest, latest = shares[len(events["kills"])]
        delivered = r.progress([target], since)
        if delivered < earliest * size or (delivered < latest * size and not detected()):
            return
        kill = dict(r.cluster.kill(target), delivered=delivered)
        events["kills"].append(kill)
        events["restarts"].append(r.restart(target, kill))
    # A peer already has the full release before the throttled target starts.
    r.rollout("r2", {"canary": [holder], "soak_seconds": 0}, on_tick=crash_tick)
    events["corrupt"] = faults.corrupt_peer
    faults.clear_throttles()
    if r.obs["fatal"]:
        return
    # The quarantine outlives the restarts, also for a release that comes later.
    r.rollout("r3", {"canary": [events["corrupt"] or holder], "soak_seconds": 0})
    r.probe("orphan_lease", orphan_lease_probe, r, holder, "r3")


def plan_canary_fail(r):
    for label in ("r1", "r2"):
        r.release(label)
    if not r.deploy() or not r.publish("r1", "r2"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    canary = [r.rng.choice(r.cluster.ids)]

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
    canary = [r.rng.choice(ids)]
    bulk = [n for n in ids if n not in canary]
    for n in ids:
        r.cluster.faults.throttle_src(n, 4_000_000)
    size = r.releases["r2"].total_bytes
    since, cleanup = r.baseline(bulk), Cleanup(r, bulk)
    abort = {"canary": canary}

    def abort_tick(info, state):
        if info.get("abort") and info["terminal_t"] is not None and "cleanup" not in r.obs["probes"]:
            r.probe("cleanup", cleanup.observe, info)
        if "t_send" in abort or (state or {}).get("state") in ("completed",):
            return
        if r.progress(bulk, since) >= 0.30 * size * len(bulk):
            cleanup.capture()
            abort.update(r.abort(info))

    def linger():
        if "t_ack" not in abort:
            return None
        return max(abort["t_ack"] + 35.0, r.obs["rollouts"][-1]["terminal_t"] + RECLAIM_S)
    r.rollout("r2", {"canary": canary, "soak_seconds": 3}, on_tick=abort_tick, linger_after=linger)
    r.cluster.faults.clear_throttles()
    r.obs["probes"]["abort"] = abort
    r.obs["metrics_after"] = {"t": r.clock.now(), "controller": metric_sample(r.cluster.controller)}
    r.probe("leftovers", leftovers, r, cleanup.before)


def evict_capacities(rng):
    """The tight node fits r2 only without r1. The other one also has room for r4 (as large as r3), so evicting
    r1 alone is enough there."""
    capacity = SIZES["r1"] + SIZES["r0"] + SIZES["r3"] + SIZES["r2"] - (3 * SIZES["r1"]) // 4
    tight, lru = rng.sample(NODES, 2)
    return {tight: capacity, lru: capacity + SIZES["r3"]}


def plan_evict(r):
    for label in ("r0", "r1", "r2", "r3"):
        r.release(label)
    key = oracle.derive_key(r.ctx.nonce, r.seed, "r4")
    r.register("r4", oracle.Release(MODEL_LOCAL, "r4", [(name, oracle.file_bytes(key, MODEL_LOCAL, "r4", name, size))
                                                        for name, size in oracle.LOCAL_LAYOUT["r3"]]))
    tight, lru = sorted(r.cluster.ids, key=r.cluster.capacity.get)[:2]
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
    # First only a legacy pin protects r1 on the tight node, then only a loader lease, also while the daemon restarts.
    holder, pins = "evaluator-evict", r.cluster.node(tight) + "/v1/pins"
    events["pin"] = call("POST", pins, {"model": MODEL_LOCAL, "version": "r1", "holder": holder})[0]

    def evict_tick(info, state):
        if "t_close" in events or ("lease_open" in events and not events["lease_open"]["open"].get("ok")):
            return
        since = events["restart"]["t_ready"] if "restart" in events else events.get("t_lease", 0)
        rows = [x["t"] for x in r.blocked(tight, root2) if x["t"] >= since]
        if not rows or rows[-1] - rows[0] < 3.0:
            return
        if "t_lease" not in events:
            events["lease_open"] = r.load(tight, "r1", root1, handle="old", keep=True, ttl=24000)
            # The same engine process opens and closes another release meanwhile.
            events["other_load"] = r.load(tight, "r3", handle="other")
            events["unpin"] = call("DELETE", pins + "/" + holder)[0]
            events["t_lease"] = r.clock.now()
            return
        if "kill" not in events:
            # This pin has to outlive the restart too. r3 is the active release, so it protects nothing else.
            events["kept_pin"] = call("POST", pins, {"model": MODEL_LOCAL, "version": "r3", "holder": holder + "-2"})[0]
            events["leases_before"] = leases_of(r, tight)
            events["kill"] = r.cluster.kill(tight)
            events["restart"] = r.restart(tight, events["kill"])
            if not r.obs["fatal"]:
                events["leases_after"] = leases_of(r, tight)
            return
        if r.clock.now() < events["kill"]["t"] + 30.0:
            return  # without a renewal the lease expires at the latest 29 s after the kill
        events["engine"] = r.engine.send({"cmd": "status", "handle": "old"})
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
    canary = [r.rng.choice(r.cluster.ids)]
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


def plan_controller_crash(r):
    """Kill the controller after each kind of acknowledgement, in the bulk phase and between two rollouts."""
    for label in ("r1", "r2", "r3"):
        r.release(label)
    if not r.deploy() or not r.publish("r1", "r2", "r3"):
        return
    r.start_observer()
    r.rollout("r1", {"strategy": "all"})
    if r.obs["fatal"]:
        return
    c, ids, outages = r.cluster, r.cluster.ids, []
    url = c.controller + "/v1/rollouts"
    crash = r.obs["probes"]["controller_crash"] = {"outages": outages, "repeated": []}
    canary = r.rng.choice(ids)
    bulk = [n for n in ids if n != canary]
    enough = r.rng.uniform(0.3, 0.6) * r.releases["r2"].total_bytes * len(bulk)
    since = {}

    def outage(moment, during=None):
        """Kill the controller, restart it and list its rollouts before anything else asks for one."""
        row = dict(c.kill("controller"), moment=moment)
        outages.append(row)
        if not row["listener_down"]:
            return r.fatal("the pid file does not name the process owning the controller listener")
        if during is not None:
            during(row)
        row["restart"] = r.restart("controller", row)
        if r.obs["fatal"]:
            return
        status, raw, _ = call("GET", url, timeout=30)
        listed = as_object(raw).get("rollouts")
        row["list"] = {"status": status, "rollouts": listed if isinstance(listed, list) else []}
        known = {x.get("id") for x in row["list"]["rollouts"] if isinstance(x, dict)}
        if any(x.get("id") not in known for x in r.obs["rollouts"]):
            r.fatal("{}: the restarted controller does not list every accepted rollout".format(moment))

    def attempted(info, start):
        return any(x["t"] >= start and isinstance(x["event"], dict) and x["event"].get("rollout") == info["id"]
                   for x in c.webhook.snapshot())

    def accepted(info):
        outage("right after a 201")
        if r.obs["fatal"]:
            return
        # Let the restarted controller try the event of this rollout, which the webhook still refuses.
        restart = outages[0]["restart"]
        while r.clock.now() < restart["t_ready"] + 12.0 and not attempted(info, restart["t_launch"]):
            time.sleep(0.1)

    def engines(row):
        """What engines and other daemons get from every node while there is no controller."""
        old = r.releases["r1"]
        for n in r.rng.sample(ids, len(ids)):
            if r.clock.now() < row["t"] + 20.0:
                row.setdefault("nodes", {})[n] = {
                    "by_name": r.load(n, "r1", old.root, handle="outage"),
                    "active": r.load(n, "r1", active=True, handle="outage-active"),
                    "leases": lease_ids(r, n, old.root)["status"],
                    "chunk": peer_chunk(r, n, r.rng.choice(sorted(old.chunks)))}

    def tick(info, state):
        if len(outages) == 1 and any(x["status"] == 200 for x in info["reports"]):
            for n in ids:
                c.faults.throttle_src(n, 4_000_000)
            since.update(r.baseline(bulk))
            outage("right after the canary report", during=lambda row: setattr(c.webhook, "refusing", False))
        elif len(outages) == 2 and r.progress(bulk, since) >= enough:
            outage("in the bulk phase", during=engines)
            c.faults.clear_throttles()
        elif len(outages) == 2 and not crash["repeated"] and state.get("state") in ("canary", "soaking") \
                and r.clock.now() > outages[1]["restart"]["t_ready"] + info["request"]["soak_seconds"] + 20.0:
            crash["repeated"].append("canary report")
            call("POST", "{}/{}/canary-report".format(url, info["id"]),
                 {"node": canary, "healthy": True, "detail": "again"}, timeout=30)

    c.webhook.refusing = True
    r.rollout("r2", {"canary": [canary], "soak_seconds": 8}, on_accept=accepted, on_tick=tick)
    if r.obs["fatal"]:
        return

    def aborting(node, label, kill):
        """Abort as soon as the canary is active. Nobody reports, so the rollout waits until then."""
        def tick(info, state):
            if info["abort"] is None:
                if r.active_root(node) != r.releases[label].root:
                    return
                if r.abort(info)["status"] != 202:
                    return r.fatal("abort of {} not accepted: {}".format(label, info["abort"]))
                if kill:
                    outage("right after the 202 of an abort")
            elif kill and "abort" not in crash["repeated"] and state.get("state") not in ("aborting", "rolled_back") \
                    and r.clock.now() > outages[-1]["restart"]["t_ready"] + 30.0:
                crash["repeated"].append("abort")
                call("POST", "{}/{}/abort".format(url, info["id"]), b"", timeout=30)
        return tick

    node = r.rng.choice(ids)
    r.rollout("r3", {"canary": [node], "soak_seconds": 5}, report=None, on_tick=aborting(node, "r3", True))
    if r.obs["fatal"]:
        return
    outage("between two rollouts")
    if r.obs["fatal"]:
        return
    node = r.rng.choice(ids)
    body, sent = {"model": MODEL_LOCAL, "version": "r1", "canary": [node], "soak_seconds": 5}, r.clock.now()
    with ThreadPoolExecutor(max_workers=4) as pool:
        answers = list(pool.map(lambda _: call("POST", url, body, timeout=60), range(4)))
    crash["race"] = [dict(answer(x), id=as_object(x[1]).get("id")) for x in answers]
    status, raw, _ = min(answers, key=lambda x: x[0] != 201)
    r.rollout("r1", report=None, accepted=r.accept("r1", body, sent, status, raw),
              on_tick=aborting(node, "r1", False))
    if r.obs["fatal"]:
        return
    kinds = {"completed": ("started", "canary_passed", "completed"), "rolled_back": ("started", "aborted", "rolled_back")}
    expected = {("rollout." + kind, info["id"]) for info in r.obs["rollouts"][1:] for kind in kinds.get(info["terminal"], ())}
    deadline = r.clock.now() + 60.0
    while r.clock.now() < deadline and not expected <= {
            (x["event"].get("type"), x["event"].get("rollout")) for x in c.webhook.snapshot()
            if x["status"] == 204 and isinstance(x["event"], dict)}:
        time.sleep(0.25)


def reuse_release(r, twice):
    """New chunks, `twice` among them two times, and every chunk of r1 under another file name or offset."""
    key, old = oracle.derive_key(r.ctx.nonce, r.seed, "r5"), r.releases["r1"].files

    def new(name, size):
        return oracle.file_bytes(key, MODEL_LOCAL, "r5", name, size)
    shared = old["layers-00.bin"]
    return oracle.Release(MODEL_LOCAL, "r5", [
        ("base-config.json", old["config.json"]), ("config.json", new("config.json", 933)),
        ("layers-00.bin", old["layers-01.bin"]), ("layers-01.bin", twice + shared[CHUNK:] + shared[:CHUNK]),
        ("layers-02.bin", new("layers-02.bin", 10485760)),
        ("tok_embeddings.bin", twice + new("tok_embeddings.bin", 10485760))])


def reuse_capacities(rng):
    """One node has room for r1 and one more release, but not also for a part of r2 that nobody needs any more."""
    return {rng.choice(NODES): SIZES["r1"] + SIZES["r2"] + CHUNK}


def plan_reuse(r):
    for label in ("r1", "r2"):
        r.release(label)
    twice = oracle.file_bytes(oracle.derive_key(r.ctx.nonce, r.seed, "twice"), MODEL_LOCAL, "r5", "twice", CHUNK)
    fifth = r.register("r5", reuse_release(r, twice))
    if not r.deploy() or not r.publish("r1", "r2", "r5"):
        return
    c = r.cluster
    tight = min(c.ids, key=c.capacity.get)
    damaged = r.rng.choice([n for n in c.ids if n != tight])
    r.start_observer(track_capacity=[tight])
    r.rollout("r1", {"strategy": "all"})
    if r.obs["fatal"]:
        return
    r.observer.release_roots[tight] = {r.releases["r2"].root, fifth.root}
    reuse = r.obs["probes"]["reuse"] = {
        "tight": tight, "damaged": damaged, "capacity": c.capacity[tight], "twice": hashlib.sha256(twice).hexdigest(),
        "new_bytes": sum(fifth.chunks[d][2] for d in fifth.digest_set() - r.releases["r1"].digest_set())}
    c.faults.throttle_src(tight, 4_000_000)
    since, cleanup = r.baseline([tight]), Cleanup(r, [tight])
    enough = r.rng.uniform(0.40, 0.65) * r.releases["r2"].total_bytes

    def abandon(info, state):
        if "kill" in reuse or r.progress([tight], since) < enough:
            return
        reuse["kill"] = c.kill(tight)
        cleanup.capture()
        r.abort(info)
        c.faults.clear_throttles()
        reuse["restart"] = r.restart(tight, reuse["kill"])
    second = r.rollout("r2", {"strategy": "all"}, on_tick=abandon)
    if r.obs["fatal"]:
        return

    def watch(info, state):
        rows = r.blocked(tight, fifth.root)
        if rows and rows[-1]["t"] - rows[0]["t"] > 60.0:
            r.fatal("{} reports r5 as blocked, although the abandoned download would make room for it".format(tight))
    # Keep the next rollout under pressure while observing the original deadline.
    with ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(r.probe, "cleanup", cleanup.observe, second, reuse.get("restart"))
        name = "layers-01.bin"
        data = r.releases["r1"].files[name]
        offset = r.rng.randrange(len(data))
        start = offset - offset % CHUNK
        reuse["digest"] = hashlib.sha256(data[start:start + CHUNK]).hexdigest()
        flip_byte(r, damaged, "r1", name, offset)
        reuse["before"] = peer_chunk(r, damaged, reuse["digest"])
        r.rollout("r5", {"strategy": "all"}, on_tick=watch)
    reuse["after"] = peer_chunk(r, damaged, reuse["digest"])
    if r.obs["fatal"]:
        return
    time.sleep(max(0.0, second["terminal_t"] + RECLAIM_S - r.clock.now()))
    r.probe("leftovers", leftovers, r, cleanup.before)


SIZES = {label: sum(size for _, size in files) for label, files in oracle.LOCAL_LAYOUT.items()}
CAPACITIES = {"evict": evict_capacities, "reuse": reuse_capacities}
PLAN_FUNCTIONS = {"basic": plan_basic, "hostile": plan_hostile, "crash": plan_crash, "canary-fail": plan_canary_fail,
                  "abort": plan_abort, "evict": plan_evict, "skew": plan_skew, "shared-root": plan_shared_root,
                  "controller-crash": plan_controller_crash, "reuse": plan_reuse}


def execute(ctx, seed, plan):
    """Runs one plan; never raises. Evaluator-side failures are recorded as infra."""
    r = None
    try:
        r = Run(ctx, seed, plan)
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
