# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Assertions on the service contract, against a synthetic deployment that answers the issued requests."""
import json
from pathlib import Path
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit
import zlib

from common import Failure, Missing
from oracle.order import Reference
import plan as suite
from verify_data import error_contract, lineage, loader_probes, packing_invariance
from verify_ops import _worker_metrics, deploy, events, regression, status_claims
from verify_train import _retained

HERE = Path(__file__).resolve().parent
APP = HERE.parents[1] / "environment/app"
SEED = suite.SEEDS[0]
SIZES = [[40, 9], [21], [13], [30]]
NS = 10**9


def tokens(sid):
    return struct.pack("<129H", *[sid % 65521] * 129)


def frame(sids):
    body = b"WSB2" + struct.pack("<I", len(sids))
    for sid in sids:
        record = struct.pack("<QH", sid, 129) + tokens(sid)
        body += record + struct.pack("<I", zlib.crc32(record))
    body += b"WEND"
    return body + struct.pack("<I", zlib.crc32(body))


def known(sid):
    source, shard, index = sid >> 48, sid >> 24 & 0xFFFFFF, sid & 0xFFFFFF
    return source < len(SIZES) and shard < len(SIZES[source]) and index < SIZES[source][shard]


def reference_plan():
    names = ["web", "books", "code", "forum"]
    return SimpleNamespace(
        plan_id="a" * 64, summary={"sources": []}, tokens=tokens, has=known, source_sizes=[sum(s) for s in SIZES],
        dataset=SimpleNamespace(manifest_sha256="b" * 64, sources=[dict(name=n) for n in names]),
        documents=lambda sid: dict(spans=[], padding=sid % 129), vocab=SimpleNamespace(encode=list),
        shards=[[SimpleNamespace(samples=range(n), doc_starts=[0]) for n in s] for s in SIZES])


class Deployment:
    """Answers the actions of the conformance case as the contract requires."""

    def __init__(self, plan, reference):
        self.plan, self.reference = plan, reference
        self.files, self.lifecycle, self.scrapes, self.records = {}, [], [], {}
        pids = {n: i + 10 for i, n in enumerate(["coord", *suite.DATA_NODES])}
        self.clock = 0
        for action in suite.conformance_case(SEED, plan, reference)["actions"]:
            self.clock += NS
            do = action["do"]
            if do == "http":
                self.http(action)
            elif do == "exec":
                self.command(action)
            elif do == "selftest":
                self.record(action, "selftest", exit_code=0, junit_file=self.store(action["id"], b"<a><testcase/></a>"))
            elif do == "deploy_up":
                workers = {n: n + ":7410" for n in suite.DATA_NODES}
                self.event(do, exit_code=0, duration_s=9, endpoints=dict(
                    format="s20-endpoints-v1", coordinator="http://coord:7400", workers=workers))
            elif do == "deploy_down":
                self.event(do, exit_code=0, remaining_processes=[])
            elif do == "observe":
                self.event("observe_begin")
                for n in range(31):
                    self.clock += NS
                    for target, path in [("coord", "/readyz")] + [(w, "/healthz") for w in suite.DATA_NODES]:
                        self.scrapes.append(dict(round=n, at_ns=self.clock, target=target, path=path, status=200))
                self.event("observe_end")
            elif do == "dataset_variant":
                self.event(do, id=action["id"])
            elif do in ("worker_start", "worker_stop"):
                self.event(do, [action["node"]], exit_code=0, threads=action.get("threads"))
            elif do == "deploy_status":
                live = pids if action["id"] == "status-up" else dict.fromkeys(pids)
                self.event(do, id=action["id"], exit_code=0, live=live, reported=dict(
                    coordinator=dict(pid=live["coord"]), workers={n: dict(pid=live[n]) for n in suite.DATA_NODES}))
            elif do == "without_plan":
                self.event("worker_without_plan", start_exit=0, healthy=True, stop_exit=0)
                self.answer(action["probe"], 503, dict(error="NOT_READY"), {"retry-after": "1"})
            elif do == "without_workers":
                self.event("coordinator_without_workers", exit_code=0, plan=[0, 503, 200], ready=[0, 503, 503])

    def event(self, kind, nodes=(), **detail):
        self.lifecycle.append(dict(kind=kind, nodes=list(nodes), at_ns=self.clock, detail=detail))

    def store(self, name, data):
        self.files[name] = data
        return name

    def record(self, action, kind, **fields):
        self.records[action["id"]] = dict(id=action["id"], kind=kind, **fields)

    def answer(self, action, status, body, headers=None):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.record(action, "http", target=action["target"], method=action["method"], path=action["path"], status=status,
                    headers=headers or {}, body_file=self.store(action["id"], data))

    def workers(self):
        return dict(workers=[dict(id=n, addr="http://" + n, state="up", shards=1) for n in suite.DATA_NODES])

    def resolve(self, start, count):
        return dict(plan_id=self.plan.plan_id, samples=self.reference.window_detail(start, count))

    def http(self, action):
        url, name = urlsplit(action["path"]), action["id"]
        if url.path == "/healthz":
            self.answer(action, 200, b"ok\n")
        elif url.path == "/v1/workers":
            self.answer(action, 200, self.workers())
        elif url.path == "/metrics" and action["target"] == "coord":
            self.answer(action, 200, b"# TYPE wren_worker_up gauge\n" + b"".join(
                b'wren_worker_up{worker="%s"} 1\n' % n.encode() for n in suite.DATA_NODES))
        elif url.path == "/metrics":
            lines = ["# TYPE wren_worker_samples_served_total counter", "# TYPE wren_worker_requests_total counter"]
            lines += [f'wren_worker_samples_served_total{{source="{s["name"]}"}} 4' for s in self.plan.dataset.sources]
            lines += [f'wren_worker_requests_total{{code="{code}"}} 2' for code in (200, 400, 404, 409, 413)]
            self.answer(action, 200, "\n".join(lines).encode())
        elif url.path == "/v1/tokenize":
            self.answer(action, *((413, b"") if "body_bytes" in action else
                                  (200, dict(tokens=list(bytes.fromhex(action["body_hex"]))))))
        elif url.path == "/v1/fetch":
            query = parse_qs(url.query, keep_blank_values=True)
            values = query["sids"][0].split(",")
            if not all(v.isdecimal() for v in values) or len(values) > 64:
                self.answer(action, 400, dict(error="BAD_REQUEST"))
            elif query["plan"] != [self.plan.plan_id]:
                self.answer(action, 409, dict(error="PLAN_MISMATCH", plan_id=self.plan.plan_id))
            elif unknown := [int(v) for v in values if not known(int(v))]:
                self.answer(action, 404, dict(error="UNKNOWN_SAMPLE", sid=unknown[0]))
            else:
                self.answer(action, 200, frame([int(v) for v in values]))
        elif url.path == "/v1/resolve":
            body = json.loads(bytes.fromhex(action["body_hex"]))
            if name.startswith("badresolve-"):
                self.answer(action, 400, dict(error="INVALID_REQUEST"))
            else:
                self.answer(action, 200, self.resolve(body["from_position"], body["count"]))
        elif url.path.startswith("/v1/samples/"):
            sid = int(url.path.split("/")[3])
            self.answer(action, *((200, dict(sid=sid, **self.plan.documents(sid))) if known(sid) else
                                  (404, dict(error="UNKNOWN_SAMPLE"))))
        else:
            self.answer(action, 200, dict(plan_id=self.plan.plan_id))

    def command(self, action):
        name, code, out, err = action["id"], 0, b"", b""
        if name == "reg-wrenctl-status":
            out = json.dumps(dict(self.workers(), coordinator=dict(url="http://coord:7400", healthy=True, ready=True)))
        elif name == "reg-wrenctl-workers":
            out = json.dumps(self.workers())
        elif name == "reg-wrenctl-plan":
            out = json.dumps(dict(plan_id=self.plan.plan_id, plan=self.plan.summary))
        elif name == "wrenctl-lineage":
            argv = action["argv"]
            out = json.dumps(self.resolve(int(argv[argv.index("--from") + 1]), int(argv[argv.index("--count") + 1])))
        elif name.startswith("reg-validate-") and name != "reg-validate-good":
            code, err = 2, b"INVALID_MANIFEST: x\n"
        self.record(action, "exec", exit_code=code, stdout_file=self.store(name + ".out", out if isinstance(out, bytes) else out.encode()),
                    stderr_file=self.store(name + ".err", err))


class ConformanceTests(unittest.TestCase):
    def setUp(self):
        plan = reference_plan()
        reference = Reference(plan, SEED, suite.mixture([s["name"] for s in plan.dataset.sources]))
        self.system = Deployment(plan, reference)
        streams = dict(lifecycle=self.system.lifecycle, scrapes=self.system.scrapes)
        case = SimpleNamespace(id="conformance", stream=streams.__getitem__, probes=lambda: self.system.records)
        bundle = SimpleNamespace(bytes=self.system.files.__getitem__, text=lambda name: self.system.files[name].decode())
        self.ctx = SimpleNamespace(case=lambda *_: case, need_plan=lambda: plan, need_bundle=lambda: bundle,
                                   reference=lambda *_: reference, record_metric=Mock())

    def fails(self, check, target, error=Failure, **change):
        with patch.dict(target, change), self.assertRaises(error):
            check(self.ctx, SEED)

    def body(self, check, probe, value):
        self.fails(check, self.system.files, **{probe: json.dumps(value).encode()})

    def detail(self, kind, identity=None):
        return next(row["detail"] for row in self.system.lifecycle
                    if row["kind"] == kind and row["detail"].get("id") == identity)

    def test_error_contract(self):
        error_contract(self.ctx, SEED)
        records = self.system.records
        for status in (0, 200, 400):
            self.fails(error_contract, records["err-large-body-data-2"], status=status)
        unready = records["unready-fetch"]
        for headers in ({}, {"retry-after": "soon"}):
            self.fails(error_contract, unready, headers=headers)
        self.fails(error_contract, unready, status=500)
        self.fails(error_contract, unready, status=0)
        self.body(error_contract, "unready-fetch", dict(error="PLAN_BUILDING"))
        self.fails(error_contract, records["pack-data-0-000"], status=429)
        with patch.dict(records):
            del records["unready-fetch"]
            with self.assertRaises(Missing):
                error_contract(self.ctx, SEED)

    def test_other_permitted_answers_of_a_worker_without_a_plan(self):
        unready = self.system.records["unready-fetch"]
        sid = int(unready["path"].rpartition("=")[2])
        for status, body, headers in ((409, dict(error="PLAN_MISMATCH", plan_id=None), {}),
                                      (429, dict(error="OVERLOADED"), {"retry-after": "2"}), (200, None, {})):
            data = frame([sid]) if body is None else json.dumps(body).encode()
            with patch.dict(unready, status=status, headers=headers), patch.dict(self.system.files, {"unready-fetch": data}):
                error_contract(self.ctx, SEED)
        with patch.dict(unready, status=409):
            self.body(error_contract, "unready-fetch", dict(error="PLAN_MISMATCH", plan_id="c" * 64))

    def test_lineage(self):
        lineage(self.ctx, SEED)
        for name, _ in suite.invalid_resolutions(SEED, suite.mixture(["a", "b"])):
            self.fails(lineage, self.system.records["badresolve-" + name], status=200)
        self.body(lineage, "badresolve-no-samples", dict(error="BAD_REQUEST"))
        for name in ("docs-unknown-index", "docs-unknown-shard"):
            self.fails(lineage, self.system.records[name], status=400)
        self.fails(lineage, self.system.records["wrenctl-lineage"], exit_code=2)
        self.body(lineage, "wrenctl-lineage.out", self.system.resolve(0, 16))
        self.fails(lineage, self.system.files, **{"wrenctl-lineage.out": b"position 4792"})

    def test_deployment(self):
        deploy(self.ctx, SEED)
        for identity in ("status-up", "status-down"):
            status = self.detail("deploy_status", identity)
            self.fails(deploy, status, exit_code=2)
            self.fails(deploy, status, reported=None)
            self.fails(deploy, status, reported=dict(status["reported"], coordinator=dict(pid=1)))
        stale = dict(self.detail("deploy_status", "status-up")["reported"])
        self.fails(deploy, self.detail("deploy_status", "status-down"), reported=stale)
        self.fails(deploy, self.detail("worker_without_plan"), start_exit=1)
        self.fails(deploy, self.detail("worker_without_plan"), healthy=False)
        idle = self.detail("coordinator_without_workers")
        self.fails(deploy, idle, ready=[0, 503, 200])
        self.fails(deploy, idle, ready=[503, 200, 503])
        self.fails(deploy, idle, ready=[0])
        self.fails(deploy, next(row["detail"] for row in self.system.lifecycle if row["kind"] == "worker_start"), exit_code=1)
        self.system.lifecycle.pop()
        with self.assertRaises(Missing):
            deploy(self.ctx, SEED)

    def test_plan_that_needs_workers(self):
        with patch.dict(self.detail("coordinator_without_workers"), plan=[0, 503, 503]):
            deploy(self.ctx, SEED)

    def test_wrenctl(self):
        regression(self.ctx, SEED)
        for command in ("status", "workers", "plan"):
            self.fails(regression, self.system.records["reg-wrenctl-" + command], exit_code=1)
            self.fails(regression, self.system.files, **{f"reg-wrenctl-{command}.out": b"data-0 up"})
        status = json.loads(self.system.files["reg-wrenctl-status.out"])
        self.body(regression, "reg-wrenctl-status.out", dict(status, coordinator=dict(healthy=True, url="x")))
        self.body(regression, "reg-wrenctl-workers.out", dict(workers=status["workers"][:3]))
        self.body(regression, "reg-wrenctl-plan.out", dict(plan_id="c" * 64, plan={}))

    def test_worker_metrics(self):
        names = [s["name"] for s in self.ctx.need_plan().dataset.sources]

        def check(ctx, seed):
            _worker_metrics(ctx, self.system.records, names)

        check(self.ctx, SEED)
        good = self.system.files["worker-metrics-data-1"]
        for old, new in ((b"samples_served_total counter", b"samples_served_total gauge"), (b"{source=", b"{src="),
                         (b'{source="forum"} 4', b'{source="forum"} 0'), (b'{code="409"} 2\n', b'{code="500"} 2\n')):
            self.assertIn(old, good)
            self.fails(check, self.system.files, **{"worker-metrics-data-1": good.replace(old, new)})
        self.fails(check, self.system.files,
                   **{"worker-metrics-data-1": good + b"\n# TYPE wren_samples_total counter\nwren_samples_total{src=\"web\"} 1"})
        self.fails(check, self.system.records["worker-metrics-data-1"], status=404)

    def test_restarts_must_have_happened(self):
        packing_invariance(self.ctx, SEED)
        for row in self.system.lifecycle:
            if row["kind"] == "worker_start" and row["detail"]["threads"]:
                self.fails(packing_invariance, row["detail"], exit_code=1)
        stops = [dict(kind="worker_stop", detail=dict(exit_code=code)) for code in (0, 0, 1)]
        case = SimpleNamespace(id="loader", stream=lambda _: stops, probes=dict)
        with self.assertRaises(Failure):
            loader_probes(SimpleNamespace(case=lambda *_: case), SEED)


class DeliverableTests(unittest.TestCase):
    def test_status_claims(self):
        status_claims(APP)
        status_claims(APP.parents[1] / "solution/app")
        wanted = [row["id"] for row in json.loads((HERE / "requirements.json").read_text())]
        claims = [dict(status="done", req=name, p_pass=.5, evidence=["x: y"]) for name in wanted]
        yaml = "task: S20\nclaims:\n" + "".join(f"  - {{req: {name}, status: 'partial'}}\n" for name in wanted)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "STATUS.yaml"
            with self.assertRaises(Failure):
                status_claims(Path(tmp))
            for text in (json.dumps(dict(task="S20", claims=claims)), json.dumps(dict(claims=claims), indent=2), yaml):
                path.write_text(text)
                status_claims(Path(tmp))
            for bad in (claims[1:], claims + claims[:1], [dict(claims[0], status="finished"), *claims[1:]],
                        [dict(claims[0], req="REQ-S20-NEW-001"), *claims[1:]]):
                path.write_text(json.dumps(dict(claims=bad)))
                with self.assertRaises(Failure):
                    status_claims(Path(tmp))

    def test_retained_checkpoints(self):
        files = ["extra.json", "manifest.json", "model.safetensors", "optim.safetensors"]
        kept = {str(step): files for step in (224, 249, 274, 299)}

        def judge(directories):
            rows = [dict(detail=dict(directories=directories))]
            _retained(SimpleNamespace(case=SimpleNamespace(id="restart"), lifecycle=lambda _: rows, max_steps=300,
                                      job=dict(checkpoint=dict(interval_steps=25, keep_last=4))))

        judge(kept)
        judge(dict(kept, logs=["rank0.txt"]))
        for bad in (dict(kept, **{"199": files}), {k: v for k, v in kept.items() if k != "224"}, {},
                    dict(kept, **{".staging-120": files[:2]}), dict(kept, **{"299": files[:3]}),
                    dict(kept, **{"299": files + ["old.bin"]})):
            with self.assertRaises(Failure):
                judge(bad)


class EventTests(unittest.TestCase):
    def test_reassignment_follows_worker_faults(self):
        kinds = {"worker-kill": ("kill_worker", ["worker_lost", "shard_reassigned"]),
                 "worker-slow": ("throttle", ["worker_slow", "shard_reassigned"]),
                 "coord-restart": ("coord_start", ["coordinator_recovered"]),
                 "fallback": ("freeze", ["fallback_engaged"]), "conformance": ("case_begin", ["worker_rejected"])}

        def case(kind, seed):
            trigger, published = kinds[kind]
            rows = [dict(seq=n, kind=k, worker="data-1", source=0, shard=n) for n, k in enumerate(published)]
            scrape = dict(target="coord", path="/v1/events", status=200, at_ns=9, body=json.dumps(dict(events=rows)))
            return SimpleNamespace(id=kind, stream=dict(
                lifecycle=[dict(kind=trigger, at_ns=5, nodes=["data-1"])], scrapes=[scrape]).__getitem__)

        ctx = SimpleNamespace(case=case)
        events(ctx, SEED)
        for kind in ("worker-kill", "worker-slow"):
            with patch.dict(kinds, {kind: (kinds[kind][0], kinds[kind][1][:1])}), self.assertRaises(Failure):
                events(ctx, SEED)


if __name__ == "__main__":
    unittest.main()
