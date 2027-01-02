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
from oracle.revision import RevisionOrder
import plan as suite
from verify_data import error_contract, lineage, loader_probes, packing_invariance
from verify_ops import _worker_metrics, deploy, events, regression, status_claims
from verify_revision import publication_crashes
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


def reference_plan(plan_id="a" * 64, manifest="b" * 64, tokens=tokens):
    names = ["web", "books", "code", "forum"]
    return SimpleNamespace(
        plan_id=plan_id, summary=dict(sources=[], dataset_manifest_sha256=manifest), tokens=tokens, has=known,
        source_sizes=[sum(s) for s in SIZES], keepers=lambda: [[[int(manifest[0], 16)]]],
        dataset=SimpleNamespace(manifest_sha256=manifest, sources=[dict(name=n) for n in names]),
        documents=lambda sid: dict(spans=[], padding=sid % 129), vocab=SimpleNamespace(encode=list),
        shards=[[SimpleNamespace(samples=range(n), doc_starts=[0]) for n in s] for s in SIZES])


def revised_plan():
    """The same sample IDs with other bytes."""
    return reference_plan("d" * 64, "e" * 64, lambda sid: tokens(sid + 1))


class Deployment:
    """Answers the actions of the conformance case as the contract requires."""

    def __init__(self, plan, reference, revised):
        self.plan, self.reference, self.revised = plan, reference, revised
        self.files, self.lifecycle, self.scrapes, self.records = {}, [], [], {}
        pids = {n: i + 10 for i, n in enumerate(["coord", *suite.DATA_NODES])}
        self.clock = 0
        self.actions = suite.conformance_case(SEED, plan, reference, revised)["actions"]
        for action in self.actions:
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
            elif do == "publication":
                self.publication(action)

    def publication(self, action):
        """The killed publications end in every permitted way: absent, complete without an answer, and answered."""
        receipts = [dict(revision=proposal, plan_id=self.revised.plan_id) for proposal in action["proposals"]]
        for copy in range(action["copies"]):
            self.post(f"rival-0-{copy}", 409, dict(error="REVISION_CONFLICT"))
            self.post(f"rival-1-{copy}", 200, receipts[1])
        self.restarted("rival", receipts[1])
        for label, answered, receipt in (
                ("gate", False, None), ("change-1", False, None), ("change-2", False, receipts[0]),
                ("change-3", True, receipts[0]), ("answer", True, receipts[0])):
            self.post(label + "-publish", *((200, receipts[0]) if answered else (0, b"")))
            self.restarted(label, receipt)
            final = receipts[0 if receipt or label == "gate" else 1]
            self.post(label + "-retry", 200, final)
            self.published(label + "-after", final)
        gate = action["gate"]
        self.event("loader_gate", batches=gate["batches"], states=gate["states"])
        self.gate_spec = json.loads(next(iter(gate["loader"]["files"].values())))
        self.record(gate["loader"], "exec", exit_code=0,
                    stdout_file=self.store("gate-loader.out", self.deliver(self.revised)))

    def deliver(self, revised):
        """The output of the waiting loader when it uses this plan after the boundary."""
        data = self.gate_spec["job"]["data"]
        order = RevisionOrder(self.plan, revised, SEED, data["mixture"], data["revision"])
        rows = [dict(event="opened")]
        for step in range(self.gate_spec["steps"]):
            for accumulation in range(8):
                start = 32 * step + 4 * accumulation
                rows.append(dict(event="batch", step=step, accumulation=accumulation, sids=order.window(start, 4),
                                 tokens_sha256=order.digest(start)))
            rows.append(dict(event="state", step=step, state=order.state(32 * (step + 1), 0, 1)))
        return "\n".join(map(json.dumps, [*rows, dict(event="done")])).encode()

    def post(self, name, status, body):
        self.answer(dict(id=name, target="coord", method="POST", path="/v1/revision"), status, body)

    def restarted(self, label, receipt):
        acknowledged = label in ("rival", "change-3", "answer")
        self.event("publication_round", ["coord"], id=label, deployed=True, killed=True, recovered=True,
                   sent_ns=1, finished_ns=4 if acknowledged else 6, signal_ns=5, exited_ns=7, changes_ns=[2, 3])
        self.published(label, receipt)

    def published(self, label, receipt):
        """The coordinator's answers about a publication with this receipt, or about none."""
        def complete(plan):
            return 200, dict(plan_id=plan.plan_id, plan=plan.summary, keepers=plan.keepers())

        answers = dict(A=complete(self.plan), B=complete(self.revised), receipt=(200, receipt))
        if not receipt:
            answers.update(B=(404, dict(error="UNKNOWN_PLAN")), receipt=(404, dict(error="UNKNOWN_REVISION")))
        for name, (status, body) in answers.items():
            self.answer(dict(id=f"{label}-{name}", target="coord", method="GET", path="/v1/" + name), status, body)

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
        revised = revised_plan()
        self.system = Deployment(plan, reference, revised)
        streams = dict(lifecycle=self.system.lifecycle, scrapes=self.system.scrapes)
        case = SimpleNamespace(id="conformance", stream=streams.__getitem__, probes=lambda: self.system.records)
        bundle = SimpleNamespace(bytes=self.system.files.__getitem__, text=lambda name: self.system.files[name].decode())

        def revision_order(job):
            return RevisionOrder(plan, revised, SEED, job["data"]["mixture"], job["data"]["revision"])

        self.ctx = SimpleNamespace(
            case=lambda *_: case, spec=lambda _: dict(actions=self.system.actions), need_plan=lambda: plan,
            need_bundle=lambda: bundle, reference=lambda *_: reference, revised_plan=lambda _: revised,
            revision_order=revision_order, record_metric=Mock())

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
        self.system.lifecycle.remove(next(row for row in self.system.lifecycle if row["kind"] == "deploy_down"))
        with self.assertRaises(Missing):
            deploy(self.ctx, SEED)

    def test_plan_that_needs_workers(self):
        with patch.dict(self.detail("coordinator_without_workers"), plan=[0, 503, 503]):
            deploy(self.ctx, SEED)

    def test_competing_publications(self):
        records = self.system.records
        publication_crashes(self.ctx, SEED)
        self.fails(publication_crashes, records["rival-0-2"], status=200)
        self.fails(publication_crashes, records, **{f"rival-1-{n}": records[f"rival-0-{n}"] for n in range(4)})
        self.fails(publication_crashes, records, **{"rival-1-3": records["rival-0-3"]})
        self.body(publication_crashes, "rival-0-1", dict(error="INVALID_REQUEST"))
        self.fails(publication_crashes, records, **{"rival-receipt": records["answer-receipt"]})

    def test_killed_publications(self):
        records = self.system.records

        def absent(label):
            return {f"{label}-{name}": records[f"gate-{name}"] for name in ("receipt", "B")}

        # An unanswered publication may be complete or absent. An answered one is complete.
        with patch.dict(records, {name.replace("change-1", "change-2"): row for name, row in records.items()
                                  if name.startswith("change-1") and name != "change-1-publish"}):
            publication_crashes(self.ctx, SEED)
        for label in ("rival", "change-3", "answer", "gate-after"):
            self.fails(publication_crashes, records, **absent(label))
        # Nothing in between: a receipt without plan B, plan B without a receipt, or a part of plan B.
        self.fails(publication_crashes, records, **{"gate-receipt": records["answer-receipt"]})
        self.fails(publication_crashes, records, **{"gate-B": records["answer-B"]})
        self.body(publication_crashes, "change-2-B", dict(json.loads(self.system.files["change-2-B"]), keepers=[]))
        self.body(publication_crashes, "change-1-A", dict(error="PLAN_BUILDING"))
        for name in ("gate-retry", "change-2-retry", "answer-publish"):
            self.fails(publication_crashes, records[name], status=500)
        # An absent publication neither refuses another proposal nor appears later in its place.
        self.fails(publication_crashes, records, **{"change-1-retry": records["rival-0-0"]})
        self.fails(publication_crashes, records, **{"change-1-after-receipt": records["answer-receipt"]})
        # The kill can cut an answer. A complete one was an acknowledgement.
        with patch.dict(records["gate-publish"], status=200, headers={"content-length": "9"}):
            publication_crashes(self.ctx, SEED)
        self.fails(publication_crashes, records, **{"gate-publish": records["answer-publish"]})
        for field in ("deployed", "killed", "recovered"):
            self.fails(publication_crashes, self.detail("publication_round", "change-1"), **{field: False})
        with patch.dict(records):
            del records["change-1-A"]
            with self.assertRaises(Missing):
                publication_crashes(self.ctx, SEED)
        self.fails(publication_crashes, self.detail("publication_round", "answer"), Missing, id="other")

    def test_publish_must_be_interrupted_in_flight(self):
        records = self.system.records
        self.assertIn("unobserved write targets ['change-3']", publication_crashes(self.ctx, SEED))
        with patch.dict(self.detail("publication_round", "answer"), finished_ns=6), self.assertRaises(Missing):
            publication_crashes(self.ctx, SEED)
        for label in ("gate", "change-1", "change-2"):
            self.detail("publication_round", label)["finished_ns"] = 4
        with self.assertRaisesRegex(Missing, "no publication interrupted"):
            publication_crashes(self.ctx, SEED)
        for label in ("gate", "change-1", "change-2"):
            for key in ("publish", "receipt", "A", "B", "retry", "after-A", "after-B", "after-receipt"):
                records[f"{label}-{key}"] = records[f"answer-{key}"]
        with self.assertRaisesRegex(Missing, "no publication interrupted"):
            publication_crashes(self.ctx, SEED)

    def test_loader_waits_for_the_publication(self):
        for change in (dict(batches=17), dict(batches=8), dict(states=2)):
            self.fails(publication_crashes, self.detail("loader_gate"), **change)
        self.fails(publication_crashes, self.system.records["gate-loader"], exit_code=1)
        # It must not go on with the bytes of A under the same sample IDs.
        stale = revised_plan()
        stale.tokens = tokens
        self.fails(publication_crashes, self.system.files, **{"gate-loader.out": self.system.deliver(stale)})

    def test_invalid_dataset_requires_a_diagnostic(self):
        regression(self.ctx, SEED)
        for variant in ("missing-normalization", "short-tail", "missing-eval"):
            name = "reg-validate-" + variant
            self.fails(regression, self.system.records[name], exit_code=0)
            self.fails(regression, self.system.files, **{name + ".err": b"no INVALID_MANIFEST"})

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
