# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What the evaluator records when something fails, and the assertions on the requests around the trial."""
import base64
import copy
import http.server
import importlib.machinery
import importlib.util
import io
import itertools
import json
import math
from contextlib import redirect_stderr
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import deployment
from evidence import DEVICES, Missing, Response, View, Violation, WORKLOAD, load, validate
import fleet
import grader
import native
import predicates
import sdk_checks
import sdk_transport
import trial

SEED = 529177
PLAN = WORKLOAD.plan(SEED)
loader = importlib.machinery.SourceFileLoader("s12_run", str(Path(__file__).resolve().parents[1] / "driver.py"))
run = importlib.util.module_from_spec(importlib.util.spec_from_loader("s12_run", loader))
loader.exec_module(run)


def catalog_of(plan):
    return [{"tenant": a["tenant"], "name": a["name"], "version": int(v), "release": art["release"],
             "blob_prefix": art["blob_prefix"], "legacy": a["legacy"], "release_id": str(index * 8 + int(v)),
             "manifest_sha256": "0" * 64, "files": [{"name": "adapter-0000.bin", "bytes": 1, "sha256": "0" * 64}]}
            for index, a in enumerate(plan["catalog"]) for v, art in a["artifacts"].items()]


class Juniper:
    """A correct catalog and request validation without a device. `broken` names one defect."""

    def __init__(self, catalog, broken=None):
        self.broken = broken
        self.at = itertools.count(1)
        self.adapters = {(c["tenant"], c["name"]): {"versions": {1: c["release"]}, "deleted": set(), "latest": 1, "pinned": None}
                         for c in catalog if c["legacy"]}

    def request(self, _address, method, path, headers=None, value=None, **_):
        value = json.loads(value) if isinstance(value, bytes) else value
        tenant = headers["authorization"].removeprefix("Bearer ")
        url = urlsplit(path)
        reply, extra = None, {}
        if url.path == "/v1/chat/completions":
            status, reply, extra = self.chat(tenant, headers, value)
        elif url.path == "/v1/usage/adapters":
            start, end = (int(parse_qs(url.query)[k][0]) for k in ("from", "to"))
            bad = start >= end or end - start > 2678400 and self.broken != "usage window"
            status, reply = (400, "invalid_request") if bad else (200, {})
        else:
            status, reply = self.catalog(tenant, method, url.path.split("/")[3:], value)
        if isinstance(reply, str):
            reply = {"error": {"code": reply, "message": ""}}
        now = next(self.at) * 1_000_000
        return {"status": status, "response": json.dumps(reply).encode(), "response_headers": extra,
                "sent_ns": now, "ended_ns": now + 1000}

    def chat(self, tenant, headers, body):
        identifier = headers.get("x-juniper-request-id", "")
        if " " in headers.get("idempotency-key", "") or identifier.startswith(("sys:", "spec:")):
            return 400, "invalid_request", {}
        if len(trial.raw_body(body)) > 1 << 20:
            return (400, "invalid_request", {}) if self.broken == "body limit" else (413, "payload_too_large", {})
        if body.get("adapter"):
            return 404, "adapter_not_found" if self.broken == "unpublished" else "adapter_version_not_found", {}
        return 200, {}, {"x-juniper-request-id": identifier or "jr-" + "0" * 32}

    def shown(self, name, row):
        return {"name": name, "latest": row["latest"], "pinned": row["pinned"],
                "versions": [{"version": v, "release": r, "deleted": v in row["deleted"] and self.broken != "deleted flag"}
                             for v, r in row["versions"].items()]}

    def catalog(self, tenant, method, parts, body):
        if not parts:
            return 200, {"object": "list", "data": [self.shown(n, a) for (t, n), a in self.adapters.items() if t == tenant]}
        name, tail = parts[0], parts[1:]
        if name.lower() != name and self.broken != "admin name" or tail[:1] == ["versions"] and tail[1].startswith("0"):
            return 400, "invalid_adapter_ref"
        row = self.adapters.get((tenant, name))
        if method == "PUT" and tail[0] == "versions":
            version = int(tail[1])
            row = row or self.adapters.setdefault((tenant, name), {"versions": {}, "deleted": set(), "latest": version, "pinned": None})
            if version in row["deleted"]:
                return 409, "adapter_version_deleted"
            known = row["versions"].get(version)
            if known != body["release"] and (known or body["release"] in row["versions"].values()):
                return 409, "version_conflict"
            row["versions"][version] = body["release"]
            return 200 if known else 201, {"name": name, "version": version, "release": body["release"],
                                           "created": not known or self.broken == "created flag"}
        if row is None:
            return 404, "adapter_not_found"
        if not tail:
            return 200, self.shown(name, row)
        if method == "DELETE" and tail == ["pin"]:
            row["pinned"] = None
            return 200, {"name": name, "pinned": False}
        version = body["version"] if body else int(tail[1])
        if tail[0] == "aliases" and body.get("expected_version", row["latest"]) != row["latest"]:
            return 409, "version_conflict"
        if version not in row["versions"]:
            return 404, "adapter_version_not_found"
        if method == "DELETE":
            if version == row["latest"]:
                return 409, "alias_target"
            again = version in row["deleted"]
            row["deleted"].add(version)
            if row["pinned"] == version and self.broken != "pin of deleted":
                row["pinned"] = None
            return 200, {"name": name, "version": version, "deleted": True, "already_deleted": again}
        if version in row["deleted"] and self.broken != "pin deleted":
            return 409, "adapter_version_deleted"
        if tail[0] == "aliases":
            previous, row["latest"] = row["latest"], version
            return 200, {"alias": "latest", "version": version, "previous": previous}
        if sum(t == tenant and n != name and a["pinned"] is not None for (t, n), a in self.adapters.items()) >= 2:
            return 409, "pin_quota"
        row["pinned"] = version
        return 200, {"name": name, "version": version, "pinned": True}


def administered(broken=None):
    """A Trial after every admin operation of the plan and the requests that follow the trial."""
    catalog = catalog_of(PLAN)
    server = Juniper(catalog, broken)
    keys = {tenant: tenant for tenant in WORKLOAD.TENANTS}
    host = SimpleNamespace(router=None, rpc=Mock(), devices={"d1": SimpleNamespace(events=None)})
    observed = trial.Trial(host, PLAN, keys, catalog, None)
    observed.clock = SimpleNamespace(ns=lambda value: value / 1e6, now=lambda: 0)
    for event in observed.resident_content.values():
        event.set()
    with patch("trial.request", server.request), patch("native.tagged", return_value={(1, 1): "jr-" + "0" * 32}):
        for op in sorted(PLAN["admin"], key=lambda op: op["at_ms"]):
            if op["kind"] != "usage":
                observed.admin(op)
        observed.run_probes()
    return observed


def catalog_view(broken=None):
    observed = administered(broken)
    return SimpleNamespace(run={"catalog": observed.catalog, "probes": observed.probes, "capture_end_ms": math.inf},
                           ops=sorted(observed.admin_ops, key=lambda op: op["sent_ms"]),
                           versions={k: v["release"] for k, v in observed.by_version.items()},
                           case=lambda *_: [{}] * 72, success=lambda _: True)


class Catalog(unittest.TestCase):
    def test_admin_operations_and_final_catalog(self):
        self.assertGreater(predicates.admin_semantics(catalog_view())["operations"], 300)
        for broken, message in (("deleted flag", "final catalog"), ("created flag", "wrong body")):
            with self.subTest(broken), self.assertRaisesRegex(Violation, message):
                predicates.admin_semantics(catalog_view(broken))

    @patch("predicates.ttft", return_value=1)
    @patch("predicates._pin_delay", return_value=0)
    def test_pin_refusals_and_pinned_member(self, *_):
        self.assertEqual(predicates.operator_pins(catalog_view())["pins"], 4)
        for broken, message in (("pin deleted", "pin-deleted-version answered 200"), ("pin of deleted", "delete-pinned-shown")):
            with self.subTest(broken), self.assertRaisesRegex(Violation, message):
                predicates.operator_pins(catalog_view(broken))

    def test_refused_requests(self):
        table = {"admin-name": (400, "invalid_adapter_ref"), "admin-version": (400, "invalid_adapter_ref"),
                 "unpublished-version": (404, "adapter_version_not_found"), "body-over-limit": (413, "payload_too_large"),
                 "request-id-sys": (400, "invalid_request"), "request-id-spec": (400, "invalid_request"),
                 "bad-idempotency-key": (400, "invalid_request"), "usage-empty-window": (400, "invalid_request"),
                 "usage-reversed-window": (400, "invalid_request"), "usage-long-window": (400, "invalid_request")}
        predicates.refused(catalog_view(), table)
        for broken in ("admin name", "unpublished", "body limit", "usage window"):
            with self.subTest(broken), self.assertRaises(Violation):
                predicates.refused(catalog_view(broken), table)
        with self.assertRaises(Missing):
            predicates.refused(SimpleNamespace(run={"probes": []}), table)


def encoded(value):
    return base64.b64encode(json.dumps(value).encode()).decode()


class Predicates(unittest.TestCase):
    def regression_view(self):
        def answer(status, code):
            return SimpleNamespace(status=status, error_code=code)

        answers = {"auth": answer(401, "unauthorized"), "invalid": answer(400, "invalid_request"), "model": answer(404, "model_not_found")}
        calls = [{"id": str(i), "case": case, "adapter_ref": "summarizer", "request_id": str(i)} for i, case in
                 enumerate(["auth", "invalid", "model"] + ["legacy-adapter"] * 8 + ["int64-seed"] * 4)]
        deployment_row = {
            "build_exit_code": 0, "up_exit_code": 0, "up_started_ms": 0, "ready_ms": 1,
            "endpoints": {"services": {"llm": ["a"], "admin": ["a"], "metrics": ["a"], "engine": list("abcd")}},
            "status_exit_code": 0, "status_stdout": '{"ready":true,"services":[]}\n',
            "readyz": [{"at_ms": i, "address": "a", "status": 200} for i in range(6)],
            "selftest_exit_code": 0, "selftest_xml": "<testsuite><testcase name='a'/></testsuite>",
            "down_exit_codes": [0, 0], "services_left": []}
        observed = administered()
        return SimpleNamespace(
            run={"deployment": deployment_row, "probes": observed.probes, "calls": [], "admin_ops": [], "usage_queries": [],
                 "faults": [], "clock_offset_error_ms": 1,
                 "service_outages": []},
            plan={"calls": [], "admin": [], "faults": []}, tokens={}, phase=lambda *_: calls,
            final=lambda call: answers.get(call["case"]), success=lambda _: True,
            served=lambda call: ({call["adapter_ref"] + "-v1"}, {"d1"}), answers=answers)

    def test_operations_around_the_trial(self):
        good = self.regression_view()
        predicates.regression(good)

        def rejected(message, change, error=Violation):
            view = copy.copy(good)
            view.run, view.answers = copy.deepcopy(good.run), copy.deepcopy(good.answers)
            view.final = lambda call: view.answers.get(call["case"])
            change(view)
            with self.subTest(message), self.assertRaisesRegex(error, message):
                predicates.regression(view)

        def deployed(**values):
            return lambda view: view.run["deployment"].update(values)

        rejected("status did not report", deployed(status_stdout="ready"))
        rejected("status did not report", deployed(status_stdout='{"ready":false,"services":[]}'))
        rejected("status did not report", deployed(status_exit_code=124))
        rejected("readyz did not stay", deployed(readyz=[{"at_ms": i, "address": "a", "status": 200 + 303 * (i == 3)} for i in range(6)]))
        rejected("polls before the trial missing", deployed(readyz=[]), Missing)
        rejected("selftest failed", deployed(selftest_exit_code=124))
        rejected("down exited", deployed(down_exit_codes=[0, 1]))
        rejected("down exited", deployed(services_left=["d1/engine"]))
        rejected("down not observed", deployed(down_exit_codes=None), Missing)
        rejected("exited on their own", lambda view: view.run["service_outages"].append(
            {"node": "d1", "service": "engine", "from_ms": 120, "until_ms": 120}))
        rejected("invalid case", lambda view: setattr(view.answers["invalid"], "error_code", "bad"))
        generated = next(i for i, row in enumerate(good.run["probes"]) if row["id"] == "generated-request-id")
        rejected("without an id", lambda view: view.run["probes"][generated].update(tagged=False))
        rejected("without an id", lambda view: view.run["probes"][generated].update(response_headers={}))

    def test_capacity_refusal_needs_the_slot_wait_of_every_request(self):
        def view(*waits):
            view = View.__new__(View)
            body = encoded({"error": {"code": "adapter_capacity"}})
            headers = {"x-juniper-definite": "true", "retry-after": "1"}
            view.wire = {"a": [{"id": f"a.{i}", "status": 503, "sent_ms": i * 20000, "ended_ms": i * 20000 + wait, "body_b64": body,
                                "response_headers": headers} for i, wait in enumerate(waits)]}
            view._responses = {}
            view.tokens, view.sequences, view.input_tokens = {}, {}, {}
            return view

        predicates.check_refusals(view(10000, 10001), [{"id": "a", "request_id": "a"}])
        self.assertTrue(view(10000).definite_capacity({"id": "a"}))
        for waits in ((0,), (9999,), (5, 10000)):
            with self.subTest(waits), self.assertRaisesRegex(Violation, "before a slot wait"):
                predicates.check_refusals(view(*waits), [{"id": "a", "request_id": "a"}])

    def test_response_identity(self):
        def judged(headers=None, **adapter):
            calls = [{"id": str(i), "adapter_ref": "tone@2", "tenant": "acme", "request_id": "r", "client": "http"} for i in range(1000)]
            sent = {"x-juniper-request-id": "r", "x-juniper-adapter": "tone", **(headers or {})}
            response = SimpleNamespace(status=200, done=True, header=sent.get,
                                       adapter={"name": "tone", "version": 2, "release": "ja-r2", **adapter})
            return predicates.version_binding(SimpleNamespace(
                run={"calls": calls, "probes": probes}, ops=[], final=lambda _: response, reported=lambda _: (2, "ja-r2"),
                versions={("acme", "tone", 2): "ja-r2"}, served=lambda _: ({"ja-r2"}, {"d1"}),
                bound_release=lambda _: ("ja-r2", False), device_matches=lambda *_: True))

        probes = administered().probes
        self.assertEqual(judged()["responses"], 1000)
        for change in ({"headers": {"x-juniper-request-id": "other"}}, {"headers": {"x-juniper-adapter": "tone@2"}}, {"name": "ja-r2"}):
            with self.subTest(change), self.assertRaises(Violation):
                judged(**change)

    def test_usage_window_echo_and_row_order(self):
        def view(**change):
            queries = []
            for tenant in WORKLOAD.TENANTS:
                body = {"object": "juniper.usage", "tenant": tenant, "from": 1, "to": 2, "data": [], **change}
                queries.append({"client": "http", "sent_ms": 1300000, "status": 200, "tenant": tenant, "from": 1, "to": 2,
                                "body_b64": encoded(body)})
            queries += [{"client": "sdk-" + name, "sent_ms": 1305000, "body_b64": encoded({"data": []}),
                         "sdk_result": {"result": "ok", "value": []}} for name in ("python", "java")]
            return SimpleNamespace(foreign_tags=(), faults=[], versions={("acme", n, v): f"{n}{v}" for n in "ab" for v in (1, 2)},
                                   run={"epoch_ms": 0, "calls": [], "usage_queries": queries, "probes": administered().probes})

        def row(name, version, requests=1):
            return {"adapter": name, "version": version, "release": f"{name}{version}", "requests": requests}

        self.assertEqual(predicates.usage(view())["queries"], 12)
        for change, message in (({"from": 0}, "response shape"), ({"data": None}, "not a list"),
                                ({"data": [row("b", 1), row("a", 2)]}, "not sorted"), ({"data": [row("a", 2), row("a", 1)]}, "not sorted"),
                                ({"data": [row("a", 1, 0)]}, "without a non-zero")):
            with self.subTest(change), self.assertRaisesRegex(Violation, message):
                predicates.usage(view(**change))

    def test_resident_metric_names_the_catalog_entry(self):
        def view(version):
            text = "\n".join(f'juniper_adapter_{series}' for series in (
                'slots{{device="{0}",state="used"}} 1', 'slots{{device="{0}",state="free"}} 7',
                'loads_total{{device="{0}",outcome="ok"}} 1',
                'resident{{device="{0}",tenant="acme",adapter="tone",version="%s",release="ja-r2"}} 1' % version))
            return SimpleNamespace(
                run={"metrics_scrapes": [{"service": "engine", "status": 200, "node": node, "at_ms": 9000, "process_started_ms": 0,
                                          "body_b64": base64.b64encode(text.format(node).encode()).decode()} for node in DEVICES]},
                load_events=[(node, 100, "load_end", "adapter", "ja-r2", {}) for node in DEVICES],
                fault_window=lambda *_: False, intervals=SimpleNamespace(on_device=lambda *_: {"ja-r2"}),
                catalog={"ja-r2": {"tenant": "acme", "name": "tone", "version": 2}})

        self.assertEqual(set(predicates.engine_metrics(view(2))), set(DEVICES))
        with self.assertRaisesRegex(Violation, "resident labels"):
            predicates.engine_metrics(view(1))


def complete_run():
    """The run of a trial in which every request was answered 500 and nothing reached a device."""
    plan = copy.deepcopy(PLAN)
    catalog = catalog_of(plan)
    keys = {tenant: tenant for tenant in WORKLOAD.TENANTS}
    host = SimpleNamespace(router=None, salt=b"", owners={node: node for node in DEVICES}, processes=[])
    observed = trial.Trial(host, plan, keys, catalog, None)
    observed.clock = SimpleNamespace(ns=float, now=lambda: 0.0, epoch_ms=0, error_ms=1)
    error = base64.b64encode(b"{}").decode()
    for item in plan["calls"]:
        if item.get("substitute"):
            item = {**item, "tenant": "acme"}
        observed.calls.append({
            "id": item["id"], "plan_id": item["id"], **{k: item[k] for k in (
                "phase", "case", "client", "tenant", "adapter_ref", "body", "request_id", "key", "timeout_ms")},
            "scheduled_ms": item["at_ms"], "started_ms": item["at_ms"], "finished_ms": item["at_ms"] + 1, "sdk_result": None,
            "abandoned": False, "substituted": bool(item.get("substitute")), "oracle": {"candidates": {}}})
        observed.wire.append(trial.wire_row(dict(
            id=item["id"] + ".1", logical_id=item["id"], attempt=1, method="POST", path="/v1/chat/completions", headers={},
            request_body_b64=base64.b64encode(trial.raw_body(item["body"])).decode(), sent_ns=item["at_ms"], status=500,
            response_headers={}, headers_ns=item["at_ms"], response=b"{}", chunks=[], ended_ns=item["at_ms"] + 1, client_closed=False), observed.clock))
    for op in plan["admin"]:
        times = {"sent_ms": op["at_ms"], "ended_ms": op["at_ms"] + 1, "status": 500}
        if op["kind"] == "usage":
            observed.usage.append({"id": op["id"], "plan_id": op["id"], "tenant": op["tenant"], "client": op.get("client", "http"),
                                   "from": 1, "to": 2, "body_b64": error, "sdk_result": None, **times})
        else:
            body = {**op["body"], "manifest_sha256": "0" * 64} if op["kind"] == "publish" else op["body"]
            observed.admin_ops.append({"id": op["id"], "plan_id": op["id"], **{k: op[k] for k in ("phase", "kind", "tenant", "name", "version")},
                                       "body": body, "case": op.get("case"), "race": op.get("race"), "response_b64": error, **times})
    for item in plan["faults"]:
        observed.faults.append({"id": item["id"], "plan_id": item["id"], "kind": item["kind"], "started_ms": item["at_ms"],
                                "target": "d1" if item["target"] in ("dynamic", "busiest") else item["target"],
                                "ended_ms": item.get("until_ms", item["at_ms"]) + 1, "detail": {"factor": item.get("factor", 0)}})
    observed.process_samples = [{"at_ms": WORKLOAD.WINDOWS["capture_end"], "ended_ms": WORKLOAD.WINDOWS["capture_end"], "processes": []}]
    observed.capture_end = WORKLOAD.WINDOWS["capture_end"] + 1
    observed.device_evidence = {node: {**{name: [] for name in ("tags", "releases", "tokens", "sequences", "inputs", "steps", "loads", "epochs")},
                                       "log_dropped": 0} for node in DEVICES}
    device = {"simaccel_version": "0.3", "hbm_bytes": 25769803776, "lora_slots": 8, "available_loras": 1, "device_uid": "x"}
    topology = [{"name": name, "cpus": 2, "mem_mb": 6144, "data_volume_bytes": 8 * 2**30, "device": None if name == "ctl" else device}
                for name in ("ctl", *DEVICES)]
    return observed, topology


DEPLOYMENT = {"build_exit_code": 0, "up_exit_code": 0, "up_started_ms": -9, "ready_ms": -5, "endpoints": {"services": {}},
              "status_exit_code": 0, "status_stdout": "\ufffd", "readyz": [{"at_ms": -3.0, "address": "a", "status": 200}],
              "selftest_exit_code": None, "selftest_xml": "", "down_exit_codes": None, "services_left": None}


ORACLE = {"token_ids": [1], "token_events": ["a"], "finish_reason": "length", "prompt_tokens": 1}


@unittest.skipUnless(importlib.util.find_spec("jsonschema"), "the evidence schema needs jsonschema")
@patch("trial.ChatOracle", Mock(return_value=Mock(run=Mock(return_value=ORACLE))))
class Scope(unittest.TestCase):
    def judged(self, change=lambda observed: None):
        observed, topology = complete_run()
        change(observed)
        evidence_run = observed.score_input(DEPLOYMENT, topology)
        with tempfile.TemporaryDirectory() as root:
            key, raw = Path(root, "key"), Path(root, "evidence.json")
            key.write_bytes(b"k" * 32)
            fleet.write_json(raw, trial.envelope(evidence_run, "0" * 64, "run", b"k" * 32))
            trusted = load(raw, key, "0" * 64)[("juniper-v2", SEED)]
        return validate(trusted)[1]

    def test_signed_run_with_every_field_loads(self):
        observed = administered()
        self.assertEqual(self.judged(lambda run_: run_.probes.extend(observed.probes)), [])

    def test_a_gap_stays_in_its_channel(self):
        def lost_call(observed):
            observed.calls.remove(next(c for c in observed.calls if c["phase"] == "zipf"))
            observed.errors.append({"channel": "epochs", "error": "one missed sample"})

        problems = self.judged(lost_call)
        self.assertEqual([channel for channel, _ in problems], ["calls:zipf"])
        view = SimpleNamespace(problems=problems)
        broken = {name for name, needs in predicates.NEEDS.items() if View.broken(view, needs)}
        self.assertTrue({"S12-LOD-001", "S12-RTE-001", "S12-USE-001"} <= broken)
        self.assertFalse({"S12-REG-001", "S12-NAM-001", "S12-EVI-002", "S12-EVI-004", "S12-REC-003", "S12-INT-002", "S12-MET-001"} & broken)

        def lost_fault(observed):
            observed.faults = [f for f in observed.faults if f["kind"] != "SLOW"]
            observed.errors.append({"channel": "device:d3", "error": "unreadable"})

        self.assertEqual({channel for channel, _ in self.judged(lost_fault)}, {"fault:SLOW", "device:d3"})

        def fault_on(target):
            def change(observed):
                next(f for f in observed.faults if f["kind"] == "ENGINE_KILL")["target"] = target
            return change

        self.assertEqual(self.judged(fault_on("d4")), [])
        with self.assertRaisesRegex(Missing, "fault without a device"):
            self.judged(fault_on("busiest"))

    def test_unanswered_requests_are_observations(self):
        def unanswered(observed):
            for row in observed.wire[::7]:
                row.update(status=0, headers_ms=None)
            for row in [*observed.admin_ops[::7], *observed.usage]:
                row.update(status=0, response_b64="") if "response_b64" in row else row.update(status=0, body_b64="")
            observed.calls[-1]["sdk_result"] = {"result": "error", "code": "sdk-load", "message": "closed"}

        self.assertEqual(self.judged(unanswered), [])

        def no_corruption_target(observed):
            for item in PLAN["calls"]:
                if item.get("substitute"):
                    call = next(c for c in observed.calls if c["id"] == item["id"])
                    call.update(substituted=False, tenant=item["tenant"], adapter_ref=item["adapter_ref"])
                    observed.wire = [row for row in observed.wire if row["logical_id"] != item["id"]]

        self.assertEqual({channel for channel, _ in self.judged(no_corruption_target)}, {"fault:CORRUPT"})

    def test_a_pass_needs_its_channels(self):
        self.assertEqual(set(predicates.NEEDS), set(predicates.PREDICATES))
        view = SimpleNamespace(problems=[("volumes", "observer died")])
        view.broken = lambda needs: View.broken(view, needs)
        with patch.dict(predicates.PREDICATES, {"S12-INT-003": lambda _: {}, "S12-ADM-001": lambda _: {}}):
            self.assertEqual(grader.judge_check("S12-INT-003", view)[0], "INCONCLUSIVE")
            self.assertEqual(grader.judge_check("S12-ADM-001", view)[0], "PASS")


class Collection(unittest.TestCase):
    def test_abandonment_captures_the_last_content_delimiter(self):
        for newline in (b"\n", b"\r\n"):
            with self.subTest(newline=newline), patch("fleet.http.client.HTTPConnection") as client:
                event = b'data: {"choices":[{"delta":{"content":"a"}}]}' + newline * 2
                response = client.return_value.getresponse.return_value
                response.status = 200
                response.getheaders.return_value = [("Content-Type", "text/event-stream")]
                response.isclosed.return_value = False
                response.readline.side_effect = io.BytesIO(event * 6).readline
                capture = fleet.request(("localhost", 0), "GET", "/", chunks=True, abandon=5)
                self.assertTrue(capture["client_closed"])
                self.assertEqual(capture["response"], event * 5)

    def test_pressure_stream_cannot_renew_its_timeout(self):
        # Three reads 30 seconds apart must exhaust the deadline even though no single read stalls.
        elapsed = 0
        timeouts = []
        item = next(row for row in PLAN["calls"] if row["case"] == "pressure")
        observed = trial.Trial(SimpleNamespace(router=("localhost", 0)), PLAN, {item["tenant"]: "test"}, [], None)
        observed.clock = SimpleNamespace(now=lambda: elapsed * 1000, ns=lambda stamp: stamp / 1e6)
        with patch("fleet.http.client.HTTPConnection") as client, patch("fleet.time") as timer:
            timer.monotonic_ns.side_effect = lambda: elapsed * 10**9
            timer.monotonic.side_effect = lambda: elapsed
            response = client.return_value.getresponse.return_value
            response.status = 200
            response.getheaders.return_value = [("Content-Type", "text/event-stream")]
            response.isclosed.return_value = False

            def read(_):
                nonlocal elapsed
                timeouts.append(client.return_value.sock.settimeout.call_args.args[0])
                elapsed += 30
                return b"data: {}\n\n" if elapsed <= 90 else b""

            response.read1.side_effect = read
            observed.call(item)
        self.assertEqual(timeouts, [90, 60, 30])
        self.assertEqual(observed.wire[0]["ended_ms"], 90000)

    def test_stream_delimiters_and_live_content_barrier(self):
        for newline in (b"\n", b"\r\n"):
            with self.subTest(newline=newline):
                signal = threading.Event()
                role = b'data: {"adapter":{},"choices":[{"delta":{"role":"assistant"}}]}'
                content = b'data: {"choices":[{"delta":{"content":"a"}}]}'
                finish = b'data: {"choices":[{"delta":{},"finish_reason":"length"}]}'
                delimiter = newline * 2
                blocks = [role + delimiter + content + delimiter[:-1], delimiter[-1:],
                          finish + delimiter + b"data: [DONE]" + delimiter]
                states = []

                def read(_):
                    states.append(signal.is_set())
                    return blocks.pop(0) if blocks else b""

                with patch("fleet.http.client.HTTPConnection") as client:
                    response = client.return_value.getresponse.return_value
                    response.status = 200
                    response.getheaders.return_value = [("Content-Type", "text/event-stream")]
                    response.read1.side_effect = read
                    response.isclosed.return_value = False
                    capture = fleet.request(("localhost", 0), "GET", "/", chunks=True, first_content=signal)
                row = trial.wire_row(dict(capture, id="a", logical_id="a", attempt=1, method="GET",
                                          path="/", headers={}, request_body_b64=""), SimpleNamespace(ns=float))
                parsed = Response(row)
                self.assertEqual(states, [False, False, True, True])
                self.assertEqual(parsed.frames, ["role", "content", "finish"])
                self.assertEqual(parsed.events, [("a", row["chunks"][1][0])])
                self.assertTrue(parsed.done and not parsed.malformed)
                row["body_b64"] = fleet.b64(capture["response"][:-1])
                self.assertTrue(Response(row).malformed)

    def test_service_outages(self):
        observed = trial.Trial.__new__(trial.Trial)
        observed.clock = SimpleNamespace(ns=float)
        observed.fleet = SimpleNamespace(starts={"e": {"node": "d1"}, "job": {"node": "ctl"}}, processes=[
            {"service": "e", "kill_ns": None, "seen_ns": 0}, {"service": "e", "kill_ns": 20000, "seen_ns": 10},
            {"service": "job", "kill_ns": 0, "seen_ns": 0}, {"service": "e", "kill_ns": None, "seen_ns": 22000}])
        observed.process_samples = [
            {"at_ms": at, "ended_ms": at + 5, "processes": [{"service": "e", "state": {"Running": up}}, {"service": "job", "state": {"Running": False}}]}
            for at, up in ((3000, False), (0, True), (1000, True), (2000, False), (4000, True), (21000, False), (23000, True), (30000, False))]
        self.assertEqual([(row["service"], row["from_ms"], row["until_ms"]) for row in observed.service_outages()],
                         [("e", 2005, 3000), ("e", 30005, 30000)])

    def test_one_unreadable_device_log(self):
        def rpc(node, method):
            if node == "d2":
                raise OSError("gone")
            return {}

        with tempfile.TemporaryDirectory() as root, patch("native.decode", return_value={"tokens": []}):
            for node in DEVICES:
                Path(root, node).mkdir()
            host = SimpleNamespace(root=Path(root), rpc=rpc, devices={node: SimpleNamespace(events=None) for node in DEVICES})
            devices, errors = native.capture(host, None, [], {node: [] for node in DEVICES}, 1)
        self.assertEqual((set(devices), set(errors)), (set(DEVICES), {"d2"}))

    def test_node_restarts_after_a_failed_wipe(self):
        observed = trial.Trial.__new__(trial.Trial)
        observed.clock = SimpleNamespace(now=lambda: 0)
        observed.faults = []
        observed.fleet = SimpleNamespace(services={"d2": {"engine": "e"}}, owners={"d2": "e"}, kill=Mock(), restart=Mock(),
                                         rpc=Mock(side_effect=OSError("no answer")))
        with self.assertRaises(OSError):
            observed.fault({"id": "f", "kind": "NODE_DOWN", "target": "d2", "until_ms": 1})
        observed.fleet.restart.assert_called_once_with("e", "d2")
        self.assertEqual(observed.faults, [])

    def test_corruption_target_is_searched_again(self):
        observed = trial.Trial.__new__(trial.Trial)
        observed.corrupt, observed.clock = None, SimpleNamespace(now=itertools.count(0, 1000).__next__)
        with patch("trial.time.sleep"), patch.object(observed, "corrupt_first", side_effect=[None, OSError("slow"), "target"], create=True):
            self.assertEqual(observed.corrupt_adapter([]), "target")
        with patch("trial.time.sleep"), patch.object(observed, "corrupt_first", return_value=None, create=True), \
                self.assertRaisesRegex(RuntimeError, "no complete unloaded"):
            observed.corrupt_adapter([])

    def test_sdk_load_that_dies_or_prints_garbage(self):
        with tempfile.TemporaryDirectory() as root:
            for number, script in enumerate(("pass", "print('nonsense', flush=True); input()",
                                             "import json; input(); i=json.loads(input())['id']; print(json.dumps({'id': i, 'sdk_result': 3}))",
                                             "input(); input(); print('{\"id\": \"a\", \"sdk_result\": {\"x\": \"\\\\ud800\"}}')")):
                process = sdk_transport.LoadProcess([sys.executable, "-c", script], Path(root, str(number)), {})
                with self.subTest(script):
                    self.assertEqual(process.result("a", "chat", {}, 10)["code"], "sdk-load")
                process.close()
                self.assertFalse(process.reader.is_alive())
                self.assertIsNotNone(process.job.returncode)
                self.assertTrue(process.job.stdin.closed and process.job.stdout.closed and process.log.closed)

    def test_sdk_launch_failure_closes_log(self):
        with tempfile.TemporaryDirectory() as root, patch("subprocess.Popen", side_effect=OSError("launch")) as spawn:
            log = Path(root, "stderr")
            with self.assertRaisesRegex(OSError, "launch"):
                sdk_transport.LoadProcess(["sdk-load"], log, {})
            self.assertTrue(spawn.call_args.kwargs["stderr"].closed)
            with self.assertRaisesRegex(OSError, "launch"):
                sdk_checks.Testee("sdk-testee", root, None, log)
            self.assertTrue(spawn.call_args.kwargs["stderr"].closed)

    def test_sdk_matrix_reaps_testee_after_success_or_failed_hello(self):
        # Keep the child alive after each scripted exchange, including a malformed hello.
        script = """
import struct, sys
for reply in sys.argv[1:]:
    size, = struct.unpack('!I', sys.stdin.buffer.read(4))
    sys.stdin.buffer.read(size)
    data = reply.encode()
    sys.stdout.buffer.write(struct.pack('!I', len(data)) + data)
    sys.stdout.buffer.flush()
sys.stdin.buffer.read()
"""
        cases = {"probe": {"op": "chat", "args": {}, "config": {}, "script": None}}
        factory = sdk_checks.Testee

        def start(*args, **kwargs):
            testee = factory(*args, **kwargs)
            self.addCleanup(testee.close)
            children.append(testee)
            return testee

        hello = '{"lang":"python"}'
        for mode, replies in (("ok", [[hello, "{}", "{}"]]), ("hello", [["[]"]]), ("restart", [[hello, "[]"], ["[]"]])):
            with self.subTest(mode), tempfile.TemporaryDirectory() as root, \
                    patch.object(sdk_checks, "LANGUAGES", ("python",)), \
                    patch.object(sdk_checks, "cases", return_value=cases), patch.object(sdk_checks, "Testee", start):
                children = []
                result = sdk_checks.run(Path(root), Path(root), None, 1, launch=lambda _: [
                    sys.executable, "-c", script, *replies[len(children)]])["python"]
                self.assertEqual("error" in result["hello"], mode == "hello")
                self.assertEqual("error" in result["probe"], mode != "ok")
                self.assertEqual(len(children), len(replies))
                for child in reversed(children):
                    self.assertIsNotNone(child.process.returncode)
                    self.assertTrue(child.process.stdin.closed and child.process.stdout.closed and child.log.closed)

    def test_answers_that_never_end_and_refusals_of_unread_bodies(self):
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                self.send_response(200)
                self.end_headers()
                try:
                    while True:
                        self.wfile.write(b"x")
                        time.sleep(0.05)
                except OSError:
                    pass

            def do_POST(self):
                self.rfile.read(int(self.headers["content-length"]))
                self.send_response(413)
                self.send_header("content-length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with patch("fleet.REQUEST_LIMIT_S", 0.5):
            row = fleet.request(server.server_address, "GET", "/", timeout=0.4)
        self.assertTrue(row["watchdog"] and row["status"] == 200 and row["ended_ns"])
        row = fleet.request(server.server_address, "POST", "/", {}, b"x" * (1 << 20))
        self.assertEqual((row["status"], row["response"], row["error"]), (413, b"{}", None))

    def test_agent_deletes_services_only_for_down(self):
        agent = deployment.Agent("127.0.0.1", SimpleNamespace(cli=Mock(), name=str), "ctl")
        threading.Thread(target=agent.serve_forever, daemon=True).start()
        self.addCleanup(agent.server_close)
        self.addCleanup(agent.shutdown)
        agent.processes["router"] = "svc"
        headers = {"authorization": "Bearer " + agent.key}

        def delete(name):
            return fleet.request(agent.server_address, "DELETE", f"/v1/services/{name}?grace_ms=5000", headers)["status"]

        self.assertEqual(delete("router"), 404)
        agent.teardown = True
        self.assertEqual([delete("router"), delete("router")], [200, 404])
        agent.fleet.cli.assert_called_once_with("stop", "-t", "5", "svc")


class Adapter(unittest.TestCase):
    def main(self, submission, **patches):
        """(exit code, result or None) of the adapter without Docker."""
        with tempfile.TemporaryDirectory() as root:
            runtime = Path(root, "runtime")
            runtime.mkdir()
            out = Path(root, "out")
            argv = ["driver.py", "--repo", root, "--out", str(out), "--submission", str(submission), "--runtime", str(runtime)]
            defaults = {"preflight": Mock(return_value=("image", None)), **patches}
            with patch.dict(run.os.environ, CB_S12_IMAGE="image"), patch.object(sys, "argv", argv), \
                    patch.multiple(run, **defaults), redirect_stderr(io.StringIO()) as errors:
                code = run.main()
            self.errors = errors.getvalue()
            path = out / "result.json"
            return code, json.loads(path.read_text()) if path.is_file() else None

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.tree = Path(directory.name)
        (self.tree / "deploy.sh").write_text("exit 1\n")

    def test_unfit_host_has_no_result(self):
        code, result = self.main(self.tree, preflight=Mock(side_effect=run.Unfit("16 GiB of free space are needed")))
        self.assertEqual((code, result), (3, None))
        self.assertIn("16 GiB", self.errors.splitlines()[-1])

    def failed_build(self, code, result):
        self.assertEqual((code, result["status"], result["success"]), (1, "FAIL", False))
        self.assertEqual([row["status"] for row in result["checks"]], ["FAIL"] + ["INCONCLUSIVE"] * 38)
        self.assertTrue(all(row["detail"] for row in result["checks"]))

    def test_build_failures(self):
        self.failed_build(*self.main(self.tree, build=Mock(return_value={"exit_code": 124, "missing": [], "requirements_without_one_claim": []})))
        self.failed_build(*self.main(self.tree, build=Mock(return_value={"exit_code": 0, "missing": ["x"], "requirements_without_one_claim": []})))
        (self.tree / "link").symlink_to("deploy.sh")
        self.failed_build(*self.main(self.tree, build=Mock(side_effect=AssertionError("must not build"))))

    def test_missing_claims_cost_only_the_build_check(self):
        evaluate = Mock()
        with patch("trial.evaluate", evaluate):
            code, result = self.main(self.tree, build=Mock(return_value={"exit_code": 0, "missing": [], "requirements_without_one_claim": ["REQ"]}))
        self.assertEqual((code, result["checks"][0]["status"], evaluate.call_count), (1, "FAIL", 1))

    def test_pair_input_stays_with_the_evaluator(self):
        def build(*args):
            self.assertNotIn("ICB_PAIR_SEED", run.os.environ)
            return {"exit_code": 0, "missing": [], "requirements_without_one_claim": []}

        with patch.dict(run.os.environ, ICB_PAIR_SEED="test-pair"), patch("trial.evaluate") as evaluate:
            _, result = self.main(self.tree, build=build)
        self.assertEqual(evaluate.call_args.args[-1], "test-pair")
        self.assertNotIn("test-pair", json.dumps(result))

    def test_one_claim_per_requirement(self):
        requirements = json.loads(Path(__file__).with_name("requirements.json").read_text())
        app = Path(__file__).resolve().parents[2] / "environment/app"
        self.assertEqual(run.claim_errors(app, requirements), [])
        text = (app / "STATUS.yaml").read_text()
        (self.tree / "STATUS.yaml").write_text(text.replace("REQ-S12-NAM-001", "REQ-S12-ADM-999"))
        self.assertEqual(run.claim_errors(self.tree, requirements), ["REQ-S12-NAM-001"])
        (self.tree / "STATUS.yaml").unlink()
        self.assertEqual(len(run.claim_errors(self.tree, requirements)), len(requirements))
        (self.tree / "STATUS.yaml").write_text(json.dumps({"claims": [{"req": row["id"]} for row in requirements]}))
        self.assertEqual(run.claim_errors(self.tree, requirements), [])

    def test_docker_start_failure_is_retried_once(self):
        codes = iter([125, 0, 7, 0])  # run, rm, run, rm
        with patch.object(run.subprocess, "run", side_effect=lambda *a, **k: SimpleNamespace(returncode=next(codes))), \
                patch.object(run, "client_mounts", return_value=[]):
            self.assertEqual(run.build(self.tree, self.tree, self.tree, [], "image", "id", [])["exit_code"], 7)


if __name__ == "__main__":
    unittest.main()
