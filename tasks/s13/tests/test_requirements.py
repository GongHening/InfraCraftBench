"""Each requirement assertion accepts a compliant observation and rejects a violating one."""
from base64 import b64encode
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent / "grading"))
import billing_checks
from common import Missing, ROOT, Violation, canonical
import evidence
import grader
import predicates
from predicates import V1, V2
import sdk_checks

STOPS = ("stop-empty", "stop-list-empty", "stop-33-bytes", "stop-33-bytes-utf8", "stop-not-utf8")


def answer(status, body, definite=True):
    return dict(status=status, headers={"x-halyard-definite": "true"} if definite else {},
                body_b64=b64encode(json.dumps(body).encode()).decode())


def error(status, code, **options):
    return answer(status, {"error": {"code": code}}, **options)


def models(*releases):
    return answer(200, {"object": "list", "data": [{"id": name} for name in ("sim-7b", "sim-7b:support", *releases)]})


def view():
    """The parts of a run after canary-rollback that these predicates read."""
    results = {"auth": error(401, "invalid_api_key"), "invalid": error(400, "invalid_request"),
               "model": error(404, "model_not_found"), "models-list": models(V1), "tenant-isolation": answer(403, {})}
    calls = [dict(id=f"{case}-{i}", phase="existing-api", case=case, transport="http", http_result=result,
                  started_ms=0, scheduled_ms=0, body={}) for case, result in results.items() for i in range(4)]
    calls += [dict(id=f"{case}-{i}", phase="existing-api", case=case, transport="sdk", started_ms=0, scheduled_ms=0, body={})
              for case in ("normal", "stream", "unicode", "int64-seed") for i in range(4)]
    probes = [dict(error(400, "invalid_request"), name=name, request_id=name) for name in STOPS]
    probes += [dict(error(404, "model_not_found"), name="retired-release", request_id="retired"),
               dict(error(404, "model_not_found"), name="repeated-stops", request_id="repeated"),
               dict(models(V1), name="models"), dict(error(401, "invalid_api_key"), name="models-unauthorized"),
               dict(answer(200, "ok"), name="healthz")]
    xml = "".join(f'<testcase name="public.DeploymentTest.{name}"/>' for name in sorted(predicates.SELFTESTS))
    deployment = dict(started_ms=0, ready_ms=9, exit_code=0, selftest_exit_code=0, selftest_xml=f"<testsuite>{xml}</testsuite>",
                      endpoints=dict(services={name: ["x"] for name in ("llm", "admin", "billing", "metrics")}),
                      status=dict(exit_code=0, output='{"ready":true,"services":[{}]}\n'),
                      down=dict(exit_code=0, states={"edge/router": "stopped"}))
    replicas = [dict(name=f"r{i}", state="serving", resident=[V1], adapters=[], serving=[V1]) for i in range(1, 5)]
    run = dict(calls=calls, probes=probes, deployment=deployment, epoch_ms=0, control=[],
               adapters=[dict(phase="main", sdk="python", tenant="acme", problem=None)],
               placement=[dict(status=200, at_ms=1, body=dict(generated_at_ms=1, stable=V1, rollout=None, replicas=replicas))])
    return SimpleNamespace(run=run, plan="canary-rollback", success=lambda call: True, by_tag={}, devices=("r1", "r2", "r3", "r4"),
                           catalog=SimpleNamespace(releases=[V1, V2]))


def probe(v, name):
    return next(row for row in v.run["probes"] if row["name"] == name)


class PredicateTests(unittest.TestCase):
    def assertRejects(self, function, mutate, pattern):
        v = view()
        mutate(v)
        with self.assertRaisesRegex(Violation, pattern):
            function(v)

    def test_regression(self):
        with patch.object(predicates, "compare_output", lambda v, call: None):
            self.assertEqual(predicates.regression(view())["regression_calls"], 36)

            def deployment(**fields):
                return lambda v: v.run["deployment"].update(fields)

            def replace(name, value):
                return lambda v: probe(v, name).update(value)

            def direct(case, value):
                return lambda v: next(c for c in v.run["calls"] if c["case"] == case).update(http_result=value)

            xml = view().run["deployment"]["selftest_xml"]
            for mutate, pattern in (
                    (deployment(status=dict(exit_code=1, output="{}")), "status after up"),
                    (deployment(status=dict(exit_code=0, output="ready\n")), "did not print JSON"),
                    (deployment(status=dict(exit_code=0, output='{"ready":false,"services":[1]}')), "status printed"),
                    (deployment(down=dict(exit_code=1, states={})), "down ended with status 1"),
                    (deployment(down=dict(exit_code=0, states={"r1/engine": "running"})), "left .'r1/engine'. running"),
                    (deployment(selftest_xml=xml.replace("test_errors", "other")), "selftest lacks or skips"),
                    (deployment(selftest_xml=xml.replace('test_errors"/>', 'test_errors"><skipped/></testcase>')), "selftest lacks or skips"),
                    (lambda v: v.run["adapters"][0].update(problem="sdk-load exited with status 1"), "exited with status 1"),
                    (replace("healthz", answer(503, "")), "healthz"),
                    (replace("models", models(V1, V2)), "model list"),
                    (replace("models", models()), "model list"),
                    (replace("models-unauthorized", models(V1)), "unknown key"),
                    (direct("auth", error(401, "unauthorized")), "expected 401 invalid_api_key"),
                    (direct("model", error(404, "model_not_found", definite=False)), "X-Halyard-Definite")):
                with self.subTest(pattern):
                    self.assertRejects(predicates.regression, mutate, pattern)
            v = view()
            v.run["deployment"]["down"] = None
            with self.assertRaises(Missing):
                predicates.regression(v)

    def test_retired_release_is_not_served(self):
        def mixing(v):
            v.run["calls"] = [dict(id=str(i), transport="sdk", model=V1) for i in range(100)]
            v.sequences = lambda call: [dict(model_release=V1, lora_release=None)]
            v.served = lambda call: (V1, None, "hy-chat/1")
            return predicates.no_mixing(v)

        mixing(view())
        self.assertRejects(mixing, lambda v: probe(v, "retired-release").update(answer(200, {})), "retired release")
        self.assertRejects(mixing, lambda v: v.by_tag.update(retired=[{}]), "reached a device")

    def test_stop_values(self):
        vocab = SimpleNamespace(token_bytes=lambda token: "。".encode())

        def stops(v):
            v.vocab = vocab
            v.run["calls"] = [dict(id=str(i), phase="stop-strings", case="x", body={"max_tokens": 1}) for i in range(120)]
            v.oracle = lambda *args: dict(token_ids=[1], stops=[])
            return predicates.stop_strings(v)

        with patch.object(predicates, "compare_output", lambda v, call: V1), \
                patch.object(predicates.simtok_ref, "generation_events", lambda *args: ([], "length", 1, None)):
            stops(view())
            for name in STOPS:
                self.assertRejects(stops, lambda v: probe(v, name).update(answer(200, {})), name)
            self.assertRejects(stops, lambda v: probe(v, "repeated-stops").update(error(400, "invalid_request")),
                               "five equal stop strings")

    def test_response_identity(self):
        def pinning(v, **change):
            parsed = dict(halyard=dict(release=V1, adapter=None, template="t", tokenizer="simtok-v0"), model="sim-7b",
                          fingerprint=V1, id="c-1", headers={"x-idd-request-id": "r"})
            parsed.update(change)
            v.run["calls"] = [dict(id=str(i), request_id="r", model="sim-7b") for i in range(100)]
            v.catalog = SimpleNamespace(releases=[V1], template_of=lambda release: "t")
            v.served, v.final = lambda call: (V1, None, "t"), lambda call: None
            v.parsed = lambda leg: parsed
            v.sdk_result = lambda call: {"value": {"served": dict(release=V1, adapter=None, template="t")}}
            return predicates.pinning(v)

        pinning(view())
        for change in (dict(model=V1), dict(fingerprint="halyard-2.3"), dict(id=None), dict(headers={})):
            with self.subTest(change), self.assertRaises(Violation):
                pinning(view(), **change)

    def test_placement(self):
        predicates.placement_shape(view())

        def body(v):
            return v.run["placement"][0]["body"]

        for mutate in (lambda v: body(v).update(stable=V2), lambda v: body(v)["replicas"].pop(),
                       lambda v: body(v)["replicas"][0].update(state="ok"), lambda v: body(v)["replicas"][0].pop("serving"),
                       lambda v: body(v).pop("generated_at_ms")):
            self.assertRejects(predicates.placement_shape, mutate, "placement")

    def test_one_replica_drains_at_a_time(self):
        def drain(v, count):
            for row in v.run["placement"][0]["body"]["replicas"][:count]:
                row["state"] = "draining"
            v.run.update(calls=[], engine_starts=[], device_epochs=[])
            v.loads, v.times, v.main_calls = {}, {"create": 0}, lambda: []
            return predicates.drain_order(v)

        drain(view(), 1)
        with self.assertRaisesRegex(Violation, "at the same time"):
            drain(view(), 2)

    def test_control_errors(self):
        rollout = dict(family="sim-7b", from_release=V2, to_release=V1)

        def exchanges(**change):
            def row(label, status, code=None, **body):
                status, code = change.get(label.replace("-", "_"), (status, code))
                return dict(label=label, status=status, sent_ms=0, ended_ms=1, path="p", request_body={},
                            response_body={"error": {"code": code}} if code else body)

            transitions = [dict(state="active", weight=25, at_ms=0), dict(state="active", weight=100, at_ms=100),
                           dict(state="finalizing", weight=100, at_ms=200), dict(state="finalized", weight=100, at_ms=250)]
            created = dict(family="sim-7b", from_release=V1, to_release=V2, weight=25, state="active", id="a",
                           accepted_at_ms=0, transitions=transitions[:1])
            v = view()
            v.plan = "full-rollout-slow"
            v.run["placement"][0]["body"]["stable"] = V2
            v.run["control"] = [
                row("probe-invalid-weight", 400, "invalid_weight"), row("unauthorized", 401, "x"),
                row("probe-stable-release", 400, "invalid_release"), row("probe-list-after-invalid", 200, data=[]),
                row("create", 201, **created), row("create-replay", 201, **created),
                row("create-conflict", 409, "rollout_conflict"), row("weight-invalid", 400, "invalid_weight"),
                row("weight", 200, weight=100, state="active", accepted_at_ms=100, transitions=transitions[:2]),
                row("finalize", 202, state="finalizing", accepted_at_ms=200, transitions=transitions[:3]),
                row("get-unknown", 404, "not_found"),
                row("status", 200, state="finalized", id="a", accepted_at_ms=200, transitions=transitions),
                row("post-terminal-rollback", 409, "invalid_state"), row("post-terminal-finalize", 409, "invalid_state"),
                row("next-create", 201, **rollout), row("early-finalize", 409, "invalid_state")]
            for command in v.run["control"]:
                at = {"weight": 100, "finalize": 200, "status": 300}.get(command["label"], 0)
                command.update(sent_ms=at, ended_ms=at+1)
            return v

        predicates.control_api(exchanges())
        v = exchanges()
        predicates.control(v, "status")[0]["response_body"]["accepted_at_ms"] = 250
        predicates.control_api(v)
        for label in ("weight", "finalize", "status"):
            for value in (0, None, 500):
                v = exchanges()
                command = predicates.control(v, label)[0]
                command["response_body"]["accepted_at_ms"] = value
                with self.subTest(label=label, value=value), self.assertRaises(Violation):
                    predicates.control_api(v)
        v = exchanges()
        latest = predicates.control(v, "status")[0]["response_body"]
        latest["transitions"] = deepcopy(latest["transitions"])
        latest["transitions"][1]["at_ms"] += 1
        with self.assertRaises(Violation):
            predicates.control_api(v)
        for label in ("unauthorized", "probe_stable_release", "post_terminal_rollback", "post_terminal_finalize", "early_finalize"):
            with self.subTest(label), self.assertRaises(Violation):
                predicates.control_api(exchanges(**{label: (202, None)}))
        with self.assertRaises(Violation):
            predicates.control_api(exchanges(next_create=(409, "rollout_conflict")))

    def test_usage_event_needs_the_option(self):
        call = dict(id="c", body=dict(stream=True, stream_options=dict(include_usage=False)))
        leg = dict(text="", finish="stop", stream=True, events=[], usage=None, replay=False)
        v = SimpleNamespace(served=lambda c: (V1, None, "t"), catalog=SimpleNamespace(releases=[V1]), final=lambda c: None,
                            oracle=lambda *args: dict(text="", finish_reason="stop", events=[], token_ids=[2]),
                            parsed=lambda _: leg, prompt=lambda *args: [1], sequences=lambda _: [dict(tokens=[[0, 2, 1]])],
                            sdk_result=lambda c: dict(value=dict(text="", finish_reason="stop")))
        predicates.compare_output(v, call)
        leg["usage"] = dict(prompt_tokens=1)
        with self.assertRaisesRegex(Violation, "include_usage"):
            predicates.compare_output(v, call)

    def test_coverage_of_capacity_and_unload(self):
        v = view()
        v.run["calls"], v.main_calls, v.devices = [], lambda: [], ()
        with self.assertRaisesRegex(Missing, "100 successful"):
            predicates.memory_budget(v)
        v.times, v.catalog.adapter_for, v.run["capture_end_ms"] = {"rollback": 5}, lambda release: "a", 9
        with self.assertRaisesRegex(Missing, "on no device"):
            predicates.unload(v)

    def test_names_and_ledger_export(self):
        def names(v, legs=100):
            v.catalog.adapters, v.catalog.templates = [], ["t"]
            v.parsed = lambda leg: dict(headers={"x-halyard-release": V1, "x-halyard-adapter": "-", "x-halyard-template": "t"})
            v.run.update(wire=[dict(id="w", status=200)] * legs, metrics=[], usage_queries=[], ledger_snapshots=[dict(rows=[])],
                         control=[dict(error(400, "x"), label="probe-invalid-release", request_body={},
                                       response_body={"error": {"code": "invalid_release"}})] * 3)
            return v

        predicates.naming(names(view()))
        for absent in ("ledger_snapshots", "placement"):
            v = names(view())
            v.run[absent] = []
            with self.assertRaises(Missing):
                predicates.naming(v)
        with self.assertRaises(Missing):
            predicates.naming(names(view(), 99))

        def ledger(code, witnessed=20):
            v = view()
            calls = [dict(transport="sdk", tenant="t", key=str(i // 2), phase="billing-retry", abort_after_events=1,
                          finished_ms=0) for i in range(100)]
            for i, call in enumerate(calls):
                call.update(witnessed=i < witnessed, abort_after_events=1 if i < 24 else None)
            calls.extend(dict(calls[0], phase="rec-outage", key="edge") for _ in range(2))
            v.run.update(calls=calls, probes=[], ledger_snapshots=[dict(label="final", exit_code=code, at_ms=0, rows=[])])
            with patch.object(predicates, "unit_bounds", lambda *args: None), \
                    patch.object(predicates, "cancelled", lambda v, call: call["witnessed"]):
                predicates.billing(v)

        with self.assertRaisesRegex(Missing, "billing-retry subtrial incomplete"):
            ledger(0, witnessed=19)
        with self.assertRaisesRegex(Missing, "before settling"):
            ledger(0)
        with self.assertRaisesRegex(Violation, "export ended with status 2"):
            ledger(2)


class OfflineTests(unittest.TestCase):
    def sdk(self):
        """What two compliant testees answer in the retry cases."""
        script = sdk_checks.Script(1)
        out = {"script": script}
        for lang in sdk_checks.LANGS:
            frames, server = {"hello": {"lang": lang}}, []
            for case in sdk_checks.CHAT_CASES:
                sends, code, retryable = 1, None, False
                if case in ("definite-retry", "release-unavailable", "rate-limited"):
                    sends = 2
                elif case == "always-overloaded":
                    sends, code, retryable = 2, "overloaded", True
                elif case in ("ambiguous", "conflict", "reset", "timeout"):
                    code = {"ambiguous": "overloaded", "reset": "connection"}.get(case, case)
                ident = "%s-%s" % (case, lang)
                frames[case] = (dict(result="error", code=code, retryable=retryable, attempts=sends) if code else
                                dict(result="ok", attempts=sends, value=dict(
                                    served=sdk_checks.SERVED, request_id=ident, response_id="chatcmpl-" + ident,
                                    idempotency_key="key-%s-1" % lang)))
                for i in range(sends):
                    headers = {"idempotency-key": "6f0c1a52-6f0e-4c3e-8a52-0f6b1f6c2f11", "x-idd-request-id": ident,
                               "x-halyard-session": script.session, "x-halyard-retry": str(i)}
                    server.append(dict(request_id=ident, headers=headers, raw="{}", at=2.0 * i, end=2.0 * i))
            out[lang] = dict(frames=frames, server=server)
        return out

    def test_retry_cases(self):
        good = self.sdk()
        sdk_checks.retry_semantics(good)
        sdk_checks.parity(good)
        for case, change in (("rate-limited", dict(result="error", attempts=1)), ("always-overloaded", dict(retryable=False)),
                             ("always-overloaded", dict(attempts=3)), ("timeout", dict(code="connection")),
                             ("timeout", dict(attempts=2))):
            with self.subTest((case, change)):
                bad = deepcopy(good)
                bad["typescript"]["frames"][case].update(change)
                with self.assertRaises(Violation):
                    sdk_checks.retry_semantics(bad)
                with self.assertRaises(Violation):
                    sdk_checks.parity(bad)

    def test_parity_compares_the_case_and_not_the_language_suffix(self):
        for lang, field, value in (("python", "request_id", "usage-stream-typescript"), ("typescript", "response_id", "x")):
            bad = self.sdk()
            bad[lang]["frames"]["usage-stream"]["value"][field] = value
            with self.assertRaisesRegex(Violation, "incorrect"):
                sdk_checks.parity(bad)
        both = self.sdk()
        for lang in sdk_checks.LANGS:
            both[lang]["frames"]["usage"] = dict(result="lost", detail="same")
        with self.assertRaisesRegex(Violation, "no answer"):
            sdk_checks.parity(both)

    def test_a_lost_operation_does_not_stop_the_next_ones(self):
        started = []

        class Testee:
            def call(self, command):
                if command == "bad":
                    raise Violation("sdk-testee exited without a frame")
                return {"result": "ok"}

            def close(self):
                pass

        session = sdk_checks.Session(lambda frames: started.append(1) or Testee())
        for name in ("a", "bad", "b", *["bad"] * 9, "c"):
            session.call(name, name)
        self.assertEqual({k: v["result"] for k, v in session.frames.items()}, {"a": "ok", "bad": "lost", "b": "ok", "c": "lost"})
        self.assertEqual(len(started), 1 + sdk_checks.Session.RESTARTS)

    def test_token_count_names_its_release(self):
        catalog = sdk_checks.simtok_ref.Catalog(ROOT / "contracts/release-catalog.json")

        def count(reported):
            frames = {"count-0-" + r: dict(result="ok", value=dict(prompt_tokens="3", template=catalog.template_of(r),
                                                                   release=reported or r)) for r in (V1, V2)}
            results = {lang: dict(frames=dict(frames, hello={"lang": lang}), server=[]) for lang in sdk_checks.LANGS}
            with patch.object(sdk_checks.simtok_ref, "Vocab", lambda path: None), \
                    patch.object(sdk_checks.simtok_ref, "render", lambda *args: [1, 2, 3]):
                return sdk_checks.token_counts(dict(results, merges="m", script=SimpleNamespace(messages=[[]])))

        self.assertEqual(count(None), {"compared": 4})
        with self.assertRaises(Violation):
            count(V2)

    def test_build_products(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            for name in (*grader.ARTIFACTS, "catalog/release-catalog.json"):
                (target / name).parent.mkdir(parents=True, exist_ok=True)
                (target / name).touch(0o755)
            self.assertEqual(grader.missing_artifacts(target), [])
            (target / "catalog/release-catalog.json").unlink()
            (target / grader.ARTIFACTS[0]).chmod(0o644)
            self.assertEqual(grader.missing_artifacts(target), [grader.ARTIFACTS[0], "catalog/release-catalog.json"])

    def test_ingest_answers(self):
        class Settled(Exception):
            pass

        def ingest(accepted=None, conflict="event_conflict"):
            seen = {}

            class Service:
                def __init__(self, *args):
                    pass

                def request(self, method, path, body=None, token=None):
                    if token is None:
                        return 401, None
                    key = body.get("event_id", "malformed-")
                    if key.startswith("malformed-") and key != accepted or not key:
                        return 400, None
                    if key in seen:
                        return (200, None) if seen[key] == body else (409, {"error": {"code": conflict}})
                    seen[key] = body
                    return 201, None

                wait_ready = kill = stop = lambda self: None

            with tempfile.TemporaryDirectory() as directory, patch.object(billing_checks, "Service", Service), \
                    patch.object(billing_checks.time, "sleep", side_effect=Settled):
                billing_checks.ingest(None, Path(directory), {}, 1)

        with self.assertRaises(Settled):
            ingest()
        with self.assertRaisesRegex(Violation, "attempt 0 answered 201"):
            ingest(accepted="malformed-1/1")
        with self.assertRaisesRegex(Violation, "conflicting redelivery"):
            ingest(conflict="conflict")

    def test_malformed_events_break_one_rule_each(self):
        event = next(e for u in billing_checks.plan_units(1, 1000) for e in u["events"])
        rows = billing_checks.malformed_events(event)
        self.assertEqual(len(rows), 6)
        for name, row in rows.items():
            changed = {k for k in event if row.get(k, "absent") != event[k]} - {"event_id", "unit_key"}
            self.assertEqual(len(changed), 0 if name == "an empty event_id" else 1, name)


class GapTests(unittest.TestCase):
    """A run in which one part was not observed."""
    def run_without(self, *absent):
        seed, plan = 130021, "canary-rollback"
        starts = {}
        calls = []
        for call in (*evidence.WORKLOAD.main_trial(seed, plan), *evidence.WORKLOAD.subtrials(seed, plan)):
            phase = call["phase"]
            if phase in absent:
                continue
            start = 0 if phase == "main" else starts.setdefault(phase, 720000 + 10000 * len(starts))
            at = call["scheduled_ms"] if phase == "main" else start + call["offset_ms"]
            # The cancellation rule uses only the oracle length of the serving release.
            stops = {r: dict(release=r, token_ids=[1] * 64) for r in (V1, V2)} if call.get("abort_after_events") else {}
            if evidence.WORKLOAD.drain_probe(call):
                call["extra"] = {"drain_variant": 0}
                stops[V1] = dict(release=V1, token_ids=[1] * evidence.WORKLOAD.DRAIN_TOKENS)
            calls.append(dict(call, scheduled_ms=at, started_ms=at, finished_ms=at, transport=call.get("transport", "sdk"),
                              abort_after_events=call.get("abort_after_events"), sdk_result=None, http_result={}, oracle=stops))
        kill = 1 + seed % 4
        profile = dict(hbm_bytes=evidence.HBM_BYTES, block_tokens=16, lora_slots=8, kv_transfer=False, simaccel_version="0.3")
        names = ("edge", "r1", "r2", "r3", "r4")
        run = {name: [] for name in evidence.CHANNELS}
        run.update(plan=plan, seed=seed, epoch_ms=0, duration_ms=720000, clock_offset_error_ms=0, capture_begin_ms=-1,
                   capture_end_ms=9e6, gaps={}, subtrial_starts_ms=starts, calls=calls,
                   topology=[dict(name=n, cpus=4 if n == "edge" else 2, mem_mb=8192 if n == "edge" else 6144,
                                  device=None if n == "edge" else profile) for n in names],
                   selected=dict(killed_replica=f"r{kill}", slow_replica=None),
                   device_counters=[dict(device=n, opened_start=0, opened_end=0, sampled_start=0, sampled_end=0, log_dropped=0)
                                    for n in names[1:]],
                   engine_starts=[dict(replica=f"r{kill}", at_ms=0, pid=5)],
                   faults=[dict(scope="main", kind="SIGKILL", target=f"r{kill}", signal=9, pid=5, started_ms=300000),
                           dict(scope="billing-retry", kind="SIGKILL", target="billing", signal=9, pid=6, started_ms=800000),
                           dict(scope="durable-replay", kind="SIGKILL", target="router", signal=9, pid=7, started_ms=900000),
                           dict(scope="edge-recovery", kind="SIGKILL", target="billing", signal=9, pid=8, started_ms=910000, ended_ms=930000),
                           dict(scope="edge-recovery", kind="SIGKILL", target="router", signal=9, pid=9, started_ms=920000),
                           dict(scope="edge-recovery", kind="SIGKILL", target="router", signal=9, pid=12, started_ms=925000),
                           dict(scope="control-recovery", kind="SIGKILL", target="controller", signal=9, pid=10, started_ms=940000),
                           dict(scope="control-recovery", kind="SIGKILL", target="r1", signal=9, pid=11, started_ms=941000)],
                   router_restarts=[dict(scope="durable-replay"), *[dict(scope="edge-recovery", status=200)] * 2],
                   control=[dict(label=label, sent_ms=at, ended_ms=at, status=201 if label == "create" else 200,
                                 response_body=dict(accepted_at_ms=at))
                            for label, at in evidence.TRANSITIONS[plan]]
                   + [dict(label=evidence.ENDING[plan], sent_ms=935000, ended_ms=935000, status=202, response_body=None)])
        return run

    def missing(self, run):
        run["channel_seals"] = {name: dict(records=len(run[name]), dropped=0,
                                           sha256=hashlib.sha256(canonical(run[name])).hexdigest()) for name in evidence.CHANNELS}
        catalog = evidence.simtok_ref.Catalog(ROOT / "contracts/release-catalog.json")
        v = evidence.View(run, None, catalog)
        v.gaps.pop("oracle")  # This fixture has no oracle entries.
        return {name for name in evidence.NEEDS if v.missing(name)}

    def test_only_dependent_checks_lose_their_evidence(self):
        self.assertEqual(self.missing(self.run_without()), set())
        self.assertEqual(self.missing(self.run_without("rpl-offline")), {"S13-RPL-001"})
        self.assertEqual(self.missing(self.run_without("template-edge")),
                         {"S13-MIX-001", "S13-ORC-001", "S13-PRV-001", "S13-TPL-001", "S13-PIN-001", "S13-MEM-001", "S13-BIL-001"})
        run = self.run_without()
        run["gaps"]["ledger"] = "export not observed"
        self.assertEqual(self.missing(run), {"S13-BIL-001", "S13-NAM-001", "S13-RPL-001", "S13-BIL-003"})
        run = self.run_without()
        run["faults"].pop(1)
        self.assertEqual(self.missing(run), {"S13-BIL-001"})
        run = self.run_without()
        run["engine_starts"][0]["pid"] = 9
        self.assertEqual(self.missing(run), {"S13-DRN-001", "S13-RST-001", "S13-CTL-002"})

    def test_invalid_acceptance_windows_have_no_fallback(self):
        for label, affected in (("create", {"S13-SPL-001", "S13-DRN-001"}), ("weight", {"S13-SPL-001"}),
                                ("rollback", {"S13-SPL-001", "S13-STK-001", "S13-RBK-001",
                                              "S13-UNL-001", "S13-DIAG-002"})):
            run = self.run_without()
            row = next(r for r in run["control"] if r["label"] == label)
            row["response_body"]["accepted_at_ms"] += 5
            self.assertEqual(evidence.accepted_time(row, 0), row["ended_ms"] + 5)
            row["response_body"]["accepted_at_ms"] += 1
            with self.subTest(label=label):
                self.assertEqual(self.missing(run), affected)

    def test_recovery_evidence(self):
        edge, control = {"S13-RTR-001", "S13-BIL-003"}, {"S13-CTL-002", "S13-BIL-001"}
        self.assertEqual(self.missing(self.run_without("rec-cut")), edge)
        self.assertEqual(self.missing(self.run_without("rec-final")), control)

        def without(channel, scope, target=None):
            run = self.run_without()
            run[channel] = [row for row in run[channel] if (row["scope"], row.get("target")) != (scope, target)]
            return self.missing(run)

        self.assertEqual(without("faults", "edge-recovery", "router"), edge)
        self.assertEqual(without("faults", "edge-recovery", "billing"), edge)
        self.assertEqual(without("router_restarts", "edge-recovery"), edge)
        self.assertEqual(without("faults", "control-recovery", "controller"), control)
        # No engine is killed when no replica gives up the retired release. The check decides on the rollout.
        self.assertEqual(without("faults", "control-recovery", "r1"), set())
        # A router that is not ready after the first kill is not killed again. The check decides on what was seen.
        run = self.run_without()
        run["router_restarts"][1:] = [dict(scope="edge-recovery", status=503)]
        run["faults"] = [f for f in run["faults"] if f["pid"] != 12]
        self.assertEqual(self.missing(run), set())
        # The evaluator kills nothing when the transition is refused. The check decides on the refusal.
        run = self.run_without()
        run["faults"] = [f for f in run["faults"] if f["scope"] != "control-recovery"]
        run["control"][-1]["status"] = 409
        self.assertEqual(self.missing(run), set())

    def test_slowdown_needs_coverage_and_not_every_sample(self):
        def validate(samples):
            v = evidence.View.__new__(evidence.View)
            v.plan, v.seed = "full-rollout-slow", 130021
            slow = "r%d" % (1 + (v.seed // 7) % 4)
            v.run = dict(selected=dict(slow_replica=slow), fault_samples=[dict(s, device=slow) for s in samples],
                         faults=[dict(scope="main", kind="SLOW", target=slow, factor=4, started_ms=180000, ended_ms=360000)])
            v._validate_main_fault()

        samples = [dict(scheduled_ms=at, at_ms=at + 40, slow_factor=4 if 180000 <= at < 360000 else 1) for at in evidence.SLOW_PROBES]
        validate(samples)
        validate([s for s in samples if s["scheduled_ms"] % 50000])
        for bad in ([s for s in samples if not 240000 <= s["scheduled_ms"] < 255000], samples[4:], samples[:-3],
                    [dict(s, slow_factor=1) if s["scheduled_ms"] == 300000 else s for s in samples]):
            with self.assertRaises(Missing):
                validate(bad)

    def test_every_topology_check_declares_its_observations(self):
        checks = json.loads((ROOT / "checks.json").read_text())
        self.assertEqual(set(evidence.NEEDS), {c["id"] for c in checks if c["plans"] != ["local"]})

    def test_undeployed_and_unobserved_trials(self):
        checks = json.loads((ROOT / "checks.json").read_text())
        results = SimpleNamespace(definitions={c["id"]: c for c in checks}, rows={},
                                  pending=lambda: ["S13-RST-001", "S13-SLW-001"],
                                  record=lambda name, status, detail, seeds: results.rows.update(
                                      {name: {seed: state for seed, (state, _) in seeds.items()}}))
        with patch.object(evidence, "load", lambda *a: {("canary-rollback", 130027): Missing("malformed run")}), \
                patch.object(grader.simtok_ref, "Vocab", lambda merges: None):
            grader.evaluate_evidence(results, "e", "k", "h", "m", {("canary-rollback", 130021): "deploy.sh up ended with status 1"})
        self.assertEqual(results.rows, {
            "S13-RST-001": {130021: "FAIL", 130027: "INCONCLUSIVE", 130043: "INCONCLUSIVE"},
            "S13-SLW-001": dict.fromkeys((130021, 130027, 130043), "INCONCLUSIVE")})


if __name__ == "__main__":
    unittest.main()
