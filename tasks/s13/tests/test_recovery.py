# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Recovery checks against observations of a modelled platform. No Docker, workload processes or device services."""
from base64 import b64decode, b64encode
from collections import defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "grading"))
from common import ROOT, canonical, latency, split_tolerance
from evidence import ENDING, View, WORKLOAD
from grader import outcome
from predicates import V1, V2, drain_order
from recovery import CUT, rollout_recovery, router_recovery, usage_recovery
import simtok_ref

EPOCH = 1800000000000
STARTS = {"rec-low": 20000, "rec-high": 40000, "rec-outage": 60000, "rec-cut": 70000, "rec-restored": 80000,
          "rec-new": 105000, "rec-transition": 130000, "rec-final": 170000}
WEIGHTS = {"low": (5000, 0), "high": (25000, 100), "new": (90000, 0), "end": (115000, 100)}
KILL = 70650
ACCEPTED = 133005
PROMPT = 3


def body_of(call, ident, served, tokens, complete=True):
    """The response body and its content type for a number of delivered tokens."""
    usage = dict(prompt_tokens=PROMPT, completion_tokens=tokens, total_tokens=PROMPT + tokens)
    if not call["body"]["stream"]:
        return canonical(dict(id=ident, halyard=served, usage=usage,
                              choices=[dict(message=dict(content="x" * tokens), finish_reason="length")])), "application/json"
    events = [dict(id=ident, halyard=served, choices=[dict(delta=dict(role="assistant"))])]
    events += [dict(choices=[dict(delta=dict(content="x"))])] * tokens
    if complete:
        events += [dict(choices=[dict(delta={}, finish_reason="length")]), dict(usage=usage, choices=[])]
    raw = b"".join(b"data: " + canonical(event) + b"\n\n" for event in events)
    return raw + (b"data: [DONE]\n\n" if complete else b'data: {"cho'), "text/event-stream"


def observe(plan="canary-rollback", lost=()):
    """The evidence of a platform whose router loses the named state in the crash: sessions, weight, responses, usage, begun
    (the sessions without a completed call) or keys (the bodies of the calls that have not completed)."""
    v = View.__new__(View)
    v.plan, v.seed = plan, 712
    v.catalog = simtok_ref.Catalog(ROOT / "contracts/release-catalog.json")
    v.prompt = lambda call, release: [1] * PROMPT
    v.oracle = lambda call, release, adapter: dict(token_ids=[9] * call["body"]["max_tokens"])
    v.devices = ("r1", "r2", "r3", "r4")
    v._parsed, v.by_tag, v.legs, v.loads = {}, defaultdict(list), defaultdict(list), defaultdict(list)
    run = v.run = dict(epoch_ms=EPOCH, capture_end_ms=200000, control=[], usage_queries=[])
    stable, target = (V1, V2) if plan == "canary-rollback" else (V2, V1)

    calls = [c for c in WORKLOAD.subtrials(v.seed, plan) if c["phase"].startswith("rec-")]
    for call in calls:
        at = STARTS[call["phase"]] + call["offset_ms"]
        call.update(started_ms=at, finished_ms=at + 20, abort_after_events=call.get("abort_after_events"))
        if call["case"].startswith("cut-"):
            call["finished_ms"] = KILL + 5
    sessions, responses, ledger, bodies = {}, {}, {}, {}
    admitted = {}
    confirmed, crashed = set(), False  # Sessions with a completed call.
    for call in sorted(calls, key=lambda c: c["started_ms"]):
        at, tag, unit = call["started_ms"], call["request_id"], (call["tenant"], call["key"])
        if at > KILL and not crashed:
            crashed = True
            for name, state in (("sessions", sessions), ("responses", responses), ("usage", ledger)):
                if name in lost:
                    state.clear()
            if "begun" in lost:
                sessions = {name: release for name, release in sessions.items() if name in confirmed}
            if "keys" in lost:
                bodies = {unit: bodies[unit] for unit in responses}
        if bodies.setdefault(unit, call["body"]) != call["body"]:
            call["sdk_result"] = '{"result":"error"}'
            v.legs[call["id"]].append(dict(
                id=tag, status=409, sent_ms=at + 1, ended_ms=at + 19, response_headers={"x-halyard-definite": "true"},
                body_gzip_b64=b64encode(gzip.compress(canonical({"error": {"code": "idempotency_conflict"}}))).decode()))
            continue
        admitted.setdefault(unit, EPOCH + at + 1)
        ended = at >= ACCEPTED
        weight = max((sent, value) for sent, value in WEIGHTS.values() if sent < at)[1]
        if "weight" in lost and crashed and at < WEIGHTS["new"][0]:
            weight = 0
        replay = unit in responses
        if replay:
            release, raw, kind = responses[unit]
        else:
            if call["model"] in (V1, V2):
                release = call["model"]
            elif ended:
                release = V2
            else:
                release = sessions.get(call["session"]) or (target if weight else stable)
            adapter = v.catalog.adapter_for(release) if call["model"].endswith(":support") else None
            served = dict(release=release, adapter=adapter, template=v.catalog.template_of(release), tokenizer="simtok-v0")
            cut = call["case"].startswith("cut-")
            tokens = call["abort_after_events"] or (4 if cut else call["body"]["max_tokens"])
            complete = not cut and not call["abort_after_events"]
            raw, kind = body_of(call, "c-" + tag, served, tokens, complete)
            produced = tokens if complete else tokens + 3
            v.by_tag[tag].append(dict(tag=tag, device="r1" if release == V1 else "r3", epoch=1, opened_ms=at + 2,
                                      closed_ms=call["finished_ms"], model_release=release, lora_release=adapter,
                                      tokens=[[PROMPT - 1 + i, 9, at + 3] for i in range(produced)],
                                      prefill=[[0, PROMPT, at + 3]]))
            sessions.setdefault(call["session"], release)
            if complete:
                confirmed.add(call["session"])
                responses[unit] = release, raw, kind
            if not cut:
                row = ledger.setdefault(unit, dict(tenant=unit[0], unit_key=unit[1], unit_id=2 ** 54 + len(ledger),
                                                   admitted_ms=admitted[unit], requests=1))
                row.update(release=release, adapter=adapter, template=served["template"], prompt_tokens=PROMPT,
                           completion_tokens=tokens)
        adapter = v.catalog.adapter_for(release) if call["model"].endswith(":support") else None
        headers = {"content-type": kind, "x-halyard-release": release, "x-halyard-adapter": adapter or "-",
                   "x-halyard-template": v.catalog.template_of(release)}
        if replay:
            headers["x-halyard-replay"] = "true"
        interrupted = call["abort_after_events"] or call["case"].startswith("cut-")
        result = dict(result="error" if interrupted else "ok")
        if call["abort_after_events"]:
            result["code"] = "cancelled"
        call["sdk_result"] = json.dumps(result)
        v.legs[call["id"]].append(dict(id=tag, status=200, sent_ms=at + 1, ended_ms=call["finished_ms"] - 1,
                                       first_event_ms=at + 2 if call["body"]["stream"] else None,
                                       client_closed=bool(call["abort_after_events"]),
                                       request_body_b64=b64encode(canonical(call["body"])).decode(),
                                       response_headers=headers, body_gzip_b64=b64encode(gzip.compress(raw)).decode()))
    run["calls"] = calls

    def control(label, at, status, body):
        run["control"].append(dict(label=label, sent_ms=at, ended_ms=at + 10, status=status, response_body=body))

    verb = ENDING[plan]
    pending, terminal = ("finalizing", "finalized") if verb == "rec-finalize" else ("rolling_back", "rolled_back")

    def rollout(state, weight=100, accepted=ACCEPTED):
        return dict(id="ro-2", from_release=stable, to_release=target, weight=weight, state=state,
                    accepted_at_ms=EPOCH + accepted)

    earlier = dict(id="ro-1", from_release=V1, to_release=V2, weight=50, state="rolled_back", accepted_at_ms=EPOCH - 9000)
    created, refused = dict(earlier, state="active"), {"error": {"code": "rollout_conflict"}}
    control("create", -9000, 201, created)
    control("create-conflict", -8900, 409, refused)
    for step, (at, weight) in WEIGHTS.items():
        control("rec-weight-" + step, at, 200, rollout("active", weight, at))
    control("rec-list-before", 116000, 200, dict(data=[earlier, rollout("active", 100, 115000)]))
    control(verb, ACCEPTED - 5, 202, rollout(pending))
    for at, status, state, busy in ((136000, 0, None, "starting"), (137000, 200, pending, "starting"),
                                    (146000, 200, terminal, "serving"), (171000, 200, terminal, "serving")):
        replicas = [dict(name=name, state=busy if name in ("r1", "r2") else "serving", resident=[V2], adapters=[], serving=[V2])
                    for name in v.devices]
        if at < 171000:
            control("rec-status", at, status, state and rollout(state))
        control("rec-placement", at + 20, status, state and dict(stable=V2, rollout="ro-2", replicas=replicas))
    control("rec-repeat-transition", 172000, 202, rollout(pending))
    control("rec-repeat-create", 172100, 201, created)
    control("rec-repeat-conflict", 172200, 409, refused)
    control("rec-list-after", 172300, 200, dict(data=[earlier, rollout(terminal)]))

    for name in v.devices:
        first = V1 if name in ("r1", "r2") else V2
        events = [(-9500, "load_end", first)]
        if first == V1:
            events += [(133500, "unload", V1), (133600, "load_start", V2), (142000, "load_end", V2)]
        v.loads[name] = [dict(at_ms=at, event=event, release=release, epoch=1) for at, event, release in events]

    def fault(target, scope, at, pid, ended=None):
        return dict(kind="SIGKILL", signal=9, target=target, scope=scope, started_ms=at, ended_ms=ended, pid=pid)

    run["faults"] = [fault("billing", "edge-recovery", 55000, 7, 110000), fault("router", "edge-recovery", KILL, 10),
                     fault("router", "edge-recovery", KILL + 950, 11),
                     fault("controller", "control-recovery", 134010, 12), fault("r1", "control-recovery", 134200, 20)]
    run["faults"][0]["billing_health"] = dict(status=200, at_ms=112000)
    starts = [dict(pid=10, at_ms=-1000), dict(pid=11, at_ms=KILL + 250), dict(pid=13, at_ms=KILL + 1200)]
    run["router_restarts"] = [dict(scope="edge-recovery", state="running", status=200, at_ms=at, starts=starts[:n])
                              for n, at in ((2, KILL + 900), (3, KILL + 1850))]
    run["engine_starts"] = [dict(replica="r1", pid=20, at_ms=-1000), dict(replica="r1", pid=21, at_ms=134500)]
    edge = {(c["tenant"], c["key"]) for c in calls if c["phase"] not in ("rec-transition", "rec-final")}
    run["ledger_snapshots"] = [dict(label="final", exit_code=0, at_ms=190000, rows=list(ledger.values()))]
    run["record_queries"] = [dict(label="recovered", tenant=tenant, sent_ms=122000, status=200, body=dict(
        next_cursor=None, data=[dict(row, total_tokens=row["prompt_tokens"] + row["completion_tokens"])
                                for unit, row in ledger.items() if unit in edge and unit[0] == tenant]))
        for tenant in ("acme", "globex")]
    return v


def case(v, name):
    return next(c for c in v.run["calls"] if c["case"] == name)


def exchange(v, label):
    return [row for row in v.run["control"] if row["label"] == label]


def captured(v, call):
    return gzip.decompress(b64decode(v.final(call)["body_gzip_b64"]))


def capture(v, call, raw):
    v.final(call)["body_gzip_b64"] = b64encode(gzip.compress(raw)).decode()


def replay(v, call):
    """The call is a replay from now on."""
    v.final(call)["response_headers"]["x-halyard-replay"] = "true"
    v.by_tag[call["request_id"]].clear()


class RecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runs = {plan: observe(plan) for plan in ENDING}

    def verdict(self, predicate, mutate=None, plan="canary-rollback"):
        v = deepcopy(self.runs[plan])
        if mutate:
            mutate(v)
        return outcome(predicate, v)

    def assertVerdict(self, predicate, mutate, state, pattern=""):
        observed, detail = self.verdict(predicate, mutate)
        self.assertEqual(observed, state, detail)
        self.assertIn(pattern, str(detail))

    def test_compliant_platform(self):
        for plan in ENDING:
            for predicate in (router_recovery, usage_recovery, rollout_recovery):
                with self.subTest(plan=plan, check=predicate.__name__):
                    state, detail = self.verdict(predicate, plan=plan)
                    self.assertEqual(state, "PASS", detail)

    def test_state_that_the_router_loses(self):
        for plan in ENDING:
            for lost, pattern in (("sessions", "served by"), ("weight", "served by"), ("responses", "not a replay"),
                                  ("begun", "served by"), ("keys", "the call failed")):
                with self.subTest(plan=plan, lost=lost):
                    v = observe(plan, (lost,))
                    state, detail = outcome(router_recovery, v)
                    self.assertEqual(state, "FAIL", detail)
                    self.assertIn(pattern, detail)
                    # Wrong routing is not a billing defect.
                    if lost != "responses":
                        self.assertEqual(outcome(usage_recovery, v)[0], "PASS")
            state, detail = outcome(usage_recovery, observe(plan, ("usage",)))
            self.assertEqual(state, "FAIL", detail)
            self.assertIn("0 records", detail)

    def test_router_readiness_and_commands(self):
        def restart(index, **change):
            return lambda v: v.run["router_restarts"][index].update(change)

        for mutate, state, pattern in (
                (restart(0, status=503), "FAIL", "did not become ready"),
                (restart(0, starts=[dict(pid=10, at_ms=-1000)]), "FAIL", "did not become ready"),
                (restart(1, status=503), "FAIL", "did not become ready"),
                (restart(0, at_ms=KILL + 60001), "FAIL", "was ready"),
                (lambda v: exchange(v, "rec-weight-new")[0].update(status=409), "FAIL", "rec-weight-new answered 409"),
                (lambda v: case(v, "fresh-0").update(sdk_result='{"result":"error"}'), "FAIL", "the call failed"),
                (lambda v: v.run["faults"][0].update(ended_ms=90000), "INCONCLUSIVE", "not down"),
                (lambda v: (v.run["faults"].pop(2), v.run["router_restarts"].pop()), "INCONCLUSIVE", "a second time"),
                (lambda v: v.run["calls"].remove(case(v, "pin-old")), "INCONCLUSIVE", "scenarios missing")):
            with self.subTest(pattern):
                self.assertVerdict(router_recovery, mutate, state, pattern)

    def test_streams_around_the_kill(self):
        def finish(v, names):
            """The named streams ended just before the kill, and their repetitions are replays."""
            for name in names:
                call, again = case(v, name), case(v, "again-" + name)
                call["sdk_result"] = '{"result":"ok"}'
                capture(v, call, captured(v, again))
                replay(v, again)

        self.assertVerdict(router_recovery, lambda v: finish(v, ("cut-0",)), "PASS")
        self.assertVerdict(router_recovery, lambda v: finish(v, CUT), "INCONCLUSIVE", "had ended")

        def hidden_end(text):
            """The router had stored the response, but the client saw only its first events."""
            def mutate(v):
                call, again = case(v, "cut-0"), case(v, "again-cut-0")
                raw = captured(v, again)
                capture(v, call, raw[:raw.index(b"finish_reason")])
                capture(v, again, raw.replace(b'"content":"x"', b'"content":"%s"' % text))
                replay(v, again)
            return mutate

        self.assertVerdict(router_recovery, hidden_end(b"x"), "PASS")
        self.assertVerdict(router_recovery, hidden_end(b"y"), "FAIL", "continues another response")
        self.assertVerdict(router_recovery, lambda v: v.final(case(v, "cut-4"))["response_headers"].update({"x-halyard-release": V1}),
                           "FAIL", "had begun with")

    def test_first_event_and_connection_must_bracket_the_kill(self):
        def mutate(name, **fields):
            return lambda v: v.final(case(v, name)).update(fields)

        for change in (mutate("cut-0", first_event_ms=None), mutate("cut-0", first_event_ms=KILL+1),
                       mutate("cut-1", ended_ms=KILL-5), mutate("cut-2", status=502),
                       lambda v: capture(v, case(v, "cut-3"), b"data: {"),
                       lambda v: capture(v, case(v, "cut-0"), captured(v, case(v, "cut-0")).replace(
                           b"simtok-v0", b"wrong-tokenizer")),
                       lambda v: v.legs[case(v, "cut-4")["id"]].clear()):
            with self.subTest(change):
                self.assertNotEqual(self.verdict(router_recovery, change)[0], "PASS")

    def test_cancellations_need_ingress_and_adapter_evidence(self):
        def ignored(v):
            case(v, "aborted-0")["sdk_result"] = '{"result":"ok"}'

        def missing_close(v):
            v.final(case(v, "aborted-1"))["client_closed"] = False

        def too_early(v):
            call = case(v, "aborted-0")
            raw = captured(v, call)
            capture(v, call, raw[:raw.rindex(b'"content"')])

        for predicate in (router_recovery, usage_recovery):
            for change in (ignored, missing_close, too_early):
                with self.subTest(check=predicate.__name__, change=change.__name__):
                    self.assertNotEqual(self.verdict(predicate, change)[0], "PASS")

    def test_another_body_under_the_key_of_an_open_call(self):
        def executed(v):
            call = case(v, "conflict-aborted")
            v.by_tag[call["request_id"]].append(dict(tag=call["request_id"]))

        self.assertVerdict(router_recovery, executed, "FAIL", "another body under the key")
        self.assertVerdict(router_recovery, lambda v: v.final(case(v, "conflict-cut"))["response_headers"].clear(),
                           "FAIL", "another body under the key")

    def test_recovery_deadline_uses_first_healthy_response(self):
        # Billing is released at 110 s but the first successful health response arrives at 112 s.
        for index in (0, 1):
            def sent(at):
                return lambda v: v.run["record_queries"][index].update(sent_ms=at)

            self.assertVerdict(usage_recovery, sent(121999.9), "INCONCLUSIVE", "too early")
            self.assertVerdict(usage_recovery, sent(122000), "PASS")
            self.assertVerdict(usage_recovery, sent(122000.5), "PASS")
        self.assertVerdict(usage_recovery, lambda v: v.run["faults"][0].pop("billing_health"),
                           "INCONCLUSIVE", "missing billing health")
        self.assertVerdict(usage_recovery, lambda v: v.run["faults"][0]["billing_health"].update(at_ms=109999),
                           "INCONCLUSIVE", "missing billing health")
        self.assertVerdict(usage_recovery, lambda v: v.run["faults"][0]["billing_health"].update(status=503),
                           "FAIL", "did not become healthy")
        self.assertVerdict(usage_recovery, lambda v: v.run["router_restarts"][-1].update(status=503),
                           "INCONCLUSIVE", "router readiness")

    def test_charges(self):
        def row(v, name):
            key = case(v, name)["key"]
            return next(r for q in v.run["record_queries"] for r in q["body"]["data"] if r["unit_key"] == key)

        def both(name, **change):
            def mutate(v):
                key = case(v, name)["key"]
                row(v, name).update(change)
                next(r for r in v.run["ledger_snapshots"][0]["rows"] if r["unit_key"] == key).update(change)
            return mutate

        def twice(v):
            data = v.run["record_queries"][0]["body"]["data"]
            data.append(deepcopy(data[0]))

        def unknown(v):
            v.run["record_queries"][0]["body"]["data"].append(dict(unit_key="other"))

        for mutate, state, pattern in (
                # The repeated call completed. The charge of its first, interrupted attempt does not stand for it.
                (both("aborted-0", completion_tokens=5), "FAIL", "completion_tokens=5"),
                (both("aborted-1", completion_tokens=60), "FAIL", "outside [6,9]"),
                (both("last", release=V1), "FAIL", "attributed to"),
                (both("last", template="hy-chat/1"), "FAIL", "attributed to"),
                (lambda v: v.final(case(v, "last"))["response_headers"].pop("x-halyard-release"), "FAIL", "canonical release"),
                (both("last", admitted_ms=EPOCH), "FAIL", "admitted_ms"),
                (both("cut-0", admitted_ms=EPOCH + STARTS["rec-restored"] + 1101), "FAIL", "admitted_ms"),
                (lambda v: row(v, "last").update(unit_id=1), "FAIL", "differs between"),
                (twice, "FAIL", "2 records"), (unknown, "FAIL", "not requested"),
                (lambda v: v.run["record_queries"][0].update(status=0, body=None), "FAIL", "status 0"),
                (lambda v: v.run["record_queries"][0].update(sent_ms=111000), "INCONCLUSIVE", "too early"),
                (lambda v: v.run["record_queries"].pop(), "INCONCLUSIVE", "records after the outage")):
            with self.subTest(pattern):
                self.assertVerdict(usage_recovery, mutate, state, pattern)

    def test_rollout_state(self):
        def answer(label, status=200, index=-1, **change):
            def mutate(v):
                target = exchange(v, label)[index]
                target.update(status=status, response_body=dict(target["response_body"] or {}, **change))
            return mutate

        def load(name, release, at, event="load_start"):
            def mutate(v):
                v.loads[name].append(dict(at_ms=at, event=event, release=release, epoch=2))
                v.loads[name].sort(key=lambda e: e["at_ms"])
            return mutate

        def draining(v):
            for replica in exchange(v, "rec-placement")[1]["response_body"]["replicas"][:2]:
                replica["state"] = "draining"

        def empty(v):
            """A replica that is reported as serving, although its device has no release."""
            v.loads["r2"].pop()
            exchange(v, "rec-placement")[-1]["response_body"]["replicas"][1]["resident"] = []

        def endless(v):
            for polled in exchange(v, "rec-status")[2:]:
                polled["response_body"]["state"] = "finalizing"

        for name, mutate, pattern in (
                ("refused", answer(ENDING["canary-rollback"], 409), "answered 409"),
                ("forgotten", answer("rec-status", 404), "answered 404"),
                ("active again", answer("rec-status", state="active"), "rollout state 'active'"),
                ("accepted again", answer("rec-status", index=1, accepted_at_ms=EPOCH + 140000), "answered 200"),
                ("weight reset", answer("rec-status", index=1, weight=0), "answered 200"),
                ("other rollout", answer("rec-status", id="ro-3"), "answered 200"),
                ("endless", endless, "was not finalized"),
                ("retired release kept", load("r2", V1, 133550, "load_end"), "still holds"),
                ("retired release loaded by the new engine", load("r1", V1, 134700), "reloaded"),
                ("engine gone", lambda v: v.run["engine_starts"].pop(), "did not restart"),
                ("two drains", draining, "drain at the same time"),
                ("stable release", answer("rec-placement", stable=V1), "final placement"),
                ("empty replica", empty, "r2 ends as"),
                ("other rollout lost", lambda v: exchange(v, "rec-list-after")[0]["response_body"]["data"].pop(0), "rollout list"),
                ("create executed again", answer("rec-repeat-create", 201, id="ro-3"), "rec-repeat-create"),
                ("refusal not repeated", answer("rec-repeat-conflict", 201), "rec-repeat-conflict"),
                ("old release after the boundary", lambda v: v.final(late(v))["response_headers"].update({"x-halyard-release": V1}),
                 "after the transition"),
                ("failed call", lambda v: late(v).update(sdk_result='{"result":"error"}'), "calls failed")):
            with self.subTest(name):
                self.assertVerdict(rollout_recovery, mutate, "FAIL", pattern)
        # The documents leave open what the end of a transition does with the weight.
        self.assertVerdict(rollout_recovery, answer("rec-status", weight=0), "PASS")

        def unharmed(v):
            """No replica gave up the retired release, so the evaluator killed no engine."""
            v.run["faults"].pop()

        self.assertVerdict(rollout_recovery, unharmed, "INCONCLUSIVE", "no engine was killed")
        self.assertVerdict(rollout_recovery, lambda v: (unharmed(v), endless(v)), "FAIL", "was not finalized")

    def test_queued_before_grace_and_admitted_afterwards(self):
        def queued(v):
            call = late(v)
            call["started_ms"] = ACCEPTED + 100
            v.final(call)["response_headers"]["x-halyard-release"] = V1

        self.assertVerdict(rollout_recovery, queued, "FAIL", "after the transition")

    def test_fast_terminal_and_live_transition_are_distinct(self):
        def early(v):
            # A fast dual-resident implementation finished before either kill.
            for name in ("r1", "r2"):
                v.loads[name][2:] = []
                v.loads[name].insert(1, dict(event="load_end", release=V2, at_ms=0, epoch=1))
            status = exchange(v, "rec-status")
            status[0].update(sent_ms=133600, ended_ms=133610, status=200, response_body=status[-1]["response_body"])
            status[1]["response_body"] = status[-1]["response_body"]

        def pending(v):
            v.loads["r2"][1]["at_ms"] = 135000
            v.loads["r2"][2]["at_ms"] = 135100

        def between(v):
            pending(v)
            v.loads["r2"][1]["at_ms"] = 134100
            exchange(v, "rec-status")[1].update(status=503)

        for change, expected in ((early, ("terminal", "terminal")), (pending, ("pending", "pending")),
                                 (between, ("pending", "unobserved"))):
            status, info = self.verdict(rollout_recovery, change)
            self.assertEqual(status, "PASS", info)
            self.assertEqual((info["controller_phase"], info["engine_phase"]), expected)

    def test_transition_holds_the_leaving_release_with_streams(self):
        for plan in ENDING:
            calls = [c for c in self.runs[plan].run["calls"] if c["phase"] == "rec-transition"]
            self.assertEqual(len(calls), 76)
            draining = [c for c in calls if c["offset_ms"] < 3000 and c["body"]["stream"]
                        and c["body"]["max_tokens"] >= 1200]
            self.assertEqual({c["sdk"] for c in draining}, {"typescript", "python"})
            self.assertTrue(all(self.runs[plan].served(c)[0] == V1 for c in draining))

    def test_only_calls_on_the_killed_engine_are_exempt(self):
        kill = 134200

        def failing(device, opened=kill - 50, definite=False, sequence=True):
            def mutate(v):
                call = next(c for c in v.run["calls"] if c["phase"] == "rec-transition" and c["started_ms"] < kill)
                call.update(started_ms=kill - 100, finished_ms=kill + 10, sdk_result='{"result":"error"}')
                rows = v.by_tag[call["request_id"]]
                rows[0].update(device=device, opened_ms=opened)
                if not sequence:
                    rows.clear()
                v.final(call)["response_headers"].update({"x-halyard-definite": "true"} if definite else {})
            return mutate

        self.assertVerdict(rollout_recovery, failing("r1"), "PASS")
        self.assertVerdict(rollout_recovery, failing("r1", sequence=False), "PASS")
        self.assertVerdict(rollout_recovery, failing("r1", sequence=False, definite=True), "FAIL", "calls failed")
        self.assertVerdict(rollout_recovery, failing("r3"), "FAIL", "calls failed")

    def test_sequences_of_an_ended_epoch_are_not_open(self):
        """A killed engine leaves its sequences without a closing time. The Reset of the next process ends them."""
        def drain(epoch):
            v = SimpleNamespace(
                devices=("r1",), by_device={"r1": [dict(tag="c", opened_ms=100, closed_ms=None, epoch=1)]},
                loads={"r1": [dict(event="load_start", at_ms=500, epoch=epoch, release=V2)]},
                times={"create": 0}, main_calls=lambda: [],
                run=dict(calls=[dict(request_id="c")], placement=[], engine_starts=[dict(replica="r1", at_ms=300)],
                         device_epochs=[dict(device="r1", at_ms=900, epoch=2, cause="reset_rpc")]))
            return outcome(drain_order, v)

        self.assertEqual(drain(2)[0], "PASS")
        state, detail = drain(1)
        self.assertEqual(state, "FAIL")
        self.assertIn("open client sequences", detail)

    def test_scored_delays_and_split_tolerance(self):
        self.assertEqual([latency(ms) for ms in (None, 0, 1200, 5000, 65000)], [None, 5000, 5000, 5000, 65000])
        self.assertAlmostEqual(split_tolerance(0.5, 100), 0.2)
        self.assertEqual(split_tolerance(1, 100), 0.05)


def late(v):
    """A call of the transition phase that was admitted after the boundary."""
    return next(c for c in v.run["calls"] if c["phase"] == "rec-transition" and c["started_ms"] >= ACCEPTED + 6000)


if __name__ == "__main__":
    unittest.main()
