# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small reducer fixtures. No Docker, workload processes or device services."""
from base64 import b64decode, b64encode
from collections import Counter, defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "grading"))
from common import ROOT, canonical
from evidence import View, WORKLOAD
from grader import MODULES, outcome
from predicates import V1, V2
import simtok_ref


def fixture():
    # Exercise the real View helpers and gate with captured-format synthetic
    # observations. Envelope validation and deployment belong to the driver.
    v = View.__new__(View)
    v.plan = "canary-rollback"
    v.vocab = simtok_ref.Vocab(ROOT.parents[3] / "infrastructure/simaccel/simtok/vocab/simtok-v0.merges")
    v.catalog = simtok_ref.Catalog(ROOT / "contracts/release-catalog.json")
    v._prompts, v._parsed = {}, {}
    v.by_tag, v.legs, v.loads = defaultdict(list), defaultdict(list), defaultdict(list)
    v.devices = ("r1", "r2", "r3", "r4")
    epoch = 1800000000000
    run = v.run = dict(epoch_ms=epoch, capture_end_ms=90000, calls=[], sequences=[], control=[], metrics=[],
                       usage_queries=[], ledger_snapshots=[], record_queries=[])
    run["faults"] = [dict(scope="durable-replay", target="router", kind="SIGKILL", signal=9, started_ms=26000, pid=10)]
    run["router_restarts"] = [dict(scope="durable-replay", state="running", status=200, at_ms=27000,
                                   starts=[dict(pid=10, at_ms=-1000), dict(pid=11, at_ms=26500)])]

    def control(label, when, ident, state, status, weight=None):
        path = "/admin/v1/rollouts"
        body = {}
        if label.startswith("create"):
            body.update(family="sim-7b", to_release=V2)
        else:
            path += "/" + ident + ("" if label == "status" else "/" + label)
        if weight is not None:
            body["weight"] = weight
        response = dict(id=ident, state=state, weight=weight, from_release=V1, to_release=V2, accepted_at_ms=epoch+when)
        run["control"].append(dict(label="rpl-" + label, sent_ms=when, ended_ms=when+10, path=path, status=status,
                                   method="GET" if label == "status" else "POST", request_body=body, response_body=response))

    control("create-a", 0, "a", "active", 201, 100)
    control("rollback", 24000, "a", "rolling_back", 202)
    control("status", 25100, "a", "rolled_back", 200)
    control("create-b", 46000, "b", "active", 201, 0)
    control("weight", 60000, "b", "active", 200, 100)
    for release in (V2, "support-r6"):
        v.loads["r1"] += [dict(at_ms=at, event=event, release=release)
                          for at, event in ((500, "load_end"), (25000, "unload"), (47000, "load_end"))]
    v.loads["r1"].sort(key=lambda e: e["at_ms"])
    offsets = dict(original=11000, offline=31000, bind=57000, replay=71000, route=74000)
    errors = {"too-long": (400, "context_length_exceeded"), "conflict": (409, "idempotency_conflict")}
    counters, ledger, originals = Counter(), [], {}
    cases = {}
    for call in WORKLOAD.subtrials(712, v.plan):
        if not call["phase"].startswith("rpl-"):
            continue
        run["calls"].append(call)
        phase, case = call["phase"][4:], call["case"]
        cases[case] = call
        when = offsets[phase] + call["offset_ms"]
        tag, body = call["request_id"], call["body"]
        call.update(started_ms=when, finished_ms=when+20, extra={"authenticated": True}, oracle={})
        headers = {"x-idd-request-id": tag, "idempotency-key": call["key"], "x-halyard-session": call["session"]}
        response = {"x-idd-request-id": tag}
        status = 200
        if case in errors:
            status, code = errors[case]
            response["x-halyard-definite"] = "true"
            raw = canonical({"error": {"code": code}})
            call["sdk_result"] = '{"result":"error"}'
        else:
            release = V1 if case in {"bind-s", "other-tenant", "sticky-s"} else V2
            adapter = v.catalog.adapter_for(release) if body["model"].endswith(":support") else None
            template = v.catalog.template_of(release)
            served = dict(release=release, adapter=adapter, template=template, tokenizer="simtok-v0")
            prompt = v.prompt(call, release)
            oracle_key = release + "|" + (adapter or "-")
            call["oracle"][oracle_key] = dict(stops=v.catalog.effective_stops(release, None),
                                              token_ids=[2], prompt_tokens=len(prompt), finish_reason="stop",
                                              prompt_sha256=simtok_ref.prompt_digest(prompt))
            unit = call["tenant"], call["key"]
            replay = unit in originals
            original = originals.setdefault(unit, tag)
            response.update({"x-halyard-release": release, "x-halyard-adapter": adapter or "-",
                             "x-halyard-template": template})
            if replay:
                response["x-halyard-replay"] = "true"
            else:
                seq = dict(tag=tag, opened_ms=when+2, tokens=[[len(prompt)-1, 2, when+10]],
                           prefill=[[0, len(prompt), when+5]], model_release=release, lora_release=adapter)
                v.by_tag[tag].append(seq)
                run["sequences"].append(seq)
                ledger.append(dict(unit_id=2**54+len(ledger), tenant=unit[0], unit_key=unit[1], requests=1,
                                   admitted_ms=epoch+when+1, release=release, adapter=adapter, template=template,
                                   prompt_tokens=len(prompt), completion_tokens=1))
            usage = dict(prompt_tokens=len(prompt), completion_tokens=1, total_tokens=len(prompt)+1)
            value = dict(text="", finish_reason="stop", usage={k:str(n) for k,n in usage.items()})
            call["sdk_result"] = json.dumps(dict(result="ok", value=value))
            if body["stream"]:
                response["content-type"] = "text/event-stream"
                events = [dict(id=original, halyard=served, choices=[dict(delta=dict(role="assistant"))]),
                          dict(choices=[dict(delta=dict(content=""))]),
                          dict(choices=[dict(delta={}, finish_reason="stop")]), dict(usage=usage, choices=[])]
                raw = b"".join(b"data: " + canonical(e) + b"\n\n" for e in events) + b"data: [DONE]\n\n"
            else:
                raw = canonical(dict(id=original, halyard=served, usage=usage,
                                     choices=[dict(message=dict(content=""), finish_reason="stop")]))
            if phase != "original":
                for metric, n in (("requests", 1), ("prompt_tokens", len(prompt)), ("completion_tokens", 1)):
                    counters[phase, release, metric] += n
        v.legs[tag].append(dict(id=tag, sent_ms=when+1, ended_ms=when+19, request_headers=headers,
                                request_body_b64=b64encode(canonical(body)).decode(), status=status,
                                response_headers=response, body_gzip_b64=b64encode(gzip.compress(raw)).decode()))
    for label, at in (("pre-replay", 28000), ("post-retired", 44000), ("post-replay", 87000)):
        lines = []
        for release in (V1, V2):
            for metric in ("requests", "prompt_tokens", "completion_tokens"):
                n = sum(value for (phase, r, k), value in counters.items() if r == release and k == metric
                        and offsets[phase] < at)
                labels = f'release="{release}"' + (',model="sim-7b",outcome="success"' if metric == "requests" else "")
                lines.append(f"halyard_{metric}_total" + "{" + labels + "} " + str(n))
        run["metrics"].append(dict(label=label, service="router", quiescent=True, at_ms=at, status=200, text="\n".join(lines)))
    run["ledger_snapshots"].append(dict(label="final", rows=ledger, exit_code=0, at_ms=89000))
    for tenant in ("acme", "globex"):
        run["usage_queries"].append(dict(tenant=tenant, label="post-replay", sent_ms=88000))
        for label, sent in (("original", 23000), ("retired", 45000), ("active", 88000)):
            records = [dict(row, total_tokens=row["prompt_tokens"]+1) for row in ledger
                       if row["tenant"] == tenant and row["admitted_ms"] < epoch+sent]
            run["record_queries"].append(dict(label=label, sent_ms=sent, tenant=tenant, status=200,
                                              body=dict(data=records, next_cursor=None),
                                              **{"from":epoch//1000, "to":epoch//1000+100}))
    return v, cases


class DurableReplayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base = fixture()
        checks = json.loads((ROOT / "checks.json").read_text())
        check = next(c for c in checks if c["id"] == "S13-RPL-001")
        module, fn = check["entrypoint"].split(":")
        cls.gate = staticmethod(getattr(MODULES[module], fn))

    def test_missing_response_id_on_both_sides(self):
        # Preserve equality of the original and both replays so that the
        # rejection depends on the missing identifier, not on a changed body.
        for session in ("s", "t"):
            for identity in ({}, {"id": None}, {"id": ""}):
                with self.subTest(session=session, identity=identity):
                    v, calls = deepcopy(self.base)
                    for stage in ("write", "retired", "replay"):
                        call = calls[stage + "-" + session]
                        leg = v.final(call)
                        raw = gzip.decompress(b64decode(leg["body_gzip_b64"]))
                        first, sep, rest = raw.partition(b"\n\n")
                        prefix = b"data: " if call["body"]["stream"] else b""
                        obj = json.loads(first.removeprefix(prefix))
                        obj.pop("id")
                        obj.update(identity)
                        raw = prefix + canonical(obj) + sep + rest
                        leg["body_gzip_b64"] = b64encode(gzip.compress(raw)).decode()
                    state, detail = outcome(self.gate, v)
                    self.assertEqual(state, "FAIL", detail)
                    self.assertIn("missing original response id", detail)

    def test_device_work_across_probe(self):
        for stage, opened, prefill, tokens, expected in (
            ("before rollout A", -100, [[0, 1, -50]], [[0, 2, -10]], "PASS"),
            ("creating A", 1, [], [], "FAIL"),
            ("writing originals", 11005, [], [], "FAIL"),
            ("prior sequence during rollback", -100, [[0, 1, 24500]], [], "FAIL"),
            ("restart", 26300, [], [], "FAIL"),
            ("before B admission", -100, [], [[0, 2, 47000]], "FAIL"),
            ("B traffic", 74005, [], [], "FAIL"),
            ("after last scrape", 87001, [], [], "PASS"),
        ):
            with self.subTest(stage=stage):
                v, _ = deepcopy(self.base)
                seq = dict(tag="sys:extra", opened_ms=opened, prefill=prefill, tokens=tokens)
                v.run["sequences"].append(seq)
                v.by_tag[seq["tag"]].append(seq)
                state, detail = outcome(self.gate, v)
                self.assertEqual(state, expected, detail)

    def test_fresh_tag_cannot_cover_later_background_work(self):
        v, calls = deepcopy(self.base)
        v.sequences(calls["write-s"])[0]["prefill"].append([0, 1, 47000])
        state, detail = outcome(self.gate, v)
        self.assertEqual(state, "FAIL", detail)
        self.assertIn("outside the fresh request", detail)

    def test_outcomes(self):
        for mutation in ("none", "missing", "same-pid", "reload", "lost-response", "late-rebind", "wrong-id",
                         "hidden-generation", "execution", "conflict", "double-charge", "new-unit", "metrics"):
            with self.subTest(mutation=mutation):
                v, calls = deepcopy(self.base)
                if mutation == "missing":
                    v.run["record_queries"].pop()
                elif mutation == "same-pid":
                    v.run["router_restarts"][0]["starts"][-1]["pid"] = 10
                elif mutation == "reload":
                    v.loads["r4"].append(dict(event="load_start", release=V2, at_ms=33000))
                elif mutation == "lost-response":
                    v.final(calls["retired-s"])["status"] = 400
                elif mutation == "late-rebind":
                    v.final(calls["sticky-s"])["response_headers"]["x-halyard-release"] = V2
                elif mutation == "wrong-id":
                    leg = v.final(calls["retired-t"])
                    raw = gzip.decompress(b64decode(leg["body_gzip_b64"]))
                    leg["body_gzip_b64"] = b64encode(gzip.compress(canonical(dict(json.loads(raw), id="new")))).decode()
                elif mutation == "hidden-generation":
                    v.run["sequences"].append(dict(tag="sys:extra", opened_ms=32000, tokens=[], prefill=[]))
                elif mutation == "execution":
                    v.by_tag[calls["replay-s"]["id"]].append(deepcopy(v.run["sequences"][0]))
                elif mutation == "conflict":
                    v.final(calls["conflict"])["status"] = 400
                elif mutation == "double-charge":
                    ledger = v.run["ledger_snapshots"][0]["rows"]
                    ledger.append(deepcopy(ledger[0]))
                elif mutation == "new-unit":
                    v.run["record_queries"][0]["body"]["data"][0]["unit_id"] += 1
                elif mutation == "metrics":
                    v.run["metrics"][1]["text"] = v.run["metrics"][0]["text"]
                expected = {"none": "PASS", "missing": "INCONCLUSIVE"}.get(mutation, "FAIL")
                state, detail = outcome(self.gate, v)
                self.assertEqual(state, expected, detail)


if __name__ == "__main__":
    unittest.main()
