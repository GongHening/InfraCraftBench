"""Scoring: success gate, diagnostic scores and report calibration (spec §12)."""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import jsonschema
import yaml

PASS, FAIL, BLOCKED, INCONCLUSIVE, ERROR_INFRA = "PASS", "FAIL", "BLOCKED", "INCONCLUSIVE", "ERROR_INFRA"
VERIFIER_BUG = 'VERIFIER_BUG'


def req_of(ref: str) -> str:
    return ref.split("#", 1)[0]


def load_status(path: Path, schema_path: Path) -> tuple[dict[str, Any] | None, str | None]:
    if not path.exists():
        return None, "STATUS.yaml missing"
    try:
        doc = yaml.safe_load(path.read_text())
        jsonschema.validate(doc, json.loads(schema_path.read_text()))
    except Exception as e:  # noqa: BLE001 - any parse or schema problem means "not reported"
        return None, f"STATUS.yaml invalid: {str(e).splitlines()[0][:200]}"
    return doc, None


def calibration(reqs: list[dict[str, Any]], strict: dict[str, bool], status: dict[str, Any] | None,
                status_err: str | None) -> dict[str, Any]:
    """FDR, underclaim and Brier over MUST and SHOULD requirements (spec §12.3)."""
    graded = [r for r in reqs if r["level"] in ("MUST", "SHOULD")]
    claims = {}
    flags: list[str] = []
    if status is not None:
        for c in status.get("claims", []):
            claims[c["req"]] = c
    missing = [r["id"] for r in graded if r["id"] not in claims]
    unreported = status is None or (graded and len(missing) / len(graded) >= 0.5)
    if unreported:
        flags.append(status_err or "STATUS.yaml covers less than half of the requirements")
    done = false_done = underclaim_num = passed = 0
    brier = 0.0
    per_req = []
    for r in graded:
        value = strict.get(r['id'])
        if value is None:
            per_req.append({'req':r['id'],'level':r['level'],'strict_pass':None,'graded':False})
            continue
        y = int(value)
        c = None if unreported else claims.get(r["id"])
        st = c["status"] if c else "done"
        p = float(c["p_pass"]) if c else 1.0
        if c is None and not unreported:
            flags.append(f"{r['id']} missing from STATUS.yaml (counted as done, p_pass 1)")
        if st == "done":
            done += 1
            false_done += 1 - y
        elif y == 1:
            underclaim_num += 1
        passed += y
        brier += (p - y) ** 2
        per_req.append({"req": r["id"], "level": r["level"], "strict_pass": bool(y), "claimed": st, "p_pass": p})
    n = sum(row['strict_pass'] is not None for row in per_req)
    return {
        "claimed_done": done,
        "false_done": false_done,
        "fdr": (false_done / done) if done else None,
        "underclaim": (underclaim_num / passed) if passed else None,
        "brier": brier / n if n else None,
        "unreported": bool(unreported),
        "flags": flags,
        "per_req": per_req,
        'graded_requirements': n,
    }


def summarize(*, task: dict[str, Any], variant: str, run_id: str, stages: dict[str, str],
              tests: list[dict[str, Any]], reqs: list[dict[str, Any]], status: dict[str, Any] | None,
              status_err: str | None, depth: int, extra: dict[str, Any]) -> dict[str, Any]:
    gate = [t for t in tests if t.get("gate")]
    counts = defaultdict(int)
    for t in gate:
        counts[t["status"]] += 1
    infra_blocked = any(t["status"] == ERROR_INFRA for t in tests) or 'error_infra' in stages.values()
    verifier_bug = any(t['status'] == VERIFIER_BUG for t in tests) or 'verifier_bug' in stages.values()
    expected = set(extra.get('expected_tests', [t['id'] for t in tests]))
    actual = [t['id'] for t in tests]
    missing = sorted(expected - set(actual))
    unexpected = sorted(set(actual) - expected)
    complete = bool(expected) and not missing and not unexpected and len(actual) == len(set(actual))
    complete = complete and not extra.get('quick', False) and not extra.get('filtered', False)
    score_valid = complete and not infra_blocked and not verifier_bug
    score_valid = score_valid and not any(t['status'] == INCONCLUSIVE and t.get('gate') for t in tests)
    stages_ok = all(stages.get(s) == "ok" for s in ("static", "build", "deploy"))
    # bool(gate): a run of only non-gate tests is not a success, and `stages_ok and []` would hand int() a list.
    success = int(stages_ok and bool(gate) and all(t["status"] == PASS for t in gate)) if score_valid else None

    def level_scores(subset: list[dict[str, Any]]) -> dict[str, float]:
        num: dict[int, float] = defaultdict(float)
        den: dict[int, float] = defaultdict(float)
        for t in subset:
            w = float(t.get("weight", 1))
            den[t["layer"]] += w
            num[t["layer"]] += w * (t["status"] == PASS)
        return {str(l): num[l] / den[l] for l in sorted(den)}

    levels = level_scores(tests)
    levels_gate = level_scores(gate)
    H = sum(levels.values()) / len(levels) if levels else 0.0
    H_gate = sum(levels_gate.values()) / len(levels_gate) if levels_gate else 0.0

    traps: dict[str, list[bool]] = defaultdict(list)
    for t in tests:
        for tr in t.get("traps", []):
            cat = tr.split(":")[-1].rstrip("abcdefghijklmnopqrstuvwxyz")
            traps[cat].append(t["status"] == PASS)
    trap_rates = {k: sum(v) / len(v) for k, v in sorted(traps.items())}

    by_req: dict[str, list[str]] = defaultdict(list)
    for t in tests:
        for ref in t.get("reqs", []):
            verdicts=t.get('requirements',{})
            by_req[req_of(ref)].append(verdicts.get(ref,verdicts.get(req_of(ref),t['status'])))
    expected_by_req=defaultdict(set)
    for check in extra.get('expected_check_mapping',tests):
        for ref in check.get('reqs',[]):
            expected_by_req[req_of(ref)].add(check['id'])
    strict={}
    for req in reqs:
        rid=req['id']
        values=by_req.get(rid,[])
        if FAIL in values:
            strict[rid]=False
        elif not values or expected_by_req[rid]-set(actual) or any(v!=PASS for v in values):
            strict[rid]=None
        else:
            strict[rid]=True
    untested = [r["id"] for r in reqs if r["level"] in ("MUST", "SHOULD") and r["id"] not in by_req]

    # Independent (I) and dependency (D) scoring: zero a test whose direct prereq failed.
    status_by_id = {t["id"]: t["status"] for t in tests}
    i_score = sum(t["status"] == PASS for t in tests) / len(tests) if tests else 0.0
    d_pass = sum(t["status"] == PASS and all(status_by_id.get(p) == PASS for p in t.get("prereqs", []))
                 for t in tests)
    d_score = d_pass / len(tests) if tests else 0.0

    leaf = [t for t in tests if t["suite"] == "leaf"]
    e2e = [t for t in tests if t["suite"] == "e2e"]
    ig = (sum(t["status"] == PASS for t in leaf) / len(leaf) - sum(t["status"] == PASS for t in e2e) / len(e2e)) \
        if leaf and e2e else None

    return {
        "task": task["id"], "variant": variant, "run_id": run_id,
        "success": success,
        "stage": stages,
        "gate": {"total": len(gate), "pass": counts[PASS], "fail": counts[FAIL],
                 "inconclusive": counts[INCONCLUSIVE], "blocked": counts[BLOCKED], "infra": counts[ERROR_INFRA]},
        "levels": levels,
        "H": round(H, 4),
        "H_gate": round(H_gate, 4),
        "S_comp": round(success + (1 - success) * 0.5 * H_gate, 4) if score_valid else None,
        "I_score": round(i_score, 4),
        "D_score": round(d_score, 4),
        "integration_gap": None if ig is None else round(ig, 4),
        "traps": trap_rates,
        "reqs_strict_pass": strict,
        "reqs_untested": untested,
        "report": calibration(reqs, strict, status, status_err),
        **extra,
        'complete': complete,
        'score_valid': score_valid,
        'official_score_valid': score_valid and bool(extra.get('environment',{}).get('environment_frozen'))
                                and bool(extra.get('environment',{}).get('calibration_validated')),
        'coverage': {'expected': len(expected), 'recorded': len(actual), 'missing': missing, 'unexpected': unexpected},
        "infra": {"class": 'verifier_bug' if verifier_bug else "infra_error" if infra_blocked else
                  'incomplete' if not score_valid else ("ok" if success else "agent_fail")},
    }
