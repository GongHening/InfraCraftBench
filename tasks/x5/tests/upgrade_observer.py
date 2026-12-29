"""Measure upgrade negotiation from the atomic command and independent status responses."""

import json
from pathlib import Path

from common import NS, coverage, require, rows


PLAN = json.loads((Path(__file__).parent / "native/plan.json").read_text())
UPGRADE_START_S = PLAN["cases"]["upgrade"]["upgrade"]["at_s"]


def command_deadline(evidence, case):
    command, = [entry for entry in rows(case, "commands") if entry["operation"] == "upgrade"]
    committed = evidence.event(case, "upgrade-command-end")
    commit = committed["at_ns"]
    command_start = evidence.event(case, "upgrade-command-start")["at_ns"]
    workload_start = evidence.event(case, "upgrade-start")["at_ns"]
    workload_end = evidence.event(case, "upgrade-end")["at_ns"]
    coverage(command["actuator"] == "docker-mount-config-rename" and command["exit_code"] == 0
             and command["region"] == committed["region"] == "west"
             and command["target_format"] == committed["detail"]["target_format"] == 2
             and command["start_ns"] == command_start and command["end_ns"] == commit
             and workload_start <= command_start <= commit <= workload_end,
             "atomic upgrade command and asynchronous workload timestamps are unbound")
    draw = case["phase_draw"]
    offset = draw["upgrade"]["at_s"]
    scheduled = case["started_ns"] + offset * NS
    low, high = UPGRADE_START_S
    latest = case["started_ns"] + high * NS
    coverage(low <= offset <= high and scheduled <= command_start <= latest + 10 * NS,
             "upgrade command fell outside the public seeded start window")
    followup = workload_end + 180 * NS
    coverage(case["ended_ns"] >= max(followup, case["started_ns"] + draw["duration_s"] * NS),
             "upgrade observation ended before the seeded duration or post-upgrade window")
    late_window = commit + 120 * NS
    observed = {"east": [], "west": []}
    for status in rows(case, "status_reads"):
        wire = evidence.http(case, status["http_id"])
        region = status["region"]
        if region not in observed or wire["region"] != region or wire["method"] != "GET" or (
                wire["path"] != "/geo/v1/status" or wire["send_ns"] < commit
                or wire["status"] != 200 or not evidence.ok(wire)):
            continue
        document = evidence.json_body(case, wire)
        require(isinstance(document, dict) and document.get("region") == region,
                "upgrade status returned the wrong region")
        negotiated = (document.get("replication") or {}).get("negotiated_format")
        require(type(negotiated) is int and negotiated in (1, 2), "invalid negotiated format")
        coverage(wire["end_ns"] >= wire["send_ns"], "upgrade status clocks out of order")
        observed[region].append({"http_id": status["http_id"], "send_ns": wire["send_ns"],
                                 "end_ns": wire["end_ns"], "negotiated_format": negotiated})
    details = {}
    for region, samples in observed.items():
        late = [sample for sample in samples if sample["send_ns"] >= late_window]
        followup_samples = [sample for sample in late if sample["send_ns"] >= followup]
        coverage(late and followup_samples, "insufficient post-upgrade status evidence in " + region)
        first = min((s for s in samples if s["negotiated_format"] == 2),
                    key=lambda row: row["end_ns"], default=None)
        require(first is not None, region + " never negotiated format 2")
        require(all(s["negotiated_format"] == 2 for s in samples if s["send_ns"] >= first["end_ns"]),
                region + " regressed after negotiating format 2")
        details[region] = {
            "first_format_two": first,
            "first_after_120s": min(late, key=lambda row: row["send_ns"]),
            "first_after_180s": min(followup_samples, key=lambda row: row["send_ns"]),
        }
    elapsed = max(report["first_format_two"]["end_ns"] - commit for report in details.values())
    return {"command_commit_ns": commit, "workload_start_ns": workload_start,
            "workload_end_ns": workload_end, "regions": details, "negotiation_s": elapsed / NS}
