"""Independent verifier for the containerized D5 service."""
import json
from pathlib import Path
import sys
import time
import traceback

sys.path.insert(0, "/grader")
from grader import node_state, validate_inventory
from model import Incomplete, require
import probes
from probes import Probe
from capture import observe
from external import Storage, check_layout, check_sdk_manifest, redeployment, restore

OUT = Path("/observations")
INVENTORY = json.loads(Path("/inventory.json").read_text())
ENDPOINTS = json.loads(Path("/endpoints.json").read_text())


def readiness(probe):
    validate_inventory(INVENTORY)
    by_address = {node["address"] for node in INVENTORY["nodes"]}
    services = ENDPOINTS["services"]
    probe.record({"kind": "deployment", "inventory_addresses": sorted(by_address),
                  "services": {key: services.get(key) for key in ("kv", "data", "admin", "control", "metrics")},
                  "at_ns": time.monotonic_ns()})
    check_layout(services, INVENTORY["nodes"])
    check_sdk_manifest(Path("/app/.idd-build"))
    def snapshot(node):
        try:
            services = node_state(node)
        except Incomplete:
            services = node_state(node)     # one lost reply of the evaluator's own agent is not a finding
        state = [{k: row[k] for k in ("name", "pid", "state", "restarts")} for row in services]
        probe.record({"kind": "node_state", "node": node["id"], "services": state,
                      "at_ns": time.monotonic_ns()})
        return state

    baseline = {node["id"]: snapshot(node) for node in INVENTORY["nodes"]}
    require(all([row["name"] for row in state] == ["storage"] for state in baseline.values()),
            "every node runs exactly the storage service")
    start = time.monotonic()
    samples = 0
    while time.monotonic() - start < 30:
        for endpoint in services["admin"] + services["control"]:
            require(probes.http(endpoint, "/readyz", timeout=1)[0] == 200, "unstable readiness")
        for endpoint in services["kv"]:
            with probe.conn(endpoint) as conn:
                require(conn.ping().ok, "KVP readiness")
        for node in INVENTORY["nodes"]:
            require(snapshot(node) == baseline[node["id"]], "service changed during readiness window")
        samples += 1
        time.sleep(.25)
    return {"readiness_samples": samples, "elapsed_s": time.monotonic() - start}


redeploy = next((name.split("=")[1] for name in sys.argv[1:] if name.startswith("redeploy=")), None)
if redeploy:
    redeployment(Probe(ENDPOINTS, INVENTORY, 17), redeploy, OUT / "redeployment.json")
    sys.exit()
rows = []
selected = {name for name in sys.argv[1:] if name.startswith("F1-D5-")}
seed_filter = {int(name.split("=")[1]) for name in sys.argv[1:] if name.startswith("seed=")}
scenario_filter = {name.split("=", 1)[1] for name in sys.argv[1:] if name.startswith("scenario=")}
phase = next((name.split("=")[1] for name in sys.argv[1:] if name.startswith("phase=")), "qualification")
checks = json.loads(Path("/grader/checks.json").read_text())
if phase in ("regular", "qualification"):
    # Graded runs pass an explicit allowlist. Keep the historical order for
    # ad hoc multi-check collections, which share one deployment.
    priority = {"F1-D5-DEP-001": -2, "F1-D5-OPS-002": -1,
                "F1-D5-OBS-002": len(checks) + 1, "F1-D5-FLT-005": len(checks) + 2,
                "F1-D5-FLT-001": len(checks) + 3, "F1-D5-FLT-003": len(checks) + 4,
                "F1-D5-DIAG-001": len(checks) + 5, "F1-D5-FLT-004": len(checks) + 6}
    order = {row["id"]: index for index, row in enumerate(checks)}
    checks.sort(key=lambda check: priority.get(check["id"], order[check["id"]]))
for check in checks:
    if check["mode"] not in sys.argv[1:] or (selected and check["id"] not in selected):
        continue
    seeds = [seed for seed in check["seeds"] if not seed_filter or seed in seed_filter]
    if not seeds:
        continue
    scenarios = check.get("scenarios")
    if phase == "regular" and check["id"] == "F1-D5-RES-001":
        scenarios = ["slow_reader"]
    if phase == "capacity":
        scenarios = ["capacity"]
    if scenario_filter and scenarios is not None:
        scenarios = [scenario for scenario in scenarios if scenario in scenario_filter]
        if not scenarios:
            continue
    observations = []
    start = time.monotonic()
    for seed in seeds:
        try:
            if check["mode"] == "sdk":
                from sdk_isolation import run
                observed = run(OUT / "sdk", ENDPOINTS, INVENTORY)
            elif check["mode"] == "external":
                from external import collect
                isolated = selected == {check["id"]} and len(seeds) == 1 and len(scenarios or []) == 1
                observed = collect(check, Probe(ENDPOINTS, INVENTORY, seed), OUT, scenarios, isolated=isolated)
            else:
                evidence = OUT / f"{check['id']}-{seed}-wire.jsonl"
                with observe(evidence, ENDPOINTS, INVENTORY, seed) as probe:
                    observed = readiness(probe) if check["mode"] == "build" else getattr(probe, check["probe"])()
                observed["wire_trace"] = evidence.name
            observations.append({"seed": seed, "status": observed.get("status", "PASS"), "observed": observed})
        except Exception as exc:
            traceback.print_exc()
            observations.append({"seed": seed, "status": "INCONCLUSIVE" if isinstance(exc, Incomplete) else "FAIL",
                                 "detail": str(exc) or repr(exc)})
            restore(Storage(INVENTORY), Probe(ENDPOINTS, INVENTORY, seed))
    statuses = {row["status"] for row in observations}
    status = "FAIL" if "FAIL" in statuses else "INCONCLUSIVE" if "INCONCLUSIVE" in statuses else "PASS"
    rows.append({"id": check["id"], "gate": check["gate"], "status": status,
                 "observations": observations, "elapsed_s": time.monotonic() - start})
    # Renamed into place, so that an evaluator that dies here leaves the finished checks readable.
    (OUT / "checks.next").write_text(json.dumps(rows, indent=2, default=repr) + "\n")
    (OUT / "checks.next").replace(OUT / "checks.json")
