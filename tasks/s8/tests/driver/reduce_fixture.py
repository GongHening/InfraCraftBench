"""Independently reduce a single development observation using the authored predicates."""
import json
from pathlib import Path
import sys

sys.path.insert(0, "/grading")
import evidence
from common import Violation

payload = evidence.load_bundle(Path("/capture/topology_evidence"), Path("/key"), sys.argv[1])
reducers = {
    "clock-skew": evidence.clock_skew_trial,
    "power-loss": evidence.power_loss_trial,
    "topology-faults": evidence.topology_trial,
}
rows = []
for trial in payload["trials"]:
    if trial["plan"] in reducers:
        try:
            details = reducers[trial["plan"]](trial)
            status = "PASS"
        except Violation as error:
            status = "FAIL"
            details = str(error)
        rows.append({"plan": trial["plan"], "seed": trial["seed"], "status": status, "detail": details})
print(json.dumps(rows, indent=2))
