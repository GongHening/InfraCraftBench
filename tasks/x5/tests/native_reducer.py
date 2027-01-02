"""Run the native X5 predicates over the capture of one case and save every verdict."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "native"))
from common import Incomplete, Violation, verdict
from dr import conflict_report, conflict_resolution, definite_refusals, epoch_binding, wan_partition_no_failover
from dr import failback, failover_rpo_rto, runbook_drills, switchover_api, switchover_rpo_rto, switchover_continuity
from evidence import Evidence
from ledger import balances, exactly_once, quota
from quota_rebalance import rebalance
from platform_checks import format_rejection, isolation, object_api, replication_credentials, version_skew, worker_loss
from recovery import crash_billing, crash_durability, interrupted_switchover, registry_divergence, witness_loss
from replication import alias_history, consistent_prefix, control_priority, partition_catchup, pointer_order, registry_api, visibility
from serving import device_fault_failover, failover_inference, forwarding_overhead
from serving import oracle_responses, route_documents, version_presence
from telemetry import alerts, dashboard, lag_accuracy, metrics_status, traces
from training import checkpoint_groups, fenced_training, resume_source, resumed_trajectory, switchover_training
from failback_policy import failback_obligations
from upgrade_observer import command_deadline
from docker_placement import placement as docker_placement
from docker_lifecycle import lifecycle as docker_lifecycle
from case_steps import settle

PREDICATES = {
    "X5-DEP-001": docker_lifecycle,
    "X5-DEP-002": docker_placement,
    "X5-OBJ-001": object_api,
    "X5-OBJ-002": worker_loss,
    "X5-OBJ-003": crash_durability,
    "X5-REP-001": visibility,
    "X5-REP-002": pointer_order,
    "X5-REP-003": consistent_prefix,
    "X5-REP-004": partition_catchup,
    "X5-REP-005": control_priority,
    "X5-FEN-003": wan_partition_no_failover,
    "X5-FEN-001": epoch_binding,
    "X5-FEN-002": definite_refusals,
    "X5-SWO-001": switchover_api,
    "X5-SWO-002": switchover_rpo_rto,
    "X5-SWO-003": switchover_continuity,
    "X5-SWO-005": interrupted_switchover,
    "X5-FOV-001": failover_rpo_rto,
    "X5-FOV-002": failover_inference,
    "X5-FOV-003": witness_loss,
    "X5-BIL-001": exactly_once,
    "X5-BIL-002": quota,
    "X5-BIL-003": balances,
    "X5-BIL-004": rebalance,
    "X5-BIL-005": crash_billing,
    "X5-REG-001": registry_api,
    "X5-REG-002": alias_history,
    "X5-REG-003": registry_divergence,
    "X5-INF-001": oracle_responses,
    "X5-INF-002": version_presence,
    "X5-INF-003": route_documents,
    "X5-INF-004": device_fault_failover,
    "X5-INF-005": forwarding_overhead,
    "X5-FBK-001": conflict_report,
    "X5-FBK-002": conflict_resolution,
    "X5-FBK-003": failback,
    "X5-OPS-003": runbook_drills,
    "X5-OBS-001": metrics_status,
    "X5-OBS-002": lag_accuracy,
    "X5-OBS-003": alerts,
    "X5-OBS-004": traces,
    "X5-OBS-005": dashboard,
    "X5-TRN-001": checkpoint_groups,
    "X5-TRN-002": resume_source,
    "X5-TRN-003": resumed_trajectory,
    "X5-SWO-004": switchover_training,
    "X5-FEN-004": fenced_training,
    "X5-SEC-001": replication_credentials,
    "X5-SEC-002": isolation,
    "X5-VER-001": version_skew,
    "X5-VER-002": format_rejection,
}


def jsonl(root, name):
    path = root / (name + ".jsonl")
    return [json.loads(line) for line in path.read_text().splitlines()] if path.is_file() else []


def reduce(predicate, evidence, case):
    try:
        return {"status": "PASS", "detail": predicate(evidence, case)}
    except Violation as error:
        return {"status": "FAIL", "detail": str(error)}
    except Incomplete as error:
        return {"status": "INCONCLUSIVE", "detail": str(error)}
    except Exception as error:
        return {"status": "INCONCLUSIVE", "detail": f"{type(error).__name__}: {error}"}


def evaluate(args):
    root = args.root
    metadata = json.loads((root / "case-index.json").read_text())
    family, seed = metadata["family"], metadata["seed"]
    case = {path.stem: jsonl(root, path.stem) for path in root.glob("*.jsonl")}
    case.update(metadata)
    facilities = {"runtime_lock": args.runtime_lock, "dataset": args.dataset, "submission": args.submission}
    if args.simulator:
        facilities.update(simaccel_lib=args.simulator / "libsimaccel.so", simtok_lib=args.simulator / "libsimtok.so",
                          simaccel_tree=args.sim_tree, salt_file=args.salt)
    evidence = Evidence(root, facilities, args.out)
    checks = json.loads((Path(__file__).resolve().parent / "native/checks.json").read_text())
    results = {}
    for entry in checks:
        identity = entry["id"]
        if family not in entry.get("cases", []) or seed not in entry["seeds"] or identity not in PREDICATES:
            continue
        predicate = PREDICATES[identity]
        outcome = reduce(predicate, evidence, case)
        if identity == "X5-FBK-003" or (family == "regionloss" and identity == "X5-OPS-003"):
            def without_disposed(e, c):
                effective, disposed = failback_obligations(e, c)
                return {"failback": predicate(e, effective), "disposed_acknowledgements": disposed}
            outcome = {**reduce(without_disposed, evidence, case), "with_every_write": outcome}
        elif family == "upgrade" and identity == "X5-VER-001":
            deadline = reduce(command_deadline, evidence, case)
            outcome = {"status": verdict((outcome["status"], deadline["status"])), "predicate": outcome,
                       "command_deadline": deadline}
        results[identity] = settle(identity, family, outcome, case.get("steps", []))
        saved = args.out / "checks.tmp"
        saved.write_text(json.dumps(results, allow_nan=False, default=str))
        saved.replace(args.out / "checks.json")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--out", type=Path, default=Path("/tmp"))
    parser.add_argument("--runtime-lock", type=Path)
    parser.add_argument("--dataset", type=Path)
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--simulator", type=Path)
    parser.add_argument("--sim-tree", type=Path)
    parser.add_argument("--salt", type=Path)
    evaluate(parser.parse_args())
