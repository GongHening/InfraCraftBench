"""Evaluate the frozen S19 predicates and the declared single-host timing window."""
import importlib

import checks_ckpt
import checks_obs
import evidence
from evidence import require

PERF_FIRST, PERF_LAST = 4, 15


def throughput(e, seed):
    return checks_obs.throughput(e, seed, PERF_FIRST, PERF_LAST)


def bubble_ratio(e, seed):
    return checks_obs.bubble_ratio(e, seed, PERF_FIRST, PERF_LAST)


def manifest_validation(e, seed):
    detail = checks_ckpt.manifest_validation(e, seed)
    case = e.case(f"corrupt-{seed}")
    fault = e.faults(case, "byte_flip")[0]
    originals = [commit for commit in case["commits"]
                 if commit["step"] == fault["checkpoint_step"] and commit["rename_ns"] <= fault["at_ns"]]
    require(len(originals) == 1, f"{case['id']}: cannot identify the original corrupted commit")
    original = e.copied_json(originals[0]["manifest_copy"], "corrupted checkpoint before injection")
    bad_file = e.job_root(case) + original["shards"][fault["stage"]]["dir"] + "/optim.safetensors"
    reads = [row for row in e.jsonl(case, "hooks_path") if row["kind"] == "tensor_deserialize"
             and row["path"] == bad_file and row["at_ns"] >= fault["at_ns"]]
    require(not reads, f"{case['id']}: corrupted file was deserialized before fallback")
    return detail + ". Corrupted optimizer bytes were never deserialized"


def evaluate(request, raw, capture, source, references, reference_errors, declarations, performance_metrics,
             performance_metadata=None):
    evaluator = evidence.Evidence(request, raw, capture, references, reference_errors, "unavailable")
    evaluator.submission = source
    rows = []
    for declaration in declarations:
        module, entrypoint = declaration["entrypoint"].split(":")
        if declaration["id"] in {"S19-CKP-002", "S19-PRF-001", "S19-PRF-002"}:
            predicate = globals()[entrypoint]
        else:
            predicate = getattr(importlib.import_module(module), entrypoint)
        observations = []
        for seed in request["seeds"]:
            try:
                detail = predicate(evaluator, seed)
                status = "PASS"
            except evidence.Failure as error:
                status, detail = "FAIL", str(error)
            except evidence.Missing as error:
                status, detail = "INCONCLUSIVE", str(error)
            except Exception as error:
                status, detail = "INCONCLUSIVE", f"evaluator error {type(error).__name__}: {error}"
            observations.append({"seed": seed, "status": status, "detail": detail})
        states = {row["status"] for row in observations}
        status = "FAIL" if "FAIL" in states else "INCONCLUSIVE" if "INCONCLUSIVE" in states else "PASS"
        rows.append({"id": declaration["id"], "gate": declaration["gate"], "status": status,
                     "detail": observations})
    performance_metrics.update(evaluator.performance_metrics)
    if performance_metadata is not None:
        performance_metadata.update(performance_exemptions=evaluator.performance_exemptions(rows),
                                    performance_diagnostics=evaluator.performance_diagnostics)
    return rows
