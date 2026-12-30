"""Evaluate the predicates of evaluator/checks.json on one sealed capture."""
import importlib

import evidence


def evaluate(request, raw, capture, source, references, reference_errors, declarations, performance_metrics,
             performance_metadata=None):
    evaluator = evidence.Evidence(request, raw, capture, references, reference_errors, source)
    rows = []
    for declaration in declarations:
        module, entrypoint = declaration["entrypoint"].split(":")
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
