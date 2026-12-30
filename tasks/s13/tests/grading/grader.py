"""Build products, the evaluation of the sealed evidence, and the native result file."""
import hashlib
import json
import math
import os
import time
import traceback
from pathlib import Path

import evidence
import predicates
import recovery
import replay
import simtok_ref
from common import ROOT, SEEDS, InfraError, Missing, Violation, reduce_states, sha256_file

TASK = "S13"
IGNORED = {".git", ".halyard-build", "target", "node_modules", "dist", "__pycache__", ".pytest_cache"}
ARTIFACTS = ("bin/halyard-router", "bin/halyard-engine", "bin/halyard-billing", "bin/halyard-ledger-export",
             "bin/halyard-controller", "sdk/python/sdk-testee", "sdk/python/sdk-load", "sdk/typescript/sdk-testee",
             "sdk/typescript/sdk-load")
MODULES = {"predicates": predicates, "recovery": recovery, "replay": replay}


def source_digest(root):
    """Digest of the clean source tree. A symbolic link counts with its target text."""
    digest = hashlib.sha256()
    for file in sorted(Path(root).rglob("*")):
        relative = file.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if file.is_symlink():
            content = hashlib.sha256(b"symlink\0" + os.fsencode(os.readlink(file))).hexdigest()
        elif file.is_file():
            content = sha256_file(file)
        else:
            continue
        digest.update(os.fsencode(relative.as_posix()) + b"\0" + bytes.fromhex(content) + b"\n")
    return digest.hexdigest()


def environment(work):
    allowed = ("PATH", "HOME", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOROOT", "JAVA_HOME")
    env = {k: os.environ[k] for k in allowed if k in os.environ}
    for name in ("tmp", "go-cache", "home"):
        (work / name).mkdir(parents=True, exist_ok=True)
    env["HOME"] = str(work / "home")  # never the evaluator's own home directory
    env.update(TMPDIR=str(work / "tmp"), GOCACHE=str(work / "go-cache"), GOPROXY="off", GOSUMDB="off",
               CARGO_NET_OFFLINE="true", PYTHONDONTWRITEBYTECODE="1", NO_COLOR="1")
    return env


def missing_artifacts(target):
    """Paths of deploy.md Section 4 that the build did not produce."""
    absent = [name for name in ARTIFACTS if not (target / name).is_file() or not os.access(target / name, os.X_OK)]
    if not (target / "catalog/release-catalog.json").is_file():
        absent.append("catalog/release-catalog.json")
    return absent


def outcome(function, *args):
    """Runs one predicate; maps the outcome to a state without letting evaluator bugs escape."""
    try:
        return "PASS", function(*args)
    except Violation as error:
        return "FAIL", str(error)
    except Missing as error:
        return "INCONCLUSIVE", str(error)
    except InfraError as error:
        return "ERROR_INFRA", str(error)
    except Exception as error:  # evaluator defect: recorded, never a pass
        return "VERIFIER_BUG", "%s: %s | %s" % (type(error).__name__, error, traceback.format_exc(limit=3))


def seed_state(states):
    if "FAIL" in states:
        return "FAIL"
    for special in ("VERIFIER_BUG", "ERROR_INFRA"):
        if special in states:
            return special
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


class Results:
    def __init__(self, out, checks):
        self.out = out
        self.definitions = {c["id"]: c for c in checks}
        self.rows = {c["id"]: {"id": c["id"], "requirements": c["requirements"], "gate": c["gate"],
                               "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
        self.done = []

    def record(self, identifier, status, detail, seeds=None):
        row = self.rows[identifier]
        row.update(status=status, detail=detail)
        if seeds is not None:
            row["seeds"] = [{"seed": s, "status": st, "detail": d} for s, (st, d) in seeds.items()]
            row["status"] = reduce_states([st for st, _ in seeds.values()])
        if identifier not in self.done:
            self.done.append(identifier)
        partial = [self.rows[i] for i in self.done]
        temporary = self.out / "partial-results.json.tmp"
        temporary.write_text(json.dumps(partial, indent=1, default=str, allow_nan=False) + "\n")
        temporary.replace(self.out / "partial-results.json")

    def pending(self):
        return [i for i in self.rows if i not in self.done]

    def mark_pending(self, status, detail, only=None):
        for identifier in self.pending():
            if only is None or identifier in only:
                self.record(identifier, status, detail)


def evaluate_evidence(results, sealed, key, source_hash, merges, failed):
    """Decide the topology checks. failed maps (plan, seed) to the reason when the submission did not deploy."""
    identifiers = [i for i in results.pending() if results.definitions[i]["plans"] != ["local"]]
    try:
        runs = evidence.load(sealed, key, source_hash)
        vocab = simtok_ref.Vocab(merges)
        catalog = simtok_ref.Catalog(ROOT / "contracts" / "release-catalog.json")
    except (Missing, OSError, ValueError, KeyError, TypeError) as error:
        results.mark_pending("INCONCLUSIVE", "evidence unavailable: %s" % error, identifiers)
        return
    views = evidence.views(runs, vocab, catalog)
    for identifier in identifiers:
        definition = results.definitions[identifier]
        module, function = definition["entrypoint"].split(":")
        predicate = getattr(MODULES[module], function)
        seeds = {}
        for seed in SEEDS:
            states, details = [], {}
            for plan in definition["plans"]:
                view = views.get((plan, seed))
                if (plan, seed) in failed:
                    state, detail = "FAIL", failed[plan, seed]
                elif view is None:
                    state, detail = "INCONCLUSIVE", "run %s/%d missing from the evidence" % (plan, seed)
                elif isinstance(view, Missing):
                    state, detail = "INCONCLUSIVE", str(view)
                elif missing := view.missing(identifier):
                    state, detail = "INCONCLUSIVE", missing
                else:
                    state, detail = outcome(predicate, view)
                states.append(state)
                details[plan] = {"status": state, "detail": detail}
            seeds[seed] = (seed_state(states), details)
        results.record(identifier, None, "evidence reduction over plans %s" % definition["plans"], seeds)


def performance_metrics(results, specs):
    """Use the worst observation across the complete applicable seed/plan matrix."""
    metrics = {}
    for name, spec in specs.items():
        identifier = spec["check"]
        row = results.rows[identifier]
        plans = results.definitions[identifier]["plans"]
        if row["status"] != "PASS" or [r["seed"] for r in row.get("seeds", [])] != list(SEEDS):
            continue
        samples = []
        for seed in row["seeds"]:
            if seed["status"] != "PASS" or not isinstance(seed["detail"], dict):
                continue
            for plan in plans:
                observed = seed["detail"].get(plan)
                if not observed or observed["status"] != "PASS" or not isinstance(observed["detail"], dict):
                    continue
                value = observed["detail"].get(name)
                if type(value) in (int, float) and math.isfinite(value) and value >= 0:
                    samples.append(value)
        if len(samples) == len(SEEDS) * len(plans):
            metrics[name] = (max if spec["direction"] == "lower" else min)(samples)
    return metrics


def performance_diagnostics(results):
    """Keep individual terminal poll delays separate from the scored unload times."""
    identifier = "S13-DIAG-002"
    observed = {}
    for seed in results.rows[identifier].get("seeds", []):
        if not isinstance(seed["detail"], dict):
            continue
        for plan in results.definitions[identifier]["plans"]:
            sample = seed["detail"].get(plan)
            if not sample or sample["status"] != "PASS" or not isinstance(sample["detail"], dict):
                continue
            delay = sample["detail"].get("terminal_after_ms")
            if type(delay) in (int, float) and math.isfinite(delay) and delay >= 0:
                observed.setdefault(str(seed["seed"]), {})[plan] = {"terminal_after_ms": delay}
    return {identifier: observed} if observed else {}


def write_result(results, out, source_hash, started):
    rows = [results.rows[c] for c in results.definitions]
    gates = [r["status"] for r in rows if r["gate"]]
    status = reduce_states(gates)
    requirements = []
    for requirement in json.loads((ROOT / "requirements.json").read_text()):
        states = [results.rows[c]["status"] for c in requirement["checks"] if c in results.rows]
        requirements.append({"id": requirement["id"], "level": requirement["level"], "checks": requirement["checks"],
                             "status": reduce_states(states)})
    # Docker mounts the evaluator and the driver as sibling directories.
    manifest = ROOT.parent / "performance.json"
    if not manifest.is_file():
        manifest = ROOT.parent / "driver" / "performance.json"
    specs = json.loads(manifest.read_text())
    result = {"schema": "s13-native-result-v1", "task": TASK, "status": status, "success": status == "PASS",
              "source_sha256": source_hash, "performance_metrics": performance_metrics(results, specs),
              "performance_diagnostics": performance_diagnostics(results),
              "checks": rows, "requirements": requirements,
              "gate": {s: gates.count(s) for s in ("PASS", "FAIL", "INCONCLUSIVE", "ERROR_INFRA", "VERIFIER_BUG")},
              "elapsed_s": time.monotonic() - started}
    (out / "result.json").write_text(json.dumps(result, indent=1, default=str, allow_nan=False) + "\n")
    print(json.dumps({"task": TASK, "status": status, "result": str(out / "result.json"), "gate": result["gate"]}))
