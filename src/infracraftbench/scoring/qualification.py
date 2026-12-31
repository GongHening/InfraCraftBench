"""Derive the live reference plan from trusted declarations, never from a submission or a cache."""
import hashlib
import json
import re
import zlib

from .rubric import unique_keys


# F2-D2 and F2-D3 derive every deployment's simulator salt from the current pair.
# F2-D4 does this for the SLO suite, E2E-006 and OPS-003. Keep all of those cases live.
PREREQUISITES = {
    "F1-D2": ("B-OPS-001",),
    "F1-D3": ("B-OPS-001",),
    "F1-D4": ("B-OPS-001",),
    "F2-D4": ("COMP-011", "OPS-002", "E2E-006", "OPS-003"),
}
MODE = "reference-measurement-v1"
PROOF = ".bench/qualification.json"


def measurement_profile(profile, policy):
    task = profile["task"]
    if task not in PREREQUISITES or not policy:
        raise ValueError("no qualified reference plan for this task")
    selected = {r["check"] for r in policy.values()} | {f"{task}-{s}" for s in PREREQUISITES[task]}
    checks = [r for r in profile["checks"] if r["id"] in selected]
    if {r["id"] for r in checks if r["gate"]} != selected:
        raise ValueError("missing reference gate")
    # These adapters declare one run per check. A new repeat scheme needs a new plan.
    def seed(check):
        return 1000 + zlib.crc32(check.encode()) % 997

    def case(check):
        if task == "F1-D4":
            return check + "#1"
        if task == "F2-D4":
            return f"{check}:{seed(check)}"
        return check + "/run-1"

    ids = [r["id"] for r in profile["checks"]]
    cases = profile["coverage"]["case_ids"]
    ordinal = task == "F2-D4"
    if (len(cases) != len(ids) or set(cases) != {case(k) for k in ids}
            or profile["seeds"] != ([1] if ordinal else sorted(set(map(seed, ids))))):
        raise ValueError("unsupported reference case or seed plan")
    wanted = {case(k) for k in selected}
    coverage = dict(profile["coverage"], case_ids=[c for c in cases if c in wanted])
    return dict(profile, profile=profile["profile"] + "+" + MODE, reference_measurement=MODE,
                checks=checks, coverage=coverage,
                seeds=[1] if ordinal else sorted(set(map(seed, selected))))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def pack(folder):
    """Keep the original byte bindings for independent replay on a different machine."""
    files = {name: (folder / name).read_text() for name in
             ("result.json", ".bench/receipt.json", ".bench/native-result.json")}
    files["sha256"] = digest(files["result.json"].encode())
    return json.dumps(files, separators=(",", ":")).encode()


def unpack(raw):
    files = json.loads(raw, object_pairs_hook=unique_keys)

    def read(path, expected):
        data = files[path].encode()
        if digest(data) != expected:
            raise ValueError("damaged reference qualification")
        return json.loads(data, object_pairs_hook=unique_keys)

    result = read("result.json", files["sha256"])
    receipt = read(".bench/receipt.json", result["receipt_sha256"])
    native = read(".bench/native-result.json", receipt["native_result_sha256"])
    return result, receipt, native


def check_context(receipt, other):
    """Only a full, previous pair in this exact grading environment can qualify a reference."""
    for key in ("reference_inputs_sha256", "reference_runtime_sha256"):
        if not re.fullmatch("[0-9a-f]{64}", receipt[key]) or receipt[key] != other[key]:
            raise ValueError(f"reference qualification differs in {key}")
    if (other["source_inputs_sha256"] != receipt["reference_inputs_sha256"]
            or not receipt["engine"]["ID"] or not receipt["host"]["boot_id_sha256"]
            or receipt["pair_environment"]["resources_sha256"] != other["pair_environment"]["resources_sha256"]):
        raise ValueError("reference qualification environment mismatch")
