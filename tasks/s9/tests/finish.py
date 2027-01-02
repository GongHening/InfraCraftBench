"""Validate trusted trial evidence and reduce the authored checks."""
import argparse
import hashlib
import hmac
import json
from pathlib import Path
import re
import statistics
import sys

parser = argparse.ArgumentParser()
parser.add_argument("--out", type=Path, required=True)
parser.add_argument("--grader", type=Path, required=True)
parser.add_argument("--profile", type=Path, required=True)
parser.add_argument("--sha256", required=True)
parser.add_argument("--build-exit", type=int, required=True)
parser.add_argument("--mode", choices=("reference", "submission"), default="reference")
args = parser.parse_args()
sys.path.insert(0, str(args.grader))
from common import CHUNK, canonical, check, need, reduce, run_predicate
from evidence import CAP, NODES
import performance
import topology_checks
from verified_egress import verified_failure

profile = json.loads(args.profile.read_text())
definitions = {c["id"]: c for c in profile["checks"]}
archive = args.out.resolve()
topology = archive / "topology"


def json_lines(path):
    """The complete lines of a log whose writer can have been stopped in the middle of one."""
    rows = []
    for line in path.read_text(errors="replace").splitlines() if path.is_file() else ():
        try:
            rows.append(json.loads(line))
        except ValueError:
            continue
    return rows


def load_trial(plan, seed):
    """The signed evidence of one trial, once it is known to come from the configured topology."""
    path = topology / f"{plan}-{seed}" / "capture.json"
    need(path.is_file(), f"no capture of the {plan} trial, see topology.log")
    data = json.loads(path.read_text())
    payload = data["payload"]
    key = (topology / "evaluator.key").read_bytes()
    signature = hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()
    need(hmac.compare_digest(signature, data["hmac_sha256"]), "capture signature failed")
    need(payload["schema"] == "s9-single-host-evidence-v1" and payload["submission_sha256"] == args.sha256,
         "capture version or input digest mismatch")
    r = payload["run"]
    release = payload["release"]
    need((r["plan"], r["seed"], r["case_id"]) == (plan, seed, f"{plan}:{seed}"), "capture trial identity differs")
    expected = [("config.json", 1413)] + [(f"layers-{i:02}.bin", 3 * CHUNK) for i in range(14)] + [("tok_embeddings.bin", 22 * CHUNK)]
    need({k: v["bytes"] for k, v in release["files"].items()} == dict(expected) and
         release["total_bytes"] == sum(n for _, n in expected) and len(set(release["chunks"])) == 65,
         "incorrect compressed release layout")
    return release, r


def configured_topology(r):
    top = r["topology"]
    trial = f"{r['plan']}-{r['seed']}"
    need(top["nodes"] == list(NODES) and top["origin_cap"] == CAP and top["body_link_cap"] == 125_000_000 and
         top["cache_bytes"] == 1024**3, "configured topology differs")
    need(set(top["roles"]) == set(NODES) | {"origin", "controller"} and len(set(top["roles"].values())) == 26,
         "containers are not distinct")
    audit = [row for row in AUDIT if row.get("trial") == trial and row.get("start")]
    initial = {row["role"]: row for row in reversed(audit)}
    need(set(initial) == set(top["roles"]) and all(top["roles"][role] == row["container"] for role, row in initial.items()),
         "role IDs do not agree with Docker inspection")
    networks = [next(iter(row["network"].values())) for row in initial.values()]
    need(len({row["NetworkID"] for row in networks}) == 26 and len({row["IPAddress"] for row in networks}) == 26 and
         len({row["network_namespace"] for row in initial.values()}) == 26, "role network namespaces are not distinct")
    need(len({initial[n]["cache_device"] for n in NODES}) == 24 and
         all(initial[n]["backing_capacity"] == 1024**3 for n in NODES), "bounded private cache mounts are not distinct")
    need(len({next(m["Source"] for m in row["mounts"] if m["Destination"] == "/cache")
              for row in initial.values()}) == 26, "cache backing paths are not distinct")
    allocations = [row for row in AUDIT if "workload_cpus" in row]
    need(len(allocations) == 1, "CPU allocation was not recorded")
    cpus = ",".join(map(str, allocations[0]["workload_cpus"]))
    need(all(row["resources"]["CpusetCpus"] == cpus for row in initial.values()),
         "workload role used the calibration core")
    need(all(row["resources"]["Memory"] == (1536 if role in NODES else 3072) * 1024**2 and
             row["resources"]["NanoCpus"] == (10**9 if role in NODES else 2 * 10**9) for role, row in initial.items()),
         "role resource caps differ")


def discarded(cut):
    need(cut["target_process_exited"] and cut["post_cut"]["dirty_bytes"] == 0 and
         cut["post_cut"]["crashes"] == cut["pre_cut"]["crashes"] + 1, "private-cache discard not observed")


def crash_schedule(release, r):
    crash, terminal = r["crash"], r["rollout"]["terminal_t"]
    published = {row["node"]: row["t_published"] for row in r["completions"]}
    need(len(set(crash["targets"])) == 3 and crash["power_loss"] in crash["targets"], "invalid crash targets")
    for node in crash["targets"]:
        # The power loss after the rollout belongs to S9-CRS-001 alone.
        kill = [e for e in r["process_events"] if e["node"] == node and e["action"] == "SIGKILL" and e["t"] <= terminal]
        start = [e for e in r["process_events"] if e["node"] == node and e["action"] == "start" and e["t"] <= terminal]
        need(len(kill) == 2 and len(start) == 3 and all(k["exit_code"] == 137 for k in kill), "missing owned SIGKILLs and restarts")
        need(all(2 <= second["t"] - first["signal_t"] <= 30 for first, second in zip(kill, start[1:])), "restart outside permitted window")
    cuts = {(item["node"], item["ordinal"]): item for item in crash["cuts"]}
    need(set(cuts) == {(node, index) for node in crash["targets"] for index in (1, 2)} and len(crash["cuts"]) == 6,
         "crash receipt rows differ from scheduled cuts")
    for (node, ordinal), observed in cuts.items():
        share = observed["proxy_bytes"] / release["total_bytes"]
        need(0.30 <= share < 0.70 if ordinal == 1 else share >= 0.70, f"{node} cut {ordinal} missed its part of the download")
        need(published.get(node) is None or observed["t"] < published[node], f"{node} cut {ordinal} came after publication")
    cut = [x["cut"] for x in crash["cuts"] if "cut" in x]
    need(len(cut) == 1, "not exactly one power loss during the download")
    discarded(cut[0])


def power_losses(release, r):
    crash_schedule(release, r)
    final = r["crash"].get("final_cut")
    need(final and final["node"] == r["crash"]["power_loss"] and final["t"] >= r["rollout"]["terminal_t"],
         "no power loss after the rollout")
    discarded(final["cut"])


def reseal(release, r):
    skew = r.get("skew")
    need(skew, "the re-seal of the version name was not observed")
    check(skew["responses"] == [200, 201, 200, 200, 200] and (skew["seal"] or {}).get("root") == skew["alternate_root"]
          and skew["by_name"] and skew["by_old_root"], f"re-seal of the version name failed: {skew['responses']}")


def origin_faults(release, r):
    window = r["rollout"]["t_ack"]
    need(any(row["injected"] and window <= row["t0"] <= window + 90 for row in r["origin_requests"]),
         "no origin fault was injected")


def full_window(r):
    need(r["requests_until"] >= r["rollout"]["terminal_t"] + 60, "origin bytes were not recorded for 60 s after the terminal state")


# What each check reads, and the fault it has to have survived.
STAGES = {"S9-LDR-003": ("power loss",), "S9-EGR-002": ("proxies",), "S9-HRD-001": ("proxies",),
          "S9-ROL-001": ("publication", "proxies"), "S9-INT-002": ("proxies", "publication"),
          "S9-CRS-001": ("power loss", "file operations", "proxies", "publication"), "S9-SLW-001": ("proxies",)}
FAULTS = {("S9-LDR-003", "skew"): reseal, ("S9-ROL-001", "skew"): reseal, ("S9-ROL-001", "origin-errors"): origin_faults,
          ("S9-ROL-001", "crash"): crash_schedule, ("S9-CRS-001", "crash"): power_losses,
          ("S9-HRD-001", "origin-errors"): origin_faults}


def judge(cid, release, r):
    for stage in ("trial", "setup", "rollout", *STAGES[cid]):
        need(stage not in r["errors"], f"{stage}: {r['errors'].get(stage)}")
    # A trial that the submission broke off ends without a terminal state.
    need(r.get("rollout", {}).get("terminal_t") is not None, "the measured rollout reached no terminal state")
    configured_topology(r)
    if cid in ("S9-EGR-002", "S9-HRD-001"):
        full_window(r)
    detail = topology_checks.FUNCTIONS[cid](release, r)
    if (cid, r["plan"]) in FAULTS:
        FAULTS[cid, r["plan"]](release, r)
    if cid == "S9-ROL-001" and r.get("calibration", {}).get("before"):
        cpu_sample_ns = statistics.median(r["calibration"]["before"]["cpu"])
        hash_bytes_s = 16 * CHUNK * 1e9 / cpu_sample_ns
        byte_rate = min(hash_bytes_s, r["topology"]["body_link_cap"])
        floor = r["rollout"]["response"]["soak_seconds"] + 2 * release["total_bytes"] / byte_rate
        detail.update(independent_two_wave_floor_s=floor, elapsed_to_independent_floor=detail["elapsed_s"] / floor,
                      evaluator_hash_bytes_s=hash_bytes_s)
    return detail


def verdict(cid, state, value):
    if state != "PASS":
        return "INCONCLUSIVE", value
    status, detail = run_predicate(judge, cid, *value)
    if status in ("PASS", "FAIL"):
        return status, detail
    if value[1]["fatal"]:
        return "FAIL", value[1]["fatal"]
    return "INCONCLUSIVE", detail


def deliverables():
    """STATUS.yaml claims every requirement once. Its content earns nothing."""
    path = archive / "build-source" / "STATUS.yaml"
    check(path.is_file(), "STATUS.yaml is missing")
    text = path.read_text(errors="replace")
    ids = [row["id"] for row in json.loads((args.grader / "requirements.json").read_text())]
    claims = re.findall(r"""["']?\breq["']?\s*:\s*["']?(REQ-S9-[A-Z0-9]+-\d+)""", text)
    check(sorted(claims) == sorted(ids), "STATUS.yaml does not claim every requirement exactly once: "
          f"{sorted(set(ids) ^ set(claims)) or 'a requirement is repeated'}")
    for field, value in (("status", "(?:done|partial|not_done|blocked)\\b"), ("p_pass", r"(?:0(?:\.\d*)?|\.\d+|1(?:\.0*)?)(?![\d.])")):
        found = re.findall(rf"""["']?\b{field}["']?\s*:\s*["']?{value}""", text)
        check(len(found) >= len(ids), f"STATUS.yaml has {len(found)} valid {field} values for {len(ids)} requirements")


local_rows = archive / "local-native" / "checks.json"
rows = {}
if local_rows.is_file():
    status, value = run_predicate(lambda: json.loads(local_rows.read_text()))
    rows = {c["id"]: c for c in value} if status == "PASS" else {}
build_exit = args.build_exit
delivered = run_predicate(deliverables) if build_exit == 0 else ("FAIL", "the build failed, see build.log")
if build_exit == 125:
    delivered = ("INCONCLUSIVE", "the build container did not start, see build.log")
rows["S9-BLD-001"] = {"id": "S9-BLD-001", "gate": True,
                      "status": delivered[0] if delivered[0] in ("PASS", "FAIL") else "INCONCLUSIVE",
                      "detail": {"build_exit": build_exit, "log": "build.log", "STATUS.yaml": delivered[1]}}
AUDIT = json_lines(topology / "docker.jsonl")

captures = {}
for cid, plans in topology_checks.PLANS_FOR.items():
    results = {}
    for plan in plans:
        for seed in profile["seeds"]:
            if (plan, seed) not in captures:
                captures[plan, seed] = run_predicate(load_trial, plan, seed)
            results[plan, seed] = verdict(cid, *captures[plan, seed])
    details = {"trials": {f"{p}:{s}": {"status": v[0], "detail": v[1], "capture": f"topology/{p}-{s}/capture.json"}
                          for (p, s), v in results.items()}}
    rows[cid] = {"id": cid, "gate": definitions[cid]["gate"], "status": reduce([r[0] for r in results.values()]),
                 "detail": details}

for cid, row in definitions.items():
    if build_exit not in (0, 125):
        rows[cid] = dict(row, status="FAIL", detail=rows.get(cid, {}).get("detail") if cid == "S9-BLD-001"
                         else "the build failed, see build.log")
    rows.setdefault(cid, dict(row, status="INCONCLUSIVE", detail="no local verdict, see local.log and build.log"))
ordered = [rows[cid] for cid in definitions]
status = reduce([r["status"] for r in ordered if r["gate"]])
complete = all(row["status"] in ("PASS", "FAIL") for row in ordered)
evidence = [str(p.relative_to(archive)) for p in [archive / "driver.log", archive / "build.log", archive / "image.json",
            local_rows, topology / "docker.jsonl",
            archive / "topology.log", archive / "local.log", archive / "virtual-disk-build.log",
            *sorted(topology.glob("*/capture.json")), *sorted(topology.glob("*/power-write-trace.jsonl")),
            *sorted((archive / "local-native" / "local").glob("*/*.json"))] if p.is_file()]
result = dict(task=profile["task"], profile=profile["profile"], seeds=profile["seeds"], checks=ordered,
              status=status, complete=complete, score_valid=status != "INCONCLUSIVE",
              success={"PASS": True, "FAIL": False}.get(status),
              submission_sha256=args.sha256, evidence=evidence,
              performance_diagnostics=performance.diagnostics(rows, profile["seeds"], captures),
              performance_metrics=performance.collect(
                  rows, profile["seeds"], json.loads(args.profile.with_name("performance.json").read_text())))
exemptions = performance.exemptions(rows, result, args.mode)
if exemptions:
    result["performance_exemptions"] = exemptions
if args.mode == "submission" and status == "FAIL" and not complete:
    proof = verified_failure(archive, dict(result, status="INCONCLUSIVE", score_valid=False))
    if proof:
        # Seal the per-run corpus nonce used to reproduce the byte budget.
        evidence.extend(name for name in proof["evidence"] if name not in evidence)
        status = "INCONCLUSIVE"
        result.update(status=status, score_valid=False, verified_failure=proof, success=None, performance_metrics={})
(args.out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
print(f"S9 {status} ({sum(row['status']=='PASS' for row in ordered)}/{len(ordered)} checks)", flush=True)
sys.exit({"PASS": 0, "FAIL": 1}.get(status, 2))
