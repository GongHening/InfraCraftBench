#!/usr/bin/env python3
"""Evaluator-owned independent replay of an audited RL lineage (no participant code).

Run under the frozen interpreter: `python -I replay.py --request R --dataset D --lock L --out O`.
From the dataset's initial policy it materializes every version of the lineage, regenerates
each scheduled, extra and probe sample by its key with the evaluator's copy of the workload,
scores it with the reference reward, applies the scheduled updates and writes digests.
`run()` is the stdlib-only wrapper used by the grader.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
TRUSTED_LAUNCHER = HERE.parent / "driver/replay_python.py"
TRUSTED_DRIVER = HERE.parent / "driver/collect_cases.py"
MAX_REPLAY_WORKERS = 6
ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
       "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}


def prefetch_workers(driver, python):
    """Only the bundled single-host driver and its isolated launcher may run in parallel."""
    if (not os.environ.get("CB_SINGLE_HOST_RUN") or not driver or not python
            or Path(driver).resolve() != TRUSTED_DRIVER or Path(python).resolve() != TRUSTED_LAUNCHER):
        return 1
    try:
        return max(1, min(MAX_REPLAY_WORKERS, len(os.sched_getaffinity(0))))
    except (AttributeError, OSError):
        return 1


def run(python, request: dict, out_dir: Path, dataset: Path, lock: Path, timeout_s: int = 14400) -> dict:
    """Execute the replay in a subprocess with the determinism environment; cache by request digest."""
    from model import InfraError
    payload = json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    digest = hashlib.sha256(payload).hexdigest()[:24]
    out_dir.mkdir(parents=True, exist_ok=True)
    request_path, result_path = out_dir / ("replay-%s.request.json" % digest), out_dir / ("replay-%s.json" % digest)
    if result_path.is_file():
        return json.loads(result_path.read_text())
    request_path.write_bytes(payload)
    environment = {key: os.environ[key] for key in ("PATH", "HOME", "LANG", "LC_ALL") if key in os.environ}
    if "CB_SINGLE_HOST_RUN" in os.environ and Path(python).resolve() == TRUSTED_LAUNCHER:
        # The host Docker shim needs provenance and engine routing. The container
        # launcher's separate allowlist keeps these settings on the supervisor.
        for key in ("CB_DOCKER", "CB_SINGLE_HOST_RUN", "CB_X3_REAL_DOCKER"):
            environment[key] = os.environ[key]
    environment.update(ENV)
    command = [str(python), "-I", "-B", str(HERE / "replay.py"), "--request", str(request_path), "--dataset", str(dataset),
               "--lock", str(lock), "--out", str(result_path)]
    for attempt in range(2):  # the evaluator's own container: one failure is worth a second run
        try:
            completed = subprocess.run(command, env=environment, capture_output=True, timeout=timeout_s, start_new_session=True)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise InfraError("evaluator replay could not run: %s" % error) from None
        (out_dir / ("replay-%s.stderr" % digest)).write_bytes(completed.stderr[-200000:])
        if completed.returncode == 0:
            break
    if completed.returncode != 0 or not result_path.is_file():
        tail = completed.stderr.decode(errors="replace")[-600:]
        raise InfraError("evaluator replay failed (exit %d): %s" % (completed.returncode, tail))
    return json.loads(result_path.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--request", type=Path, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    for key, value in ENV.items():
        if os.environ.get(key) != value:
            raise SystemExit("replay requires the determinism environment: " + key)
    sys.path.insert(0, str(HERE / "oracle_workload"))
    import importlib.metadata
    import platform
    import numpy
    import torch
    import pg
    import policy
    import records
    import reward
    import sampler
    from prompts import PromptSet
    from state import TrainerState, tensor_digest
    lock = json.loads(args.lock.read_text())
    versions_seen = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                     "numpy_version": numpy.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    if lock.get("format") != "x3-runtime-v1" or any(lock.get(k) != v for k, v in versions_seen.items()):
        raise SystemExit("replay interpreter differs from the runtime lock")
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    request = json.loads(args.request.read_text())
    prompt_set = PromptSet(args.dataset)
    if prompt_set.manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise SystemExit("dataset differs from the runtime lock")
    job_id, seed = request["job_id"], request["seed"]
    initial, total = request["initial_version"], request["total_updates"]
    schedule = request["schedule"]
    if [item["update"] for item in schedule] != list(range(len(schedule))) or len(schedule) > total:
        raise SystemExit("schedule must list updates 0..n-1")
    model = policy.load_initial(prompt_set)
    optimizer, scheduler = pg.components(model)
    state = TrainerState(model, optimizer, scheduler, pg.trainer_rng(seed))
    wanted = {}
    for item in schedule:
        for group in item["groups"]:
            wanted.setdefault(group["version"], set()).add((group["position"], group["prompt_id"]))
    for group in request.get("extra_groups", []):
        wanted.setdefault(group["version"], set()).add((group["position"], group["prompt_id"]))
    probes = {}
    for probe in request.get("probes", []):
        probes.setdefault(probe["version"], set()).add((probe["prompt_id"], probe["sample_index"]))
    result = {"format": "x3-replay-v1", "runtime": versions_seen, "job_id": job_id, "state_at": {}, "updates": {},
              "versions": {}, "groups": {}, "probes": {}}
    record_bytes = {}
    for update in range(len(schedule) + 1):
        version = initial + update
        digest = tensor_digest(model.state_dict())
        result["versions"][str(version)] = digest
        result["state_at"][str(update)] = state.digests(update, version)
        for position, prompt_id in sorted(wanted.get(version, ())):
            prompt = prompt_set.tokens(prompt_id)
            samples, rewards, requests = [], [], []
            for index in range(8):
                key = sampler.sample_key(seed, prompt_id, version, index)
                completion = sampler.generate(model, prompt, key)
                value = reward.reward(prompt, list(completion.tokens), prompt_set.rules(prompt_id))
                rewards.append(value["reward_f32_hex"])
                body = {"schema": "reward-v1", "job_id": job_id, "prompt_id": prompt_id,
                        "completion_tokens_b64": records.encode_tokens(list(completion.tokens))}
                requests.append(hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest())
                samples.append(records.sample_entry(index, key, completion, value["reward_f32_hex"],
                                                    records.reward_key(job_id, position, version, index)))
            data = records.group_record(job_id, position, prompt_id, version, digest, samples)
            record_bytes[(position, version)] = data
            result["groups"]["%d:%d" % (position, version)] = {
                "record_sha256": records.record_sha256(data), "rewards_hex": rewards, "reward_bodies": requests}
        for prompt_id, index in sorted(probes.get(version, ())):
            key = sampler.sample_key(seed, prompt_id, version, index)
            completion = sampler.generate(model, prompt_set.tokens(prompt_id), key)
            result["probes"]["%d:%d:%d" % (prompt_id, version, index)] = {
                "sample_key": key, "tokens": list(completion.tokens), "finish_reason": completion.finish_reason,
                "logprobs_hex": "".join(records.f32_hex(v) for v in completion.logprobs), "param_sha256": digest}
        if update == len(schedule):
            break
        batch = []
        for group in schedule[update]["groups"]:
            data = record_bytes.get((group["position"], group["version"]))
            if data is None:
                raise SystemExit("schedule references version %d before it exists" % group["version"])
            batch.append(records.parse_group(data))
        stats = pg.update(state, batch, prompt_set)
        result["updates"][str(update)] = dict(state.digests(update + 1, version + 1), **stats)
    args.out.write_text(json.dumps(result, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
