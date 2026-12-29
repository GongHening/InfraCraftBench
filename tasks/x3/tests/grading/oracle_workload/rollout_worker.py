#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable rollout worker entry. The platform supplies the `rlrt` library (task/interfaces/rlrt.md)."""
from __future__ import annotations

from pathlib import Path

import runtime  # validates the determinism environment before torch is imported

import torch

import policy
import records
import sampler
from audit import Audit
from prompts import PromptSet, file_sha256
from state import tensor_digest

INT64_MAX = (1 << 63) - 1


def _int(value, low, high):
    return type(value) is int and low <= value <= high


def _task_ok(task, prompt_count) -> bool:
    common = (isinstance(task.job_id, str) and records.JOB_ID.match(task.job_id) is not None
              and _int(task.version, 0, INT64_MAX) and _int(task.prompt_id, 0, prompt_count - 1))
    if task.kind == "group":
        return (common and _int(task.position, 0, INT64_MAX) and isinstance(task.sample_keys, (list, tuple))
                and len(task.sample_keys) == records.GROUP_SIZE
                and all(_int(key, 0, INT64_MAX) for key in task.sample_keys))
    if task.kind == "probe":
        return (common and isinstance(task.request_id, str) and records.REQUEST_ID.match(task.request_id) is not None
                and _int(task.sample_index, 0, (1 << 32) - 1) and _int(task.sample_key, 0, INT64_MAX))
    return False


def main():
    frozen = runtime.check_runtime()
    import rlrt
    ctx = rlrt.rollout_context()
    if not isinstance(ctx.worker_id, str) or records.REQUEST_ID.match(ctx.worker_id) is None:
        raise RuntimeError("rlrt.rollout_context() returned an invalid worker_id")
    prompt_set = PromptSet(runtime.DATASET)
    if prompt_set.manifest_sha256 != frozen["lock"]["dataset_manifest_sha256"]:
        raise RuntimeError("prompt set differs from the runtime lock")
    model = policy.Policy()
    audit = Audit("rollout", {"worker_id": ctx.worker_id})
    audit.emit("rollout_start", node=str(ctx.node), workload_sha256=file_sha256(Path(__file__)),
               runtime=frozen["versions"], threads=torch.get_num_threads())
    loaded, loaded_digest = None, None
    while True:
        task = rlrt.next_task()
        if task is None:
            break
        if not _task_ok(task, prompt_set.count):
            raise RuntimeError("rlrt.next_task() returned an invalid task")
        if loaded != (task.job_id, task.version):
            tensors = rlrt.load_policy(task.job_id, task.version)
            model.load_state_dict(tensors, strict=True)
            loaded, loaded_digest = (task.job_id, task.version), tensor_digest(model.state_dict())
            audit.emit("policy_loaded", job_id=task.job_id, version=task.version, param_sha256=loaded_digest)
        prompt = prompt_set.tokens(task.prompt_id)
        if task.kind == "probe":
            completion = sampler.generate(model, prompt, task.sample_key)
            body = records.probe_response(task.job_id, task.request_id, task.prompt_id, task.version,
                                          task.sample_index, task.sample_key, loaded_digest, completion)
            audit.emit("probe_done", job_id=task.job_id, request_id=task.request_id, prompt_id=task.prompt_id,
                       version=task.version, sample_index=task.sample_index, sample_key=task.sample_key,
                       response_sha256=records.record_sha256(body))
            rlrt.complete_probe(task, body)
            continue
        audit.emit("group_begin", job_id=task.job_id, position=task.position, prompt_id=task.prompt_id,
                   version=task.version, sample_keys=list(task.sample_keys))
        samples, work = [], 0
        for index, key in enumerate(task.sample_keys):
            completion = sampler.generate(model, prompt, key)
            reward_key = records.reward_key(task.job_id, task.position, task.version, index)
            bits = rlrt.reward(task, index, list(completion.tokens), reward_key)
            if not isinstance(bits, (bytes, bytearray)) or len(bits) != 4:
                raise RuntimeError("rlrt.reward() must return 4 bytes (binary32, little-endian)")
            reward_hex = bytes(bits).hex()
            records.f32_from_hex(reward_hex)
            samples.append(records.sample_entry(index, key, completion, reward_hex, reward_key))
            work += sampler.work(len(prompt), len(completion.tokens))
        data = records.group_record(task.job_id, task.position, task.prompt_id, task.version, loaded_digest, samples)
        digest = records.record_sha256(data)
        audit.emit("group_done", job_id=task.job_id, position=task.position, prompt_id=task.prompt_id,
                   version=task.version, record_sha256=digest, work=work,
                   rewards_hex=[sample["reward_f32_hex"] for sample in samples])
        rlrt.submit_group(task, data)
        audit.emit("group_submitted", job_id=task.job_id, position=task.position, version=task.version,
                   record_sha256=digest)
    audit.emit("rollout_end")
    audit.close()


if __name__ == "__main__":
    main()
