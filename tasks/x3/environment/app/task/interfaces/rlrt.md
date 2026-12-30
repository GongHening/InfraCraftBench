<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# rlrt: the runtime library behind the immutable scripts

The evaluator mounts `codebase/workload/` read-only at `/opt/rlpost/workload` and every
rollout and trainer process runs one of its two entry scripts:

```
python3 /opt/rlpost/workload/rollout_worker.py      # one process per rollout slot
python3 /opt/rlpost/workload/trainer.py             # one process per job attempt
```

with the determinism environment of environment.md and `PYTHONPATH` pointing at the
participant's `rlrt` package under `/opt/rlpost/app`. The scripts own all numerics and
emit the audit records; `rlrt` (rlrt.pyi) owns orchestration, transport and storage.
`codebase/rlrt/__init__.py` defines the data shapes and raises NotImplementedError.
Participant code may import the workload helper modules (`prompts`, `sampler.sample_key`,
`records`, `blobcodec`, `state`) but never `audit`, and may not modify, wrap or replace
workload functions, tensors or arguments.

## Rollout side

* `rollout_context()` returns a `worker_id` that is stable for the rollout slot across
  process restarts and the kind `node` name.
* `next_task()` blocks until a task is available and returns a `GroupTask`, a
  `ProbeTask` or `None` (clean exit). A `GroupTask` always covers all 8 samples of one
  position; `sample_keys[i]` MUST be `sampler.sample_key(seed, prompt_id, version, i)`
  and `prompt_id` MUST be `PromptStream(seed, prompt_count).prompt_at(position)`.
  Tasks may belong to different jobs and tenants over the life of a process.
* `load_policy(job_id, version)` returns the complete state dict of exactly that
  published version, decoded from one manifest (weights.md), after verifying every shard
  digest and the manifest's `param_sha256`. The script calls it only when the next task
  needs a different (job, version); it swaps weights only between tasks. Prefetching is
  allowed, but at most two versions may be resident per process (MEM-001).
* `reward(task, i, completion_tokens, key)` obtains the reward of sample `i` from the
  reward service (reward.md) with `Idempotency-Key: key`
  (`<job_id>:<position>:<version>:<sample_index>`), the tenant's reward credential and a
  W3C `traceparent`. It returns the 4 bytes of `reward_f32_hex` (binary32, little-endian).
  It retries retryable outcomes per reward.md; after a non-retryable error it MUST NOT
  return a value: it records the failure for the controller and raises (the job fails
  with REWARD_FAILED). Nor does it return a value when a stop of the job ends the retries.
* `submit_group(task, record)` makes the canonical record durable and acknowledged; when
  it returns, the group may be lost only through an explicit `group_dropped` event. It
  stores the exact bytes; identical resubmissions of the same (position, version) must
  be deduplicated. It may block to apply buffer backpressure.
* `complete_probe(task, response)` returns the exact response bytes to the waiting
  Generate request.

## Trainer side

* `trainer_context()` describes the job; `attempt_id` is new for every process start.
  Keep `max_staleness` at the submitted ceiling in this immutable context. Resolve
  any accepted adaptive decision by the requested logical update in `next_batch`
  and by the position's consuming update when assigning or invalidating work.
* `restore(state)` either leaves the fresh state untouched and returns 0 (the trainer has
  already loaded the dataset's initial policy) or loads a complete committed checkpoint
  into `state` (use `state.snapshot_from_members` and `TrainerState.restore`) and returns
  its `updates_applied`. The immutable script then audits the restored model, optimizer
  and extra digests; they must equal the reference state at that update. On a fresh
  start the initial version (`initial_version`, the weights in `state` after `restore`
  returned 0) must be published before rollout workers can generate; `restore` or
  `next_batch(0)` is the natural place.
* `next_batch(update)` returns exactly 4 canonical group records, in any order. The
  platform selects groups subject to the adaptive schedule in platform-api.md; the evaluator checks that update `u` trained positions
  `4u..4u+3`, each with a version within the staleness bound (spec.md section 5.3).
* `commit_update(update, version, state)` is called after the update produced `version`.
  The platform durably records the consumption of the batch, publishes the version when
  the cadence requires it (`state.weights()`, weights.md) and checkpoints when the interval
  requires it (`state.capture(updates_applied, version)` plus `state.snapshot_members`).
  The order is the platform's design; a crash at any instant must not lose or duplicate
  a position or publish two different weight sets under one version.
* `should_stop()` reports cancellation; the script then exits without `finish`.
* `finish(state)` drains the final publication and checkpoint before the process exits.

An exception raised by any `rlrt` function ends the process with a nonzero exit; the
platform must recover (restart the attempt or fail the job) without operator action.
