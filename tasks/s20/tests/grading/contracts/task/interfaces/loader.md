<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Trainer-side card: wrenloader, trainkit and the immutable trainer (normative)

The immutable trainer (`workload/train.py`, mounted by the evaluator at
`/opt/idd/train/train.py`) imports two participant packages from
`client/python`: `wrenloader` (data) and `trainkit` (process group and
checkpoints). Signatures are in `wrenloader.pyi` and `trainkit.pyi`. The trainer
also emits the audit records described in `audit.schema.json`; it computes their
digests itself, from the tensors your loader returns.

## wrenloader

`open_loader(job, rank, world_size)` returns a loader for one trainer rank. `job`
is the parsed job file (`job.schema.json`). The deployment's endpoints file path
is in the environment variable `WREN_ENDPOINTS` (`deploy.md`); the dataset is
`/datasets/<job.data.dataset>`. Opening must not consume positions.

`next_batch()` returns `(sids, x, y)` for the next micro-batch of this rank
(order.md section 4): `sids` is a list of 4 Python ints in position order; `x` and
`y` are CPU `torch.int64` tensors of shape `[4, 128]` with `x = rows[:, :128]`
and `y = rows[:, 1:]`, where `rows` are the four packed 129-token samples.
The trainer verifies `x[:, 1:] == y[:, :-1]` and hashes the reconstructed rows.

`state_dict()` / `load_state_dict()` implement wren-loader-state-v2 (order.md
section 5) for single-plan jobs and wren-loader-state-v3 (`revision.md`) for
all jobs containing `data.revision`. Both immutable probes and the trainer
pass this JSON through without conversion. The trainer calls `state_dict()` at every step boundary (after the 8/W
micro-batches of a step) and stores its digest in the `step_end` audit record;
`trainkit` stores the full state in checkpoints. Background prefetch must never
change what `state_dict()` reports.

`close()` stops background activity; it is idempotent.

Fetching is your design, but the only sources of sample bytes are the workers'
`GET /v1/fetch` (worker-api.md) and the in-process fallback. The trainer process
itself sends the fetches and must not obtain samples through the coordinator or
any other path. Every sample that it consumes from the fallback is reported to
the coordinator for `wren_fallback_samples_total` (`metrics.md`). In every job,
reach each worker at its address in the `WREN_ENDPOINTS` file, not at the `addr`
reported by `/v1/workers` or at a constructed port 7410 address: on trainer nodes
the file names the relay through which the evaluator observes trainer-to-worker
traffic (worker-api.md, "Requests from trainer nodes").

## wrenloader.fallback

`Tokenizer.from_dataset(root)` loads the vocabulary and normalization identity
named by `<root>/dataset.json`. `normalize(raw) -> bytes` returns WNF-1 normalized
UTF-8; `encode(raw) -> list[int]` returns wren-tok-v2 ids of `normalize(raw)`.
The loader uses this module (plus your own packing code) when no worker can serve
a needed shard. Fallback output must be byte-identical to worker output.

## trainkit

* `init(job) -> Context`: reads `RANK`, `WORLD_SIZE`, `WREN_RDZV`
  (`tcp://host:port`) and `WREN_ATTEMPT` from the environment and initializes a
  real Gloo process group (timeout at most 60 s). Context fields: `job_name`
  (= `job.name`), `attempt_id` (exactly the value of `WREN_ATTEMPT`; the
  evaluator groups audit records of one launch by it), `rank`, `world_size`,
  `grad_accum = 8 / world_size`, `seed`, `max_steps`, `resumed_from_step` (None
  until `restore`).
* `restore(state) -> int`: `state` holds `model, optimizer, scheduler, loader,
  eval_rng`. Restores the newest committed checkpoint of `job.name` and never a
  damaged directory (checkpoint.md), **including when it was written at a
  different world size**, sets `resumed_from_step = c` and returns `c + 1`;
  returns 0 when none exists.
* `checkpoint(step, state)`: called after every step; saves when
  `(step + 1) % interval_steps == 0` or `step + 1 == max_steps`.
* `finish(state)`: all ranks; rank 0 writes `final.safetensors`.

## Immutable trainer behavior (summary)

Per step `s`: `step_begin`; for each accumulation `a`: `batch_request`,
`loader.next_batch()`, `batch` (sids and token digest), dropout reseed from
`(seed, s, j)`, forward/backward; Gloo SUM all-reduce of flattened gradients,
clip 1.0, AdamW, cosine schedule; `step_end` with loss bits, sample digest,
parameter digest and loader state digest; evaluation on rank 0 every 50 steps;
`trainkit.checkpoint`. It refuses to run if the determinism environment, runtime
lock or dataset digest differ (environment.md). `loader_probe.py` and
`tokenizer_probe.py` are immutable evaluator probes that call only the public
APIs above; their input formats are documented in their docstrings.
