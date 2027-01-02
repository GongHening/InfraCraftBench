<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Immutable workload, canonical step and audit records

`codebase/workload/` is immutable. The evaluator installs its own copy at
`/opt/osprey/workload` (read-only) and verifies the hashes of the submitted copy.
`train.py` imports the participant package `osprey` (found through PYTHONPATH)
and drives it through the Engine API (engine.md, `osprey.pyi`).

## Model and data

OspreyLM (`model.py`): vocabulary 4096, width 256, 4 pre-norm blocks with 4
heads, context 128, dropout 0.1, untied head, plus a hashed bigram memory: a
`2^memory_log2_rows x 64` embedding table addressed by
`((prev * 1000003) xor (token * 2654435761)) and (rows-1)` (prev = 0 at position
0) and a 64->256 projection added to the token embedding. The memory path is
used only for steps `s >= memory_warmup_steps`; before that the two memory
parameters receive no gradient. Initialization is `torch.manual_seed(seed)`
followed by the module constructor (`build_model`).

A step uses 12 logical slots of micro-batch 4 (global batch 48, 6144 tokens).
Slot m of step s owns global sample positions `48*s + 4*m .. 48*s + 4*m + 3`;
position p maps to sample `permutation(N, seed + p div N)[p mod N]` (PCG64
XSL-RR 128/64 Fisher-Yates with Lemire bounded draws, `sampling.py`), where N is
the number of 129-token training samples of corpus-v1. These positions do not
depend on the world size or on the rank that computes the slot.

## Randomness

* Dropout: before slot m's forward pass the workload calls
  `torch.manual_seed(dropout_seed(seed, s, m))` (SHA-256 derivation in
  `sampling.py`). Stateless; never checkpointed.
* Slot noise: each logical slot owns a `SlotNoise` stream (`noise.py`) that
  corrupts about 3% of its input tokens and advances by a variable number of
  draws per step. The stream belongs to the slot, not to a rank, and its state is
  job state.
* Evaluation: on rank 0, after the update of steps with `(s+1) mod 20 = 0` and
  of the final step, `evaluate` draws four held-out samples from the engine's
  evaluation generator (seeded `seed xor 0x45A17E` at initialization). Its state
  is job state and follows logical rank 0.

## Canonical step s

1. For every slot m the rank that computes it obtains the inputs, applies the
   slot's noise stream, seeds dropout, runs the forward pass to `loss_m` (float32)
   and calls `(loss_m / 12).backward()` with no prior gradient accumulated in the
   parameters. The resulting gradient is g_m.
2. The reduced gradient is the slot-ordered float32 fold of g_0..g_11 on
   canonical blocks (flat-layout.md). This differs from Gloo `all_reduce(SUM)`
   and from local accumulation followed by a cross-rank sum.
3. The owner calls the update callback of engine.md on each active block.
   The callback executes `optim_math.adamw_block` with the counters and
   learning rates of flat-layout.md.
4. All ranks hold the updated parameters before step s+1 starts.
5. The job loss is `optim_math.global_loss([loss_0, ..., loss_11])`.

The result is independent of the world size. The evaluator replays these rules
in a single process and compares bitwise.

## Determinism

The rank process must be started as
`/opt/infracraftbench/torch-venv/bin/python /opt/osprey/workload/train.py --job FILE`
with `OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 MKL_CBWR=AVX2 ATEN_CPU_CAPABILITY=avx2
ONEDNN_MAX_CPU_ISA=AVX2 PYTHONHASHSEED=0`. deploy.md ("Rank processes") fixes the
location and content of FILE and the `OSPREY_*` variables. The script sets one torch thread,
deterministic algorithms and checks the runtime lock. A training process must
not change thread counts, enable other kernels or run model math in other
threads or processes.

## Audit records

`train.py` writes JSON lines to the evaluator-owned UNIX socket
`/run/idd/audit.sock`; the evaluator stamps each record with its monotonic clock.
Platform code must never open, wrap or patch this socket or the `audit` module.
Every record carries `protocol: osprey-audit-v1`, `seq`, `event`, `job_id`,
`attempt_id`, `rank`, `world_size` and `restored_step` (step restored by this
process or null). Events:

| event | extra fields |
|---|---|
| process_start | seed, max_steps, slots, model, workload_sha256, runtime, determinism_env, threads, backend, dense_sha256, full_sha256 |
| step_begin | step |
| slot_end | step, slot, loss_hex (float32 bits), sample_digest, noise_digest |
| step_end | step, slots (this rank's slots), loss_global_hex, update, dense_sha256, full_sha256 (rank 0 when (s+1) mod 10 = 0 or final) |
| eval_end | step, loss_hex, sample_digest (rank 0 only) |
| checkpoint_call / checkpoint_return | step, due |
| stopped | next_step |
| process_end | next_step, dense_sha256 |

The evaluator acknowledges `process_start` with one byte. A nonzero value
bounds how many steps the first large-state attempt may complete before
waiting for the controller's resize (measurements.md). The workload handles
this exchange itself.

`update` is computed by the immutable `updates.py`. It records the sorted block
numbers, byte counts from the actual operand ranges and backing storages, and
SHA-256 digests of the actual inputs and outputs. For the reduced gradient
and each of the parameters and two moments before and after AdamW, it hashes
the sequence of binary SHA-256 block digests in ascending block order. Three
more SHA-256 digests cover the per-block group names (zero-terminated ASCII),
learning rates (little-endian binary64) and incremented group counters
(little-endian unsigned 64-bit integers), each in the same block order.
The replay independently computes the expected values. The engine supplies
no measurement fields.

`dense_sha256`/`full_sha256` are `digest.tensor_digest` of the model state dict
without/with the `memory.` parameters. Audit records are one input to the
evaluator; parameter correctness is decided by independent replay and by the
evaluator's own parsing of committed checkpoint bytes.
