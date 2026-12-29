<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Audit channel (heron-audit-v1)

Every worker node exposes an evaluator-owned SOCK_STREAM UNIX socket at
`/run/heron/audit.sock`. A record is one line of compact UTF-8 JSON (at most
65536 bytes) that validates against `audit.schema.json`. The evaluator collector
accepts a connection only from a registered stage process (SO_PEERCRED, PID start
time, executable, argv and the `HERON_JOB_ID`, `HERON_ATTEMPT_ID` and
`HERON_STAGE` environment observed at exec) and timestamps every record on the
evaluator clock when it is received. Participants must not open, proxy or
replace the socket; the only permitted client is
`heron_workload.audit.Audit`, imported from `/opt/heron/workload`.

The client computes digests itself from the objects passed to it. Records are
evidence of what the stage process executed; the evaluator cross-checks them with
its own replay, process, link and file observations.

## Required call sites

A stage process creates one `Audit()` after reading its launch environment and
makes these calls in execution order:

| Call | When |
|---|---|
| `process_start()` | before creating the process group |
| `group_ready(rank, world_size, backend)` | after `init_process_group` returned |
| `restore(source_step, next_step)` | after state is initialized or restored; `source_step` null for step-0 initialization |
| `fwd_begin(step, mb, rows, sample_ids)` / `fwd_end(step, mb)` | around each `F(j)` compute of `pipeline.md`; `sample_ids` on stages 0 and 3, otherwise None |
| `bwd_begin(step, mb, rows, recompute)` / `bwd_end(step, mb, loss)` | around each `B(j)` including recomputation; `loss` is stage 3's micro-batch loss tensor, otherwise None |
| `step_end(step, stage_module, grad_norm, lr, loss, sample_ids)` | after `optimizer.step()`/`scheduler.step()` of the step; `loss` = stage 3 step loss tensor, `sample_ids` = the step's 32 IDs on stages 0 and 3 |
| `eval_end(step, loss, sample_ids)` | after each evaluation forward (all stages; loss on stage 3, IDs on 0 and 3) |
| `checkpoint_ready(step)` | right after `capture_stage` returned for a checkpoint step |
| `checkpoint_staged(step, directory)` | after the stage's shard files and directories are durable, before the stage's next `checkpoint_ready` or `process_end` |
| `process_end(next_step)` | after the last step when the job completed, before exit |

`seq` starts at 0 per process and increases by one per record. Records are not
emitted for compute that did not happen. A record emitted for an operation that
is later abandoned (fenced attempt) stays valid evidence of that attempt.

## Recorded values

- `rows`: n_j of the micro-batch; `sample_digest`: SHA-256 over the IDs as
  little-endian uint64 (`heron_workload.sampling.sample_digest`).
- `mb_loss_hex`, `loss_hex`: IEEE binary32 little-endian hex of the float32 loss.
- `grad_norm_hex`: binary32 hex of the global norm returned by `clip_coefficient`.
- `lr_hex`: binary64 hex of the learning rate used by the step.
- `param_sha256`: `heron_workload.state.tensor_digest` of the stage's
  `state_dict()` after the update.
- `files` in `checkpoint_staged`: name to SHA-256 of the three shard files.

`HERON_AUDIT_SOCKET` may point the client at another socket for local tests; the
evaluator always provides `/run/heron/audit.sock`. If the socket is missing the
client raises; it never silently drops records.

## Local-stage generations

For the split update in recovery.md, keep the same Audit client and sequence
on each surviving process. Only the replacement emits another process_start,
starting its own sequence at zero. Every rank emits group_ready and restore
again after rejoining. The two pairs identify the two generations per logical
stage. Emit the full normal compute and step_end audit in each generation of
the interrupted step. The first update is discarded after step_end, with no
corresponding evaluation or checkpoint. A local hot snapshot is internal and
emits no checkpoint_ready or checkpoint_staged.
