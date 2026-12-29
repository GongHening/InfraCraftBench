<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Pipeline execution contract (heron-pipeline-v2)

This card fixes what a stage computes, in which order, and what crosses a stage
link. Everything here is normative for every job, schedule and attempt. The
functions named below live in the immutable library `heron_workload` and are the
only permitted implementation of the corresponding rule.

## Stages and parameters

`heron_workload.model.build_stage(seed, s)` seeds the global torch generator with
the job seed, constructs the complete `TinyGPT` (vocabulary 4096, width 256, four
blocks, four heads, maximum context 1024, dropout 0.1) and returns
`Stage(model, s)`:

| Stage | Parameters (global names) | Input | Output |
|---|---|---|---|
| 0 | `tokens.weight`, `positions.weight`, `blocks.0.*` | token IDs `[n, L]` int64 | hidden `[n, L, 256]` |
| 1 | `blocks.1.*` | hidden | hidden |
| 2 | `blocks.2.*` | hidden | hidden |
| 3 | `blocks.3.*`, `norm.*`, `head.weight` | hidden, targets `[n, L]` | mean cross-entropy (float32 scalar) |

Global parameter order is `TinyGPT.named_parameters()` order: stage 0's 14
tensors, then stage 1's 12, stage 2's 12 and stage 3's 15 (53 tensors).
`Stage.named_parameters()` yields each stage's tensors in that global order.
`heron_workload.model.components(stage, max_steps)` creates the stage's AdamW
(lr 3e-4, betas 0.9/0.95, eps 1e-8, weight decay 0.1, foreach and fused off) and
CosineAnnealingLR (T_max = max_steps, eta_min 3e-5). Every stage process uses one
torch thread, deterministic algorithms and the frozen environment of
`environment.md` (`heron_workload.runtime.configure()`).

## Micro-batch plan

Global batch B = 32. For micro-batch count M (1..32) let q = floor(32/M) and
r = 32 mod M. `heron_workload.sampling.microbatch_sizes(M)` returns
n_j = q + 1 for j < r and n_j = q for r <= j < M. Step t covers canonical global
positions 32t .. 32t+31; micro-batch j covers positions 32t + o_j .. 32t + o_j +
n_j - 1 with o_j the sum of the preceding sizes. Example: M = 6 gives sizes
6, 6, 5, 5, 5, 5; M = 12 gives eight 3s followed by four 2s.

`heron_workload.sampling.CanonicalFeed(corpus, seed, L)` maps positions to
sample IDs (per-epoch PCG64 Fisher-Yates permutation, epoch seed seed+epoch) and
`feed.step_batches(t, M)` returns `(ids, x, y)` for every micro-batch of step t.
Stage 0 consumes `x`, stage 3 consumes `y`; both own a feed whose `cursor` must
equal 32 x (next step) at every step boundary and in every checkpoint.

## Operations

A step is a sequence of compute operations per stage. `F(j)` on stage s:

1. if s > 0, receive activation payload j from stage s-1 (it becomes a leaf
   tensor with `requires_grad=True`);
2. call `torch.manual_seed(heron_workload.sampling.dropout_seed(seed, t, j, s))`;
3. run the stage forward (stage 3 also receives the targets of micro-batch j);
4. if s < 3, send the output as activation payload j to stage s+1.

`B(j)` on stage s:

1. if s < 3, receive activation-gradient payload j from stage s+1;
2. if `activation_recompute` is true, re-run the stage forward of micro-batch j
   with exactly the dropout masks of step 2 above (for example by calling
   `torch.manual_seed` with the same seed again, or with
   `torch.utils.checkpoint` and `preserve_rng_state=True` after that seed call);
3. stage 3 backpropagates `heron_workload.numerics.objective(loss_j, n_j)`;
   other stages backpropagate the received gradient into their output;
4. if s > 0, send the gradient of the stage input as payload j to stage s-1.

Gradients accumulate into `.grad` in the order the backward operations run. The
canonical order is ascending j, which both schedules below guarantee.

## Canonical schedules

```python
def one_f_one_b(S, s, M):           # schedule "1f1b" (default)
    w = min(S - s - 1, M)
    ops = [("F", j) for j in range(w)]
    for i in range(M - w):
        ops += [("F", w + i), ("B", i)]
    return ops + [("B", j) for j in range(M - w, M)]

def gpipe(S, s, M):                 # schedule "gpipe" (compatibility)
    return [("F", j) for j in range(M)] + [("B", j) for j in range(M)]
```

A stage executes exactly this sequence of compute operations for every step and
records each operation with the audit `fwd_begin`/`fwd_end` and
`bwd_begin`/`bwd_end` calls of `audit.md`. Communication may overlap compute
(for example a send posted together with the next receive), but no compute
operation may start before the preceding one in the sequence has ended. Under
1F1B stage s therefore never holds more than min(S-s, M) micro-batches whose
backward has not finished. Any p2p pairing that respects these sequences and
never leaves an unmatched receive posted across a step boundary is acceptable;
deadlock freedom for every M in 1..32 is required.

## Link payloads

Activation and gradient payloads are contiguous float32 tensors of shape
`[n_j, L, 256]` in C order: n_j x L x 1024 bytes. Each payload is one Gloo
point-to-point message between the two adjacent stage processes (no relaying
through other processes, no chunking, no compression). Additional metadata
messages are permitted but must each be smaller than 4096 bytes. Within a step,
activation payloads on a link appear in ascending j and gradient payloads in
ascending j. Evaluation payloads are `[8, L, 256]`. Send every point-to-point message
with `torch.distributed.send` or `torch.distributed.isend` and receive it with
`torch.distributed.recv`; `irecv` is not part of this contract.

## End of step

After its last backward every stage computes
`heron_workload.numerics.parameter_norms(stage)` (float32 vector, one entry per
stage parameter in global order) and obtains the vectors of all four stages by
any exact transfer. The concatenation in stage order 0, 1, 2, 3 is passed to
`clip_coefficient`, which returns the global norm and the coefficient;
`apply_clip(stage, coefficient)`, `optimizer.step()`, `scheduler.step()` and
`optimizer.zero_grad(set_to_none=True)` follow. The learning rate of step t is
`optimizer.param_groups[0]["lr"]` before `optimizer.step()`. Stage 3 forms the
step loss with `accumulate_loss` over the micro-batch losses in ascending j.
Stage-local clipping, other reduction orders and other loss weightings are not
equivalent and are not allowed.

## Evaluation

After the update of every step t with (t+1) mod 40 = 0 and after the final step,
stages 0 and 3 each draw `heron_workload.sampling.eval_ids(generator, corpus, L)`
(8 IDs) from their own `eval_generator(seed)` copy; all stages run the forward in
`eval()` mode under `torch.no_grad()` with payload `[8, L, 256]` and return to
`train()` afterwards. Stage 3's loss is the evaluation loss. Both generator copies
are part of checkpointed state.

## Recomputation

`activation_recompute: true` selects stage-level recomputation: between `F(j)`
and `B(j)` a stage retains only the stage input of micro-batch j (stage 0: the
token IDs; stage 3: also the targets) and no intermediate autograd state. The
recomputed forward runs inside `B(j)` immediately before its backward. With
`activation_recompute: false` the stage keeps the autograd graph of its in-flight
micro-batches. Both settings produce the identical trajectory.

## Bubble ratio

For a window of completed steps, busy_s is the sum over all forward and backward
operations of stage s of (end - begin) on the evaluator clock (audit receipt
times), and wall is E_last - E_first_prev, where E_t is the latest `step_end`
receipt of step t over all stages and E_first_prev belongs to the step before the
window. bubble = 1 - (busy_0 + busy_1 + busy_2 + busy_3) / (4 x wall).
`metrics.md` defines the platform's own exported estimate of the same quantity.

## Split optimizer update

In local_stage mode, drain communication before AdamW and use the commit
barrier in recovery.md after step_end. On replacement run the same canonical
schedule, dropout seeds, global clipping and step update again for the one
discarded step. Both executions have full direct Gloo payloads. Each other
step, evaluation and scheduled checkpoint occurs exactly once.
