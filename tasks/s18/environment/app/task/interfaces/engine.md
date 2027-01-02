<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Engine API used by the immutable workload

Signatures are in `osprey.pyi`. `train.py` calls, on every rank of an attempt:

```
ctx = osprey.init(); model = build_model(seed, job["model"])
engine = osprey.Engine(ctx, model, job); start = engine.restore()
for s in range(start, max_steps):
    if engine.should_stop(): break
    for m in engine.local_slots(s):
        noise = engine.slot_noise(m); x = noise.corrupt(x); engine.begin_slot(s, m)
        forward; (loss / 12).backward(); engine.end_slot(s, m, loss)
    result = engine.step(s, update); [rank 0 eval with engine.eval_generator()]
    engine.log(s, metrics); engine.checkpoint(s)
engine.finish()
```

* `init()` reads the attempt (job file, rank, world size, rendezvous) from the
  environment the platform's launcher sets (`OSPREY_JOB_FILE`, `OSPREY_RANK`,
  `OSPREY_WORLD_SIZE`; deploy.md, "Rank processes"), initializes a Gloo process
  group of exactly `world_size` ranks, and returns a Context whose `job_id`,
  `attempt_id`, `world_size`, `seed` and `max_steps` equal the job file.
* `Engine(...)` may allocate state and use collectives. It owns sharded
  optimizer state, slot noise streams, the evaluation generator and the
  checkpoint machinery.
* `restore()` returns the next step to run, identical on all ranks: 0 for a
  fresh job, otherwise c+1 after validating (checkpoint-v2.md or checkpoint-v3.md) and applying
  checkpoint c, resharding from the saving world size to the current one, or
  after importing an osprey-ckpt-v1 or osprey-ckpt-v3 `init_from` checkpoint. On return the
  model parameters, owned moments, counters, slot streams of local slots and
  (rank 0) the evaluation generator hold the restored state.
* `local_slots(s)` returns this rank's logical slots; over the attempt the lists
  partition 0..11 and each rank gets exactly 12/W of them.
* `slot_noise(m)` returns the SlotNoise object of slot m carrying that logical
  slot's current state; `eval_generator()` (rank 0 only) the job's evaluation
  generator.
* `begin_slot(s, m)` / `end_slot(s, m, loss)` bracket one slot's forward and
  backward; after `end_slot` the engine owns that slot's gradient g_m.
* `step(s, update)` completes the canonical reduction and update of step s
  (workload.md). It returns `{"loss_global", "lr"}` with the canonical job loss
  and the dense learning rate used for s. On return every rank's model parameters
  equal the updated canonical parameters.
  For each active block owned by this rank, call
  `update(b, param, grad, exp_avg, exp_avg_sq, group=g, lr=lr, step=t_g)`
  exactly once during this call. Here b is the global zero-based block number,
  grad is the completed slot-ordered reduction for b and g is the block's
  group (`dense` or `memory`) in flat-layout.md. Pass the exact binary64
  value of `optim_math.group_lr(g, s, max_steps)` and the incremented group
  counter t_g, including any updates carried in from a checkpoint. The
  callback accepts integer block numbers and counters via the integer index
  protocol and converts lr to a Python float. It performs AdamW in place and
  returns None. Supply the live operands of the actual update. Use its output
  for parameter exchange, subsequent updates and checkpointing. Do not
  substitute demonstration tensors, duplicate an update or keep the callback.
  Independent blocks may be supplied in any order. No callback is due on a
  rank without active blocks. See measurements.md for storage rules.
* `log(s, metrics)` forwards metrics (`loss_global`, `lr`, and `eval_loss` on
  evaluation steps of rank 0) to the platform.
* `checkpoint(s)` is called after every step. It must start a checkpoint of the
  state after step s when `(s+1) mod interval_steps = 0` or `s+1 = max_steps`,
  and return without waiting for durability (asynchronous save). At most one
  save per job may be in flight; a due save may wait for the previous one.
* `should_stop()` must return the same value on all ranks for the same poll.
  It returns true when the controller asked the attempt to stop (cancel or
  resize). It is also called before the first step of an attempt, and a stop
  that arrives by then ends the attempt without a step. The workload may poll
  repeatedly between steps at the large-state resize boundary (measurements.md).
  Each poll must observe new requests without advancing the training state.
* `finish()` runs once after the loop. Before it returns, every started save
  is committed or abandoned, and after normal completion the terminal checkpoint
  (step max_steps-1) is committed. After a stop for a resize, a checkpoint of the
  last step that this attempt completed must be committed before `finish()`
  returns. An attempt that completed no step commits nothing. The process then
  exits with status 0.

Gradient reduction, optimizer sharding, parameter exchange and checkpoint I/O
are the platform's choice within these rules, the canonical step, the memory
bounds of measurements.md and the forbidden-framework list of the spec.

For xor-v1 jobs, reconstruct and validate before exposing any model or
optimizer bytes. A recoverable import or checkpoint carries the original
counters, slot states, evaluation generator and cursor even at a new world size.
Checkpoint parity participates in the same asynchronous transaction as the
shards. Both formats use the same workload and Engine API.
