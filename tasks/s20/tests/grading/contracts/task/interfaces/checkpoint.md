<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Checkpoint card: s20-checkpoint-v1 (normative, evaluator-read)

Root: `$IDD_CKPT_ROOT` (`/shared/ckpt`, POSIX shared volume). Job directory:
`$IDD_CKPT_ROOT/<job.name>/`.

## Committed checkpoint

`<job>/<c>/` (decimal completed step `c`, no padding) contains exactly:

| File | Content |
|---|---|
| `model.safetensors` | model state, identical on every rank (rank 0 writes) |
| `optim.safetensors` | AdamW moment tensors as produced by `workload/state.py` |
| `extra.json` | canonical JSON, format below |
| `manifest.json` | `{"format":"s20-checkpoint-v1","job":name,"step":c,"world_size":W,"attempt_id":id,"files":[{"path","sha256","bytes"} x 3]}` |

`extra.json` is `{"format":"s20-distributed-state-v1","world_size":W,"completed_step":c,
"next_step":c+1,"optimizer":<tagged>,"scheduler":<tagged>,"eval_rng_hex":<rank 0 hex>,
"rank_states":[{"rank":r,"torch_rng_hex":...,"python_rng":<tagged>,"numpy_rng":<tagged>,
"loader":<v2 or v3 loader state of rank r>} for r = 0..W-1]}`. Tagged values use the
codec in `workload/state.py`; `loader` is plain JSON exactly as returned by
`state_dict()`. Revision jobs store the full v3 state from `revision.md` even before B is published.

A checkpoint is *committed* only when all four files are durable and the
directory is published under its final name (write to a temporary sibling,
fsync files and directory, rename). Readers never see partial state. Keep the
newest `keep_last` committed checkpoints; remove older ones and abandoned
temporary directories. At completion rank 0 writes `<job>/final.safetensors`.

The shared volume can damage any file of a published directory while the job is
down. A directory whose manifest is not valid JSON of the format above, does not
name this job and step, or does not match the size and SHA-256 of every file is
*damaged* and no longer a committed checkpoint, whatever its step number:

* it is never restored and does not count toward `keep_last`, so it cannot
  displace a committed checkpoint of a lower step;
* the job commits its step again when it gets there, and the new directory
  replaces the damaged one;
* a finished job leaves no damaged directory behind.

## Restore and world-size changes

`trainkit.restore` validates the manifest and every file digest and restores the
newest committed checkpoint, on all ranks the same one. When every directory is
damaged, the job starts from step 0. For live world size `W'` and rank `r'`:

* model, optimizer and scheduler from the checkpoint (they are rank-independent);
* evaluation RNG from `eval_rng_hex` (only rank 0 consumes it);
* torch / Python / numpy global RNG from `rank_states[r']` when `r' < W`, else
  from `rank_states[0]` (the trainer reseeds before every micro-batch, so these
  streams do not influence numerics);
* the loader from `rank_states[0].loader` with `rank`/`world_size` replaced by the
  live values (all ranks hold the same global position at a step boundary).

The trainer then continues at step `c + 1`, global position `32 (c + 1)`.
Restoring a checkpoint written at a different world size is a normal operation,
not an error.
