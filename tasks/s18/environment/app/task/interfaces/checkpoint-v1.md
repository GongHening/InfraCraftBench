<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# osprey-ckpt-v1 (legacy) and the import mapping

Osprey 0.9 writes one replicated checkpoint per step from rank 0 through ckptd.
The changed platform no longer writes this format but MUST import it for jobs
submitted with `init_from: {"format": "osprey-ckpt-v1", "path": DIR}` where DIR
is a step directory below `/shared/osprey/import/`. The inspector reads it too.

## Files

`DIR/manifest.json`: `{"format": "osprey-ckpt-v1", "job_id", "attempt_id",
"step", "world_size", "file": "state.osck", "bytes", "sha256",
"created_unix_ms"}`; `bytes` and `sha256` describe the whole `state.osck`.

`DIR/state.osck` = 56-byte header + JSON index + payload. The header is the
memcpy image of `struct V1Header` (ckptd/src/store.h) on x86-64, i.e. Python
`struct` format `<8sHBxIQQI4xQI4x`:

| offset | size | field |
|---:|---:|---|
| 0 | 8 | magic `OSPCKPT1` |
| 8 | 2 | version = 1 |
| 10 | 1 | flags; bit 0 = exp_avg_sq stored as bfloat16 |
| 11 | 1 | padding |
| 12 | 4 | index_bytes |
| 16 | 8 | payload_bytes |
| 24 | 8 | step |
| 32 | 4 | world_size |
| 36 | 4 | padding |
| 40 | 8 | created_unix_ms |
| 48 | 4 | index_crc32: zlib CRC-32 of the index bytes |
| 52 | 4 | padding |

The index is UTF-8 JSON `{"tensors": [...], "meta": {...}}`. Each tensor entry
has `name`, `dtype` (`float32` or `bfloat16`), `shape`, `offset` (bytes from
the payload start = 56 + index_bytes) and `bytes`. Names are `model/<param>`,
`optim/<param>/exp_avg`, `optim/<param>/exp_avg_sq` and `optim/<param>/step`
(a float32 scalar, shape `[]`, holding the torch AdamW per-parameter step
count). bfloat16 values are the upper 16 bits of the float32 bit pattern, stored
little-endian as u16 (not IEEE half precision).

`meta` has `format: osprey-ckpt-v1-meta`, `job_id`, `attempt_id`, `step`,
`world_size`, `seed`, `max_steps`, `model` (`memory_log2_rows`,
`memory_warmup_steps`), `param_groups`, `scheduler` (`last_epoch`, `base_lrs`),
`created_unix_ms` and `rank_states`. `rank_states[i]` belongs to legacy rank
`rank`: `eval_rng` (hex of `torch.Generator.get_state()`), `slot_noise` (the
`SlotNoise.state_dict()` of that rank's slots in local order; legacy rank r of
W1 computed slots r, r+W1, r+2*W1, ...) and `loader.cursor`.

## Validation (import and inspector)

Reject with the checkpoint-v2.md codes: `uncommitted` (no manifest),
`invalid_manifest` (manifest schema), `shard_missing` (no state.osck),
`shard_size_mismatch`, `shard_checksum_mismatch` (whole file against the
manifest), `shard_header_invalid` (magic, version, index CRC-32, index JSON,
entry outside the payload, bytes != numel * dtype width), `layout_mismatch`
(missing or extra `model/` tensors or shapes that differ from the parameter
table of `meta.model.memory_log2_rows`, header/meta/manifest step or world size
disagreement, inconsistent counters) and `job_state_invalid` (rank states
missing or inconsistent with the mapping below).

## Import mapping (normative)

* Parameters: canonical parameter p = `model/<p>`.
* Moments: `exp_avg` = `optim/<p>/exp_avg`; `exp_avg_sq` = `optim/<p>/exp_avg_sq`
  expanded from bfloat16 to float32 by appending 16 zero bits when stored as
  bfloat16. A parameter without `optim/` entries has zero moments.
* Counters: `dense_step` = the stored step value of the dense parameters (all
  dense values must be equal non-negative integers); `memory_step` = the stored
  value of `memory.table.weight` and `memory.proj.weight` (must be equal), or 0
  when absent. Stored values are authoritative: Osprey 0.9 also counted memory
  updates during the memory warm-up, and the import keeps that count.
* Evaluation RNG: `eval_rng` of the rank state with `rank` 0.
* Slot noise: slot m = `rank_states[r].slot_noise[i]` with r = m mod W1,
  i = m div W1; its `slot` field must equal m.
* Data cursor: `rank_states[0].loader.cursor` must equal 48*(step+1).
* The job's `seed`, `max_steps` and `model` must equal the values in `meta`;
  otherwise the job fails with an `import_rejected` event.

The imported job continues with step `step + 1` at its own world size and from
then on writes osprey-ckpt-v2. The import remains its starting point until it has
a committed checkpoint of its own: an attempt that starts earlier, for example
after a rank failure, imports DIR again.
