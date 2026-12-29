<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# osprey-inspect command-line contract

The inspector lives at `codebase/tools/osprey-inspect`. It is run as
`python3 -I -S -B codebase/tools/osprey-inspect COMMAND ...` (from a private copy
of `codebase/`) with CPython 3.10 or newer, the standard library only, no network,
an unprivileged user, a read-only root filesystem and a writable `/tmp`. Each
command must finish within 60 s. It may add its own directory to `sys.path`. It
must never write to, rename or delete anything inside the checkpoint directory
it reads. Every command prints exactly one JSON object on stdout.

Exit codes: 0 success; 2 usage error; 3 the checkpoint is invalid (stdout
`{"valid": false, "error": CODE, "detail": TEXT}` with CODE from the
checkpoint-v2.md or checkpoint-v3.md validation order, also used for osprey-ckpt-v1 input); 4
internal error.

## `verify DIR`

Validates DIR (a step directory) in the applicable format card order and stops at the
first failure. Valid input prints `{"valid": true, "format": FORMAT}` and exits 0.

## `show DIR`

Validates like verify. The v1 and v2 keys are listed below. For v3 use the
additional fields in the final section.

```
{"valid": true,
 "format": "osprey-ckpt-v2" | "osprey-ckpt-v1",
 "job_id": str, "step": int, "attempt_id": str, "transaction_id": str | null,
 "world_size": int,
 "layout": {"format": "osprey-flat-v2", "memory_log2_rows", "n_params", "n_used",
            "n_pad", "block_elems", "num_blocks",
            "groups": {"dense": {"first_block", "block_count"},
                       "memory": {"first_block", "block_count"}},
            "params": [{"name", "group", "offset", "numel", "shape"}, ...]},
 "optimizer": {"dense_step": int, "memory_step": int},
 "shards": [{"rank", "file", "first_block", "block_count", "bytes", "sha256"}, ...],
 "digests": {"params": hex, "exp_avg": hex, "exp_avg_sq": hex},
 "job_state": {"data_cursor": int, "eval_rng_sha256": hex, "slot_noise": [hex32 x 12]}}
```

* `layout.params` lists all parameters in parameter-table order with their
  flat-layout.md offsets; `shape` is a list of ints.
* `digests.X` is the SHA-256 of the canonical flat vector of section X: `n_pad`
  little-endian float32 values in flat order (blocks 0..NB-1, padding included).
* `job_state.eval_rng_sha256` is the SHA-256 of the evaluation generator state
  bytes; `slot_noise[m]` is the 32-digit state of slot m.
* For osprey-ckpt-v2 `transaction_id` and `shards` come from the manifest.
* For osprey-ckpt-v1 `transaction_id` is null, `shards` is `[]`, `world_size`
  is the legacy world size, `attempt_id` comes from `meta`, and layout, counters,
  digests and job_state are the result of the checkpoint-v1.md import mapping
  expressed in the osprey-flat-v2 layout for `meta.model.memory_log2_rows`.

## `plan DIR --world-size W`

DIR must be a valid osprey-ckpt-v2 or osprey-ckpt-v3 checkpoint (otherwise exit 3 as `verify`);
W must divide 12 (otherwise exit 2). The v2 response follows. For v3 add
repairs as described in the final section.

```
{"source_world_size": int, "target_world_size": W, "num_blocks": NB,
 "ranks": [{"rank": r, "first_block": a, "block_count": n,
            "reads": [{"section": "params" | "exp_avg" | "exp_avg_sq",
                       "file": str, "offset": int, "length": int,
                       "first_block": int, "block_count": int}, ...]}, ...]}
```

`ranks` lists target ranks 0..W-1 with their canonical ownership. `reads` are
ordered by section (params, exp_avg, exp_avg_sq) and then by source rank: for
each source shard whose block range intersects `[a, a+n)` there is exactly one
read covering the intersection, starting at byte
`128 + 96*src_count + section_index*src_count*262144 + (first - src_first)*262144`
of that shard file with `length = count*262144`, where `section_index` is 0, 1,
2 and `src_first`/`src_count` are the source shard's block range.

## osprey-ckpt-v3

All three commands validate as in checkpoint-v3.md, including recoverable
inputs. Input remains read-only. The v1 and v2 response shapes are unchanged.

* verify returns exactly {"valid": true, "format": "osprey-ckpt-v3"} when
  validation succeeds, including after any number of disjoint stripe repairs.
* show uses the v2 fields with format osprey-ckpt-v3, the exact v3 shards
  (including prefix_sha256) and two extra top-level fields. parity is the
  complete manifest parity object. repairs is described below. Section digests
  are computed on the reconstructed canonical vectors.
* plan uses the v2 minimal contiguous ranges over the **logical original**
  shards, with one extra top-level field repairs. Ranges and offsets remain
  unchanged by repairs. Each damaged block covered by a range is supplied by
  XOR reconstruction before applying it. The ranges omit physical parity and
  validation reads.

repairs is an array, empty on clean input. Each entry has exactly
{"section": "params" | "exp_avg" | "exp_avg_sq", "rank": int, "block": int}
where rank is the saving rank and block is the global block number. Sort by
section in the order shown, then by increasing global block. List every
reconstructed block exactly once, regardless of the target world size.
