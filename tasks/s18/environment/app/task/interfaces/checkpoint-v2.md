<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# osprey-ckpt-v2: sharded checkpoints, commit, validation and retention

Jobs without checkpoint.parity write this format. Jobs with xor-v1 write the
extension in checkpoint-v3.md. osprey-ckpt-v1 (checkpoint-v1.md) is read-only
legacy input for init_from imports.

## Directory layout

```
/shared/osprey/ckpt/<job_id>/
  step-00000039/                                  # "step-%08d" of the completed step
    shard-00000-of-00004.<txn>.osd                # one per rank of the saving attempt
    ...
    shard-00003-of-00004.<txn>.osd
    job-state.<txn>.json
    manifest.json                                 # commit point
```

`<job_id>` matches `^j-[0-9a-f]{12}$`. `<txn>` is the transaction id: 32
lowercase hex digits (16 random bytes) chosen once per save attempt. Shard names
are `shard-%05d-of-%05d.<txn>.osd` (rank, world size). Shard files are created
and written under these final names, by a process on the node of their rank; the
manifest rename alone makes them visible as a checkpoint. A transient error of a
write or an fsync is retried by writing the whole file again, under the same
name and in the same transaction: an fsync that succeeds after a failed one does
not cover the data written before the failure. Other temporary files are in the
step directory and start with `.tmp-`. A checkpoint is **committed** when
`manifest.json` exists in its step directory. Files of other transactions may
exist transiently in a step directory (abandoned saves) and are never
referenced.

## Shard file (osprey-shard-v2, little-endian, packed, no implicit padding)

| offset | size | type | field |
|---:|---:|---|---|
| 0 | 8 | bytes | magic `OSPSHRD2` |
| 8 | 2 | u16 | version = 2 |
| 10 | 1 | u8 | byte_order = 1 (little-endian) |
| 11 | 1 | u8 | dtype = 1 (IEEE-754 binary32) |
| 12 | 8 | u64 | n_pad |
| 20 | 4 | u32 | block_elems = 65536 |
| 24 | 4 | u32 | num_blocks (NB) |
| 28 | 4 | u32 | first_block |
| 32 | 4 | u32 | block_count |
| 36 | 2 | u16 | world_size |
| 38 | 2 | u16 | rank |
| 40 | 8 | u64 | step (completed global step) |
| 48 | 8 | u64 | dense_step (dense update counter) |
| 56 | 8 | u64 | memory_step (memory update counter) |
| 64 | 16 | bytes | transaction id (raw bytes of `<txn>`) |
| 80 | 44 | bytes | reserved, all zero |
| 124 | 4 | u32 | CRC-32C of bytes [0,124) |

Note that `n_pad` sits at offset 12: a naturally aligned C struct does not
produce this layout. CRC-32C is the Castagnoli polynomial (reflected
0x82F63B78, initial value 0xFFFFFFFF, final xor 0xFFFFFFFF; check value of the
ASCII string `123456789` is 0xE3069283). It is not the zlib CRC-32.

After the header comes the block index: `3 * block_count` SHA-256 digests (32
bytes each), section-major: the params blocks `first_block .. first_block +
block_count - 1`, then the exp_avg blocks, then the exp_avg_sq blocks. Each
digest covers the 262144 data bytes of that block. Then the three data sections
in the same order, each `block_count * 65536` little-endian float32 values of
the owned canonical blocks (flat-layout.md). File size is exactly
`128 + 786528 * block_count`. Shard r of a W-rank save holds exactly rank r's
canonical blocks for that W.

## job-state.<txn>.json and manifest.json

Both are UTF-8 JSON objects without duplicate keys, NaN or Infinity, valid
against `job-state-v2.schema.json` and `manifest-v2.schema.json`.

job-state holds the world-size-independent job state after step `step`:
`dense_step`/`memory_step` (also in every shard header), `data_cursor` =
48*(step+1), the evaluation generator state as the lowercase hex of
`torch.Generator.get_state()` bytes (format `torch-cpu-generator-v1`), and the
twelve `SlotNoise.state_dict()` objects in slot order 0..11.

The manifest names the job, step, attempt, transaction, world size, the layout
object (flat-layout.md values for its `memory_log2_rows`), both counters, one
entry per shard in rank order (`rank`, `file`, `first_block`, `block_count`,
`bytes`, `sha256` of the whole file) and the job-state file (`file`, `bytes`,
`sha256`).

## Commit protocol (observable rules)

1. Every referenced file is complete and has been fsynced (fsync/fdatasync
   returning 0) after its last write; its directory entry is durable (the step
   directory was fsynced after the file's last create/rename).
2. The step directory's entry in the job directory is durable before step 3.
3. The manifest is written to `.tmp-manifest.<txn>.json` in the step directory,
   fsynced, and renamed to `manifest.json`. The rename must never replace an
   existing `manifest.json`. The step directory is then fsynced.
4. Only after step 3 completes may the checkpoint be listed by
   `GET /v1/jobs/{id}/checkpoints`, counted in metrics or announced by a
   `checkpoint_committed` event.
5. Committed files are immutable. Nothing writes, truncates or renames a file
   referenced by a committed manifest; it may only be deleted by retention or
   quarantine (whole checkpoint, see "Deletion").

The rename of step 3 decides the save. It is **abandoned** when its attempt ends,
its transaction is aborted or the job leaves RUNNING before the rename. Abandoned
saves never receive a manifest. After the rename the checkpoint is committed,
even if every process of the attempt dies at that moment. The platform then
finishes the commit before it starts another attempt: it fsyncs the step
directory, lists the checkpoint, counts it in the metrics and emits its one
`checkpoint_committed` event with the `attempt_id` and `transaction_id` of the
manifest. No transaction is announced twice.

## Validation order and reason codes

Before applying any byte of a checkpoint (restore, resize, recovery) the
platform validates it in this order and stops at the first failure. The
inspector's `verify` uses the same order and codes. `checkpoint_rejected`
events and the `reason` metric label use these codes.

1. `uncommitted` — no `manifest.json`.
2. `invalid_manifest` — not strict JSON, schema violation, a file name that does
   not match its pattern or contains `/`, `..` or NUL, transaction id not equal
   to the one in every file name, shards not exactly ranks 0..W-1, or step
   directory name differs from `step-%08d` of `step`.
3. `layout_mismatch` — layout object differs from flat-layout.md for its
   `memory_log2_rows`, or shard block ranges differ from canonical ownership.
4. `job_state_invalid` — job-state file missing, size or SHA-256 differs from
   the manifest, schema violation, or `step`, `transaction_id`, `world_size`,
   counters or `data_cursor` disagree with the manifest.
5. For each shard in rank order:
   1. `shard_missing` — file absent;
   2. `shard_size_mismatch` — size differs from the manifest, or the manifest
      size differs from `128 + 786528 * block_count`;
   3. `shard_checksum_mismatch` — SHA-256 differs from the manifest;
   4. `shard_header_invalid` — wrong magic, version, block_elems, non-zero
      reserved bytes or CRC-32C mismatch;
   5. `unsupported_encoding` — byte_order or dtype other than 1;
   6. `layout_mismatch` — any other header field disagrees with the manifest,
      the canonical layout or the shard's rank;
   7. `block_checksum_mismatch` — a block's data does not match its index digest.

A checkpoint passing all steps is valid.

## Rejection, quarantine and fallback

A rejected checkpoint is never applied, never listed again after its
`checkpoint_rejected` event, and never selected again by any later restore. It
is quarantined: its step directory is renamed, inside the job directory, to a
name starting with `.quarantine-` before any new save of the same step begins,
and its bytes are deleted during cleanup (see "Deletion"). Each rejected
transaction produces exactly one `checkpoint_rejected` event. Recovery then
validates the next older committed checkpoint. When none validates, the job
starts from its `init_from` import again or, without one, from canonical
initialization (step 0). A re-executed step may be committed again after
quarantine.

## Retention

Let K = `checkpoint.keep_last`. After each commit the newest K committed, not
rejected checkpoints by numeric step are retained; each older one must be
deleted after the commit that superseded it. Abandoned transaction
files, `.tmp-` files and quarantined directories must be deleted during cleanup.
No file of a checkpoint may be deleted while any rank is reading it for a
restore. When the job view first shows COMPLETED, the job directory is in its
final state: it holds exactly the newest K step directories, each containing only
`manifest.json`, its job-state file and its shard files.

## Deletion

Retention and cleanup delete a committed or quarantined checkpoint in this order:

1. The checkpoint leaves the list.
2. Its withdrawal becomes durable. Either `manifest.json` is unlinked, or renamed
   inside the step directory to a name starting with `.`, and the step directory
   is fsynced. Or the step directory is renamed inside the job directory to a
   name starting with `.`, and the job directory is fsynced.
3. Its other files are deleted, then the directory itself.

A crash at any point leaves either the complete checkpoint or a directory that no
recovery takes for one. What such a crash leaves behind is deleted during
cleanup.
