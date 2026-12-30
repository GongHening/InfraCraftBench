<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# osprey-ckpt-v3 — XOR stripes

## Selection and compatibility

A job with `checkpoint.parity = "xor-v1"` writes v3 for every due, stop and
terminal save, including after restart or resize. Omission keeps the exact v2
behavior. No other parity value is valid. Importing `osprey-ckpt-v3` requires
the option. The schema and API errors are in job.schema.json and jobs.md.
A valid import may contain prior optimizer counters and random states different
from those obtained by replaying this job from scratch. Use the imported state
and start at its completed step plus one. An attempt that starts before the job
has a committed checkpoint of its own imports it again. The import directory is
read-only.

The canonical workload, block ownership, v2 shard binary format (including its
version 2 header, CRC-32C, offsets and SHA-256 index), v2 job-state format,
transaction IDs, directory names and manifest commit protocol are unchanged.
The v3 manifest follows manifest-v3.schema.json. It uses
`"format": "osprey-ckpt-v3"` and adds exactly these fields to the v2 shape.

* Each shard entry carries `prefix_sha256`, the SHA-256 of bytes
  `[0, 128 + 96 * block_count)` of that shard, covering its header and index.
  The existing `sha256` still covers the complete original shard.
* The top-level `parity` object has `scheme` equal to `xor-v1`, `file` equal to
  `parity.<transaction_id>.xor`, `bytes` and `sha256` for the whole file.
  All digests are 64 lowercase hexadecimal characters.

## Bytes and durability

Let B = 262144 bytes and M = max of the saving ranks' block counts. The parity
file has exactly 3*M*B bytes, with no header or padding at the end. A stripe is
identified by section i (0 params, 1 exp_avg, 2 exp_avg_sq) and **local** block
index j in [0,M). Parity bytes at offset (i*M+j)*B are the bytewise XOR of
block j of that section across the saving ranks. Include the original +0.0
padding. A rank with j >= block_count contributes B zero bytes. Do not include
shard headers or indexes. Stripes with the same j in different sections are
independent.

Apply the commit rules and the deletion order of checkpoint-v2.md to parity as a
referenced file. Count its bytes in checkpoint_committed and
osprey_checkpoint_bytes_total. Publish the catalog format as osprey-ckpt-v3. A
completed save contains just the manifest, job state, W original shards and one
parity file. Do not retain shadow copies or auxiliary recovery data. Retention,
fencing, idempotence, asynchronous saves, performance measurements and memory
limits apply to the entire operation.
Compute XOR in bounded chunks. No rank may materialize all optimizer moments.

## Validation and read-only reconstruction

Use this order for import, recovery, resize and the inspector. Stop at the first
failing stage. Never apply state until the entire logical checkpoint validates.

1. Apply v2 validation steps 1–4, substituting the v3 manifest schema and exact
   parity filename. Missing or malformed required digest fields or an incorrect
   transaction in the parity name give `invalid_manifest`. The job-state
   document still has format `osprey-jobstate-v2`.
2. Check parity existence, exact length against both M and the manifest, and
   SHA-256. Failure gives `shard_checksum_mismatch`.
3. In rank order check shard existence and size as in v2. Check prefix SHA-256
   (`shard_checksum_mismatch` on failure), then check header, encoding and
   layout as in v2 steps 5.4–5.6. Missing or truncated shards are rejected.
   Only data blocks of full-length shards can be repaired.
4. In section order and then increasing j, compare each present data block to
   its authenticated index entry. With no mismatch, check the parity equation.
   With one mismatch, reconstruct the original B bytes by XORing the parity
   block with all good contributors, then check the index digest of the result.
   An incorrect equation, a failed reconstruction or two or more mismatches in
   one stripe give `block_checksum_mismatch`. Two equal bit flips in different
   ranks may cancel in XOR and must still be detected by the block hashes.
   There is no checkpoint-wide limit on the number of repairable stripes.
5. Check the complete logical SHA-256 of each original shard in rank order,
   using reconstructed bytes in place of corrupt blocks. A mismatch gives
   `shard_checksum_mismatch`.

A successfully reconstructed checkpoint is valid. Keep its original transaction
in the catalog, subject to normal retention. Leave all files byte-identical to
the damaged input. Emit no rejection or replacement commit. Map reconstructed
blocks by global block number to the **new** ownership ranges. Apply v2
quarantine and fallback only on validation failure of a committed checkpoint.
An older candidate may itself require reconstruction. Validate every candidate
before use, and re-execute from the newest valid candidate's step plus one.
A rejected transaction stays rejected even if a new transaction is committed
for the same step. A failed external import emits import_rejected and fails the
job without modifying the import. See inspector.md for logical ranges and the
repair list.
