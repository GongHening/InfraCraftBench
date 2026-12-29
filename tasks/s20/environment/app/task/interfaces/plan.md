<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Plan card: deduplication, packing, sample identity (normative)

The *plan* is a pure function of one dataset snapshot. See `revision.md` for dual-plan publication. Every worker, the coordinator, the
Python fallback and the evaluator must derive the same plan, independent of how
many workers exist, which worker processed which shard, thread scheduling, caches
or restarts.

## 1. Document decisions

For every document (source `i`, shard `h`, record `d`) compute normalized bytes
`N` (tokenizer.md) and `hash = SHA-256(N)`.

* `empty`: `N` is empty (for example a payload that is only a BOM). Dropped; does
  not take part in deduplication.
* `duplicate`: a non-empty document whose hash equals the hash of a non-empty
  document with a lexicographically smaller key `(i, h, d)` anywhere in the
  dataset (other shards, other sources included). Dropped.
* `keeper`: every other document. Only keepers are packed.

Deduplication is global and exact; it is not "first seen by this worker", not
per source, not on raw bytes and not on a non-cryptographic hash.

## 2. Packing (per shard)

The token stream of shard (i, h) is the concatenation, over its keepers in
ascending record order, of `encode(N)[0:2048] ++ [EOS]` (truncate to the first
2048 **tokens** after encoding, then append EOS = 2). Truncation is in tokens,
never in bytes or characters.

Sample `k` is `stream[129k : 129k+129]` for every complete window. If the final
partial window has `r` tokens and `r >= 64`, it becomes one more sample padded
with `129 - r` PAD (0) tokens; if `r < 64` it is discarded. `n(i,h)` is the
resulting sample count (0 is possible).

## 3. Sample identity

`sid = (i << 48) | (h << 24) | k` as an unsigned 64-bit integer (always < 2^56,
safe in JSON numbers). Within one plan the tokens of a sid never depend on epoch, seed, mixture
or trainer world size; only the order of sids does (order.md).

## 4. Plan summary and plan_id

The plan summary is the JSON object

```json
{"format":"wren-plan-v1","dataset_manifest_sha256":"<hex>","vocab_sha256":"<hex>",
 "normalization":"WNF-1",
 "sources":[{"name":"<source>","shards":[{"name":"<shard>","documents":D,"keepers":K,
   "duplicates":U,"empty":E,"samples":S,"keeper_digest":"<hex>"}]}]}
```

with sources and shards in manifest order, `documents = keepers + duplicates +
empty`, and `keeper_digest` = lowercase hex SHA-256 of the keeper record indices
as consecutive u32 little-endian values in ascending order (the digest of zero
bytes when there are no keepers). `dataset_manifest_sha256` is the SHA-256 of the
`dataset.json` bytes.

`plan_id` = lowercase hex SHA-256 of the **canonical JSON** of the summary:
UTF-8, object keys sorted by code point, no insignificant whitespace (`,` and `:`
separators only), integers in shortest decimal form, strings with only the
characters permitted for names and hex digests (no escaping needed).

## 5. Publication

The coordinator serves the plan at `GET /v1/plan` (coordinator-api.md). While the
plan is incomplete it answers `503` with `PLAN_BUILDING`; once complete the plan is
immutable for the life of the deployment and identical after any restart.
Construction must be observable from outside, however fast it is
(coordinator-api.md).
`?include=keepers` adds the keeper record lists. Workers refuse requests that name
an unknown `plan_id` (`409 PLAN_MISMATCH`).
