<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Order card: WDO-2 deterministic order and mixture (normative)

WDO-2 maps every **global position** `p = 0, 1, 2, ...` of a training job to one
sample id. It depends only on the plan (`plan.md`), the job `seed` (unsigned
64-bit) and the job `mixture`. It must not depend on world size, worker count,
worker speed, assignment, retries, restarts or which component materialized the
samples.

In revision jobs apply `revision.md` to the per-source streams and state.
Use the same SWRR, rank assignment and permutation primitives. Version choice
is independent for each source. Section 5 describes the unchanged single-plan
format and the common fields of the extended state.

## 1. Primitives

* `PCG64(x)`: PCG XSL-RR 128/64, multiplier `0x2360ED051FC65DA44385DF649FCCF645`,
  increment `0x5851F42D4C957F2D14057B7EF767814F`, arithmetic modulo 2^128.
  Seeding: state = 0; advance; state += x; advance. Each output first advances,
  then returns `rotr64(hi64(state) xor lo64(state), state >> 122)`.
* `bounded(s)` (Lemire): repeat `m = raw() * s` until `(m mod 2^64) >=
  (2^64 - s) mod s`; return `m >> 64`.
* `permutation(n, x)`: list `0..n-1`; for `t = n-1` down to `1`: swap element `t`
  with element `bounded(t+1)` drawn from `PCG64(x)`.
* `derive(tag, f1, f2, ...)`: first 8 bytes, little-endian, of
  `SHA-256(ASCII(tag) || 0x00 || u64le(f1) || u64le(f2) || ...)`, masked to the low
  63 bits.

These are the same PCG64/Lemire/Fisher-Yates primitives used by the F3 training
family; `workload/` contains no implementation you may import for the loader.

## 2. Per-source streams

Let `H_i` be the shard count and `n(i,h)` the sample counts of source `i`, and
`N_i = sum_h n(i,h)` (must be > 0 for every source that ever has positive weight).
Source epoch `e` of source `i` is:

```
shard_order  = permutation(H_i, derive("wren-shard-order", seed, i, e))
for t in 0..H_i-1:
    h = shard_order[t]
    inner = permutation(n(i,h), derive("wren-sample-order", seed, i, e, h))
    for u in 0..n(i,h)-1: emit sid(i, h, inner[u])
```

The infinite source stream concatenates epochs 0, 1, 2, ... The sample at source
cursor `q` belongs to epoch `q div N_i`. Every sample of a source appears exactly
once in each of its epochs ("exactly once per epoch").

## 3. Mixture phases

`job.data.mixture` is a list of phases `{"from_step": s_k, "weights": {source: w}}`.
The first `from_step` is 0 and later ones strictly increase; `weights` names every
manifest source exactly once (by name, never by JSON key order) with integers in
[0, 1000], at least one positive. Phase `k` starts at global position
`P_k = 32 * s_k` (32 = global batch in samples).

Within a phase, positions are assigned to sources by **smooth weighted round robin
(SWRR)** over sources with positive weight, in manifest index order:

```
at the first position of every phase: credit[i] = 0 for all i
for each position p of the phase:
    for every i with w_i > 0: credit[i] += w_i
    pick i* = the smallest i with maximal credit among w_i > 0
    credit[i*] -= sum of all w
```

Each source keeps its own cursor `q_i` (number of positions assigned to it so far,
across all phases); position `p` receives `source_stream_i[q_i]`, then `q_i`
increases. Phases never reset cursors or epochs. A source with weight 0 receives
nothing in that phase. If a source's samples are late, the position still belongs
to that source: no substitution, no skipping.

## 4. Data-parallel assignment

Global step `s` consumes positions `[32s, 32s + 32)`. With world size `W` in
{1, 2, 4} (and 8 in the schema), rank `r`, accumulation index `a` in `[0, 8/W)`:
micro-batch `j = a*W + r` is positions `[32s + 4j, 32s + 4j + 4)`, delivered in
position order. This makes the global stream identical for every `W`.

## 5. Loader state: wren-loader-state-v2

At a step boundary (no micro-batch of the current step consumed) a loader's
`state_dict()` is exactly this JSON object (no additional keys):

| Key | Value |
|---|---|
| `format` | `"wren-loader-state-v2"` |
| `dataset_manifest_sha256`, `plan_id` | identity of the dataset and plan |
| `seed`, `mixture` | the job's seed and mixture (mixture exactly as in the job) |
| `position` | `32 * next_step`: the first global position **not yet consumed** |
| `phase` | index of the phase containing `position` (the largest k with P_k <= position) |
| `credits` | SWRR credits of every source (manifest order) after processing positions [P_phase, position); all zero at a phase start |
| `source_cursors` | `q_i` for every source at `position` |
| `rank`, `world_size` | the live loader's coordinates |
| `microbatch_cursor` | 0 at a step boundary |

Samples that were prefetched but not yet returned by `next_batch()` are **not**
consumed and must not advance any field. The JSON Schema is
`loader-state.schema.json`; the state digest used by the audit channel is the
SHA-256 of its canonical JSON (plan.md section 4 rules).

`load_state_dict(state)` must accept any valid v2 state of the same job, including
one written by a different rank or world size (when `microbatch_cursor` is 0),
and continue at `state.position` with the live rank/world size. It must raise
`ValueError` and deliver no data when `format`, `dataset_manifest_sha256`,
`plan_id`, `seed` or `mixture` differ from the live job, or when the state is
internally inconsistent (credits/cursors that WDO-2 cannot produce at `position`).
