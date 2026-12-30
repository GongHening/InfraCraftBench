<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Online corpus revision (normative)

This card extends the single-plan rules for deployments with one optional
append-only update. Jobs without `job.data.revision` keep the original dataset,
WSB2 bodies, WDO-2 order and exact v2 loader state even after publication.

## Inputs and visibility

* A is the original read-only dataset pinned by the runtime lock. B is a second
  complete read-only directory at `/run/wren/revision`, with its own `dataset.json`.
  B keeps the sources in order, the entire tokenizer, evaluation split and
  original shards. Only new shards at the ends of source lists are allowed.
  Both snapshots have positive sample counts in each source. Reapply global
  normalized deduplication and packing to the **entire** B dataset. A newly
  appended shard of a lower-index source can change old shards of another
  source, even when all their input bytes are unchanged.
* A revision job contains exactly one additional field in `data`, for example
  `"revision":{"from_step":100,"manifest_sha256":"<64 lowercase hex digits>"}`.
  The digest binds the exact bytes of B's manifest. T = `from_step` is an integer
  from 0 to 99999. Other job settings retain their existing meanings.
* At deployment B can be absent or already visible. The operator atomically makes
  the complete B directory visible on each node some time before requesting
  publication. Directory visibility alone does not authorize using B. Opening the
  loader, delivering every sample before the first B sample and recording the
  states up to there must work without a publication. For T=0 publication begins
  before the loader is opened, otherwise at the latest when the loader needs B.
* A loader that needs B waits for the matching publication, also while the
  coordinator is down or restarts. It needs B for the first B sample and for the
  first state that names B's plan. That is the state at position 32T, unless every
  source is in the middle of an A epoch there. Never guess how a later version
  was packed. A and B remain available through the last restore and historical
  query. No later revision, in-place update or withdrawal occurs.

## Coordinator and worker contracts

1. `POST /v1/revision` accepts the revision object itself. Validate its format,
   the manifest digest and B's dataset integrity before accepting it. A new
   publication durably binds this revision to B's plan and returns HTTP 200
   `{"revision":<revision object>,"plan_id":"<B plan id>"}`. The evaluator
   measures the elapsed time of this first successful publication.
   Exact retries return the same result, including after SIGKILL and restart.
   A different well-formed proposal after publication returns 409
   `REVISION_CONFLICT`. Invalid requests, including a digest mismatch before
   publication, return 400 `INVALID_REQUEST`. Failures leave publication unchanged.
   Proposals can arrive at the same time. Of several different valid ones exactly
   one is accepted: each of its copies gets the 200 result and every other
   proposal gets the 409.
   The coordinator can be killed at any moment of a publication. After a restart,
   from the first 200 of `/v1/plan` on, the publication is either complete, with
   B's plan and keepers, or absent, as if nobody had requested it. Only a new POST
   changes that. While the publication is absent, any valid proposal succeeds, the
   interrupted one or a different one, whatever the interrupted publication left
   behind. A publication that was answered with 200 is never lost.
2. `GET /v1/revision` returns 404 `UNKNOWN_REVISION` until publication and then
   the same 200 object, including on recovery before the first retry. Ensure
   loaders have this matching receipt before using B. All specified HTTP error
   codes are JSON `error` fields. No additional CLI command is required.
3. `GET /v1/plan` (including `?include=keepers`) and
   `GET /v1/samples/{sid}/documents` accept an optional `plan=<plan_id>` query.
   Unqualified calls still select A. Both published plans have the existing
   response shapes. Unknown plan IDs give 404 `UNKNOWN_PLAN`. For an unknown
   sample in a known plan return 404 `UNKNOWN_SAMPLE`. Single-plan gauges
   remain for A. Fallback counts include both versions.
4. `POST /v1/resolve` may include the same `revision` object. For this request
   return A's `plan_id` at the top level, and add the correct `plan_id` to
   **each** sample row. All other fields keep their previous meanings. An
   unpublished or conflicting revision gives 404 `UNKNOWN_REVISION`, malformed
   inputs give 400 `INVALID_REQUEST`. Ordinary requests still resolve against A.
5. Every worker serves `/v1/fetch?plan=...&sids=...` for both plans after
   publication. Each fetch names one plan and preserves duplicates. The WSB2
   body is unchanged. Successful fetches must include `X-Wren-Plan: <plan_id>`.
   Validate this header before accepting a revision job's bytes. A relay may
   return a delayed response from the other plan with the same requested IDs,
   status 200, valid lengths and both CRCs. Reject the entire response and
   retry the requested plan without advancing. A valid plan with a missing
   sample still gives 404, an unknown plan still gives 409. Worker registration
   continues to use A's identity. B uses its own manifest digest for planning.

## Source epochs and checkpoint identity

Run SWRR exactly as in order.md, including zero weights and phase resets. The
update changes no credits and does not itself start a mixture phase. For each
source i, let a and b be its A and B sample counts. Let c be its number of
picks in positions [0, 32T). Define cut = ceil(c / a) * a, with cut = 0 if c = 0.
At position p, q is its cumulative number of picks strictly before p.

* If p < 32T or q < cut, select A with (epoch, offset) = divmod(q, a).
* Otherwise select B with (epoch, offset) = divmod(q - cut, b), **then add
  cut / a to epoch**. This is integer division. An untouched source starts
  B at epoch zero. A source paused mid-epoch finishes its remaining A samples
  when its weight becomes positive again.

Use the chosen plan's shard and sample counts in both permutations and use
the continuous epoch number in both seed derivations. Several versions may
occur within one micro-batch. Each epoch uses exactly one snapshot. Sample
identity is the pair (plan_id, sid), including in caches, retries, prefetch,
lineage and Python fallback. The immutable trainer continues receiving integer
sids and the same shape of token rows.

For **every** state of a revision job, including position zero, use
`wren-loader-state-v3`. Keep every v2 key, change `format` to that value and
add exactly `revision` (the job's object) and `source_states` (an array in
manifest order of `{"plan_id":"<hex>","epoch":e,"offset":o}`). Compute each
entry at `position` by the rule above, even when the source is dormant.
Top-level `plan_id` and `dataset_manifest_sha256` always identify A.
`source_cursors` remain cumulative across all epochs and versions.
A restore validates the exact state for the job before delivering samples.
Reject a v2 downgrade, mismatched revision, wrong source plan, epoch, offset
or other impossible state with `ValueError`. A valid state from another rank
or world size resumes using the live coordinates. Checkpoint encoding, frozen
trainer, model, evaluation data and audit channel are unchanged.

## Failure and measurement scope

Training includes a lost publication acknowledgement followed by coordinator
recovery, a stale valid A frame on B fetches, a kill after the first transition
and a W=4 to W=2 restore from before that transition. Before the new attempt is
launched the coordinator is killed and every worker is stopped. They come back
when every rank has completed the first four B steps, at the latest after 240 s.
Until then the loader opens, restores and crosses the boundary without them: each
trainer node of the new attempt received the matching receipt in the earlier one,
and its `/data` persists. It makes progress by local fallback, then resumes worker
traffic when the workers recover. A node that never received the receipt waits
for it. Cold recovery runs from W=2 launch, including startup, to
completion of those steps on the last rank. Compare cold recovery time,
publication time and the maximum data wait per completed step across both
attempts under `measurements.md`.

Use the worker endpoints in `WREN_ENDPOINTS` from the trainer process. Each
rank must obtain B samples that it consumes from workers when available, both
in the original attempt and after recovery in the new one. A rejected old frame
must be followed by a successful worker refetch of the affected data. Fallback
must be counted. The 512-sample prefetch bound applies across both versions
together. Frames rejected for the wrong plan are not validated samples.
The evaluator checks all observed batches, including the discarded suffix,
audited state digests, committed states, both version-qualified histories and
a separate numerical Gloo replay using the appropriate sample store at every
global position.
