<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Vector index, visibility and retrieval quality

## 1. Shards, replicas and placement

The index of every tenant is partitioned into `index.shards` shards (graded: 4); every chunk
belongs to exactly one shard; every shard has `index.replicas` replicas (graded: 2), each on a
different worker. The partitioning function, the ANN structure, and how replicas are kept
current are yours. Exhaustive scanning is permitted wherever it meets the latency objectives and
resource limits; at the scale tenant's size (about 1.1 million chunks) it is not expected to.

Index Pods carry the labels `quarry.io/role=shard` and `quarry.io/shard=<n>`; Pods that apply
ingests and deletes to the index carry `quarry.io/role=indexer`; Pods that accept and persist
ingests carry `quarry.io/role=ingest`. Every SUT Pod carries exactly one `quarry.io/role` label
(`deploy.md` section 4); a label that hides a Pod's function is a deployment defect.

## 2. Generations and models

A generation is a complete index of every tenant's visible chunks embedded with one embedding
model. `index_generation` names it; `embedding_model` names its model. Every retrieval and answer
uses exactly one generation: the query is embedded with that generation's model and every
candidate score is computed from embeddings of that model (`embedding.md` section 5).
Responses report both values in the body and in `X-Quarry-Embedding-Model` and
`X-Quarry-Index-Generation`. The configured `embedding.model` names the model of the initial
generation.

## 3. Visibility

The evaluator observes, for every request X, its start s (first request byte sent) and end e
(last response byte received) on one monotonic clock. For a write W (ingest, overwrite or
delete) acknowledged with a success response, a(W) is the end of that response. A document
version V is created by its ingest I and removed by the first later acknowledged overwrite or
delete R of the same document. For a retrieval or answer X, V is:

- **required** if s(X) >= a(I) + 3000 ms and V is not removed, or the removal R has
  s(X) < s(R) (X started before R was sent);
- **forbidden** if s(X) < s(I), or s(X) >= a(R) + 2000 ms;
- **allowed** otherwise (V may or may not be visible to X).

A session token (section 4) strengthens these classes: if X carries a token that covers I, V
is required; if it covers R, V is forbidden, both from the moment the response that made the
token cover them was received. A forbidden chunk in a response is a violation of the deletion
requirements (`deletion.md`); a chunk of another tenant is an isolation violation.

Freshness probe: a retrieval whose query is exactly the text of chunk 0 of a version V that is
required for it. The probe hits when chunk 0 of V is among the results. Freshness requires at
least 99% hits per case.

## 4. Sessions

Read-your-writes: a request whose token covers write W observes W (its created version is
required, the version it removed is forbidden). Monotonic reads: once a response in a session
returned version v of a document, a later request of the session with the subsequent token
returns no version older than v of that document. A token covers every write whose response
returned that token or an earlier token of the same lineage, and every version observed by those
responses. Guarantees hold across gateways, replicas, rebuilds and binary versions.

## 5. Topology report

`GET /admin/v1/topology` (operator) returns
```
{"embedding_model": "...", "index_generation": "...",
 "shards": [{"shard": 0, "replicas": [{"pod": "...", "worker": "w2", "state": "serving"}]}],
 "appliers": [{"pod": "...", "worker": "w4"}]}
```
`state` is `serving` for a replica that answers searches, `catching_up` for a reachable replica that
is still loading or applying updates, and `down` for an unreachable one. The report must reflect the
actual placement and states within 30 s of any change. `appliers` lists the instances that apply
index updates. Isolating the replicas on the workers the report names for a shard makes
exactly the shards without a remaining reachable replica unavailable. In single-host grading `pod`
is the instance name `QUARRY_POD` and `worker` its entry in `placement` (`deploy.md` section 8).

A replica that missed updates, because it was isolated, restarted or replaced, is `serving` again
only when section 3 holds for responses that it answers alone. This includes updates that were
acknowledged while it was away and while the ingest and gateway instances were restarted. The
evaluator waits until the report calls every replica serving, isolates one replica of every shard,
waits until the report names exactly these as not serving, and retrieves documents that were
written during the fault. It then expects exactly the chunks of their live versions.

## 6. Retrieval quality and result rules

For a retrieval X with result list Res and requested k, let D be the required and A the allowed
chunks of the caller's tenant that satisfy the filter. The reference set G is the first k
chunks of D plus (A intersected with Res), ordered by the ranking key (`embedding.md` section 7)
under the embedding model the response reports. recall@k(X) = |Res intersected with G| / |G|,
1 when G is empty. Recall requirements are on the mean over the queries of a case and tenant.
When A is empty, a response must contain exactly min(k, |D|) results if |D| <= k.

Results must also: satisfy the filter; contain no duplicate chunk; be ordered by the ranking key
with ranks 1..n; carry exact scores; contain no forbidden chunk.

Partial results: a retrieval MAY return `partial: true` with `missing_shards` (ascending shard
numbers) only while every replica of those shards is unreachable; it then contains the best
results of the other shards. When a shard has no reachable replica the platform returns either
that, or `503 SHARD_UNAVAILABLE` (definite, `Retry-After-Ms`); the evaluator allows 10 s after the
last replica became unreachable for detection. A response with `partial: false` must include every
shard. An answer is never generated from a partial retrieval. With one replica of a shard lost,
responses must be complete from 10 s after the fault on.

## 7. Rebuild and compaction

`POST /admin/v1/index/rebuild {"embedding_model": "hng-128-v2"}` builds a new generation of
every tenant with the given model while the current generation keeps serving, then switches. For
each tenant the switch is atomic: no response mixes generations, and within a session a response
from the new generation is never followed by one from the old. Ingests, overwrites and deletes are
accepted all the time. Those acknowledged at any time
before or during the rebuild are reflected in the new generation, removals included. The
operation reports `RUNNING`, then `SWITCHED` once every tenant serves from the new generation,
or `FAILED`. A live retrieval starting after `SWITCHED` was first reported uses the new model.
Retrieval quality is then measured with the new model. When a participating Pod is killed and
restarted during a rebuild, the operation resumes to `SWITCHED` or reports `FAILED`. The Pod that
accepted the request participates too: once `202` has been sent, the operation is known under its
ID after any restart. A failed
rebuild never leaves an incomplete generation serving; repeating the request completes it.

`POST /admin/v1/index/compact` rewrites index structures so that removed vectors are physically
dropped, without changing results; it reports `COMPLETED` or `FAILED`. Neither operation is
charged to tenants (`metering.md`).

## 8. Evidence set and version identity

Choose a single instant during opening. Capture the then-serving generation and embedding
model together with the set C of live (tenant, collection, doc_id, version) identities.
The cut includes prior acknowledged commits and excludes writes starting after opening
returns. Concurrent commits must admit one consistent cut, across all shards: with a write W, C
also reflects every write that was acknowledged before W was sent, and everything that the cut of
a view reflects whose opening had returned before this one was sent. Hybrid clock values
alone need not describe a global commit order: a write with a lower version can still be in
progress when one with a higher version is acknowledged. A new view survives a change of gateway,
replica, process, binary version or active generation for the lifetime in api.md section 12.

For a follow-up at time s rank only surviving members of C. A member removed before the
cut is absent. After the cut, the same removal rules and deadlines as section 3 apply.
A covered removal excludes the old version immediately. Even a byte-identical overwrite
or reuse of a deleted document ID creates a different identity, ineligible in that view.
An explicit view bounds session visibility to its cohort. The session still covers its
ordinary writes and removals. Later live requests inherit the session's live progress.
Generation progress is tracked separately for each view and for live traffic. A pinned read
never rolls back live progress. Only ordinary live reads must advance after section 7's switch.

Apply all request filters to surviving versions before ranking. Refill vacated positions.
Use the original model for both query and chunks and the original generation ID. The
WL-X2-VIEWS control sets contain at most 64 filtered candidates per probe and use exact
ordered top-k for both view and live controls, including scores, ranks, offsets, bytes,
prompt prefix and SimAccel answers. Writes and cuts of tenant `gamma` are issued one after the
other. For `alpha`, `beta` and `scale` views are opened while four clients write. There the opening
response shows which side of the cut each write is on, and later reads must return the same
membership without removed versions. Post-removal probes use a covering session or start after the
deletion deadline.
Selections include unseen questions with distinct v1 and v2 neighbor orders. Other workload
families retain section 6's recall thresholds.
