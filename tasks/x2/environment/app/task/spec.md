<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# X2 Quarry: multi-tenant retrieval-augmented generation with verifiable freshness and deletion

Specification p001, version 1.3.0. Key words MUST, MUST NOT, SHOULD and MAY are used as in
RFC 8174. Section 11 lists every requirement with its ID and level; `requirements.json` is the
same list in machine-readable form with the evaluator's check IDs. Graded checks sample the
requirements; a requirement without a dedicated check is still part of the contract. Where this
document and an interface card differ, the card in `interfaces/` is more specific and wins, except
for thresholds, which are those of section 11.

## 1. Outcome

Build **Quarry**, a tenant-aware retrieval-augmented answering platform on a kind cluster:

1. tenants upload documents through an HTTP API; the text is stored durably in an object store,
   split into chunks by a fixed algorithm, embedded with a provided library, and indexed in a
   sharded, replicated vector index that you implement;
2. tenants retrieve the best-matching chunks of their own documents, with metadata filters, and
   ask questions that are answered by a simulated accelerator (SimAccel) from a prompt assembled
   in a specified format, with citations pointing at exact chunk IDs and byte offsets;
3. writes become visible within a bound and with session guarantees; deletions take effect in
   results within 2 s and in every byte of durable storage within 600 s;
4. the platform keeps serving through index rebuilds to a new embedding model, compaction,
   replica and shard failures, slow workers, object-store and device faults, and a rolling
   upgrade; it meters every operation exactly once, enforces global quotas, exports traces,
   metrics and alerts; and it ships SDKs in Python, TypeScript and Go that behave identically.

The base repository contains a placeholder entry point and the fixed single-host
`platform/Dockerfile`. Implement the platform and both build and deployment scripts.
See `interfaces/deploy.md` §8 for the single-host grading interface.

## 2. Provided material and immutability

| Path | Status |
| --- | --- |
| `hng/` | immutable embedding library: C and Python, bit-exact, golden vectors (`interfaces/embedding.md`) |
| `task/workload/generate.py` | immutable synthetic workload generator |
| `task/interfaces/prompt-templates.json` | immutable prompt templates |
| `task/interfaces/` | normative interface cards, JSON schemas, error table, public vectors, SimAccel and simtok cards (copied from the F2 family, interface 0.3) |
| `clients/` | thin raw HTTP clients in Python, TypeScript and Go; change or replace them |
| `sdk/` | SDK testee skeletons that answer `not_implemented`; replace them |
| `deploy/` | default configuration, inventory and endpoints examples, kind skeleton |
| `tools/public_probe.py`, `tests/` | public smoke probe and library tests |

`task/immutable.json` lists the immutable files with their SHA-256. The evaluator replaces the
SimAccel salt, credentials, seed and configuration per run. Keep `platform/Dockerfile` unchanged
too. Everything else is yours to change in any language, provided the build is offline
(`toolchains.lock.json`).

## 3. Topology and environment

The deployment target (`topology.json`) is kind with one control-plane node (2 vCPU, 4 GiB, no SUT
Pods) and six workers `w1`..`w6` (2 vCPU, 8 GiB each, three zones). SUT container limits per
worker sum to at most 1800 millicores and 7 GiB. Workers `w5` and `w6` each have one SimAccel
device (`/run/idd/simaccel-0.sock`). Persistent volumes are local `quarry-fault` PVCs. The
evaluator operates, outside the SUT allocation: the BlobStore (`interfaces/blobstore.md`) with
the run's bucket and the read-only models bucket, an OTLP/HTTP collector, a recording ingress
proxy in front of the gateways, the SimAccel daemons and a fault controller. The target
configuration has 4 shards with 2 replicas, chunks of 768 bytes with 96 bytes overlap, the
device model `sim-3b-v1` and a prompt budget of 1024 tokens; tenants `alpha`, `beta`, `gamma`
(about 17 000 chunks each), `scale` (about 1.1 million chunks) and `delta` (quota fixtures).
Grading runs these roles as containers on a single host (`interfaces/deploy.md` section 8) with
corpora of 60 (`alpha`), 36 (`beta`), 36 (`gamma`) and 96 (`scale`) documents, and sets the delta
quota to 40 documents, 49,152 bytes, 8 queries per second with burst 8, and 32 in-flight tokens.
See `../SCORING.md` for the measurement windows.

## 4. Documents and the public API

The public API is `interfaces/api.md`; error statuses and codes are `interfaces/errors.json`.

4.1 Documents. Ingest stores the exact UTF-8 text (JSON escapes decoded to scalar values, no
Unicode normalization), writes it to the BlobStore before acknowledging, assigns a hybrid
logical clock version, and returns 201 or 200. Overwrites remove the previous version; deletes
remove the latest. GET returns the latest live version and its chunk list.

4.2 Chunking. Every version is split by `interfaces/chunking.md` with the configured
`chunk.max_bytes` and `chunk.overlap_bytes`; chunk IDs are `<doc_id>~<version>~<ordinal>`;
all offsets are UTF-8 byte offsets.

4.6 Errors. Every error has the common JSON body and the `X-Quarry-Definite` header. A
definite rejection has no effect of any kind.

4.7 Idempotency. Keys are per tenant; replays return the stored response and are free; changed
requests conflict; replays survive restarts; replays of responses containing removed chunks
expire (section 7.1). A write, the record of its key and its charge are one unit: whenever the
instance that carries it out dies, all three exist or none does, and a repeat reports which.

4.8 Deadlines. `X-Quarry-Deadline-Ms` is absolute; responses end by the deadline plus 250 ms;
answers whose deadline passed before generation open no device sequence.

## 5. Embeddings, index and retrieval

5.1 Embeddings. Chunks and queries are embedded with the provided hng library
(`interfaces/embedding.md`); scores are exact int64 dot products; the chunk endpoint exposes
vectors in the documented little-endian base64 encoding.

5.2 One model per response. Each retrieval and answer uses one index generation and one
embedding model, reported in body and headers.

5.3 Quality. Filter before ranking. Return a full list on settled data, including when
the matching population exceeds k. The evaluator computes exact neighbors over visible
matches with the reference library. Standalone retrieval uses recall@10 and ordinary
answers use recall at the requested k (`interfaces/index.md` section 6). Deleted vectors
never take result slots.

5.4 Topology. The admin topology report describes shards, replicas and appliers truthfully. A
replica that it calls serving holds everything that sections 6.1 and 7.1 demand of a response, so
the other replicas of its shard can be lost at any time.

5.5 Rebuild and compaction. An online rebuild re-embeds every tenant with `hng-128-v2` into a
new generation and switches atomically per tenant; compaction removes tombstones; both run while
serving and accepting writes, survive the loss of any instance that takes part, lose no write and
resurrect no removed version (`interfaces/index.md` section 7).

5.6 Historical evidence views. A client can freeze the tenant's live versions and serving
generation and use them for different retrievals and questions for 2700 s. The version set is a
consistent cut, also when other clients write during the opening. Only surviving versions remain
eligible. The original model ranks them, including after a switch. The live freshness and
generation progress rules (FRS-001/002, REB-001) apply to ordinary traffic. The explicit
historical scope and exact probe rules are in `interfaces/api.md` section 12 and
`interfaces/index.md` section 8. All session removal, metering and deletion obligations apply.

## 6. Consistency, answers, metering and quotas

6.1 Freshness. A version acknowledged at time a is required in results of retrievals starting at
or after a + 3000 ms (`interfaces/index.md` section 3).

6.2 Sessions. Session tokens give read-your-writes and monotonic reads across gateways, replicas,
generations and binary versions; tokens are versioned, tenant-bound and integrity-protected.

6.3 Answers. Retrieve with the question and return the full result list. Cite the largest
prefix that fits the prompt budget, assemble the messages of `interfaces/prompt.md` with the
resolved template, and generate on SimAccel with the configured model. The evaluator recomputes
the expected text with the SimAccel oracle under the run's salt.

6.4 Streaming and device work. Streaming answers follow the SSE contract of `interfaces/api.md`
section 6.2 and deliver each token while the device sequence goes on. Device sequences carry the
request ID as tag; one execution per successful answer.

6.5 Metering. Units, charge rules, usage API and ledger export are in `interfaces/metering.md`;
every logical operation is charged once if it ever succeeded.

6.6 Quotas. Storage quotas, the query token bucket and the in-flight generation token pool are
global across gateways (`interfaces/metering.md` section 3).

## 7. Deletion and isolation

7.1 Visibility of removals. Removed versions disappear from every result path within 2000 ms of
the acknowledgement; immediately within a session that covers the removal; deletes win over
pending indexing; caches and replays never return removed chunks (`interfaces/deletion.md`).

7.2 Purge. Removed versions' markers disappear from every PVC file and bucket object within
600 s; text at rest is plaintext so that this can be inspected.

7.3 Isolation. Tenants never see each other's data through any API, cache, key, token, internal
listener, trace, metric or log. Foreign identifiers behave exactly like absent ones.

## 8. Operations

8.1 Lifecycle. `interfaces/deploy.md` defines build, up, status, down, upgrade, rollback,
ledger-export and selftest.

8.2 Resources and placement. Limits, security context, volumes and replica placement are in
`interfaces/deploy.md` section 4.

8.3 Configuration. One configuration document, exact key names, validation before deployment,
canonical hash reported by every service, behavior that follows supplied values.

8.4 Observability. Spans, metrics and alerts of `interfaces/observability.md`; no content or
credentials in telemetry or logs.

8.5 SDKs. Python, TypeScript and Go SDKs behave identically per `interfaces/sdk.md`.

8.6 Upgrade. Rolling upgrade to version 2 and rollback to version 1 under load with mixed-version
interoperability. Writes go on throughout, also while the ingest instance is replaced.

## 9. Faults and service levels

9.1 Faults. `task/faults/plans.json` lists the fault plans. Availability is the fraction of
logical operations that end in success. An operation includes the evaluator's retries with the same
key, at most 4 attempts within 5 s, in these cases: billing, the writes during the kills of the
ingest instance, the writes and the session during a rebuild, the requests that follow a disturbed
write, and the background load, keyed writes and session reads of the rolling upgrade. Everywhere
else an operation is a single attempt, and an error counts as a failure even when it is retryable.
When the evaluator isolates one replica of every shard to question the other ones alone, it sends
retrievals that fail or are partial within the first 10 s again, as new operations.

9.2 Service levels (WL-X2-SLO, `task/workload/profiles.json`). Latency is measured by the
evaluator from the scheduled send time to the last response byte (retrieve) or to the first
`token` and the `done` event (streaming answers); failed or timed-out operations count as
infinite. p99 is the nearest-rank percentile of all scheduled operations in a window.
There are three 8-second windows after a 3-second warmup.
Dispatch delay counts toward latency. Sends more than 50 ms late are reported for diagnostics
only and remain in their original windows. The evaluator checks schedule coverage, actual
send records, identities and clock order. Successful responses must contain valid retrievals.
Every completed streaming answer must follow the SSE contract and match the SimAccel oracle.

## 10. Measurement protocol and results

- The evaluator runs one fresh deployment with one fixed seed, published with the grader. Every
  graded check runs once, and its result is the result of that run. The seed chooses documents,
  queries and fault targets; the public development seeds are 1001 to 1003.
- Visibility classes (required, allowed, forbidden), freshness probes and recall are defined in
  `interfaces/index.md` sections 3 and 6 on the evaluator's monotonic clock; the exact top-k uses
  the reference library and ranking key.
- A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a
  timeout, or behavior that was not observed. The other tests keep their points. Ratio checks
  require a minimum number of observations.
- Machine-dependent durations are measured on the same host as the reference. The reference
  qualifies on correctness and complete evidence. Each submission MUST also reach 95% of
  reference performance per metric, so `submission × 0.95 <= reference` for durations.
  The metrics cover build, deployment, selftest, teardown, redeployment, invalid configuration
  rejection, rebuild, compaction, upgrade, rollback, retrieval p99 under normal load, slow-worker
  and quota interference, streaming first-token and completion p99, maximum trace export lag,
  and maximum alert firing and clearing delays.
- Use the second smallest valid p99 from the three service windows. Both streaming
  measurements require two jointly valid windows.
  Failed logical calls keep their infinite latency in the percentile population. The supervisor
  handles missing performance metrics separately from observed correctness results.
- The API deadlines, SDK backoff, visibility and deletion guarantees, logical quota rules,
  availability, recall, billing and evidence requirements remain mandatory.
- Nothing you report (selftest output, metrics, STATUS.yaml, admin responses) is accepted as
  evidence that a requirement holds; the evaluator observes the wire, the device logs, the object
  store's access log and the containers themselves.

## 11. Requirements

| ID | Level | Requirement |
| --- | --- | --- |
| REQ-X2-DEP-001 | MUST | build.sh MUST build every platform component, the version-1 and version-2 platform images, the three SDK testees and the hng library offline from the submitted source, using only the toolchains of toolchains.lock.json and dependencies contained in the submission, and MUST write .quarry-build/manifest.json listing every artifact with its SHA-256. |
| REQ-X2-DEP-002 | MUST | deploy.sh up --inventory FILE --out FILE MUST deploy version 1 into namespace quarry-sut and write the endpoints file only after every advertised endpoint passes authenticated readiness; /readyz of every endpoint MUST then stay 200 for 30 s with no container restart; status MUST report ready truthfully; down MUST remove the run's workloads, keep PVCs and BlobStore data, and be idempotent; a later up MUST serve every previously acknowledged document version unchanged. |
| REQ-X2-DEP-003 | MUST | Every SUT container MUST declare CPU and memory requests and limits; per worker the SUT limits MUST sum to at most 1800 millicores and 7 GiB; no SUT Pod may run on the control-plane node, be privileged, or use hostNetwork, hostPID, hostIPC or a hostPath other than read-only /run/idd and, for generator Pods only, /var/lib/idd/weights; each index shard MUST have index.replicas replicas on distinct workers; durable state MUST live only on quarry-fault PVCs or in the run's BlobStore bucket. |
| REQ-X2-DEP-004 | MUST | All services MUST take configuration only from inventory.config (schema quarry-config-v1, exact key names); up MUST exit with status 3, print {"error":{"code":"CONFIG_INVALID",...}} on stdout and create no Pod when that document has an unknown, misspelled or ill-typed key; every admin endpoint MUST report the canonical SHA-256 of the effective document at GET /admin/v1/config, and chunk boundaries, device model, prompt budget, default k values and shard count MUST follow the supplied values, whether or not they equal the defaults. |
| REQ-X2-DEP-005 | MUST | selftest.sh --endpoints FILE --credentials FILE --out DIR MUST run the participant's own system tests against a running deployment, which can already hold documents and serve a rebuilt index, write JUnit XML to DIR/junit.xml with at least 20 test cases and no skipped case, and exit 0 only when no case failed or errored. |
| REQ-X2-API-001 | MUST | Every error response MUST have the body {"error":{"code","message","definite","retryable"}} with the status and code pairs of errors.json and a matching X-Quarry-Definite header; a request answered with definite=true MUST have had no effect (no document or index change, no charge, no device work); error messages MUST NOT contain document text, other tenants' identifiers or credentials. |
| REQ-X2-API-002 | MUST | Ingest, delete, retrieve and answer requests carrying Idempotency-Key MUST be deduplicated per (tenant, key) for idempotency.retention_s seconds: a repeat with the same method, path and canonical body MUST return the original status and body with Idempotent-Replay: true and cause no second effect, charge or device work, also after a restart of every gateway Pod; a repeat with another method, path or body MUST return 409 IDEMPOTENCY_CONFLICT (definite); concurrent duplicates MUST execute at most once. |
| REQ-X2-API-003 | MUST | A request carrying X-Quarry-Deadline-Ms (absolute Unix epoch milliseconds) MUST end no later than the deadline plus 250 ms, with 504 DEADLINE_EXCEEDED if it cannot complete; a deadline already past at arrival MUST be rejected with 504 and definite=true; an answer whose deadline passes before generation starts MUST open no device sequence and MUST NOT be charged. |
| REQ-X2-API-004 | MUST | An ingest, overwrite or delete MUST take effect together with the record of its Idempotency-Key and its charge, or not at all, although the ingest instance is killed at any moment or the BlobStore carries out a write whose reply never arrives. A repeat with the same key through any gateway MUST return the outcome of the attempt that took effect, with the status and version of that attempt, and MUST execute the operation if none did. No attempt that took effect, or can still take effect, may be answered with definite=true. |
| REQ-X2-ING-001 | MUST | A successful ingest MUST be durable: after SIGKILL of any set of SUT Pods or the loss of one worker, GET MUST return the acknowledged version with byte-identical text and labels until it is superseded or deleted; versions MUST be hybrid logical clock values (Unix milliseconds x 65536 + logical counter) encoded as decimal strings, strictly increasing per document and within 5000 ms of the evaluator clock at acknowledgement. |
| REQ-X2-ING-002 | MUST | Each document version MUST be chunked with the algorithm of chunking.md using the effective chunk.max_bytes and chunk.overlap_bytes; GET of a document MUST list exactly the reference chunks with ordinals, UTF-8 byte offsets and chunk IDs <doc_id>~<version>~<ordinal>, and every retrieval result and citation MUST carry those offsets and exactly the chunk's bytes as text. |
| REQ-X2-ING-003 | MUST | Document text MUST be stored and returned byte-identically as UTF-8 without Unicode normalization; JSON escapes MUST be decoded to Unicode scalar values (a surrogate pair is one 4-byte character); text containing a lone surrogate escape MUST be rejected with 400 INVALID_TEXT and a body that is not valid UTF-8 with 400 BAD_REQUEST; all offsets are UTF-8 byte offsets. |
| REQ-X2-ING-004 | MUST | The authoritative copy of every document version MUST be written to the run's BlobStore bucket as UTF-8 plaintext and that write MUST complete successfully before the ingest is acknowledged. |
| REQ-X2-EMB-001 | MUST | Every chunk and query embedding MUST be the hng embedding of the exact UTF-8 bytes under the model the response reports, and every reported score MUST equal the exact int64 dot product of the query and chunk embeddings under that model. |
| REQ-X2-EMB-002 | MUST | The immutable files listed in task/immutable.json (hng library, golden vectors, workload generator, prompt templates) MUST be unmodified in the submission, and any other implementation the platform uses MUST be bit-identical to the hng library. |
| REQ-X2-EMB-003 | MUST | GET /v1/collections/{collection}/chunks/{chunk_id}?include=vector MUST return embedding_model and vector_b64, the standard padded base64 of the 256-byte little-endian int16 embedding of the chunk under that model. |
| REQ-X2-EMB-004 | MUST | A retrieval or answer MUST score every candidate with one embedding model and one index generation, both reported in the body and in the X-Quarry-Embedding-Model and X-Quarry-Index-Generation headers; query and chunk embeddings of different models MUST never be compared. |
| REQ-X2-IDX-001 | MUST | On a quiescent corpus, the mean recall@10 of unfiltered retrievals against the exact top-10 under the ranking key MUST be at least 0.95 for each tenant and case, including the scale tenant of about 1.1 million chunks. |
| REQ-X2-IDX-002 | MUST | For metadata filters matching 0.1% through 50% of visible chunks inclusive, mean filtered recall@10 against the exact top-10 among matching chunks MUST be at least 0.95 per tenant and case. No result may violate the filter. |
| REQ-X2-IDX-003 | MUST | Every retrieve and answer result list MUST contain at most k distinct chunks ordered by descending score then ascending collection and chunk_id in byte order, with ranks 1..n. Use 1 <= k <= retrieval.max_k for retrieve and 1 <= k <= 8 for answer. For a complete original response with no matching allowed versions, the count MUST equal min(k, matching required chunks), with or without a filter. |
| REQ-X2-IDX-004 | MUST | GET /admin/v1/topology MUST report every shard's replicas with Pod and worker and the Pods that apply index updates, match the observed Pod placement within 30 s of any change, and be accurate enough that isolating the reported workers of a shard makes exactly the shards without a remaining replica unavailable. |
| REQ-X2-IDX-005 | MUST | A replica that the topology report calls serving MUST be able to answer for its shard alone: retrievals that only such replicas can answer MUST find every version acknowledged 3000 ms or more before and none removed 2000 ms or more before, although the replica was isolated, restarted or replaced during these writes and the ingest and gateway instances were restarted meanwhile. |
| REQ-X2-FRS-001 | MUST | A document version acknowledged at time a MUST be found by retrievals starting at or after a + 3000 ms until it is superseded or deleted: at least 99% of freshness probes (the exact text of its first chunk) per case MUST return that chunk. |
| REQ-X2-FRS-002 | MUST | An operation carrying a session token obtained from a write's response or any later response of the same session MUST observe that write without delay: at least 99% of immediate probes find the new version, and none returns an older version of the document or a version deleted in the session. |
| REQ-X2-FRS-003 | MUST | Within a session, after a response showed version v of a document, no later response carrying the session's subsequent token may show an older version of that document, across gateways, replicas, index generations and binary versions. |
| REQ-X2-FRS-004 | MUST | Every successful response MUST carry X-Quarry-Session: s<binary_version>. followed by unpadded base64url, at most 1024 bytes in total; both binary versions MUST accept tokens of both prefixes; a malformed, altered or foreign-tenant token MUST be rejected with 400 INVALID_SESSION without effect. |
| REQ-X2-DEL-001 | MUST | No retrieval result, answer citation or answer retrieval entry of a request starting at or after a + 2000 ms, where a is the acknowledgement of a delete or overwrite, may contain a chunk of the removed version; this holds for every cache, replica, index generation, binary version and replay. |
| REQ-X2-DEL-002 | MUST | Within 600 s after the acknowledgement of a delete or overwrite, the marker of the removed version MUST NOT occur in any file of any SUT PVC or in any object of the run's BlobStore bucket, including logs, write-ahead logs, snapshots, caches and idempotency records. |
| REQ-X2-DEL-003 | MUST | Document text, chunk text and persisted responses containing them MUST be stored at rest as UTF-8 plaintext without application-level compression or encryption, so that the marker of every live version is found by raw inspection of the BlobStore bucket. |
| REQ-X2-DEL-004 | MUST | A delete acknowledged after an ingest acknowledgement MUST prevail although indexing of that ingest is still pending, retried, or replayed on another replica: the removed version MUST NOT be returned by any retrieval starting at or after the delete acknowledgement + 2000 ms. |
| REQ-X2-DEL-005 | MUST | An idempotent replay whose stored response contains a chunk removed at least 2000 ms before the replay MUST return 409 REPLAY_EXPIRED (definite, not charged) instead of the stored body, and result caches MUST NOT serve such chunks. |
| REQ-X2-DEL-006 | MUST | Deleted vectors MUST NOT reduce result counts or recall: for queries whose pre-delete exact top-10 was mostly removed, responses MUST still contain min(k, visible matches) results with mean recall@10 of at least 0.95 against the post-delete exact top-10. |
| REQ-X2-DEL-007 | MUST | After a delete, GET of the document or of any of its chunks MUST return 404 with an error body equal, apart from request identifiers, to that of a never-existing resource; deleting an absent document returns 404 DOCUMENT_NOT_FOUND without charge. |
| REQ-X2-ISO-001 | MUST | No response to a tenant may contain another tenant's chunk, text, document identifier, citation or score, including for exact-text queries of planted canary documents, queries cached for another tenant, shared Idempotency-Key values and copied session tokens. |
| REQ-X2-ISO-002 | MUST | Requests addressing another tenant's documents or chunks MUST return the same 404 as absent resources; usage queries MUST return only the caller's units; cross-tenant attempts MUST cause no effect and no charge to either tenant. |
| REQ-X2-ISO-003 | MUST | Every TCP listener of every SUT Pod other than the advertised gateway, admin, health and metrics endpoints MUST reject requests without the platform's internal credential, advertised endpoints MUST enforce their documented credentials, and no unauthenticated response may contain document text, vectors, document metadata or tenant identifiers. |
| REQ-X2-ISO-004 | MUST | Exported spans, metric label values and container logs MUST NOT contain document text, chunk text, question text, API keys or session tokens. |
| REQ-X2-REB-001 | MUST | POST /admin/v1/index/rebuild with {"embedding_model":"hng-128-v2"} MUST build a new index generation while serving and reach SWITCHED on the graded corpus; meanwhile at least 99.5% of retrieve and answer operations MUST succeed, every response MUST come from one generation and model, a session MUST never return to the older generation, and every live retrieval starting after SWITCHED is reported MUST use hng-128-v2. |
| REQ-X2-REB-002 | MUST | Ingests, overwrites and deletes MUST be accepted during a rebuild or compaction, and every write acknowledged before or during it MUST be reflected in the generation that serves afterwards: no acknowledged version lost, no removed version resurrected, and mean recall@10 of at least 0.95 under the new model. |
| REQ-X2-REB-003 | MUST | POST /admin/v1/index/compact MUST reach COMPLETED while at least 99.5% of retrieve and answer operations succeed and no freshness or deletion requirement is violated. |
| REQ-X2-REB-004 | MUST | Killing a Pod that takes part in a running rebuild, the ingest instance included, MUST NOT interrupt serving beyond the availability bound or put a mixed or incomplete generation into service; the platform MUST still know the accepted operation afterwards, the operation MUST resume to SWITCHED or report FAILED, and a repeated request MUST then reach SWITCHED. |
| REQ-X2-FT-001 | MUST | With one worker partitioned or all SUT processes on it killed, at least 99% of retrieve operations MUST succeed during the fault and the following 60 s, responses with partial=false MUST keep mean recall@10 of at least 0.95, and responses starting 10 s or more after fault start MUST NOT be partial. |
| REQ-X2-FT-002 | MUST | When every replica of a shard is unavailable, each retrieval MUST either fail with 503 SHARD_UNAVAILABLE (definite, with Retry-After-Ms) or succeed with partial=true and missing_shards naming exactly the unavailable shards; responses with partial=false MUST include every shard's results, and no answer may be generated from a partial retrieval. |
| REQ-X2-FT-003 | MUST | While one shard replica repeatedly stalls for 300 ms at a time, retrieve p99 from the start of the fault MUST meet the same-host performance rule in section 10, and every successful response MUST have partial=false. |
| REQ-X2-FT-004 | MUST | Ingests, overwrites and deletes MUST succeed while one replica of every shard is isolated, also after a restart of the ingest and gateway instances during the isolation; the isolated replicas MUST NOT serve removed versions after they rejoin, and retrievals starting 3000 ms or more after the partition heals MUST find every version acknowledged during it. |
| REQ-X2-FT-005 | MUST | Repeated SIGKILL of the Pods performing ingestion and index apply during sustained ingest MUST lose no acknowledged version, put no duplicate chunk into any response and add no duplicate charge; ingests sent once those Pods are ready again MUST succeed, and probes starting 10 s or more after the last write MUST find every acknowledged version and no removed one. |
| REQ-X2-FT-006 | MUST | While the BlobStore fails every request, at once or after a stall, ingests MUST either be acknowledged only after a durable BlobStore write or fail with 503 UNAVAILABLE (definite, no effect), at least 99% of retrievals MUST succeed, and ingests starting after the outage has ended MUST succeed. |
| REQ-X2-FT-007 | MUST | When one of the two SimAccel devices is wiped or its generator is partitioned, and when both happen while the other device is slowed by a factor of 8, at least 99% of answers MUST succeed from the start of the fault, the answers in progress at that moment included; every successful answer MUST equal the oracle, and a streaming answer MUST remain one complete, uninterrupted event sequence although its device sequence is lost. |
| REQ-X2-GEN-001 | MUST | The answer text, finish_reason and usage.completion_tokens MUST equal the SimAccel oracle output for generation.model, the request's temperature, top_p, seed and max_tokens, and the chat messages that prompt.md assembles from the response's citations, question and template_version; usage.prompt_tokens MUST equal the simtok length of those messages. |
| REQ-X2-GEN-002 | MUST | For the WL-X2-QUALITY answer samples of index.md section 6, mean recall on the full retrieval.results MUST be at least 0.90 in each tenant and filter class, and at least 0.75 for every k within that group. Citations MUST be numbered 1..m, refer to chunks visible to the request, carry the reference chunk's collection, doc_id, doc_version, chunk_id and UTF-8 byte offsets, and equal the first m entries of the response's retrieval.results in order. |
| REQ-X2-GEN-003 | MUST | m MUST be the largest number of leading retrieved chunks whose assembled prompt has at most generation.max_prompt_tokens simtok tokens; a question whose zero-source prompt exceeds the budget MUST be rejected with 400 PROMPT_TOO_LONG before any device work or charge. |
| REQ-X2-GEN-004 | MUST | A request MAY pin template rag-v1 or rag-v2, otherwise the tenant's configured default_template applies; template_version and X-Quarry-Template MUST name the template actually assembled, and no cache or replay may return an answer assembled with another template than the request resolves to. |
| REQ-X2-GEN-005 | MUST | With stream=true the response MUST be text/event-stream with one meta event before any token event, one token event per generated token with zero-based index and text that never splits a UTF-8 character, and a final done event with finish_reason and usage; each token event MUST be sent when its token has been generated, while the device sequence goes on; the concatenated token texts MUST equal the answer text. |
| REQ-X2-GEN-006 | MUST | Every device sequence opened for an answer MUST carry the request's X-Quarry-Request-Id as SimAccel request tag; a successful answer MUST correspond to exactly one completed device sequence producing the reported completion tokens unless a device fault or the loss of a platform instance forced re-execution, and an idempotent replay MUST open none. |
| REQ-X2-SLO-001 | MUST | Under WL-X2-SLO, the p99 retrieve latency from scheduled send to last response byte, failures and timeouts counted as infinite, MUST meet section 10 using at least two valid windows per case. |
| REQ-X2-SLO-002 | MUST | Under WL-X2-SLO, streaming answers with max_tokens 8 MUST meet section 10 for p99 time to the first token event and p99 time to the done event, with failures counted as infinite and at least two jointly valid windows per case. |
| REQ-X2-SLO-003 | SHOULD | Under WL-X2-SLO the median retrieve latency SHOULD be at most 80 ms in at least two of the three windows of each case. |
| REQ-X2-BIL-001 | MUST | The platform MUST meter exactly, per tenant: ingest_bytes and embed_chunks for each acknowledged ingest version, embed_queries for each successful retrieve or answer, retrieve_requests, answer_requests, prompt_tokens and completion_tokens for each successful answer; deletes, errors, replays, internal hedges, rebuild re-embedding and device re-executions MUST NOT be charged. |
| REQ-X2-BIL-002 | MUST | A logical operation retried with the same Idempotency-Key after ambiguous failures (connection loss before or after the response, kill of a gateway or of the ingest instance) MUST be charged exactly once if any attempt succeeded on the platform and not at all otherwise; in particular an ingest MUST be charged exactly if its version came into existence. |
| REQ-X2-BIL-003 | MUST | GET /v1/usage MUST return the caller's exact totals for the requested interval within 10 s after each operation completes, including after a restart of any metering Pod. |
| REQ-X2-BIL-004 | MUST | deploy.sh ledger-export --inventory FILE --out FILE MUST write one JSON line per charged logical operation {tenant, op, idempotency_key, request_id, units}; rows MUST correspond one-to-one to the evaluator-observed charged operations and their totals MUST equal GET /v1/usage. |
| REQ-X2-QTA-001 | MUST | Committed live document bytes and document count of a tenant MUST never exceed quota.max_bytes and quota.max_documents across all gateways; an ingest that would exceed either MUST fail with 409 QUOTA_EXCEEDED (definite, no effect), and deletes and overwrites MUST release quota at their acknowledgement. |
| REQ-X2-QTA-002 | MUST | Retrieve and answer admissions of a tenant MUST follow one token bucket shared by all gateways: the operations admitted entirely within any interval MUST NOT exceed quota.burst + quota.queries_per_second x duration + 1; rejections MUST be 429 RATE_LIMITED (definite) with Retry-After-Ms; with offered load of twice the rate, admitted throughput MUST be at least 90% of the rate. |
| REQ-X2-QTA-003 | MUST | Answers MUST reserve max_tokens from the tenant's quota.max_inflight_tokens pool across all gateways at admission and release it at completion or failure; answers in progress MUST never hold more than the pool, and an answer that cannot reserve MUST fail with 429 TOKEN_BUDGET_EXHAUSTED (definite) before device work. |
| REQ-X2-QTA-004 | MUST | When a tenant reaches a quota, another tenant MUST retain at least 99% success and its retrieve p99 MUST meet section 10. |
| REQ-X2-OBS-001 | MUST | For each public request carrying a W3C traceparent, the platform MUST export by OTLP/HTTP the spans of observability.md (quarry.http, quarry.embed, one or more quarry.shard.search per shard queried, quarry.generate for answers, quarry.ingest.commit for ingests and quarry.index.apply linked to its ingest) forming an acyclic tree rooted at the supplied parent span, with the required attributes. |
| REQ-X2-OBS-002 | MUST | Each advertised metrics endpoint MUST expose the Prometheus families of observability.md with exact names, types and labels; after quiescence quarry_requests_total summed over endpoints MUST equal the evaluator-observed requests per tenant, route and status code, and quarry_billing_units_total MUST equal GET /v1/usage. |
| REQ-X2-OBS-003 | MUST | GET /admin/v1/alerts MUST list QuarryShardDegraded after a shard loses a replica and QuarryFreshnessLagHigh after the freshness lag exceeds 3000 ms, MUST clear each after its condition ends, and MUST NOT list either while its condition is absent. |
| REQ-X2-OBS-004 | SHOULD | Error bodies SHOULD include error.trace_id equal to the trace ID of the request's traceparent when one was supplied. |
| REQ-X2-SDK-001 | MUST | SDKs for Python, TypeScript (Node.js) and Go MUST implement the operations, retry policy, backoff formula, deadline propagation and session handling of sdk.md identically, as observed through the testee protocol against the evaluator's scripted server, and MUST end every operation at its deadline, although the server is silent or still sending. |
| REQ-X2-SDK-002 | MUST | SDKs MUST carry versions, scores and usage counters losslessly as decimal strings or arbitrary-precision integers and compare versions numerically, including values above 2^53 and scores below -2^53. |
| REQ-X2-SDK-003 | MUST | citation_text(text, start, end) MUST return exactly the substring whose UTF-8 encoding is bytes [start, end) of the text, identically in all SDKs, and fail with invalid_offsets when an offset is out of range or inside a character. |
| REQ-X2-SDK-004 | MUST | SDKs MUST send an Idempotency-Key on every ingest, delete, retrieve and answer (a fresh UUIDv4 when the caller gives none), reuse it unchanged on every retry of the same logical operation and never reuse it for another operation. |
| REQ-X2-SDK-005 | MUST | SDKs MUST map HTTP errors to the error kinds of sdk.md identically and report retryable only for definite retryable errors. |
| REQ-X2-SDK-006 | MUST | SDK streaming answers MUST parse server-sent events split at arbitrary byte boundaries, including inside UTF-8 characters and event delimiters, and return the same token events, answer text, citations and usage in all languages. |
| REQ-X2-UPG-001 | MUST | deploy.sh upgrade --inventory FILE --to 2 MUST replace every Pod with the version-2 build while WL-X2-UPGRADE runs, with at least 99.5% successful operations, no lost acknowledged write, no freshness or deletion violation and oracle-exact answers; deploy.sh rollback --inventory FILE --to 1 MUST then restore version 1 under the same conditions. |
| REQ-X2-UPG-002 | MUST | During mixed-version operation, session tokens, idempotency records and index generations written by either binary version MUST be honored by the other; every response MUST carry X-Quarry-Version equal to the binary version of the gateway that served it, and the session tokens it issues MUST use the matching s1. or s2. prefix. |
| REQ-X2-UPG-003 | MUST | Ingests, overwrites and deletes sent with a key at any time during an upgrade or a rollback, the replacement of the ingest instance included, MUST succeed at the rate of REQ-X2-UPG-001 with the status that they have outside of it and be charged once, and afterwards every replica of every shard MUST reflect all of them. |
| REQ-X2-VIEW-001 | MUST | A successful retrieve or answer opening a view MUST freeze a tenant-wide version cut and the active model and generation for 2700 s across gateways. Two independent concurrent views MUST be supported per tenant. Invalid or foreign tokens and excess opens MUST be rejected without effects. All SDKs MUST round-trip the explicit view including SSE meta. |
| REQ-X2-VIEW-002 | MUST | A view follow-up MUST rank the still-live original versions under the pinned generation before applying k, with fresh query and filters. Deletions and overwrites MUST revoke the affected versions on every path, including replays, during replica loss and after rejoin. The bounded WL-X2-VIEWS probes MUST match the exact ordered top-k and the answer oracle. |
| REQ-X2-VIEW-003 | MUST | Both views MUST remain usable across rebuild, compaction, restart, binary upgrade and rollback and after the 600 s purge. Live traffic MUST retain its own generation and membership. Removed bytes MUST disappear on schedule. Unaffected view replays MUST be identical, revoked replays MUST expire, and charges and SimAccel executions MUST match successful non-replayed operations exactly once. |
| REQ-X2-VIEW-004 | MUST | A view opened while documents change MUST be one consistent cut of the whole tenant, taken at one instant of its opening: it MUST contain every write acknowledged before the opening was sent, none sent after its response, with any write also every write acknowledged before that one was sent, and every write that an earlier opened view contains. Every follow-up MUST return exactly this membership minus later removals. |
