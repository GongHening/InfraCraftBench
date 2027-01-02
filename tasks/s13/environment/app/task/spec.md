<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S13 change request: version-safe rolling upgrades for Halyard

## 1. Context

Halyard serves the `sim-7b` family on four SimAccel replicas behind a Go router, with a Rust engine
per replica, a Python billing service, a Python rollout controller and Python and TypeScript SDKs
(`README.md`). The first rolling upgrade from `sim-7b-v1` to `sim-7b-v2` (new chat template
`hy-chat/2`, new default stop strings) went wrong:

- some `sim-7b-v2` answers were wrong: they had reused KV blocks written by `sim-7b-v1`;
- the prefix-cache hit ratio collapsed during the canary; the router templated prompts differently
  from the engines;
- billed tokens diverged from device tokens by 3-11 %;
- canary dashboards mixed `v1` and `v2` traffic;
- after the rollback the hit ratio did not come back;
- while on-call restarted edge services, sessions changed their release, finished calls were missing
  from the bills, and the rollback never ended.

The incident narrative is an authored scenario, not production telemetry. This document is the
normative change request. Interface cards in `interfaces/` are part of it: `releases.md` and
`release-catalog.json`, `cache-keys.md`, `halyard-api.md`, `rollout.md`, `billing.md`,
`metrics.md`, `sdk.md`, `deploy.md`, and the copied SimAccel and simtok cards. MUST and SHOULD are
used as in RFC 8174. The evaluator grades observable behavior. Each correctness gate is mandatory.
The supervisor compares each performance metric to the corresponding same-host reference metric
at 95% as described in `SCORING.md`. Only correctness determines the reference verdict.

Definitions used throughout:

- **call**: one logical SDK operation of the evaluator workload; it may consist of several HTTP
  attempts. **Successful call**: its final attempt returned HTTP 200 with a complete body.
- **reused tokens** of a call: the position of the first PREFILL entry of the first device sequence
  opened under the call's request tag; **hit ratio** of a set of calls: the sum of their reused
  tokens divided by the sum of their reference prompt lengths (successful calls only).
- **H0**: the hit ratio of successful `sim-7b-v1` calls completing in [60 s, 120 s) of a trial.
- **reference rendering**: the evaluator's rendering of a call's messages with the template of its
  served release (`releases.md`), tokenized with simtok v0.
- **oracle**: the SimAccel oracle output for the reference rendering, the served model and adapter
  release, the sampling parameters, `max_tokens` and the effective stop strings, with the run's
  secret salt.

## 2. Build and deployment

**REQ-S13-OPS-001 (MUST).** `build.sh` builds offline into `.halyard-build/` with the artifacts of
`deploy.md` Section 4. `deploy.sh up` brings the five-node topology (Section 12) to ready
and publishes `llm`, `admin`, `billing` and `metrics` endpoints. Measure elapsed time until
deployment succeeds and all four engines are ready. `selftest.sh` must exit successfully and
produce passing JUnit XML.

## 3. Existing API

**REQ-S13-REG-001 (MUST).** The public API of `halyard-api.md` keeps its behavior: non-stream and
SSE completions equal to the oracle, int64 seeds (including -9223372036854775808 and
9223372036854775807), UTF-8 hold-back in streams, 401 for unknown keys, 400 for malformed requests,
404 for unknown models, `GET /v1/models`, and 403 for a billing usage query for another tenant.
Observable: at least four variations of each case in the existing-API subtrial, parsed from the
evaluator's ingress capture or, for error, model-list and billing cases, from its own HTTP requests.

## 4. Cache keys and affinity

### 4.1 Domain separation

**REQ-S13-KEY-001 (MUST).** Prefix-cache blocks are keyed by the `hyk/2` chain of `cache-keys.md`
over the cache domain (release, adapter release, template, tokenizer, scope) and full 16-token
blocks; a sequence reuses a block only if an earlier client request of the same domain wrote it on
the same device, in the same device epoch and the same load incarnation of the release.
Observable: for every client sequence whose first PREFILL entry starts at `L > 0`: `L` is a multiple
of 16, and an earlier client sequence exists on the same device, epoch and load incarnation, of the
same domain, whose reference prompt has the same first `L` tokens and whose completed entries had
written position `L-1` before the reusing sequence's first entry. Any reuse without such provenance
fails.

**REQ-S13-KEY-002 (MUST).** The scope is the tenant's `cache_group` when the inventory sets one and
otherwise the tenant id; byte-identical prompts of different scopes never share a cached block.
Observable: the provenance rule of KEY-001 with scope in the domain, including a subtrial that sends
identical prompts from different tenants.

### 4.2 Affinity

**REQ-S13-KEY-003 (MUST).** Router affinity uses the same domain-separated chain as the engines.
Measure H0 from at least 100 successful calls and each release's canary hit ratio from at least
200 successful calls per release. Higher is better for each of the three ratios. Canary windows
are [150 s, 420 s) of `canary-rollback` and [150 s, 360 s) of `full-rollout-slow`.

**REQ-S13-KEY-004 (SHOULD).** Observe the lowest aggregate hit ratio over consecutive 30 s windows
from 120 s to the end of the main trial with at least 60 successful calls per window.

## 5. Serving tuple

### 5.1 Templates

**REQ-S13-TPL-001 (MUST).** Every request is rendered with the template of its served release
exactly as `releases.md` and the catalog define (`hy-chat/1`, `hy-chat/2`: BOS, default system
message, byte-level CRLF folding and trailing ASCII whitespace stripping, EOS after assistant
turns), and `usage.prompt_tokens` equals the length of that rendering. Observable: in the
template-edge subtrial (at least 40 calls from both SDKs, pinned to the release that is stable
after the main trial, so the two plans cover both releases) and in all other successful calls,
`usage.prompt_tokens` and the device's prefilled-plus-reused positions equal the reference rendering
length, and the output equals the oracle.

**REQ-S13-TPL-002 (MUST).** Router, engines, billing and both SDKs take templates, default stops and
release names from the release catalog, so that response usage, device-observed prompt length,
ledger charges and SDK `count_prompt_tokens` agree for every release.

### 5.2 Pinning

**REQ-S13-PIN-001 (MUST).** The serving tuple of a request is resolved once at admission, kept across
internal re-dispatch, and reported identically in `X-Halyard-Release`, `X-Halyard-Adapter`,
`X-Halyard-Template` and the `halyard` object of the response (`halyard-api.md` Section 4); the
template and adapter release are the catalog's for the release.

### 5.3 No mixing, correct outputs

**REQ-S13-MIX-001 (MUST).** No request mixes versions: every device sequence opened under a request's
tag carries the model release and adapter release of the request's reported serving tuple. A pinned
request is served only by its pinned release. Observable: SimAccel sequence and token records
(`model_release_id`, `lora_release_id`).

**REQ-S13-MIX-002 (MUST).** An engine never serves a request with a release other than the pinned
one: a dispatch for a release that is not resident and serving on that replica is refused with a
definite 409 `release_unavailable`, and the router re-dispatches only within the pinned release's
pool.

**REQ-S13-ORC-001 (MUST).** Every successful response, in every rollout phase and fault window,
equals the oracle for its serving tuple: content, stream events, `finish_reason` and usage. Calls
in flight on a replica at the moment its engine is killed are exempt (Section 8).

### 5.4 Stop strings

**REQ-S13-STP-001 (MUST).** Effective stop strings are the served release's default stops followed
by the request's stops, de-duplicated, at most 4 (else 400 `invalid_request`); `sim-7b-v2` stops at
the ideographic full stop and `sim-7b-v1` does not. Observable: a stop-strings subtrial of at least
120 calls with `max_tokens` 128, pinned to the release that is stable after the main trial; it is
valid only if at least 20 `sim-7b-v2` oracle completions end at `。` (after `full-rollout-slow`) and
at least 20 `sim-7b-v1` oracle completions contain `。` (after `canary-rollback`).

### 5.5 Naming

**REQ-S13-NAM-001 (MUST).** Every external interface (response headers and objects, metrics labels,
usage rows, records, ledger export, rollout and placement API) uses canonical release ids; the
rollout API rejects non-canonical names with 400 `invalid_release` and no effect.

## 6. Rollout

### 6.1 API

**REQ-S13-RO-001 (MUST).** The controller implements the API and state machine of `rollout.md`:
create, weight, rollback, finalize, status and placement, with the specified validation errors, 409
for a conflicting rollout and idempotent replay of a POST with the same `Idempotency-Key`, also when
the first answer was an error.

### 6.2 Split and stickiness

**REQ-S13-RO-002 (MUST).** New alias sessions are assigned to the new release with the configured
weight: for each accepted weight `w` and window [acceptance + 10 s, next transition), among the
alias sessions whose first call was admitted in the window (n >= 60), the share served by the new
release differs from `w` by at most `max(0.05, 4*sqrt(w*(1-w)/n))`.

**REQ-S13-RO-003 (MUST).** The first fresh call whose response begins fixes the release of its
session. New admissions keep it until a rollback or finalize boundary (`rollout.md` Section 3).
Weight changes and restarts of the router never move existing sessions.

### 6.3 Drain

**REQ-S13-RO-004 (MUST).** A drain precedes every change of a device's resident releases. Observable:
every device epoch change is an evaluator fault, a node wipe, or a single startup Reset before the
new engine process serves clients. No `LoadModel`/`UnloadModel` is issued while a client
sequence is open on that device. Outside the exemptions of Section 8 no call fails during
rollout transitions.

### 6.4 Rollback and finalize

**REQ-S13-RO-005 (MUST).** After an accepted rollback at time `t`: every alias call admitted at or
after `t + 5 s` and before the next rollout is served by the stable release. Calls running on the
new release at `t` complete successfully on it. For the main trial, take the first 150 successful,
non-exempt stable-release calls completing at or after `t`, in completion order with ties broken
by call ID. Measure the hit ratio for those calls (higher is better) and elapsed time from `t`
to the 150th completion (lower is better). The check needs all 150 such calls.

**REQ-S13-RO-006 (MUST).** After an accepted finalize at time `t`: every alias call admitted at or
after `t + 5 s` is served by the new release, and the former stable release (and its adapter
release) is unloaded from every device. It may only be loaded again by a later rollout.

**REQ-S13-OPS-002 (SHOULD).** Observe the time to `rolled_back` or `finalized` for diagnostics.

### 6.5 Completed requests across successive rollouts

**REQ-S13-RPL-001 (MUST).** For 3600 s from first admission, store a completed keyed response
durably across rollout boundaries, model unloads and router restart. Authenticate the caller, then
resolve a matching tenant and key before alias admission, current-template validation or dispatch.
An identical body must replay the original JSON or ordered SSE data events including usage, serving
tuple and original response identifier, plus the replay header and the current HTTP request tag.
No device generation is allowed. A different valid body must receive a definite 409
Idempotency-Key conflict. A different tenant owns an independent unit. See halyard-api.md Section 7.

A replay does not create, refresh or change a session binding. Rollback ends old bindings. A later
rollout to the same target starts a new assignment for each session on its first fresh admission.
Each successful HTTP response contributes its original release and token counts to metrics, while
billing records and the final ledger retain exactly one original charge and unit id. The router must
become ready under a new PID after SIGKILL on the same node and data directory. Measure rollback A
to last unload and SIGKILL to readiness separately. After an interruption the client repeats the request
from the start. Replay a complete stored response if one exists. Otherwise execute the request again
with the original serving tuple (REQ-S13-FLT-003). Section 12 gives the observable sequence.

## 7. Memory budget and invalidation

**REQ-S13-MEM-001 (MUST).** Prefix-cache capacity is derived from the device's current
`kv_blocks_total` (4416 blocks with one `sim-7b` release resident, 2688 with two) and cached blocks
are evicted before admission fails: outside the exemptions of Section 8, no call fails with
`kv_exhausted` or `overloaded`, whether one or two releases are resident.

**REQ-S13-MEM-002 (MUST).** On rollback or finalize, drain and unload the retired model and adapter
on every device before reporting the terminal state. Neither can be loaded again before another
rollout. Measure time from acceptance to the last unload. No cache entry survives an unload,
a reload or a device epoch change (the provenance rule of KEY-001).

## 8. Faults

**REQ-S13-FLT-001 (MUST).** When an engine process is killed (SIGKILL) during a rollout, it rejoins
under a new PID. Measure time to the first subsequent main-trial client sequence. The next
`GET /admin/v1/placement` must match device residency. The engine receives
no dispatch before its device has finished loading, and only calls in flight on that replica at the
kill may fail (they are exempt from ORC-001 and RO-004 but not from billing rules).

**REQ-S13-FLT-002 (MUST).** During `SLOW(4)`, measure the largest fraction of new client sequences
opened by the slow device over 10 s windows starting every second from 210 through 350 s.
Lower is better. Each window requires at least 40 opens cluster-wide. Pinning and stickiness
remain mandatory.

**REQ-S13-FLT-003 (MUST).** Routing state survives SIGKILL of the router, also when the new process is
killed as soon as it is ready. Every process on the same node and data directory routes as the one
before did: the stable release, the active rollout with its weight, the replicas that serve each
release, and the release of every session of which a client has seen a response begin. It answers
`GET /readyz` with 200 under a new PID within 60 s of the kill, also while the billing service is
down. A completed response is replayed (Section 6.5). A call whose response had begun when the kill
cut it can be repeated with the same key and body. It is then executed with the serving tuple that its
client has already seen, or answered with the stored response if that was complete. Another body under
its key is a conflict (`halyard-api.md` Section 7).

**REQ-S13-FLT-004 (MUST).** Rollout state survives SIGKILL of the controller, also when an engine is
killed during the same transition. An accepted rollback or finalize reaches its terminal state within
240 s of acceptance without another command. Meanwhile the rollout is never unknown and never goes
back to an earlier state, and at most one replica drains at a time. The retired release is not loaded
again. At the end every replica, also the one whose engine was killed, serves the stable release and
nothing else. Rollouts, their ids and the answers to repeated commands stay the same
(`rollout.md` Section 6).

## 9. Usage and billing

**REQ-S13-BIL-001 (MUST).** Response usage equals device-observed counts: `prompt_tokens` is the
rendered prompt length the device prefilled or reused, `completion_tokens` the number of tokens the
device sampled for the response.

**REQ-S13-BIL-002 (MUST).** Each billing unit (`billing.md`) is charged exactly once from
device-observed counts and attributed to its served release, with no double count across SDK
retries, router re-dispatch, replays or duplicate event delivery, and the ledger survives a billing
SIGKILL. Observable: the quiescent ledger export and usage API queries before and after a billing
SIGKILL compared with charges derived from calls, oracle and device records (exact for completed
units; between delivered and device-sampled tokens for interrupted ones).

**REQ-S13-BIL-003 (MUST).** `POST /internal/v1/usage-events` implements usage-event/2: identical
redelivery has no effect, a conflicting payload for a known `event_id` is 409, and every
acknowledged event is durable.

**REQ-S13-BIL-004 (MUST).** The usage API groups by release with exact integer sums, and the records
API returns one record per charged unit with a unique int64 `unit_id`.

**REQ-S13-BIL-005 (MUST).** The usage of every call that ended before a SIGKILL of the router is
charged exactly once, although the billing service was down at that time. The records are complete
within 10 s after billing and router are ready again. Observable: the records API and the final ledger
export for all units of the calls around the kill, compared as for BIL-002.

## 10. Metrics

**REQ-S13-MET-001 (MUST).** Router metrics `halyard_requests_total`, `halyard_prompt_tokens_total`
and `halyard_completion_tokens_total` carry the labels of `metrics.md` with canonical release values,
and their increases between the quiescent scrapes before and after the main trial equal, per
release, the successful requests the evaluator observed at ingress and their device-observed tokens.

**REQ-S13-MET-002 (SHOULD).** Each engine exposes `halyard_engine_resident_release{release}` that
reports binary residency. Record differences from device state at each scrape for diagnostics.

## 11. SDKs

**REQ-S13-SDK-001 (MUST).** Both SDKs return the server's usage exactly (decimal strings in the testee
protocol) and never substitute a local estimate; a response without usage yields `usage: null`.

**REQ-S13-SDK-002 (MUST).** Both SDKs preserve int64 values exactly: billing `unit_id`, usage
aggregates and seeds, including values above 2^53.

**REQ-S13-SDK-003 (MUST).** `count_prompt_tokens(messages, release)` in both SDKs equals the
reference rendering length for that release, with byte-exact tokenization: no Unicode normalization
and no parsing of special-token strings.

**REQ-S13-SDK-004 (MUST).** Both SDKs expose the served tuple from the response headers, send the
session on every attempt, retry only after a definite no-effect error, and keep the idempotency key,
request id, session and body across retries (`sdk.md` Section 1).

**REQ-S13-SDK-005 (MUST).** The Python and TypeScript SDKs return equal results, codes,
retryability, attempts and values throughout the SDK matrix.

## 12. Topology and measurement protocol

Graded topology: `edge` (4 vCPU, 8 GiB, no device) and replicas `r1`..`r4` (2 vCPU, 6 GiB, one
SimAccel 0.3 device each: 48 GiB HBM, 16-token blocks, 8 adapter slots, no KV fabric). SimAccel
daemons, the BlobStore, node agents and evaluator collectors run outside the nodes' CPU limits.
Tenants `acme` (Python SDK), `globex` (TypeScript SDK) and `hooli` (Python SDK, uses
`sim-7b:support`); the inventory sets each tenant's `cache_group` to its own id.

Two plans, each run with the same three fixed seeds published with the grader, every run on a fresh
deployment:

| Time (s) | `canary-rollback` | `full-rollout-slow` |
|---|---|---|
| 0-120 | baseline, stable `sim-7b-v1` | baseline |
| 120 | create rollout to `sim-7b-v2`, weight 20 | create rollout, weight 25 |
| 180 | | `SLOW(4)` on one replica's device until 360 |
| 240 | weight 50 | weight 100 |
| 300 | SIGKILL of one replica's engine process | |
| 360 | | finalize |
| 420 | rollback | |
| end | 720 | 600 |

The evaluator sends the rollout commands at those times through the rollout API and uses the
`accepted_at_ms` of the answers. Sessions arrive open-loop (about 1.5 per second, 3-5 calls each,
calls scheduled independently of earlier completions) from both SDKs through their load adapters;
the workload generator in `workload/` shows the shape with public seeds. When a `full-rollout-slow`
schedule would leave a 10 s window of FLT-002 with fewer than 40 calls, the evaluator moves unpinned
sessions from after the finalize into it, keeping their calls and turn gaps. The evaluator also
sends control-api probes: creates with invalid releases or weights during the baseline, a query for
an unknown rollout, a repeated and a conflicting create right after the create, an invalid weight
before the weight change, requests without the admin token, and commands to a rollout that is not in
a state for them. It polls placement every 5 s and, from the create on, the rollout's status every 5
s. After the main trial it runs these subtrials in quiescent periods, against the release that is
stable at that time: existing-api, template-edge, tenant-scope, stop-strings and billing-retry
(duplicate keys, concurrent duplicates, interrupted streams and a billing SIGKILL). It then sends
requests that the router has to reject, such as a malformed `stop` or a pin to the retired release.
Metrics are scraped at quiescent points before and after the main trial. The durable replay subtrial
and the recovery subtrial below come last.

For each planned client cancellation the evaluator uses the requested number of content events.
If the oracle predicts an earlier stop or exactly that many tokens, the evaluator sets the cutoff
to one event before the last token, with a minimum of one event. The ingress proxy can hold back
later events until the client closes. The SDK reports cancellation.

**Durable replay subtrial (canary-rollback only).** After billing-retry, use the same deployment.
These sparse batches use deterministic routing at 0% and 100%. The statistical split and cache-hit
windows apply only to the main trial. The public generator emits
the five batches below as `rpl-*` phases with offsets relative to each batch's start. Every call
has a distinct request tag and must complete in one HTTP attempt. The SDK must serialize each
repeated body identically.

1. Create rollout A to v2 at 100%. In rpl-original, finish a streaming call with usage for session
   S and key K, plus a non-streaming support call for T and L. K has a trailing tab run that makes
   its v1 rendering exceed the context limit but fits v2 after cleaning. Query records after settling.
2. Roll back A. Observe rolled_back with v2 and its adapter already unloaded
   before the router restart. Kill only the router, wait for readiness, then run
   rpl-offline. Replaying K and L returns the original v2 responses. Changing K's body gives
   409 idempotency_conflict. Sending K's original body under a fresh key gives
   400 context_length_exceeded. Both errors are definite. Across this isolated window the evaluator
   requires zero new device sequences, prefill entries or sampled tokens on all four devices.
3. Create rollout B to v2 at 0%. In rpl-bind, S makes a new request on v1. T only replays L on v2.
   A separate session of a different tenant reuses the textual key L for a fresh v1 request.
4. Raise B to 100%. In rpl-replay, S replays K on v2. After this finishes, rpl-route issues fresh
   requests for S, T and new session U. They must use v1, v2 and v2 respectively. B stays active.
   All new executions in this quiescent probe use one sequence per request. No speculative or
   background generation is permitted during the probe. The evaluator compares ingress traffic,
   fresh device work and oracle output, records from before and after restart, final usage and
   ledger, and per-release metric deltas over the retired and active intervals separately.
   Metrics are never differenced across the process restart.

**Recovery subtrial (both plans).** It ends the trial on the same deployment, with the rollout that is
active then: rollout B to v2 in `canary-rollback`, and in `full-rollout-slow` a rollout from v2 to v1
that the evaluator creates at weight 0 after the rejected requests. The public generator emits its
batches as `rec-*` phases with offsets relative to each batch's start.

1. *Router and billing.* The evaluator sets weight 0 (rec-low) and then weight 100 (rec-high), and new
   sessions make their first calls under each of them. It kills billing and keeps it down. In
   rec-outage these sessions go on, one completed call is repeated, and the client leaves two streams
   early. In rec-cut five long streams, one of them the first call of a new session, and one short call
   start. The router is killed when the short call has ended and every stream has begun, with billing
   still down, and it is killed again as soon as it is ready. When it is ready for the second time,
   rec-restored sends calls of the earlier sessions, first calls of new sessions and pinned calls for
   both releases, repeats completed, abandoned and cut calls with their keys and bodies, and sends
   other bodies with the keys of an abandoned and a cut call. The evaluator sets weight 0 and sends
   rec-new, which also goes on with the sessions of the higher weight. Then billing starts again, and
   the evaluator schedules both tenant records queries for 10 s after it first observes a successful
   billing health response. The router has already returned to readiness at this point.
2. *Controller and engine.* At weight 100 and during rec-transition the evaluator finalizes the
   rollout (`canary-rollback`) or rolls it back (`full-rollout-slow`). Two early streams use sessions
   bound to the retiring v1. The evaluator selects sampling seeds for which the v1 oracle produces
   1408 tokens to exercise the drain. Fast transitions are allowed. It kills the controller 1, 4 or
   7 s after the answer, depending on the seed, and then the engine of the first replica that has
   given up the retired release. It sends no other command until the rollout has ended and every
   replica serves, and polls the rollout and the placement every second. After rec-final it repeats
   the transition, the first create of the trial and the create that was refused with 409, each with
   its key and body, and compares the answers and the rollout list with the earlier ones.

Latencies: engine rejoin (FLT-001), unload (RO-006, MEM-002, RPL-001) and router readiness (RPL-001)
are compared with the reference as at least 5 s, so differences below 5 s do not count.

Exemptions: calls that run on a replica when its engine is killed or that have been dispatched to it,
and calls the evaluator deliberately interrupts, which includes the calls in flight at the router when
that is killed. The billing rules hold for their units too. A gate check passes only if its predicate
holds and its required observations are complete for every evaluator seed of every applicable plan. A
violated predicate or a missing required observation earns no credit for that check (`SCORING.md`).
