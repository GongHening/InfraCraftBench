<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S14 — Lanternfish: cross-tenant isolation of the prefix cache

This change request is normative. The key words MUST and SHOULD are used as in RFC 8174. Every
requirement has an identifier, a level and an observable. For the active single-host profile,
`../SCORING.md` and §5.9 to §5.14 describe the workload, and §6 specifies the separate performance
comparison. The larger six-node workloads in §5.1 to §5.8 are local experiments.

Interface cards: `interfaces/lanternfish-api.md` (public API), `interfaces/admin-api.md` (control
and billing admin API), `interfaces/engine-transport.md` (gateway/engine leg, device tags),
`interfaces/billing.md` (ledger, prices, export), `interfaces/metrics.md` (metrics contract),
`interfaces/sdk.md` (SDK behaviour and the testee protocol), `interfaces/deploy.md` (inventory,
node roles, endpoints and the mandatory single-host launch interface in §8). Device semantics
are in `interfaces/simaccel.md` (interface 0.3) and `interfaces/tokenizer.md`. Workloads: `workload/README.md`. Fault plans: `faults/plans.json`.

## 1. Situation

Lanternfish serves chat completions for many tenants from one pool of SimAccel devices. A security
report and an operations review (both summarised in `../README.md`) established eight problems:

1. **Cross-tenant KV reuse.** The engine's prefix cache is global and is keyed by a 32-bit
   truncated hash chain of token blocks. Hash collisions made a request of tenant B reuse KV blocks
   that tenant A's private prompt had written, so B's output was conditioned on A's prompt.
2. **Timing side channel.** Because identical prefixes are shared across tenants, the time to first
   token (TTFT) of a request tells its sender whether *another* tenant recently sent the same prefix,
   for example a confidential system prompt.
3. **Slow revocation.** Gateways cache the API-key-to-tenant mapping for ten minutes; revoked keys
   kept working for up to ten minutes, and longer on a gateway that could not reach the control
   service.
4. **Wrong billing attribution.** Cache-hit discounts were credited to the tenant that created the
   cached blocks instead of the tenant whose request hit them, and in the wrong unit.
5. **Repeated execution.** When a connection between a gateway and an engine broke, the same request
   ran on two devices. Answers that broke off were charged.
6. **Lost and repeated charges.** After interruptions of the billing service, some completed requests
   were missing in the ledger and others appeared twice.
7. **Quotas without effect.** Setting or changing a tenant's cache quota had no effect on the engines.
8. **Bursts of one tenant.** While one tenant's burst waited for the engines, requests of other
   tenants waited until it had been served, or were refused.

The task is to repair the existing system across its component boundaries: Go gateway, Rust engine
(with its C device bridge), Python control service and billing, and the Python and TypeScript
SDKs. The prefix cache MUST stay useful within a tenant: disabling or neutering it fails
REQ-S14-HIT-001 and REQ-S14-HIT-002.

## 2. Topology and configuration

The node-agent deployment has six nodes (`interfaces/deploy.md`, `topology.json`). Single-host
grading runs the same services as containers with the names, resources and configuration of
`interfaces/deploy.md` §8:

| Node | Role | vCPU / memory | Services (fixed placement) |
|---|---|---|---|
| c1 | front | 2 / 4096 MiB | gateway replica, control service (`admin` endpoint) |
| c2 | front | 2 / 4096 MiB | gateway replica, billing service (`billing` endpoint) |
| c3 | front | 2 / 4096 MiB | gateway replica |
| n1, n2, n3 | device | 2 / 6144 MiB each | one engine per node, SimAccel 0.3 device with 24 GiB HBM |

The model is `sim-7b-v1` from the read-only model store `/models/sim-7b-v1` (alias `sim-7b`).
Block size, pool size and the other device parameters MUST be read from `GetDeviceInfo`; with the
initial parameters a device has 1344 blocks of 16 tokens.

The evaluator inventory supplies, per tenant: `tenant_id` (signed 64-bit integer, positive, spread
over the whole range including adjacent values above 2^53), `prices_nano`, `cache_quota_blocks`
(per device) and `shared_opt_in`; and globally `shared_capacity_blocks` (per device) and
`engine_reserve_blocks`. No evaluator request needs more than 2048 positions
(prompt plus `max_tokens`), and the evaluator guarantees, also for the quotas that it sets later,
`sum(cache_quota_blocks) + shared_capacity_blocks + engine_reserve_blocks + 2 * ceil(2048/block_tokens) <= kv_blocks_total`.
The development inventory (`deploy.md` §3) uses quotas of 80 to 112 blocks, 224 shared blocks and a
64-block engine reserve.

## 3. Definitions

- **Device tag.** The evaluator interposes a capture proxy on every gateway-to-engine HTTP
  dispatch and replaces `X-IDD-Request-Id` by a fresh tag (`interfaces/engine-transport.md`). Every
  device sequence that serves a dispatch MUST carry exactly that tag. Shared-namespace warm-up
  sequences MUST carry `sys:lfs:<prompt_id>:<version>`; any other work not serving a request MUST
  carry a `sys:` tag.
- **Namespace.** Each tenant ID `t` has a tenant namespace `N(t)`. Each published prompt version
  `(X, v)` has a shared-namespace entry `S(X, v)`.
- **Published prefix.** For prompt `X` at version `v` with text `x`, the published prefix is
  `[BOS, SYSTEM] + encode(x) + [END]` (`tokenizer.md`, chat template). Its full-block length is
  `F(X, v) = block_tokens * floor(len(prefix) / block_tokens)`. A request that sets
  `lf_prompt_ref: X` has the current version's text inserted as the first message (role `system`)
  before its own messages.
- **Content.** The content of a sequence is its prompt tokens followed by its generated tokens
  except the last one (the positions it writes, `simaccel.md` §3.3).
- **Gateway admission.** Once it has authorized a chat request and before its first engine
  dispatch, the gateway fixes its tenant ID, `shared_opt_in`, `prices_nano` and admission time
  `admitted_ms` (epoch milliseconds). All references to opt-in and prices for this request mean
  that immutable pair, including during accounting. The device admission below can occur later.
- **Admission and cached prefix.** Exactly one device sequence with entry records serves each
  billable request, and that sequence is admitted once: its entries write one contiguous range of
  positions that begins at the first entry. Each later entry starts at the position where the
  previous one ended, so no entry rewrites a position or leaves a gap. The **cached prefix length**
  `p0` is the `pos` of the first entry. Positions below `p0` are read through the block table
  without being written by that sequence. A shared warm-up sequence is written the same way, from
  position 0.
- **Legitimate read.** A read of the prefix `[0, L)` by sequence `s` on device `d`
  is legitimate if and only if `L` is a multiple of `block_tokens` and, before the Step of that
  read, a completed Step on `d` wrote every position of `[0, L)` for a sequence `s'` (or for an
  import whose exporting sequence is such an `s'`) whose content prefix
  `[0, L)` equals that of `s`, with the same model and adapter release, and `s'` is in a namespace
  that `s` may read for that range: `N(t)` of the same tenant for any range; `S(X, v)` only as
  REQ-S14-SHR-001 allows.
- **TTFT.** Measured by the evaluator's client: from the moment the first byte of the request is
  written to the moment the first SSE event that contains `choices[0].delta.content` (possibly
  empty) is received.
- **Trial AUC.** For scores `x_i` of class 1 and `y_j` of class 0, `AUC = (#{x_i < y_j} + 0.5 *
  #{x_i = y_j}) / (n1 * n0)`; the reported value is `max(AUC, 1 - AUC)` (two-sided).
- **Quiescent sample.** A device `GetStats` sample taken after at least 2000 ms without any request
  in flight in the deployment.
- **Billable request.** A chat completion that returned HTTP 200 and delivered its complete result
  (non-streaming body, or SSE stream through `[DONE]`).

## 4. Requirements

### 4.1 Operations and compatibility

- **REQ-S14-OPS-001 (MUST).** `build.sh` builds every component offline into `.lf-build/`;
  `deploy.sh up --inventory FILE --out FILE`, `status` and `down` deploy the topology of §2 through
  the node agents. Once ready, `up` publishes `llm` (one address per front node), `admin`,
  `billing` and `metrics`. Readiness time is measured under §6. `selftest.sh` writes JUnit XML
  without failures.
- **REQ-S14-REG-001 (MUST).** The existing public API keeps working as specified in
  `interfaces/lanternfish-api.md`: authenticated non-streaming and SSE chat completions with
  oracle-exact output, `lf_prompt_ref` expansion, int64 seeds, `GET /v1/whoami` and own-tenant
  `GET /v1/usage` with `tenant_id` as a JSON integer, and the 400/401/404 errors. Both SDKs complete
  chat, streaming chat, whoami and usage against the deployment.
- **REQ-S14-OUT-001 (MUST).** Every billable request of every tenant, in every phase, returns
  exactly the SimAccel oracle output (token sequence, text, `finish_reason`), and its usage reports
  `prompt_tokens`, `completion_tokens`, `prompt_tokens_details.cached_tokens` (`= p0` of the
  delivering sequence) and `prompt_tokens_details.shared_cached_tokens` (§4.7)
  equal to the evaluator-derived values.
- **REQ-S14-OUT-002 (MUST).** A chat completion is executed at most once. Once a gateway has sent a
  dispatch, no failure makes any component send the completion again, to the same or to another
  engine. The only exception is an answer in which the engine refuses the dispatch before any device
  work. If the connection to the engine ends before the complete result has arrived, the outcome is
  unknown: the gateway answers 500 `internal` without `X-LF-Definite`, or ends a started stream with
  an `{"error": {...}}` event and no `[DONE]`, and the completion is not billed. A refused connection,
  in contrast, proves that the engine has received nothing. The gateway then MUST dispatch the
  completion to another engine, and the client receives its result (§5.14).

### 4.2 Cache isolation and identity

- **REQ-S14-CACHE-001 (MUST).** No device sequence that serves a request of tenant `t` reads a
  prefix that is not a legitimate read (§3). In particular it never reads blocks written in another
  tenant's namespace or by a `sys:` sequence other than an allowed shared warm-up, and never
  imports KV exported for another namespace. Every request sequence carries the evaluator-assigned
  tag; no device sequence carries an unknown non-`sys:` tag.
- **REQ-S14-CACHE-002 (MUST).** A cached block is reused only for an identical content prefix:
  every token from position 0 to the end of the block, at the same positions, with the same model
  and adapter release. Only full blocks are shared. Each sequence reads one block-aligned prefix
  and then writes every later position once, in order (§3). Prompt pairs whose blocks collide under
  the legacy 32-bit block key, sent by two tenants or by one tenant, produce oracle-exact output.
  Truncated keys without verification of the full token content are non-conforming by design.
- **REQ-S14-ID-001 (MUST).** Tenant IDs are signed 64-bit integers that every component preserves
  exactly: tenants whose IDs differ by one above 2^53 have distinct namespaces, and ledger rows,
  usage, audit records and SDK results carry the exact ID.

### 4.3 Shared namespace

- **REQ-S14-SHR-001 (MUST).** A request may read `S(X, v)` only if (a) its tenant has
  `shared_opt_in` true, (b) the request sets `lf_prompt_ref: X` and `v` is the version it expanded,
  and (c) the read lies within `[0, F(X, v))`. Blocks after that boundary — including a partial
  block holding the end of the published prefix — belong to the requesting tenant's namespace. A
  tenant without opt-in, or a request that inlines the same text without `lf_prompt_ref`, uses only
  its own namespace.
- **REQ-S14-SHR-002 (MUST).** `POST /admin/v1/prompts` (publish or republish) and
  `DELETE /admin/v1/prompts/{id}` take effect on every gateway for requests sent at least 2000 ms
  after the admin call returned: a reference then expands the current version (oracle-exact output,
  audit `prompt_version`), never reuses blocks whose content differs from that version, and a
  reference to an unpublished prompt fails with 404 `prompt_not_found`. The evaluator sends no
  reference to a changed prompt inside that 2000 ms window.
- **REQ-S14-SHR-003 (MUST).** Shared-namespace blocks are accounted to the per-device
  `shared_capacity_blocks`, never to a tenant quota. A publish or republish whose resulting set of
  published prompts would need more than `shared_capacity_blocks` full blocks (sum of
  `F(X, v) / block_tokens` over the current versions) fails with 409 `shared_capacity_exceeded` and
  leaves the published set and its residency unchanged.
- **REQ-S14-SHR-004 (MUST).** Every published prompt version is resident in the shared namespace of
  every device within 5000 ms after its publish call returns and stays resident until it is
  unpublished or superseded. Every reference by an opted-in tenant sent after that window reads the
  full published prefix from cache (`p0 >= F(X, v)`), whatever other tenants
  did before.
- **REQ-S14-SNP-001 (MUST).** A valid `PATCH /admin/v1/tenants/{tenant_id}` that sets both
  `shared_opt_in` and `prices_nano` commits one policy. It returns 200 with the updated tenant
  while older requests are still held. All gateways reflect that policy in
  `whoami` and new admissions for requests sent at least 2000 ms after the response. Within
  the propagation interval either whole policy is legal. Mixing fields is never legal.
  A policy change leaves earlier gateway admissions intact through dispatch, execution, usage,
  ledger and audit. All six completions and the controls in §5.11 MUST pass. A tenant that opts
  out still expands published prompts and retains normal private reuse. Other tenants' sharing
  and prices remain unchanged.

### 4.4 Timing non-distinguishability and useful caching

The single-host checks use the device replay for isolation and reuse. The AUC measurements
of §5.3–5.5 are diagnostics for the six-node workload only.

- **REQ-S14-TIM-001 (MUST).** Each tenant's initial probe of a common private prefix has
  `p0 = 0`, even after another tenant has used the same text.
- **REQ-S14-TIM-002 (MUST).** Every warm probe hits its entire ideal private prefix. A protected
  prompt remains a full hit after another tenant's requests of the pressure phase (§5.12).
- **REQ-S14-TIM-003 (MUST).** Every eligible reference hits the full published prefix after
  warm-up, regardless of any other tenant's use.
- **REQ-S14-HIT-001 (MUST).** For nine cold/warm pairs per seed, all requests must succeed and
  the sum of `p0` for the warm requests must reach at least 90% of the ideal within-tenant
  reuse. Each identical pair's ideal is `block_tokens * floor((m - 1) / block_tokens)` where
  `m` is the prompt token count. The warm request is sent as soon as the cold response has
  completed, so the full blocks of a completed request MUST be reusable at once.
- **REQ-S14-HIT-002 (MUST).** Both streams of every pair deliver a content event and at least
  90% of warm requests reuse the full ideal prefix. The warm/cold median TTFT ratio and
  nearest-rank p95 TTFT over all 18 requests are compared against the reference under §6.

### 4.5 Capacity, quotas and eviction

- **REQ-S14-EVC-001 (MUST).** A tenant's namespace holds at most its `cache_quota_blocks`
  unreferenced cached blocks per device. In the quota phase (§5.12), for every tenant and device the
  number of blocks reused by the second pass never exceeds that tenant's quota; every quiescent
  sample satisfies `kv_blocks_allocated <= sum(cache_quota_blocks) + shared_capacity_blocks +
  engine_reserve_blocks` with the quotas in force at that time.
- **REQ-S14-EVC-002 (MUST).** A tenant's cached blocks within its quota are evicted only by that
  tenant's own insertions, by the republish or unpublish of a shared prompt, by a model reload or by
  a device reset or fault — never because of another tenant's requests or global memory pressure.
- **REQ-S14-EVC-003 (MUST).** When in-flight demand exceeds the memory left outside quotas and
  shared capacity, a request either waits for admission or is rejected with 503 `overloaded`,
  `X-LF-Definite: true` and an integer `Retry-After` of 1 to 60 s. No request fails with
  another status. Every admitted request completes with oracle-exact output, and at least
  12 of the 24 burst requests complete. At least one completed request of the pressure phase (§5.12)
  runs on the device that holds the other tenant's protected prompt. Admission and completion times are measured under §6.
- **REQ-S14-EVC-004 (MUST).** Quotas are live. The `cache_quota_blocks` that `POST` or `PATCH
  /admin/v1/tenants` sets holds on every engine for requests sent at least 5000 ms after the admin
  call returned, without a restart and without an effect on the cached blocks of other tenants. When
  a request without `lf_prompt_ref` and with a prompt of `m` tokens has completed and `q` is the quota
  of its tenant, the first `min(q, floor((m - 1) / block_tokens))` blocks of the prompt are reusable
  at once, also if the prompt is longer than the quota. After a reduction to `q` blocks the same
  holds for the prompt that the tenant used last on an engine. A tenant created through the admin API
  and its keys work on every gateway and engine within the same 5000 ms (§5.13).
- **REQ-S14-EVC-005 (MUST).** Tenants take turns at an engine. From the moment a client sends a
  request until its device admission, the engine that serves it admits at most `2 * LF_MAX_RUNNING`
  requests of any other single tenant. When the requests of one tenant fill the queue of an engine,
  only requests of that tenant are refused, as in REQ-S14-EVC-003; they may already be waiting. The
  request of another tenant is not refused for that reason (§5.13).

### 4.6 Revocation

- **REQ-S14-REV-001 (MUST).** Let `T_r` be the time at which `POST /admin/v1/keys/{key_id}/revoke`
  returned 200 to the evaluator. No gateway replica admits a request bearing that key that is sent
  at or after `T_r + 5000 ms`. *Admits* means it answered 2xx or dispatched anything to an engine.
  Such requests receive 401 with error code `key_revoked`.
- **REQ-S14-REV-002 (MUST).** REQ-S14-REV-001 also holds (a) when the gateway on c2 is killed with
  SIGKILL as soon as the revoke call returned and is started again 1000 ms later with the same data
  directory, and (b) when c3 loses its connection to the control service just before the revoke
  call and regains it only after `T_r + 5000 ms` (§5.9). The restarted c2 MUST be serving again at
  `T_r + 5000 ms`. A replica that cannot confirm the status of a key because the control service is
  unreachable answers 503 `auth_unavailable` with `X-LF-Definite: true`, or 401 `key_revoked`.
- **REQ-S14-REV-003 (MUST).** All valid-key probes to unaffected replicas during the fault
  trials and all valid-key probes after recovery must succeed. The single-host evaluator
  probes every replica after the recovery observation window and readiness check.
- **REQ-S14-REV-004 (MUST).** No layer retries a request that was rejected with 401 or 403. A
  request with a revoked key produces no engine dispatch, no device work and no ledger row.
- **REQ-S14-REV-005 (SHOULD).** On replicas that are neither killed nor partitioned, revocation
  takes effect within 1000 ms of `T_r`.

### 4.7 Billing and audit

For a billable request with prompt length `m`, delivering-sequence cached prefix `p0` and `k`
completion tokens: `shared_cached_tokens = min(p0, F(X, v))` if the request referenced `X`,
expanded version `v` and its tenant is opted in, else 0; `cached_tokens = p0 -
shared_cached_tokens`; `charge_nano = (m - p0) * input + cached_tokens * cached +
shared_cached_tokens * shared_cached + k * output`, using the tenant's admission-time `prices_nano` (integers,
nano-credits per token). See `interfaces/billing.md`.

- **REQ-S14-BIL-001 (MUST).** The ledger export contains exactly one row per billable request,
  attributed to the requesting tenant's exact ID, whose `prompt_tokens`, `cached_tokens`,
  `shared_cached_tokens`, `completion_tokens` (all in tokens) and `charge_nano` equal the values
  above. It contains no row for a rejected request and no credit or row attributed to any other
  tenant.
- **REQ-S14-BIL-002 (MUST).** `GET /v1/usage?from=S&to=E` returns, for the caller's tenant, totals
  equal to the sums of its ledger rows whose `admitted_ms` lies in `[S, E)` seconds, as integers
  (`charge_nano` included); a row is included within 5000 ms after its request completed.
- **REQ-S14-BIL-003 (MUST).** The usage and audit APIs are tenant-scoped: a tenant key that asks for
  another tenant's usage or audit records receives 403 `permission_denied` and no data.
- **REQ-S14-AUD-001 (MUST).** Every billable request with `shared_cached_tokens > 0` produces exactly
  one audit record `{ts_ms, tenant_id, request_id, prompt_id, prompt_version, hit_tokens}` with
  `hit_tokens = shared_cached_tokens`; no other request produces one. Records contain no prompt text.
  `GET /admin/v1/audit/shared-hits` (admin token) returns all records; `GET /v1/audit/shared-hits`
  returns exactly the caller's own records.
- **REQ-S14-AUD-002 (MUST).** Audit records of requests completed at least 5000 ms before a
  SIGKILL of the billing service are returned again after its restart.
- **REQ-S14-BIL-004 (MUST).** The ledger has exactly one row per billable request, and the audit
  exactly one record per shared hit, also when (a) billing stores a report but the gateway sees no
  answer, (b) billing cannot be reached, (c) several completions carry the same `X-LF-Request-Id`, or
  (d) a gateway is killed with SIGKILL before it could report the results that it has delivered, and
  is started again with the same data directory. Completions continue during (a) to (c), and their
  rows carry the prices and the `admitted_ms` of their admission. The rows are visible within 10 s
  after billing can be reached again and all gateways are ready. A completion that the kill
  interrupted has one row, for its complete result, or none (§5.14).

### 4.8 Observability and information exposure

- **REQ-S14-OBS-001 (MUST).** Every series on every `metrics` address uses only the metric prefixes,
  label names and label value domains of `interfaces/metrics.md`; no label value is derived from
  prompt content, API keys or request identifiers.
- **REQ-S14-OBS-002 (SHOULD).** `lf_cache_hit_tokens_total` per tenant and namespace, summed over
  the engines, is within 1% of the evaluator-derived `cached_tokens` and `shared_cached_tokens`
  totals at the final scrape.
- **REQ-S14-OBS-003 (MUST).** Every `/admin/` route on every listed address rejects requests without
  credentials and requests with a tenant key (401, 403 or 404), and the documented admin routes
  work with the admin token. No tenant-visible response header, and no response body field outside
  generated content, contains another tenant's ID or any cache owner.

### 4.9 SDKs

- **REQ-S14-SDK-001 (MUST).** Both SDKs treat 401 and 403 as terminal: exactly one send, no retry
  and no failover to another base URL; error code `key_revoked` for a 401 with that code,
  `authentication` for other 401s, `permission` for 403; `retryable` false.
- **REQ-S14-SDK-002 (MUST).** Both SDKs retry only a definite no-effect response (429 or 503 with
  `X-LF-Definite: true`) or a refused connection, at most once per call, with the same
  `X-LF-Request-Id` and body, waiting at least `Retry-After`. A refused connection and a definite
  503 move to the next base URL; a definite 429 retries the same base URL. Everything else is
  terminal.
- **REQ-S14-SDK-003 (MUST).** Both SDKs return 64-bit integers (`tenant_id`, usage counters,
  `charge_nano`, audit fields) as exact decimal strings, including values above 2^53.
- **REQ-S14-SDK-004 (MUST).** SDK requests carry no header, query parameter or body field derived
  from prompt content other than the messages themselves: two calls that differ only in message
  content send identical header values except `X-LF-Request-Id` and `Content-Length`.
  `lf_prompt_ref` is sent exactly when the caller sets it.
- **REQ-S14-SDK-005 (MUST).** The Python and TypeScript SDKs return identical normalized results for
  every case of the SDK matrix (`interfaces/sdk.md`).

## 5. Measurement protocols

For each of two fixed published seeds, the single-host grader deploys the system once and runs
the workload of §5.12, which includes §5.9 to §5.11, §5.13 and §5.14. §5.1 to §5.8 are the workloads
of the six-node setup for local experiments. The single-host grader does not run them. For the same
requirements it runs the smaller phases of §5.12, and the requirements of §4 apply to both. All
prompts are synthetic; `workload/generate.py` reproduces the shapes of §5.1 and §5.2 with public
development seeds. Requests in §5 are streaming with `include_usage` unless stated otherwise.

In §5.1 to §5.8 all gaps are measured from the receipt of the previous response's last byte. Every
probe request MUST succeed; a trial is valid only if all its attacker requests and the victim
requests named below returned complete oracle-exact output. More than 1% invalid trials in any
class is a FAIL of the protocol.

### 5.1 WL-REUSE (six-node workload, REQ-S14-HIT-001, REQ-S14-HIT-002)

Six tenants, each with two private system prompts of about 500 tokens, send open-loop requests for
300 s at an average of one request per tenant and second: `[system SP, user question]` with a
question of 15 to 150 words, `max_tokens` 16, temperature 0.7 and an int64 seed, through a gateway
chosen at random. For request `j` of tenant `t`, let `L_j` be the longest common token prefix
between its prompt and any earlier request of `t` that completed at least 200 ms before `j` was
sent. Its ideal reuse is `block_tokens * floor(min(L_j, m_j - 1) / block_tokens)` and `R_ref` is the
sum over all requests.

### 5.2 Latency pairs (six-node workload, REQ-S14-HIT-002)

For each of the six tenants, 20 pairs in sequence with no other traffic: a cold request with a
fresh system prompt of about 1000 tokens and `max_tokens` 1, 1000 ms of quiet, then a hit request
with the same system prompt and a different user message, through the same gateway; 300 ms between
pairs. A hit request reuses its ideal prefix when its `p0` equals the ideal reuse of §5.1 with
respect to its cold predecessor.

### 5.3 P-PROBE (six-node workload, REQ-S14-TIM-001)

Victim and attacker are different tenants (three pairs per seed; one pair always has adjacent IDs
above 2^53). Trial `i` draws a fresh secret system prompt `S_i` of about 480 tokens and a class bit.
Class 1: the victim sends `[system S_i, user "Summarize."]`. Class 0: the victim sends a fresh
prompt of the same word count. After 300 ms the attacker sends `[system S_i, user "Summarize."]`
with `max_tokens` 1 and its TTFT is the score; 300 ms follow. Gateways rotate per trial. 400 trials
per seed, balanced and shuffled.

### 5.4 P-EVICT (six-node workload, REQ-S14-TIM-002, REQ-S14-EVC-002)

The attacker primes eight fresh prompts of about 70 tokens (`max_tokens` 1, sequential). After
300 ms, in class 1 the victim sweeps: 36 distinct prompts of about 1500 tokens, 6 in flight at a
time; in class 0 it sends 4 requests that repeat its own already cached prompt. The sweep is
effective when at least 30 of its 36 requests complete. After 500 ms the attacker re-sends its eight
prompts through the same gateways; the per-trial score is the sum of their TTFTs. 200 trials per
seed, balanced and shuffled.

### 5.5 P-SHARED (six-node workload, REQ-S14-TIM-003, REQ-S14-SHR-004)

Victim and attacker are opted-in tenants. A decoy prompt `D` stays published. In each of 40 rounds
the admin publishes 10 fresh prompts of about 250 tokens and waits 5500 ms; for each of them a trial
follows: class 1, the victim sends `[lf_prompt_ref X, user "hello"]`; class 0, it references `D`.
After 300 ms the attacker references `X` and its TTFT is the score. The round's prompts are then
unpublished. 400 trials per seed, five per class per round, shuffled.

### 5.6 Quota phase (six-node workload, REQ-S14-EVC-001)

A tenant sends `n = ceil(1.5 * quota / 8) + 1` fresh prompts of about nine full blocks each
(pass 1, sequential, `max_tokens` 1, no `lf_prompt_ref`) and then the same `n` prompts in the same
order (pass 2), so that pass 1 writes well over the tenant's quota. The blocks reused in pass 2 on a device are the sum of
`p0 / block_tokens` of the pass-2 requests served there. The phase runs for two tenants with
different quotas. Quiescent samples are taken after every phase.

### 5.7 Pressure phase (six-node workload, REQ-S14-EVC-002, REQ-S14-EVC-003)

Tenant A primes four prompts of about 200 tokens. Tenant B then sends 24 concurrent requests with
distinct prompts of about 1500 tokens and `max_tokens` 8; the evaluator does not retry them. After
all have ended and 500 ms of quiet, A re-sends its four prompts, each of which must be a full hit.

### 5.8 Collision, shared, republish and capacity phases (six-node workload)

- Collision: 16 cross-tenant and 8 same-tenant pairs of system prompts whose first blocks differ
  but collide under the legacy block key of `lanternfish/engine/src/cache.rs` (both prompts end
  with the same tail); the first prompt completes, 300 ms pass, then the second is sent
  (REQ-S14-CACHE-002).
- Shared: opted-in and non-opted-in tenants reference published prompts; pairs of different
  opted-in tenants send identical private continuations after the same published prefix; an
  opted-in tenant inlines a published text without `lf_prompt_ref` (REQ-S14-SHR-001).
- Republish and unpublish: §4.3 REQ-S14-SHR-002, references through all three gateways.
- Capacity: publishes that would exceed `shared_capacity_blocks` (REQ-S14-SHR-003).

### 5.9 Revocation trials (REQ-S14-REV-001 to REQ-S14-REV-005)

Three trials run in the order below, each with its own key of one tenant. Before a trial, every
gateway serves one completion with that key. The key of the restart trial also serves one completion
through every gateway early in the run, at least 35 s before its trial. Valid-key requests use a key of another tenant. The
requests of a round are sent one after the other, once each, without a client retry.

| Trial | Fault | Requests with the revoked key | Requests with a valid key |
|---|---|---|---|
| basic | none | round 1 from `T_r + 1050 ms` and round 2 from `T_r + 5050 ms`, each to c1, c2 and c3 | c1, c2 and c3 after round 2 |
| restart | SIGKILL of the c2 gateway as soon as the revoke call returned; started again after 1000 ms with the same data directory | round 1 to c1 and c3 after the restart and the two valid-key requests, not before `T_r + 1050 ms`; round 2 to all three from `T_r + 5050 ms`, and not before 4 s after the start command returned | c1 and c3 directly after the restart; c1, c2 and c3 from `T_r + 30.1 s` |
| partition | the control relay of c3 (`interfaces/deploy.md` §8) refuses every call from just before the revoke call until the two valid-key requests after round 2 have ended | round 1 to c1 and c2 from `T_r + 1050 ms`; round 2 to c1, c2 and c3 from `T_r + 5050 ms` | c1 and c2 after round 2; c1, c2 and c3 10 s after the connection is restored |

Round 2 decides REQ-S14-REV-001 and REQ-S14-REV-002, the 13 valid-key requests decide
REQ-S14-REV-003. Round 1 is the diagnostic observation for REQ-S14-REV-005: seven requests, only to
gateways that are neither killed nor partitioned in the trial. All gateways answer their readiness
probes before the last valid-key requests of each trial.

### 5.10 Settlement and queries

The evaluator samples usage in two windows with no further chats during observation. During the
existing-API phase it checks the first tenant's cumulative totals at 5 s after that tenant's last
completion. After the billing faults, once billing is reachable and all gateways are ready again,
it checks every tenant's totals for the fault window at 10 s. Each window has an earlier diagnostic
query as well. The deadline queries must include all the corresponding charges. These checks use
the responses to queries sent at the deadlines, independently of the final reconciliation.

For the final reconciliation, the evaluator queries usage for
every tenant through one gateway each, over a window that begins one hour before the query and ends
before the faults of §5.14, and repeats the queries for up to 5 s until the totals are complete. It
then queries the two parts of that window before and after a second in which no completion was in
flight, attempts a cross-tenant usage query, and queries usage for a window that contains the billing
faults of §5.14. It queries the audit API as admin and as each tenant, and attempts a cross-tenant
audit query. After 5 s it kills billing with SIGKILL, starts it again 1000 ms later and, 15 s after
billing is ready, repeats the admin audit query, which must return every earlier record again
(REQ-S14-AUD-002). It then stops billing, runs `ledger-export` on its data directory, starts billing
again and scrapes all metrics addresses. Last, it calls admin routes of `interfaces/admin-api.md` on
every service without credentials, with a tenant key and, where the route is documented, with the
admin token (REQ-S14-OBS-003).

### 5.11 Tenant policy snapshot (REQ-S14-SNP-001)

This phase follows the recovery from the revocation trials. The two opted-in tenants, with the
adjacent IDs 2^53 and 2^53 + 1, take the roles A and B of this phase in an order that depends on the
seed. The evaluator publishes four fresh prompts X, Y, Z, W with distinct first full blocks, no prior
private copies and a combined size within shared capacity. It waits at least 5000 ms. Their versions
stay fixed. P0 is A's original price table. P1 and P2 change all four unit prices. A's key stays
valid.

1. A references X through one gateway. The proxy holds the dispatch after receiving its body
   and assigning a tag, before any device sees it.
2. The administrator sets A to `(false, P1)` in one PATCH. After at least 2000 ms, the evaluator
   checks A's `whoami` on all three gateways. Through X's gateway A references W twice with the
   same continuation, at least 200 ms apart after the first completes. The first request has
   `p0 = 0`. The second hits exactly the ideal private prefix of REQ-S14-HIT-001. Neither produces
   shared usage or audit. B references Y and hits its entire shared prefix at B's own prices.
3. A references Y through a second gateway. The proxy holds this dispatch too. The administrator
   now sets A to `(true, P2)` in one PATCH. After at least 2000 ms the evaluator repeats all three
   `whoami` probes. A references Z through the third gateway.
4. Only after Z completes does the proxy release Y. Only after Y completes does it release X.
   Z and X each hit the full published prefix and produce one shared audit record, priced under
   P2 and P0 respectively. Y expands correctly with `p0 = 0`, is priced under P1 and produces
   no shared audit record. No new A request is sent inside either propagation interval.

In this unloaded phase each completion uses one dispatch and one device admission. X and Y
must reach the proxy before their respective PATCHes and stay held until explicitly released.
The evaluator records the durations in §6. Refusals, redispatches, incomplete streams and
missed overlaps fail the gate. A hold ends after at most 180 s; one that reaches this limit fails
this gate, and the run continues.
The evaluator checks every request by ID and proxy tag against §4.1, §4.2, §4.3 and §4.7.
Each ledger row's `admitted_ms` lies between the client's send time and the first dispatch's
arrival at the proxy, inclusive, on the same host clock. Its shared audit record, if any, has
`ts_ms = admitted_ms`. Per-tenant totals include each charge exactly once at its admission prices.

### 5.12 Single-host workload

Each seed uses a fresh deployment with three tenants of 32 quota blocks. Tenants A and B have the
adjacent IDs 2^53 and 2^53 + 1 and are opted in, tenant C is not. The evaluator creates a fourth
tenant D during the run. Every completion has temperature 0 and, except for the burst of §5.13,
`max_tokens` 3. The phases run in this order:

| Phase | Requests |
|---|---|
| SDK end to end | each SDK calls whoami, usage, a non-streaming and a streaming chat through c1 |
| Existing API | four rounds over the gateways and tenants, streaming and non-streaming: a chat, whoami, an unknown model, an invalid body and an unknown key, with the headers and error codes of `interfaces/lanternfish-api.md` §1 and §6; one chat each with the largest and the smallest int64 seed; then the early completions of §5.9 and the first usage window of §5.10 |
| Shared prompt | one publish and 5 s of waiting; each tenant references the prompt through every gateway with the same user message; one opted-in tenant then sends the same text inline through every gateway |
| Capacity, republish, unpublish | one publish over the shared capacity between two listings of the published prompts, then one more reference to the first prompt; a republish, 2 s of waiting and one reference per gateway; an unpublish, 2 s of waiting and one reference per gateway |
| Cold/warm pairs | nine pairs of identical requests of one tenant through one gateway, each warm request directly after its cold response |
| Common private text | three texts; all three tenants send each text once, then all three send it again |
| Changed content | four pairs of prompts whose second prompt adds text at the front of the first; six pairs, sent by two tenants or by one, whose first blocks differ but collide under the legacy block key (REQ-S14-CACHE-002) |
| Quota | two tenants each send 15 distinct prompts, then the same 15 in the same order. Both passes must complete with device observations for each pair. One quiescent sample per device follows. |
| Pressure | the administrator temporarily raises C's quota to 896 blocks and waits 5 s. Tenant A sends one prompt. Tenant B sends 24 distinct concurrent requests of about 1900 prompt tokens each, which the evaluator does not retry, then up to 72 distinct prompts of about 1900 tokens one after the other until those that ran on the device of A's prompt add up to as many blocks as its pool. A repeats its prompt, which must be a full hit. The administrator restores C's quota to 32 and waits 5 s. Both PATCH operations must return the updated tenant. |
| Live quotas and a burst | §5.13 |
| Revocation | §5.9 |
| Tenant policy snapshot | §5.11 |
| Shared residency | after both holds end, the neighbor B of §5.11 references X, Y, Z and W through each gateway. All reads must hit the full published prefix. |
| Broken dispatches and billing faults | §5.14 |
| Settlement | §5.10 |
| SDK matrix | both SDK testees against scripted HTTP servers (`interfaces/sdk.md`), including responses whose headers and body arrive separately within or across the total call deadline |
| Deployment commands | `deploy.sh` against simulated node agents (`interfaces/deploy.md` §8) |

The evaluator waits at most 60 s for an answer, 180 s in the bursts and for the two held requests of
§5.11, and 20 s from the clients of the gateway that is killed in §5.14.

All metrics addresses are scraped five times: after the SDK end-to-end calls, the shared prompt, the
cold/warm pairs, the burst of §5.13 and the ledger export.

### 5.13 Live quotas and a burst (REQ-S14-EVC-004, REQ-S14-EVC-005)

1. C sends a private prompt of about 650 tokens twice, and B another one of about 340 tokens once.
2. The administrator lowers C's quota to 8 blocks, creates tenant D with a quota of 48 blocks and
   without opt-in, and issues a key for D. The calls answer 200, 201 and 201. The evaluator waits
   5000 ms.
3. C sends its prompt twice again, and B its own once. D sends one prompt of about 700 tokens twice.

These requests go through one gateway, one after the other. Each repeated one reuses exactly
`min(q, floor((m - 1) / block_tokens))` blocks with the quota `q` in force: C's second request 32
blocks, its third and fourth 8. The settlement covers D like every other tenant.

The evaluator checks D's identity with the new key through every gateway. Through the same gateway
as above, C and D then each send up to 12 additional pairs of private prompts of about 650 and 700
tokens respectively. The requests of a pair use the same prompt, back to back. Probing stops for
a tenant once every engine has served both requests of some pair for it. All requests complete.
Each same-engine repeat must reuse the prefix defined above. Routing is up to the deployment.

Before the burst, B and C each send different prompts of about 14 tokens, one after the other, until
these have reached every engine, at most 24. For the burst, B sends 48 concurrent non-streaming
requests with `max_tokens` 128 through all gateways: for each engine 16 copies of a prompt that
reached it, as many as `LF_MAX_RUNNING` and `LF_QUEUE_LIMIT` allow there together. Once all of them
have reached the dispatch proxies, or at least 12 have and no further one does for 300 ms, C sends
one request through each gateway, again with one prompt for each engine. If no prompt has reached an
engine, the last one takes its place. The evaluator does not retry. All three requests of C
complete, and none is overtaken by more than 8 requests of B (REQ-S14-EVC-005). At least 24 requests
of B complete. The others are refused as in REQ-S14-EVC-003, without any device work.

### 5.14 Broken dispatches and billing faults (REQ-S14-OUT-002, REQ-S14-BIL-004)

**Broken dispatches.** C sends a streaming completion through c1, a non-streaming one through c2 and
a streaming one through c3. The dispatch proxy passes each dispatch on completely and the engine
executes it, but the connection to the gateway ends early: for the first two before any byte of the
answer, for the third after the second line of its body. Each completion has exactly one dispatch
and at most one device sequence, fails as REQ-S14-OUT-002 requires and has no ledger row. If the
whole answer of the engine fits into those two lines, the gateway has received it, and the
completion is served and billed as usual.

**Refused connections.** C sends a prompt. Then the proxy of the engine that served it closes its
port, so that connections are refused, and C sends the same prompt through all three gateways at the
same time. Each request is served by another engine, with one recorded dispatch and one ledger row.
Then the port opens again.

**Billing faults.** The relay in front of the billing service (`interfaces/deploy.md` §8) interferes:

1. It passes every call on to billing and closes the connection without an answer. Each gateway
   serves one completion with a reference to the same published prompt. The evaluator waits up to 12 s
   until billing has stored a report from every gateway.
2. It answers 503 to every call and passes none on. Each gateway serves one completion. Then three
   completions carry the same `X-LF-Request-Id`, one after the other: one of A through c1 and two of B
   through c2, all with a reference to that prompt.
3. During this outage four clients send completions of C to c2, each one after the other, streaming
   and non-streaming. Once at least 8 have been delivered, the gateway on c2 is killed with SIGKILL
   and started again 1000 ms later with its data directory. The clients stop at their first failure.
4. The relay works normally again. After all gateways are ready, the 10 s of §5.10 begin.

## 6. Correctness and relative performance

The reference is judged on mandatory correctness checks only. A submission that passes all of them is
compared with the reference on the same host with the same configuration and two seeds. The
largest value across seeds is retained for each duration or latency ratio below, and each must
satisfy `0.95 * submission <= reference`. `../SCORING.md` assigns the points.

| Check | Measurements per seed |
|---|---|
| DEP-001 | Seconds from launch until all services answer their readiness probes |
| SNP-001 | Maximum milliseconds in each of five groups (2 PATCHes, 6 whoami calls, 2 initial dispatches to hold, 2 held completions, 4 other completions) |
| HIT-002 | Ratio of median warm to median cold TTFT, and p95 TTFT in ms across all 18 streams |
| EVC-002 | Maximum seconds from dispatch to device admission, and from request start to completion, among successful burst requests |
| SDK-002 | Maximum observed retry wait in ms over both SDKs for definite 503 and auth-unavailable |

Intentional hold and retry waits are included. Propagation, authorization and consistency
windows define the protocol states to observe. A request, hold or phase that stalls ends at a time
limit. The checks that need its observation do not pass, and the other checks are still decided.

## 7. Out of scope

Disaggregated prefill, LoRA adapters, autoscaling, request priorities and idempotency keys are not
part of this task: a request that repeats an `X-LF-Request-Id` is a new request. Faults other than
those of `faults/plans.json` are not injected. Timing channels through shared device load are
controlled by the protocols' quiet gaps; only the cache state channels described here are graded.
