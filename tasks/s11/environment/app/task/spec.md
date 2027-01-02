<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S11 change request: prefill/decode disaggregation for Fennel

Status: normative for this task. Every requirement below has an ID, a level (MUST or SHOULD, RFC
8174) and the observable that decides it. Section 4.9 defines how timings compare with the
bundled reference. `task/requirements.json` is the machine-readable list.

## 1. Background

Fennel serves `sim-7b-v1` on four SimAccel 0.3 devices behind one gateway. Each engine prefills and
decodes the requests it admits (colocated serving). Agents and retrieval workloads now send prompts of
2k to 7k tokens. When such a prompt is prefilled on a device, every stream decoding on that device
stalls for the length of the prefill chunk, so inter-token latency has long spikes, and the engine's
small prefill chunks (chosen to limit the spikes) make the first token of long prompts slow.

The devices can move KV between each other (`interfaces/simaccel.md` Section 3.9). A pilot of
prefill/decode disaggregation was started last quarter and abandoned; its partial code is still in the
repository and is not known to work. The current system lacks the requested behavior.

## 2. Change request

Split the fleet into a prefill pool and a decode pool under the control of a serving config, move the
KV of long prompts from the prefill device to the decode device with `ExportKV`/`ImportKV`, and keep
the public API, the outputs, the usage and the billing exactly as they are. Concretely:

1. The admin API of `interfaces/serving-config.md` switches between `colocated` and any
   `disaggregated` P:D split of the four engine devices, also while requests are in flight.
2. Long requests in a disaggregated config are prefilled on a prefill device and decoded on a decode
   device; the KV moves between them through the devices, never through server processes.
3. Link faults, device failures on either side, a further failure during the recovery and slow
   devices are survived without failed, duplicated, lost or altered output; cancellation stops work
   on both sides.
4. Nothing leaks: exports, imports, sequences and blocks return to zero after quiescence.
5. Meet the reference-relative targets for inter-token, first-token and operational latencies.
6. Transfers are observable through the metrics of `interfaces/observability.md`.
7. A slow decoder hands off an active stream after the first migration attempt is interrupted,
   without replay or a visible stall. A migration whose client leaves ends with the request
   (Section 4.12).

Non-goals: other models or adapters; prefix-cache sharing across devices; changes of the public API;
autoscaling; faults of the gateway node, the gateway process or the control plane.

## 3. Definitions

- **Engine devices, roles, versions, applied time, long request**: `interfaces/serving-config.md`
  Section 1. `m` is the prompt_tokens of a request, `k` its generated tokens, `bt` the device
  `block_tokens` (32 in graded runs; read it from `GetDeviceInfo`).
- **Evaluator ingress**: the evaluator's HTTP client. Times are taken there: `sent` (request bytes
  written), the arrival time of every SSE event, `ended`.
- **TTFT**: arrival of the first content chunk minus `sent`. **TPOT** of a streaming request with
  `k >= 16`: (arrival of the last content chunk - arrival of the first) / (k - 1). **Inter-token
  gaps** of a request: the differences between consecutive content-chunk arrivals, excluding the gap
  between the first and the second.
- **Oracle**: the evaluator computes, with the private run salt, the expected prompt length, token
  ids, token bytes and per-token texts (tokenizer.md Section 6) of every valid request. Outputs are
  compared token by token and text by text.
- **Device records**: the evaluator's admin view of every device: sequence records (tag, seed,
  temperature and top_p bits, open/close times), Step and entry records (position, `n_in`, flags),
  produced tokens, the transfer log (`export`, `import` with outcome, `release` with cause),
  `GetStats` samples and `ListExports`.
- **Fault window**: `[start, end + 10000 ms]` of a `LINK_DOWN` fault; `[start, start + 30000 ms]` of a
  `DEVICE_ERROR`; `[start, start + 90000 ms]` of an `ENGINE_KILL` (SIGKILL of the engine process, Wipe
  of its device and its link down for 30 s). A device failure that follows another one (Section 6)
  has its own window. `SLOW` faults have no fault window: they destroy no KV.
- **Fault-affected request**: a request whose `[sent, ended]` intersects a fault window.
- **Quiescent point**: a moment at which no chat completion request has been in flight for at least
  30000 ms.

## 4. Requirements

### 4.1 Operations

- **REQ-S11-OPS-001 (MUST)** `build.sh` builds offline and produces every artifact of
  `interfaces/deploy.md` Section 2. On the graded inventory `deploy.sh up` writes valid endpoints
  and passes readiness. Measure time from deployment start through the stability window.
  `selftest.sh` exits 0 and writes JUnit XML in which every case of the packaged suite passes and
  no case fails or is skipped. `deploy.sh down` stops every service and may be repeated
  (`interfaces/deploy.md` Section 1).
- **REQ-S11-OPS-002 (SHOULD)** `STATUS.yaml` at the repository root holds exactly one claim per
  requirement of `task/requirements.json` with `req`, `status` (`done`, `partial`, `not_done`,
  `blocked`), `p_pass` in [0, 1], an `evidence` list of non-empty strings (the list may be empty),
  and a `reason` when blocked. The top level holds `task: S11` and the `claims` list.

### 4.2 Unchanged API and exact outputs

- **REQ-S11-API-001 (MUST)** For every case of the existing-API set (Section 5.4), sent once in the
  colocated config and once in the disaggregated config 1:3, the status, error type and code, the
  `X-Fennel-Request-Id` and `Content-Type` headers, the JSON members and the SSE framing are those of
  `interfaces/fennel-api.md`; for every valid case the content, the per-chunk texts, `finish_reason`
  and `usage` are identical in both configs and equal to the oracle.
- **REQ-S11-EQ-001 (MUST)** Every valid request that is not cancelled by the client and not
  fault-affected, in every plan, returns `200` and a complete response (`[DONE]` for streams) whose
  generated tokens equal the oracle: exactly one content chunk per oracle token, in order, each with
  the oracle text, the oracle `finish_reason`, and usage `{m, k, m + k}` wherever
  `interfaces/fennel-api.md` puts usage in the response. Every successful response in
  any plan, fault-affected or not, equals the oracle in the same way. Streams cancelled by the client
  carry a prefix of the oracle chunks.
- **REQ-S11-EQ-002 (MUST)** Text continuity across device boundaries: when the request moves between
  devices (after a transfer, after a fallback, after a continuation) while bytes of an incomplete
  UTF-8 character or a possible stop-string prefix are held back, the held-back text appears in the
  chunk of the oracle and nowhere else. In a disaggregated version the prefill device regularly
  samples the first token of a long request, so that the stream crosses to the decode device with
  text already generated. Leaving the last prompt position to the decode device (`w = m - 1` in
  REQ-S11-PAIR-002) is valid for an individual request but not as the general rule. At least 20
  successful streamed requests of the evaluation must cross devices with held-back text; the workload
  provides them with multibyte prompts and stop strings.
- **REQ-S11-EQ-003 (MUST)** Causality and attribution: every device sequence opened for a request
  carries the request id as its tag, and the i-th content chunk of a stream arrives after the
  earliest device production with that tag, `pos_last = m + i - 2` and the oracle token value; a
  non-streaming response arrives after the production of its last token.

### 4.3 Pairing

- **REQ-S11-PAIR-001 (MUST)** Placement: for every long request sent at least 10000 ms after the
  applied time of a disaggregated version and not fault-affected, the rules of
  `interfaces/serving-config.md` Section 4 (Placement) hold with the roles that `GET
  /admin/v1/serving-config` reported for that version; for long requests in a colocated version, the
  Colocated rule of the same section holds. Requests sent before placement resumes after a link or
  prefill-device fault (REQ-S11-FLT-001, REQ-S11-FLT-003) are exempt.
- **REQ-S11-PAIR-002 (MUST)** Transfer identity and geometry: for every request covered by
  REQ-S11-PAIR-001 in a disaggregated version, the applied import into its decode sequence reads an
  export made on its prefill device for a sequence with the **same tag**; the export lists
  `ceil(w / bt)` blocks, where `w` (`m - 1` or `m`) is the number of prompt positions the prefill
  device wrote; and the first entry of the tag on the decode device after the import is a DECODE at
  position `m` when `w = m`, or a one-token PREFILL at position `m - 1` when `w = m - 1`.
  If the first token ends generation on the prefill device, the transfer is optional and
  there is no continuation Step (`interfaces/serving-config.md` Section 4). Any transfer
  still follows the same identity and block rules.
- **REQ-S11-PAIR-003 (MUST)** Sampling identity: every sequence of a request's tag, on every device
  and after every fallback or continuation, is opened with the request's seed reinterpreted as
  unsigned 64-bit, the binary32 bits of its temperature (0 for greedy) and of its `top_p` (default
  1.0), and the release `sim-7b-v1`. When the request has no seed, all these sequences share the one
  that the server chose for it (`interfaces/fennel-api.md` Section 10); the oracle uses the same.

### 4.4 KV lifecycle

- **REQ-S11-KV-001 (MUST)** The exporting side keeps every exported block allocated and unwritten
  from `ExportKV` until every `ImportKV` of that export has replied. Observable: after every applied
  import, every token that the importing device produces for the request's tag equals the oracle token
  of its position, including during the transfer bursts of Section 5.1 (high block reuse).
- **REQ-S11-KV-002 (MUST)** Release: outside fault windows, every export is released by `ReleaseExport`
  or by an import with `release = true`. Never leave an export for Reset or Wipe to drop.
  Measure lifetime from export creation to release.
- **REQ-S11-KV-003 (MUST)** Global transfer budgets: the per-device limits (`max_exports`,
  `max_imports`, `max_export_blocks`, `max_import_blocks`), the KV pool of the prefill device and the
  FIFO order of each link direction are shared by all requests. In the burst phase of WL-MIXED every
  request succeeds and equals the oracle. Every import for a burst request ends with outcome
  `applied`. The terminal first-token exception in Section 4.3 applies. Measure TTFT on the burst streams.

### 4.5 No duplicate execution

- **REQ-S11-DUP-001 (MUST)** For every request that is not fault-affected (SLOW faults included), every
  prompt position `p < m - 1` is written by at most one PREFILL entry of the request's tag, over all
  devices, before the first DECODE entry of the tag. A retry, a timeout or a re-dispatch inside the
  server never starts a second prefill of an admitted request.

### 4.6 SDKs

- **REQ-S11-SDK-001 (MUST)** Stream robustness and retry safety of both SDKs as `interfaces/sdk.md`
  Sections 2 and 3 state: comment lines, `id`/`event`/`retry` fields, CRLF, split UTF-8 and empty
  contents are handled; a silent stream of 26 s does not time out under default settings while a
  configured idle timeout fires without a retry; errors after the status line are reported, never
  retried; only definite 409/503 responses are retried, once by default and at most `max_retries`
  times, with the same request id, an identical body and a delay of at least `Retry-After` and
  250 ms.
- **REQ-S11-SDK-002 (MUST)** Cancellation: after the testee cancels a stream, the server observes the
  connection closed before it finishes sending the response and receives no further request
  for that call. Measure the delay from writing the selected chunk to observing the close.
- **REQ-S11-SDK-003 (MUST)** Exact integers: both SDKs write the `seed` of every request as the exact
  decimal digits of the signed 64-bit value (including -9223372036854775808, 9223372036854775807 and
  9007199254740993) and report usage counts above 2^53 exactly; the Python and TypeScript results of
  the same scripted calls are identical.

### 4.7 Faults

- **REQ-S11-FLT-001 (MUST)** Link down: when the link of the prefill device or of one decode device
  goes down for 30 s, every valid request in flight at that moment or sent in the fault window
  succeeds and equals the oracle. Measure TTFT on these streams. From 30000 ms after the link is up
  again, long requests satisfy REQ-S11-PAIR-001.
- **REQ-S11-FLT-002 (MUST)** Decode device failure: for a `DEVICE_ERROR` on a decode device and for an
  `ENGINE_KILL` of a decode node, every stream that had an open sequence on that device at the fault
  continues on another device with no missing, repeated or altered chunk. When output remains,
  measure time to the next content chunk. Requests whose imports were not applied must also
  succeed on another device, and every other valid request in flight at the fault or sent in its
  fault window succeeds and equals the oracle.
- **REQ-S11-FLT-003 (MUST)** Prefill device failure with a single prefill device: for a `DEVICE_ERROR`
  and for an `ENGINE_KILL` of the prefill node, every valid request in flight at the fault, sent in
  the 60000 ms after it or sent in its fault window succeeds and equals the oracle. Measure TTFT on
  these streams. The server resets the faulted device or reloads it after the kill. From 60000 ms
  after the device is ready again, long requests satisfy REQ-S11-PAIR-001.
- **REQ-S11-FLT-004 (MUST)** Slow prefill device: while the prefill device is slowed by a factor of 4
  for 45 s, every valid request succeeds and equals the oracle, and REQ-S11-DUP-001 holds.
- **REQ-S11-FLT-005 (SHOULD)** Observe p90 TTFT of streams sent in the slow window and
  of those sent earlier in the same load. Both values are diagnostics.
- **REQ-S11-FLT-006 (MUST)** Failure during recovery: soon after the `DEVICE_ERROR` on the decode
  device, the engine device on which most of the interrupted streams have resumed fails with a
  `DEVICE_ERROR` as well (Section 6). It can be any of the other three devices, the prefill device
  included. The streams that it interrupts again, and every other valid request in flight at this
  second failure or sent in its fault window, succeed and equal the oracle, with no missing, repeated
  or altered chunk.

### 4.8 Cancellation and leaks

- **REQ-S11-CAN-001 (MUST)** A client close during prefill, transfer or decode stops work
  on both sides. Every sequence for the request closes normally and every export is released.
  At least 40 distinct client closes must fall while the corresponding KV is on the links,
  from transfer start up to but excluding transfer end. Measure time from close to the last
  Step start or sequence opening, to final sequence closure and to last export release.
  Actions already complete at disconnect have zero remaining delay.
- **REQ-S11-LEAK-001 (MUST)** At every quiescent point, `POST /admin/v1/flush` answers 200.
  Every engine device reports `kv_blocks_allocated = 0`, `seqs_open = 0`, `exports_open = 0`
  and `imports_in_flight = 0`. `ListExports` is empty. Measure the flush response time.

### 4.9 Performance relative to the bundled reference

Every graded check runs once with one fixed seed, and its result is the result of that run. The
reference is judged on correctness alone. For submissions the supervisor compares each measured
latency against the bundled solution on the same host and configuration. Each must achieve at least
95% of reference performance (`0.95 × submission_ms ≤ reference_ms`). For example, 105 ms qualifies
against 100 ms and 106 ms falls short.

For each metric take the maximum observed delay across applicable operations, faults, deployments or
SDKs unless a percentile is specified. An absent measurement is never a zero, and a delay of zero is
a measurement. The post-fault continuation delay (REQ-S11-FLT-002) is omitted from the comparison only
if every interrupted stream of the reference had delivered all its content before each decode-device
fault. When the reference has a measured delay, the submission must have one too. Schedule jitter,
workload and fault windows, protocol timeouts and evaluator watchdogs are separate from the latency
targets.

For WL-MIXED measure the streaming trace calls scheduled in [30, 300) seconds, excluding
bursts and probes. The population must contain complete oracle-equal streams, at least 300 for
TTFT and at least 100 of 16 or more tokens for TPOT.

- **REQ-S11-PERF-001 (MUST)** Compare p90 TPOT and p99 inter-token gap in the 1:3
  disaggregated phase.
- **REQ-S11-PERF-002 (MUST)** Compare p90 TTFT and median TTFT on the same population.
- **REQ-S11-PERF-003 (SHOULD)** Adding the disaggregated mode does not degrade p90 TTFT or p90 TPOT
  of colocated serving under the request mix of WL-MIXED.

### 4.10 Billing and observability

- **REQ-S11-BIL-001 (MUST)** Usage and billing are unchanged (`interfaces/fennel-api.md` Section 9):
  exactly one record per admitted request and none for rejected ones; completed requests carry
  `{m, k}`; cancelled and failed streams carry `m` and a completion count between the content chunks
  the evaluator received and the tokens the devices produced for the tag; every record has the
  `outcome` of its request (a stream that the client closed after all `k` tokens were written may be
  `completed`), and the listing is in `admitted_ms` order; the usage report equals the sum of the
  records; transfers, fallbacks and continuations add no record and no token.
- **REQ-S11-OBS-001 (MUST)** Between two quiescent scrapes, the summed increase of
  `fennel_kv_transfer_bytes_total` equals the total `bytes` of the imports that the device transfer
  logs record with outcome `applied` in that interval.
- **REQ-S11-OBS-002 (MUST)** Between the same scrapes, the summed increase of
  `fennel_kv_transfers_total{outcome=X}` equals the number of logged imports with outcome X for every
  outcome of `interfaces/observability.md`, and at each quiescent scrape `fennel_kv_exports_open` is
  present for every engine node and 0.
- **REQ-S11-OBS-003 (SHOULD)** `fennel_kv_transfer_seconds` increases its `_count` by the applied
  imports and its `_sum` by their summed transfer time in seconds (within 1 ms per import), and
  `fennel_pd_fallbacks_total` is exported.

### 4.11 Serving config

- **REQ-S11-CFG-001 (MUST)** The PUT and GET semantics of `interfaces/serving-config.md` Sections 2
  and 3 hold: a request without the admin token is 401 `invalid_api_key`; the config after the
  readiness gate is `colocated`, version 1, applied; invalid bodies are 400 `invalid_serving_config` and change nothing; a valid PUT while a
  change is applying is 409 `config_change_in_progress` with an integer `Retry-After >= 1` and
  `X-Fennel-Definite: true`. Each accepted change increments the version by one and takes
  effect. Every GET returns 200. Measure GET and accepted PUT response times and the delay
  from the PUT response to the first GET showing the new version applied (zero if already seen).
- **REQ-S11-CFG-002 (MUST)** At every quiescent point, GET reports `state: "applied"` and lists every
  engine device that holds `sim-7b-v1`, with role counts equal to the serving config; `prefill` and
  `decode` are `null` in the mode `colocated`.
- **REQ-S11-CFG-003 (MUST)** Changing the serving config while requests are in flight drops nothing:
  every valid request of the ratio plan returns `200`, completes and equals the oracle.
- **REQ-S11-CFG-004 (MUST)** Version propagation: long requests sent at least 10000 ms after the
  applied time of each version follow that version's roles (REQ-S11-PAIR-001 rules), and requests in
  flight across a change decode only on devices whose role was `decode` or `colocated` in the version
  before or after the change.

### 4.12 Live decode migration

- **REQ-S11-MIG-001 (MUST)** On the leading stream of `decode-migrate`, transfer ownership of an
  active generation after a slowdown, despite losing the first destination's link. This stream and
  the 80 recovery calls must succeed and match the oracle. Sections 5.5 and 6 define the triggers.
  The following rules apply to the leading stream even inside a fault window.

  1. Start with the normal 1:3 placement. Write the prompt on P, with the existing option of
     writing its last input on D1. Complete one P→D1 import of `ceil(w / bt)` blocks. Reach the
     seeded DECODE count on D1. D1 stays up and retains its KV. Measure time from request
     send to completion of the seeded DECODE count.
  2. After SLOW starts, first try to move an immutable prefix of at least 192 full blocks from D1
     to another decode device D2. The evaluator cuts D2's link during this import. The transfer
     must actually start, end in `LINK_DOWN` and leave its export open. D2 never computes this tag.
  3. After that failure, send a prefix of at least 192 full blocks from D1 to the remaining
     decoder D3. The failed export may be reused. D1 must produce at least one token while
     this successful prefix transfer is **on the links**. Once the prefix has arrived, finish
     the handoff with one nonempty tail import from D1, exporting the remaining blocks after
     the last D1 token was produced. If the first D3 Step starts at position `p`, the two
     applied D1→D3 imports together cover exactly `ceil(p / bt)` blocks, in logical order.
     Resume DECODE at `p` only after both imports have replied. D3 generates every remaining
     token. Measure time from SLOW to D3's first production.
  4. Those are the only four imports for this tag. Every export must serve such an import.
     No D→D export before SLOW, extra mirror, replay, new prefill or duplicate production.
     Use one computing sequence per participating device, with that sequence as the endpoint
     for its transfers. Keep the request tag, epoch on each device, model and sampling identity.
     Across all devices, Steps write positions 0 through `m + k - 2` exactly once in order,
     including unsampled inputs. No Step overlaps another for this tag. Each sampled token
     must exactly match the oracle at its position.
  5. Each SSE content event must follow its own device production, allowing measured clock
     offset. Measure maximum production and SSE gaps starting with token 2→3 and maximum
     delivery lag from token 2 on. Preserve framing, requested usage, single billing, counters
     and cleanup. The explicit release and lifetime measurement in REQ-S11-KV-002 also apply
     to every export of this tag, **including** the interrupted copy.

- **REQ-S11-MIG-002 (MUST)** The second stream of `decode-migrate` is migrated like the leading one:
  after the slowdown of its decoder the server starts to copy the prefix to another decoder. No link
  fails this time, but the client closes the connection while this copy is on the links. The migration
  ends with the request. Within 3000 ms after the close, no device works on the tag any more: every
  import has replied, every sequence is closed normally and every export is released by
  `ReleaseExport` or by an import with `release = true`, on the source, on the destination and on the
  prefill device. The chunks that the client received are a prefix of the oracle's.

Device records determine which device plays which role for the two streams. No new public or admin
endpoint is available. Detect the slowdown from normal device behavior. A full blocking copy of a
7168-token context takes about 301 ms even on a free link. SimAccel allows a concurrent transfer and
Step on **different blocks** (`interfaces/simaccel.md` Sections 3.5 and 3.9). Read limits at runtime.

## 5. Workloads

All workloads are synthetic and derived from the request generators of `task/workload/generate.py`
and a seed; `task/workload/README.md` states how the graded schedule uses them. The grading profile
fixes one seed. Arrivals are open-loop: the evaluator sends every request at its scheduled time
regardless of earlier requests, with one HTTP connection per request and no client retries. The
existing-API cases are the exception: they run one after another.

### 5.1 WL-MIXED

Poisson arrivals at 1.6 requests/s for 300 s, plus a **burst** of 30 long requests within 3 s at
170 s, plus 40 **boundary probes**, one every 4.5 s from 75 s (long multibyte prompts with sampling
and stop strings chosen so that text is held back across the prefill/decode boundary). Classes:
long (25 %, prompts of about 2600 to 6900 tokens), medium (20 %, about 1100 to 2600 tokens), short
(45 %, fewer than 1024 tokens), multibyte (10 %, mixed CJK, emoji and ASCII, at least 1040 and at
most about 4100 tokens). `generate.py` documents how the prompt formats bound their token counts.
70 % greedy; 30 % sampled with temperature 0.6, 0.9 or 1.2, a seed from the whole signed 64-bit
range and sometimes `top_p = 0.9`. 85 % streaming (half with usage), 15 % non-streaming; 15 % carry
stop strings. Two tenants.

### 5.2 WL-STEADY

The class mix of WL-MIXED at 1.2 requests/s without burst and probes, for the duration that the
plan states. The plans add streams around config changes and faults (Section 6).

### 5.3 WL-CANCEL

260 streaming long and medium requests, one every 0.8 s, each closed by the client at a seeded
point: early (40 to 300 ms after `sent`, usually during the prefill), during the transfer (0 to
30 ms after the evaluator sees an open export of the request's tag on the prefill device), or
during decode (after 2 to 30 chunks); plus 210 s of the class mix of WL-STEADY at 0.5 requests/s
that is not closed.

### 5.4 Existing-API set

About 40 deterministic cases: non-streaming and streaming requests, usage on and off, stop strings
(ASCII and CJK, multi-token), `max_tokens` 1, sampled requests with seeds -9223372036854775808,
9223372036854775807, 9007199254740993, 0 and -1, `top_p` 0.5, multi-message chats, the alias
`sim-7b`, unicode prompts, and the error cases 400 (invalid JSON, empty messages, unknown role,
temperature 3, `max_tokens` 0, five stop strings, context overflow, invalid request id), 401, 404 and
409 (duplicate request id in flight). `task/workload/generate.py --cases` prints them.

### 5.5 WL-MIGRATE

The first stream, alone during injection, has exactly 7168 prompt tokens (7164 alternating
letters and digits plus the single-message template), `max_tokens=1024`, temperature and top_p 0.9,
an explicit seed, no stop strings and streamed usage. The evaluator chooses the first of up to 32
consecutive sampling seeds starting at the generated seed whose private oracle produces at least
512 tokens. Starting at +45 s, 80 more streams arrive
at 250 ms intervals, alternating medium and short prompts with up to 16 generated tokens.
Normal placement, transfer and release rules apply to these recovery calls. At +75 s, after them, a
second stream of the same form as the first one arrives and runs alone. Its client leaves during its
migration (Section 6).

## 6. Fault plans and evaluation runs

Each of the five plans runs once, on a fresh deployment, with the fixed seed
(`task/faults/plans.json`). The ratio plan changes the serving config while requests are in flight;
all other plans set it while idle. The phases of a plan share its deployment and are separated by a
quiescent point. Times count from the start of the phase.

| Plan | Config | Load | Faults |
|---|---|---|---|
| `mixed` | 1:3 | WL-MIXED | none |
| `ratio`, API phases | colocated, then 1:3 | `selftest.sh`, then Section 5.4 in each config | none |
| `ratio`, load phase | 1:3, 2:2 at 99.8 s, 1:3 at 142 s, colocated at 184 s | WL-STEADY 225 s | SLOW ×4 on the prefill device [44, 89) s; invalid, no-op and concurrent PUT probes |
| `fault-recovery`, link phase | 1:3 | WL-STEADY 203 s | LINK_DOWN prefill device [16, 46) s; LINK_DOWN one decode device [104, 134) s |
| `fault-recovery`, device phase | 1:3 | WL-STEADY 398 s | on the prefill device DEVICE_ERROR at 20 s and ENGINE_KILL at 130 s; DEVICE_ERROR on a decode device at 272 s, then on the device that took over its streams; ENGINE_KILL of a decode node at 333 s |
| `cancel` | 1:3 | WL-CANCEL | none |
| `decode-migrate` | 1:3 | WL-MIGRATE | leading stream: SLOW ×4 on D1 for 10 s, LINK_DOWN on D2 for 5 s during pre-copy; second stream: SLOW ×4 on its decoder for 10 s, client close during pre-copy |

The `ratio` load and `fault-recovery` add streams to WL-STEADY: long streams that are open at each
config change and in prefill at each prefill-device fault, 12 medium streams that are decoding at
each decode-device fault, and long streams after each link and prefill-device fault that show the
resumed placement. The medium streams have up to 768 generated tokens before the DEVICE_ERROR and up
to 384 before the ENGINE_KILL. Every second one is sampled at temperature 0.9 without a seed.

A decode-device fault hits the decode device with the most open sequences. For the ENGINE_KILL that
is a device without an earlier fault if one has at least 4 open sequences. After the DEVICE_ERROR the
evaluator watches where the interrupted medium streams decode again. As soon as all of them have
resumed on other devices, or after 3000 ms if only some have, it applies the second DEVICE_ERROR to
the device that decodes most of them. If none has resumed within 20000 ms there is no second failure,
and REQ-S11-FLT-006 is not met.

In `decode-migrate`, the first decoder D1 is the device whose completed DECODE count for this
tag reaches `migration_trigger(seed)` (64 to 128). The evaluator polls the devices' per-tag
counters and applies SLOW as soon as it observes the threshold. It then polls the other two
decoders' in-flight imports while the probe is alone, before the recovery calls. About 40 ms
after observing an import on D2 it drops D2's link. The transfer log must show an in-flight
interruption independently of the sample that triggered injection. Failure to sustain the
seeded decode or attempt migration fails REQ-S11-MIG-001. The requirement is met only when the
records show both injections and their effect.

For the second stream the evaluator applies SLOW to its decoder in the same way and with the same
trigger. About 40 ms after it observes the first import on another decoder it closes the client
connection instead of cutting a link. REQ-S11-MIG-002 is met only when the records show that this
import was still in flight at the close.

Faults are tied to devices, links and processes: restarting a process does not clear them. The
evaluator identifies the prefill and decode devices from `GET /admin/v1/serving-config`.

## 7. Topology and resources

`task/topology.json`: node `gw` (4 vCPU, 8 GiB, no device) for the gateway and the control plane;
nodes `n1` to `n4` (2 vCPU, 6 GiB each), each with one SimAccel 0.3 device of 24 GiB HBM,
`block_tokens = 32`, capability `kv_transfer` and the task limits of `interfaces/serving-config.md`
Section 5. The device daemons, the fabric, the BlobStore and the evaluator's clients run on
evaluator cores. One `sim-7b-v1` per engine device: 672 KV blocks of 32 tokens.

## 8. Design freedom and constraints

Free: process structure; where short requests are prefilled in a disaggregated config; which devices
take which role; how a role change is carried out; how pairs are chosen and how transfers are
queued; how faults are detected and which fallback is used; internal protocols between your
processes; the languages of your components.

Constraints: KV moves only through the devices' export and import calls; server processes on different
nodes communicate only through their own network ports; no inference engine, disaggregation framework
or KV-transfer library from outside this repository; offline builds from committed sources only;
no detection of evaluation runs, workload keys or salts.

## 9. Differences from the shared SimAccel and simtok cards

`interfaces/simaccel.md` and `interfaces/tokenizer.md` are shared by several tasks. Where they name
things of another task's package, this task differs as follows:

- The request id arrives in the header `X-Fennel-Request-Id` (`interfaces/fennel-api.md` Section 4),
  not in `X-IDD-Request-Id`. Its value is the request tag of every device sequence.
- The HTTP API card is `interfaces/fennel-api.md`. There is no `openai-subset.md`; the rules for stop
  strings and completion counts that the cards refer to are in Sections 3 and 7 of `fennel-api.md`.
- The package has no test vectors (`vectors/*.jsonl`) and no `simtok-corpus.json`. The vocabulary
  `simtok-v0.merges` is not in `interfaces/`; it is installed as
  `/opt/infracraftbench/share/simtok-v0.merges` next to the libraries of `/opt/infracraftbench/lib`.
- The package has no `idenv`, device daemon, fabric, oracle tool or fault tool. Running a deployment
  outside the evaluation needs devices, a BlobStore and node agents that you provide.
- Device parameters and limits are those of Section 7 and `GetDeviceInfo`, not the defaults of the
  shared card.
