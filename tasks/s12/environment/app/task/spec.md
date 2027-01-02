<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S12 change request: Juniper hot-loads hundreds of LoRA adapters

## 1. Assignment

Juniper serves the base model `sim-7b-v1` with LoRA adapters on SimAccel devices. Today it serves
four adapters of one tenant: every engine loads the same static set at start-up, the router routes
by model only, the Python registry keeps adapter versions as weight directories on the node data
volumes, and the Python and Java SDKs know nothing of versions. Product now onboards twelve tenants
with 240 adapters, while each device has only 8 adapter slots. This change request makes the
platform load and unload adapters on demand, introduces immutable versions with a movable `latest`
alias, routes by adapter affinity, protects adapters that are in use or pinned, and reports usage
per adapter version. The legacy code in `juniper/` is the starting point and the source of truth
for present behaviour; it is intentionally incomplete for this request.

The normative interfaces are `interfaces/juniper.md` (public API, catalog, usage, weight cache,
metrics), `interfaces/sdk.md`, `interfaces/deploy.md` and the SimAccel cards (`simaccel.md`,
interface 0.3, with `simaccel.h`, `simaccel.proto`, `tokenizer.md`). All functional gates apply to
the graded trial. Performance is measured separately on the same machine and configuration as the
reference. A submission must reach 95% of reference performance on each scored metric. See
`SCORING.md` for the direction of comparison and the handling of missing observations.

## 2. Graded topology

Five nodes of 2 vCPU and 6 GiB each, with an 8 GiB data volume: `ctl` (no device) and `d1` .. `d4`
(one SimAccel 0.3 device each: 24 GiB HBM, 8 adapter slots, `sim-7b-v1` loaded by your engine).
The 4 x 8 = 32 slots are far fewer than the 240 adapters. A `LoadLoRA` takes 64 ms of device time
(more while its weight check is slow), during which every Step of that device is refused
(`simaccel.md` 3.5, 3.7); each distinct adapter in a Step adds `c5` = 0.5 ms (`simaccel.md` 4).
The BlobStore serves 100 MB/s per connection and 800 MB/s in total; adapter files are 16 MiB.
SimAccel daemons, admin sockets, the BlobStore, the fault controller, client capture and the oracle
run on evaluator cores outside the node limits. `task/topology.json` is an example inventory.

## 3. Trial, clocks and measurement conventions

Grading runs one trial: the plan `juniper-v2` of `task/workload/generate.py` for the fixed seed
529177. For development, `generate.py` accepts any seed, including 11, 23 and 37. The trial must
pass every gate check. The plan has these phases (elapsed milliseconds from the trial start). The
schedule is open loop except for the two causal barriers in EVI-004. The times in that case are the
earliest scheduled sends.

| Phase | Window | Content |
|---|---|---|
| existing-api | [0, 60000) | v1 regression cases (base model, acme legacy adapters, unicode, int64 seeds, 400/401/404) |
| catalog | [60000, 120000) | publication of 240 adapters (some with two versions), `latest` moves, grammar and isolation probes |
| zipf | [120000, 420000) | 12 requests/s; 90% name one of 120 hot adapters drawn Zipf(1.1), 10% base model; 85% streaming; same-key retries and abandoned streams; 10% through the SDK load adapters |
| alias-churn | [420000, 540000) | 16 adapters get version 3; `latest` moves every 10 s (including a stale compare-and-set and a two-way race); streams and probes |
| deletion | [540000, 600000) | 8 version deletions with explicit-version streams in flight; refused deletes, reuse and conflicting publishes; then 12 new versions, each deleted 10 to 1000 ms after the first request for it |
| storm | [600000, 660000) | 32 long streams on 8 hot adapters, then 64 never-used adapters requested within 2000 ms from 620000 |
| slot-pressure | [660000, 700000) | 96 long streams over 48 never-used adapters, each with 90 s from first send to the end of the response |
| preemption | [700000, 750000) | 32 v1 streams, four pins, 32 promotions and four urgent v2 calls on a full fleet |
| pins | [750000, 810000) | 4 pins (two tenants), a refused third pin, probes of pinned versions, background traffic |
| slow | [810000, 900000) | SLOW(4) on one device during [815000, 875000), background traffic |
| corrupt | [900000, 960000) | one cached, unloaded adapter file corrupted at 905000, then requested; during [917500, 946000) the BlobStore disturbs the first transfer of 8 new releases while 12 others are requested cold |
| reset | [960000, 1020000) | 24 long streams; evaluator Reset of the busiest device at 970000 |
| engine-kill | [1020000, 1080000) | 24 long streams, `latest` of their adapters moved at 1029500; SIGKILL of the busiest engine at 1030000 |
| wipe | [1080000, 1200000) | 16 long streams, cold requests at 1083900, the busiest node down at 1084000 (device wiped), up at 1104000; 4 version deletions while it is down |
| service-kill | [1200000, 1260000) | SIGKILL of each `ctl` service at 1210000, 1225000, 1240000; 4 streams in flight at every kill, sent again with the same key 9 s after it |
| quiesce | [1260000, 1320000) | usage queries, quiescent metrics scrapes, 20 probe requests, SDK usage queries |

Conventions used by every requirement:

* **First send**: the time the evaluator's client wrote the first byte of the first HTTP request of a
  logical call. **Response headers**: the time the status line was received. **Acknowledgement** of
  an admin operation: the time its complete `2xx` response was received.
* **TTFT**: time of the first content event (or of the complete body, non-streaming) minus first
  send. **Inter-token gap**: difference of the receive times of consecutive content events of one
  stream. Percentiles are nearest-rank over all samples of the stated population.
* **Device facts** come from the evaluator's SimAccel logs on the same monotonic clock as HTTP
  receipt. The uncertainty of the mapping to wall time is a diagnostic. It cannot excuse an event
  arriving before the device produced its token. The evaluator collects token records (tag,
  sequence, epoch, position, token, production time, model and adapter release),
  sequence open/close records, Step records, `loads.log` and admin counters. A release is **loaded
  on a device** from its `load_end` until its `unload` or the device's `wipe`. A request is **served
  on** the devices that produced tokens under its tag. A **healthy** device is one with no active
  fault and not within 15 s after a Reset, Wipe or engine restart of its node.
* **Slot-warm / cold** classify an adapter request by its release at first send: loaded on some device,
  or on none.
* A **fault window** is [fault start - 1 s, fault end + 15 s]. Requests sent in one are left out of
  latency statistics unless a requirement measures the fault itself. A request is **outside every fault
  window** when its whole duration is.
* The **busiest** device is the one with the most open request sequences shortly before the fault; ties
  go to the lowest node name.
* A **live version** is one whose publish was acknowledged before the first send of the request and whose
  deletion, if any, was sent after the request had finished.

## 4. Requirements

### 4.1 Adapter names

**REQ-S12-NAM-001 (MUST)**: Adapter references follow exactly the grammar `<name>`,
`<name>@latest` or `<name>@<version>` of `interfaces/juniper.md` section 2; any other reference is
answered `400 invalid_adapter_ref` without device work and without normalization, and valid boundary
names (1 byte, digits only, inner double hyphen, 48 bytes) are served with their registered release.

### 4.2 Versions and binding

**REQ-S12-VER-001 (MUST)**: Versions are immutable: publishing an existing version with a different
artifact is `409 version_conflict`, an identical publish is idempotent (200), a deleted version number
is never reused (`409 adapter_version_deleted`), and a version is always served with the artifact first
published for it.

**REQ-S12-VER-002 (MUST)**: Each request is resolved to exactly one adapter version at admission;
every device token of the request carries that version's release, its output matches the oracle of
that release, and the response reports that version and release (headers and body, and the SDK
result), also when the alias moves, or the request is re-dispatched or recomputed, while it runs.

### 4.3 The `latest` alias

**REQ-S12-VER-003 (MUST)**: Alias resolution is linearizable: the version reported for an `@latest`
or bare reference was the alias target at some instant between the first byte of the request and its
response headers. A move sent at `s` and acknowledged at `a` takes effect at some unknown instant in
`[s, a]`; the state after move k is therefore possible during `[s_k, a_{k+1}]`.

**REQ-S12-ALI-001 (MUST)**: A move acknowledged before a new alias request starts must be visible
to that request until another move can take effect. For requests concurrent with a move use the
linearizability rule in VER-003.

**REQ-S12-ALI-002 (MUST)**: Alias moves are compare-and-set: a stale `expected_version` is
`409 version_conflict` and changes nothing, of two concurrent moves with the same `expected_version`
exactly one succeeds, a missing target is `404 adapter_version_not_found` and a deleted target
`409 adapter_version_deleted`. Publishing a version never moves `latest` (except the first version
of an adapter).

### 4.4 Deletion

**REQ-S12-DEL-001 (MUST)**: After a delete acknowledgement, explicit requests for that version get
`409 adapter_version_deleted`. Only work already in flight may drain, either normally with oracle
output or with the in-stream error `adapter_version_deleted`. Unload the release everywhere and
never load it again. For the 8 deletions with streams in flight the evaluator measures the time from
sending the delete to the last of its acknowledgement, the last unload, the last in-flight token and
the completion of the last stream, and compares the maximum.

**REQ-S12-DEL-002 (MUST)**: Deleting the current target of `latest` is refused with
`409 alias_target` and changes nothing; deleting an unknown version is `404 adapter_version_not_found`;
repeating a successful delete returns 200.

**REQ-S12-DEL-003 (MUST)**: Weight directories of a deleted version are removed from every node data
volume within 120 s of the delete acknowledgement, and from a node that was down at that time within
120 s of its return.

**REQ-S12-DEL-004 (MUST)**: The acknowledgement of a deletion is a fence. No device starts a load of the
version after it, whatever was queued, downloading or about to load when the delete arrived. A request
that races with the delete either succeeds, is answered `409 adapter_version_deleted`, or ends with that
in-stream error after a prefix of the oracle output. A node that is down does not hold up a delete: it is
acknowledged within 10000 ms, and the node does not load the version when it returns.

### 4.5 On-demand loading

**REQ-S12-LOD-001 (MUST)**: Serve the published catalog on demand. Every storm cold request must
succeed with oracle-correct output. In the Zipf phase, requests that the client does not abandon must
succeed: every one for the base model and at least 95% of those for an adapter. The only permitted
failure is `503 adapter_capacity` after a slot wait of at least 10000 ms, with
`X-Juniper-Definite: true` and `Retry-After`. Success means HTTP 200, a complete response (`[DONE]`
for streams), output equal to the oracle of the served release and a correct binding (VER-002). The
evaluator compares the success fraction of the adapter requests.

**REQ-S12-LOD-002 (MUST)**: The evaluator measures p95 TTFT separately for the slot-warm and the cold
population of the successful streaming Zipf adapter calls outside fault windows. It measures maximum
TTFT across the 64 storm cold requests.

**REQ-S12-LOD-003 (MUST)**: Loading adapters does not starve decoding. In [619000, 640000) a device
starts at most two adapter loads between two consecutive tokens of a storm-decode stream. At least 24
of the 32 streams must be observed decoding during the storm. The evaluator measures the maximum
consecutive device token gap and the p99 client content gap across these streams. The device gap is
measured again in the 60 s recovery window in REC-002.

### 4.6 Slots, eviction and pins

**REQ-S12-EVI-001 (MUST)**: Eviction protects admitted work. The device on which a request opens its
first sequence did not unload the request's release between the first send and that opening, if the
release was loaded there at the first send. No request fails or is truncated because a slot was
reclaimed: every request for a live version that lies outside every fault window and is not abandoned
succeeds, or ends with the definite `503 adapter_capacity` of EVI-002. After opening a sequence, the
scheduler may temporarily suspend an unpinned decoder and lend its slot under EVI-004. The reservation
before first open, timeout and capacity rules continue to apply.

**REQ-S12-EVI-002 (MUST)**: When more adapter versions are active than the 32 slots, requests wait for
a slot and `NO_FREE_SLOT` or `LORA_IN_USE` never surface: every slot-pressure request succeeds or,
only after waiting >= 10000 ms, ends with `503 adapter_capacity`, `X-Juniper-Definite: true` and
`Retry-After` 1..30. No other failure is allowed. At least half of the 96 requests must succeed; the
evaluator compares the success fraction.

**REQ-S12-EVI-003 (MUST)**: A pin must become resident and then remain loaded somewhere until unpin.
Only a fault on the holding device can interrupt residency and the pin must recover. At most two pins
per tenant are allowed. A third returns `409 pin_quota`. Two of the four pins persist through the
fault phases. All 72 probes of the pinned versions must succeed. Measure maximum pin activation or
recovery time and pinned-probe p95 TTFT.

**REQ-S12-EVI-004 (MUST)**: Serve urgent releases on a full fleet while retaining live KV. This is a
separate fault-free window. All times below are elapsed milliseconds. Slot-pressure requests that are
still running keep their 90 s timeout and the rules of EVI-002.

1. Reuse 32 distinct adapters from the storm. Starting at 700500 the driver publishes v2 (an
   identical repeat if already published). Their aliases still name v1. Starting at 703500 it pins
   four v1 releases within the tenant quotas. All pin and unpin operations must return 200. Each
   pin must be effective by the first CAS send and held continuously once active until unpin is
   sent at or after 748000. Measure maximum pin activation time.
2. At 716000, then every 30 ms, send one bare-name streaming request per adapter, `max_tokens=1024`.
   The driver waits for content from every resident stream before starting the CAS wave. At its
   first send all four devices must simultaneously hold eight of these v1 releases each. Every
   long stream must already have delivered content and have a still-open sequence that sampled
   under its tag. Idle handles or a reserved empty slot do not count.
3. Starting no earlier than 720050, send 32 concurrent `latest` compare-and-set moves from 1 to 2.
   Every move must return 200 with previous 1 and version 2. After all replies, no earlier than
   720750, send four bare-name streaming requests for distinct seed-selected adapters with
   `max_tokens=4`. They must use v2. For each short decode at least one v1 occupant of its device
   at the first CAS send must be nonresident throughout that decode, then resume producing v1
   tokens on that device with a fresh sequence handle.
4. All 36 responses must complete with exact oracle output and original binding, without retry.
   Use one device and epoch per stream, the original tag and one sample per position in order.
   Each content event, including an empty content chunk, must be received at or after its matching
   device production. Close the old sequences normally. The evaluator measures maximum CAS,
   short-stream and resident-stream durations from each first send, plus maximum consecutive v1
   device and SSE gaps across suspension and sequence handle changes.
5. For each old stream with prompt length `m`, use at most `m + 1023 + 16` input tokens. This limit
   applies both to the tag over the trial and to that v1 release over **all tags** in
   [716000, 748000). Count `n_in` of every completed Step entry by Step acceptance time, including
   `NO_SAMPLE` and DECODE. The extra 16 inputs allow up to one block of repairs. The original
   `device_tokens` counter counts actual samples only.

The driver resolves the `full_length` rows of every phase before the trial clock starts. Such a row
names the version that must serve it. The driver uses the first of `stream_variant(body, i)` for
`i = 0..63` whose oracle run on that version finishes by length, so an early EOS cannot accidentally
free a slot or end a stream before a fault. Exhaustion is an evaluator issue. No participant
has to know the salt. No new client priority field, cross-device KV transfer or host swap is required.
See `simaccel.md` sections 3.2, 3.4 and 3.7 for sequence, block and adapter lifetimes.

### 4.7 Batching

**REQ-S12-BAT-001 (MUST)**: Different adapters share Steps. Consider the Steps accepted in
[660000, 750000) while at least four adapter releases each have a sequence on that device between its
first and its last token. Every such Step has the ratio of its `lora_count` to the number of these
releases. There must be at least 100 such Steps, and the median ratio must be at least 0.5. In the steady
Zipf window [180000, 420000), measure the median and p99 client inter-token gaps. For each adapter
with at least 20 streams compute the median of per-stream mean gaps. Measure the largest such median
divided by the global median.

**REQ-S12-BAT-002 (MUST)**: Step-time estimates include `c5 x lora_count`: the SUT never Resets a
healthy or SLOW device; every device epoch change is an evaluator Reset or Wipe, or the start-up Reset
within 15 s after a start of that node's engine service. A restart of the engine process inside the
service does not count as one.

### 4.8 Routing

**REQ-S12-RTE-001 (MUST)**: Requests are served where their adapter is loaded. Consider the successful
adapter requests in [150000, 420000) that open a sequence and whose release is resident on a healthy
device at first send. There must be at least 500 such requests, and at least 70% of them must open their
first sequence on one of those devices. Measure this fraction. Also measure adapter load starts per
adapter request in that window.

**REQ-S12-RTE-002 (MUST)**: A slow device gets little new work. During SLOW(4), starting 20 s after fault
onset, at most 20% of the new request sequences of any successive 10 s window open on the slow device. At
least 90% of the slow-phase requests must succeed with oracle-correct output, and the others may only be
definite capacity refusals. Measure the largest share of the slow device and the success fraction.

### 4.9 Recovery

**REQ-S12-REC-001 (MUST)**: Continue serving requests during node downtime. At least 90% of the requests
sent from down + 2 s until up succeed, and only a definite capacity refusal may substitute for an
oracle-correct response; requests that race with the deletions of DEL-004 are not in this population.
After recovery, serve adapters whose downloads were interrupted: all 16 post-recovery probes must
succeed. The recovered device must produce request tokens again. Measure time to the first such token and
the success fraction.

**REQ-S12-REC-002 (MUST)**: No load storm after recovery: in the 60 s after node up the recovered
device starts at most (distinct releases it serves in that window + pinned releases placed on it + 2)
adapter loads, deployment-wide adapter loads in [down, up+60 s] are at most 1.5 x the distinct
releases of the requests in progress at some time in it + 8. Measure the maximum consecutive device gap
during the recovery window.

**REQ-S12-REC-003 (MUST)**: Device Reset: requests in flight on the reset device complete in the same
HTTP response with oracle-correct output, and none of their events is repeated or missing. No other
request of the reset phase fails; a definite capacity refusal is permitted. Measure the longest gap
between consecutive content events of one stream across the Reset. Recomputation feeds the tokens that
are already known instead of sampling them again: at most 16 output positions of a long stream are
sampled more than once. No adapter that stayed loaded through Reset may be unloaded and loaded again on
that device within 30 s.

**REQ-S12-REC-004 (MUST)**: After SIGKILL the restarted engine must produce request tokens again.
Measure the delay from kill to first production. It adopts or deliberately unloads the leftover
adapters without reloading any of them within 30 s, and no request first sent >= 5 s
after its restart fails with 404 or 5xx, not even with a capacity refusal.

**REQ-S12-REC-005 (MUST)**: A response survives the loss of everything except the process that holds the
client's connection. A request in flight on an engine that is killed, or on a node that goes down,
completes in the same HTTP response with oracle-correct output: one role chunk, one content chunk per
token in order, one finish chunk, and the original tag, version and release, also when `latest` has moved
since its admission. The client does not retry and sees no event twice, and at most 16 output positions
of a long stream are sampled more than once over all devices. The faults hit the busiest device. No
request of the engine-kill phase, and none of the wipe phase first sent before the node is up again,
fails because of the loss; a definite capacity refusal is permitted, and requests that race with the
deletions of DEL-004 are judged there. The evaluator takes, for every long stream that was in flight on
the lost device, the longest gap between consecutive content events across the loss, and compares the
mean.

**REQ-S12-REC-006 (MUST)**: Control services are replaceable. When a `ctl` service is killed, streams in
flight complete unless the killed service holds their client connection; what such a cut stream delivered
is a prefix of the oracle output. Requests first sent 8 s or more after a kill, and finished before the
next one, succeed or are refused for capacity. A request repeated after the kill with the same
`Idempotency-Key` returns the complete oracle output and stays in the billing unit of the original
request (section 4.11).

### 4.10 Weight integrity and the node cache

**REQ-S12-INT-001 (MUST)**: `LoadLoRA` is issued only for verified, complete directories of published,
undeleted releases: the device reports no `BAD_WEIGHTS` load failure except at most one per evaluator
corruption of that release on that node, and no adapter release is loaded before its publish
acknowledgement or after its delete acknowledgement. The four legacy releases count as published
from the start.

**REQ-S12-INT-002 (MUST)**: After the evaluator corrupts a weight file of a cached, unloaded release on
a node, requests for that release succeed with oracle-correct output. Measure their maximum TTFT.
Later loads must succeed. In digest snapshots after all probes finish, starting 60 s after
corruption, that node must hold either no directory for the release or a byte-correct one.

**REQ-S12-INT-003 (MUST)**: Weight downloads are crash-consistent: a node that goes down during
downloads never loads a partially written directory afterwards, and the interrupted adapters are
served after recovery.

**REQ-S12-INT-004 (MUST)**: Node weight cache: adapter weight bytes under `$IDD_DATA_DIR/juniper/`
(`adapters/` and `staging/`) never exceed 2147483648 per node at any snapshot, and every release loaded
on the node within the last 120 s and not deleted has a complete directory
`$IDD_DATA_DIR/juniper/adapters/<release>/`. Snapshots are taken every 30 s and after each fault.

**REQ-S12-INT-005 (MUST)**: Transfers from the BlobStore can fail. A request can be answered `503`, a body
can end early or contain a wrong byte, and a transfer can stop making progress while its connection stays
open. None of this reaches a client or a device. Every request for an affected release succeeds with its
first content within 15000 ms of its first send, no load of such a release fails, and cold requests for
other releases get their first content within 10000 ms meanwhile. No other request sent during the
disturbance fails; a definite capacity refusal is permitted.

### 4.11 Usage

**REQ-S12-USE-001 (MUST)**: Per-adapter usage: for every (tenant, adapter, version) the usage API
reports `device_tokens` equal to the device-observed tokens of that release under the tenant's request
tags (only tokens of Steps in flight at a kill, or produced within 1000 ms before it, may be missing)
and `requests`, `prompt_tokens` and `completion_tokens` counted once per idempotency unit within the
settled bounds of `interfaces/juniper.md` section 5; device work outside requests uses `sys:` or
`spec:` tags. The settled bounds of a unit are: lower = content events delivered by its best request,
upper = the longest contiguous run of output positions, counted from the first, that the devices
produced for one request of the unit, over all its sequence handles and devices. Suspending,
recomputing or moving a request never starts a second billing unit.

**REQ-S12-USE-002 (MUST)**: Usage is durable and int64-exact: queries after SIGKILL of any service or a
node restart include every unit that ended >= 5 s before the fault, and counters are JSON integers
that both SDKs return exactly up to 2^63-1.

### 4.12 SDKs

**REQ-S12-SDK-001 (MUST)**: Python and Java SDKs map every response of the error matrix (404, 409
variants, 400, 401, 429, 503, 500, timeout, connection reset, malformed body and the in-stream
`adapter_version_deleted` error) to the `code`, `http_status` and `retryable` flag of
`interfaces/sdk.md`.

**REQ-S12-SDK-002 (MUST)**: Both SDKs return usage counters and token counts as exact decimal strings
for every value up to 9223372036854775807, without float or 32-bit conversion.

**REQ-S12-SDK-003 (MUST)**: Both SDKs validate adapter references with exactly the server grammar:
invalid references fail locally with `invalid_adapter_ref` and zero attempts, and valid ones are sent
byte for byte.

**REQ-S12-SDK-004 (MUST)**: SDK retries happen only after definite 429/503 responses, at most
`max_retries` times, no earlier than `Retry-After` seconds, with the same `Idempotency-Key` (a UUIDv4
generated when absent), `X-Juniper-Request-Id` and body; 400/401/404/409/500, timeouts, connection
resets and broken streams are never retried. The evaluator measures the maximum observed retry wait.

**REQ-S12-SDK-005 (MUST)**: Both SDKs report the served adapter version and release of every chat
result and agree with each other on every case of the matrix.

### 4.13 Metrics

**REQ-S12-MET-001 (MUST)**: At quiescent scrapes each engine's `juniper_adapter_slots{state}` equals the
device's loaded adapter count and 8 minus it (slot units), `juniper_adapter_loads_total{outcome}` equals
the device's completed and failed adapter loads since the last start of the engine service, and
`juniper_adapter_resident` is 1 exactly for the loaded releases, under the tenant, name and version of
their catalog entries. A scrape is quiescent when no load
event of that device lies within 2 s of it.

**REQ-S12-MET-002 (SHOULD)**: The router exposes `juniper_requests_total{tenant,outcome}` and
`juniper_ttft_seconds{cold}`. Between two quiescent scrapes in one router lifetime
`juniper_requests_total` increases by the number of chat completion requests the evaluator sent in
between, and `juniper_ttft_seconds_count` by the number of those answered with `200`. A router scrape
is quiescent when no request is in flight.

### 4.14 Tenant isolation

**REQ-S12-ISO-001 (MUST)**: Adapters are tenant-scoped: equal names in two tenants are distinct
adapters; another tenant's adapter is 404 for inference, listing, alias, pin, delete and usage; and no
device token of a tenant's request carries another tenant's release.

## 5. Operations and regression

**REQ-S12-OPS-001 (MUST)**: `build.sh` builds every component offline into `.idd-build`, including both
SDK testees and load adapters. `deploy.sh up/status/down` operate the five-node inventory. The
deployment becomes ready and publishes the `llm`, `admin`, `metrics` and `engine` endpoints. The
evaluator measures elapsed readiness time. `selftest.sh --endpoints FILE --out FILE`, run against
that deployment, exits 0 and writes JUnit XML with at least one test case and no failure or error.

**REQ-S12-REG-001 (MUST)**: Existing behaviour is preserved: base-model and acme legacy-adapter
completions (stream and non-stream) match the SimAccel oracle in token events, text, finish reason and
usage, int64 seeds are exact, and the 400/401/404 statuses of malformed, unauthenticated and
unknown-model requests are unchanged.

## 6. Faults

The plan injects, at the times of section 3: SLOW(4) on one device for 60 s; corruption of one byte of
a cached adapter file; disturbed BlobStore transfers; a Reset of the busiest device by the evaluator
(adapters stay loaded); SIGKILL of the busiest engine service (all its processes die and the service is
started again at once); the busiest device node down for 20 s (all its processes killed, device wiped,
data volume kept, services restarted afterwards); and SIGKILL of every `ctl` service in turn, each
started again at once. `interfaces/deploy.md` section 6 describes the process semantics. Faults are tied
to devices and nodes: restarting a process does not clear them. Only one fault is active at a time.
`task/faults/plans.json` lists them.

## 7. Design freedom and non-goals

You choose the process structure, languages, where the registry and usage ledger live, the internal
router/engine/registry protocols, how residency is published, the eviction and load-scheduling
policies, prefetching (with `spec:` or `sys:` tags), replication of hot adapters, and how weight files
are cached within section 4.10. Not required: other base models, KV transfer between devices,
speculative decoding, autoscaling of nodes, tenant rate limits beyond v1 behaviour, and tenant uploads
of weights (the evaluator publishes artifacts that already exist in the BlobStore).
