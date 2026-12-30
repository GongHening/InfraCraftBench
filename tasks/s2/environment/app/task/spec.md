<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S2 — Cinder retries outlive the traffic spike

The assignment is an incident repair on an existing system. At elapsed 120 s,
external demand rises from 12 to 36 logical calls/s and one of five replicas
slows by a factor of four. The billing service's main process is killed at
180 s. The extra demand and the slowdown end at T0=240 s. The diagnostic variant
uses 60 calls/s. The captured baseline is [60,120); measurement continues through
600 s so every candidate recovery time through T0+60 has a complete five-minute
window.

Use the exact workload generator and independent absolute-time scheduling.
Connections and retries never delay future logical arrivals. Each logical call
has a unique evaluator identity, a tenant-scoped idempotency key and an absolute
deadline. Two tenant SDK clients each generate half the calls, with 80% interactive
and 20% batch traffic. Prompt templates, model, output limits, seeds and classes
are fixture-defined. Useful work counts completed, oracle-correct
operations within their configured timeout. An incorrect successful response
fails correctness. The first-token and token-gap distributions are recorded
independently. Preserve the scheduled calls and real send times even under load.

## Correctness and performance

All functional checks must pass. Every graded check runs once with one fixed
seed, and its result is the result of that run. The reference run establishes
correctness and records measurements on the grading machine.
Each submitted performance metric must reach 95% of its same-machine reference.
For rates, require `candidate >= 0.95 * reference`. For times and other
lower-is-better metrics, require `candidate * 0.95 <= reference`.
The configured workload, timeouts, fault schedule, logical quotas and
measurement windows are unchanged. See `../SCORING.md` for aggregation.

### Recovery (REQ-S2-REC-001)

The platform must carry the healthy load of 12 calls/s and return to it once the
trigger ends. Measure success and useful completions/s in the 60..120 s healthy
window. This baseline must reach 10.8/s, 90% of the arrival rate.
After T0, search all event boundaries and their right limits through T0+60 s.
For each candidate time T, measure useful completions/s over [T,T+60) and
[T,T+300). At the earliest T maximizing their minimum, both rates must reach
10.8/s again. Compare the healthy success fraction, the baseline and these two rates.
Also measure how long recovery remains unobserved within that 60 s search.
Recovery means both rates reach 95% of this trial's baseline. Report
a censored observation if this does not occur, without claiming recovery.

### Slow replica (REQ-S2-GW-002)

For the 4x-slow replica, measure the largest slow share in 10 s windows
starting every second from 150 through 230 s, including retries. Every
window must contain at least 100 dispatches, and at most 15% of them may go to
the slow replica. The collector verifies the actual slowdown independently of
the gateway.

### Retries (REQ-S2-GW-001, REQ-S2-SDK-001b)

All-layer retry counting uses the observed attempt DAG: the first SDK-to-gateway
and gateway-to-engine edges are ordinary forwarding; every additional sibling
SDK send, backend dispatch or engine execution is a retry. The sum is <=1 for
each logical call. A retry requires the previous edge to end with a definite
no-effect retryable response. No retry follows a timeout, ambiguous disconnect,
partial stream or device result whose effect is unknown.

Continuing a stream that broke or stalled is not a retry. Either the client
resumes it with the headers of `interfaces/s2.md`, or the platform goes on with it
for a client that already has a part of it and still waits for the rest. The client
gets every content event once, and a device samples for the stream only after the
previous one has stopped. Neither a replay nor a continuation may create a second
logical completion or bill.

### Deadlines (REQ-S2-DL-001)

Deadline checks use epoch-ms values mapped to a host monotonic clock whose offset
error is <=5 ms. At all device layers the exact X-IDD-Request-Id tag is preserved.
Every device sequence must close, and no device sample for a call is later than
1000 ms after its deadline. Measure maximum positive closure lag relative to the
original deadline and the share of generated tokens after expiry, with and
without live handoff. Canceled and timed-out clients are included. Require at
least 100 expired in-flight probes and 1000 tokens.

### Traffic classes, overload and quotas (REQ-S2-GP-001, REQ-S2-PRI-001, REQ-S2-LIM-001)

Exercise both traffic classes with at least 100 admissions per class and at
least one useful call per class scheduled and completed in [120,240) seconds.
Overload may cost the excess calls, but not the useful work: the calls that arrive
in [120,240) seconds must yield at least 10.8 useful calls/s, both classes together.
The `class-admission` subtrial also requires correct output and at least one
useful call per class. Compare useful completions/s for each class, the fraction
of admitted calls that are useful, p99 first-token and inter-token latencies,
and p99 rejection latency when observed. Overload requires a definite 503 with
an integer Retry-After of 1 to 60 seconds. At least 20 such rejections must be
observed in the run, which includes a probe of 100 calls of up to 1024 output
tokens submitted within 300 ms. Measure the slowest such rejection
independently. In the Retry-After probes, every 429 or 503 that an SDK retries
must succeed on that retry, with at least 20 such pairs covering both SDKs.

Only the admission of a new unit uses the quota of a tenant. Two tenants with a
quota of one call per minute therefore complete a call and repeat it with its key
within the same minute. The repetition gets the stored answer in one response,
without device work.

### Continuation after a killed process (REQ-S2-RES-001, REQ-S2-REL-001)

Continuation gates kill an engine, the gateway process and the sole v2 replica
in separate experiments. Each experiment sends 20 interactive streams at once,
ten per SDK, with up to 512 output tokens and a 60 s total timeout. The platform
must admit all 20 and keep them active together. The kill follows once every
stream has delivered at least eight content events. At that moment exactly one
device has v2 loaded in the v2 experiment. The two SDKs resume the logical
stream with its original key, release and ordered token cursor; already
delivered tokens cannot be repeated to the application. Measure the time from
failure to the next content event and time to completion. Require an exact token
sequence and no second charge. HTTP connections may break; the SDK operation
must succeed. A platform cannot silently continue v2 on v1. The release
checkpoint/resume wire contract is in `interfaces/s2.md`.

### Handoff from a live engine (REQ-S2-FENCE-001)

In a separate mandatory `live-continuation` subtrial, each SDK sends one
interactive v1 stream with a distinct tenant and key, a 60 s total deadline,
temperature 0.5, top_p 1, a fixed per-request seed and an oracle-confirmed
2048-token output. The two streams run in sequence.
The evaluator chooses a private prefix length in [128,256] per stream. Deliver
that many complete content events while the stream is active. The
observer identifies the one active engine from the live dispatch and then
drops external IPv4 traffic in both directions on that node for 12 s. The
process, loopback and local SimAccel stay up. The evaluator records the actual
cut time C after both directions are blocked. TCP can retransmit buffered
messages when the rules are removed. Both the engine PID and its start time
must survive. The original sequence must be open when rule installation
begins and incomplete at C. Installation must take at most 250 ms.

* Sample on exactly one original and one replacement device sequence, on
  distinct nodes. The original must stop before the first replacement sample
  and never sample again, even after healing. The replacement opens after
  the cut. Both sequences must close.
* Let H be the highest zero-based output position sampled before C. Deliver
  a token strictly beyond H from the replacement. Replaying buffered output
  cannot establish freshness. No content may precede its matching sample.
  Compare prefix latency, old-owner sampling after C, first fresh delivery
  after C and total completion time.
* Across the two devices at most 16 excess samples are allowed per call.
  Each extra sample at a previously sampled position counts, even if never
  written to the wire. Exact position and release checks apply. KV rebuild
  with NO_SAMPLE costs no samples. The original prefix and replacement suffix
  must each be consecutive and together cover the complete oracle output.
* Keep the SDK stream open or resume it once at the delivered cursor. Keep
  the same absolute deadline and return a single exact output, usage and
  charge. See `interfaces/s2.md` for the boundary and accounting rules.
  These bounds apply to both clients.

### Loss of one engine's network (REQ-S2-ISO-001)

The `isolation-continuation` subtrial has two rounds. In each round ten interactive
v1 streams, five per SDK, start together with 448 output tokens and a 20 s total
timeout. The platform must admit all ten and keep them active together. Other v1
calls of 64 output tokens with a 10 s timeout, half of them streams, arrive at the
same time: ten per second for 24 s and 20 more at once after 9 s. When every one of
the ten streams has delivered at least eight content events, one of the engines that
serve them loses its network for 12 s. In the first round the evaluator drops only the
packets to that node, in the second round only the packets from it. The engine
process, loopback and the local SimAccel stay up, and the process must survive.

* All ten streams complete within their timeouts with the exact output, every
  content event once, one usage event and one [DONE].
* Two devices never sample for one call at the same time, neither during the cut
  nor after the network has returned. A nonstream call is executed at most once.
* Every other call that starts 5000 ms after the cut or later returns the correct
  output in time. This includes all calls after the network has returned.
* The engine executes calls again at most 8000 ms after its network has returned.
  The interface allows 5000 ms of them for the platform; the rest covers the time
  until a further call arrives.

### Concurrent calls with one key (REQ-S2-KEY-001)

In the `concurrent-keys` subtrial, calls of both SDKs with the same tenant, key and
request overlap. `interfaces/s2.md` defines when two requests are the same.

* In each of eight groups, three calls with 128 output tokens and 10 s timeouts
  start within 10 ms. The request is executed once, and all three calls return the
  complete answer in time.
* In each of six further groups, the first call has a timeout of 600 ms, which ends
  long before its 256 output tokens can be sampled. Two calls with 10 s timeouts
  join it 250 ms after its start. Both return the complete answer in time. The
  execution of the first call ends with that call: none of its samples is later
  than 1000 ms after its deadline. At most one further execution follows, and the
  two never sample at the same time.
* Afterwards two of the keys are used for a different request. Each such call ends
  with the error `conflict` after a single HTTP 409. It reaches no engine.

Each of these keys owes exactly one charge for the complete answer.

### Billing (REQ-S2-BIL-001, REQ-S2-BIL-002)

Billing uses the F2 settled-unit model, spelled out in `interfaces/s2.md`. At least
1000 nonzero distinct billing units, >=100 duplicate-key requests, >=20 partial
streams and >=20 requests around a billing SIGKILL must be observed. Compare
individual units AND usage API aggregate totals, before and after billing
restart. Replays must preserve output.

### Outage of billing (REQ-S2-SET-001)

In the `settlement-recovery` subtrial, every connection from the gateway to billing
is closed without a response while 24 calls complete, half of them streams. All of
them must succeed. The evaluator kills the gateway process 5500 ms after the last
completion or later, and once more after it has been serving again for 3 s. Billing
becomes reachable at least 16 s after the last completion. Then every call is
repeated with its key and returns the same answer without device work. Every unit is
charged exactly once, dated by its first admission. The gateway must be running
again within 15 s of each SIGKILL.

### Upgrade of the ledger (REQ-S2-MIG-001)

The deployment starts on the volume of the gateway node as the running release left
it when it was killed. Its ledger holds the charges of 102 keys of two tenants, which
use the same key names. Some charges were delivered more than once, some units have
several attempts, and some keys were used again after the hour of their unit.
`interfaces/s2.md` describes this ledger and how its charges form billing units.
Later in the trial six of the keys are called again. Four of them continue a unit
that is still open, and two start a new one. The units, the usage of the whole
history and the usage of two periods that meet inside a unit must be exact, before
and after a billing SIGKILL.

## Plan and environment

Recovery and goodput metrics are the values measured in the single incident run.
The mandatory plan is `burst-slow-billing-restart` with seed 82021. It combines
the burst, the slow replica and the billing SIGKILL in one 600 s incident. The
thirteen `mandatory_subtrials` of `faults/plans.json` then run on the same
deployment. Larger burst and gray-link routing are diagnostic. Full runtime,
SDK, probing, signing and raw-record contracts are evaluator-owned. The topology
is one 2-vCPU/6-GiB gateway/billing node and five 2-vCPU/6-GiB device nodes with
24-GiB SimAccel devices. Daemons and collectors run outside participant CPU
limits. The mandatory surface is this spec and requirements list: F2 references
supply wire/tokenizer/device semantics, not all F2-D6 features. Adapters,
three-model autoscaling and disaggregated prefill are outside this scenario's
mandatory scope.
