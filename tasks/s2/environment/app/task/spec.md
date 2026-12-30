<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S2 — Cinder retries outlive the traffic spike

The assignment is an incident repair on an existing system. At elapsed 120 s,
external demand rises from 12 to 36 logical calls/s and one of five replicas
slows by a factor of four. The billing service's main process is killed at
180 s. The extra demand and the slowdown end at T0=240 s. The diagnostic variant
uses 60 calls/s. These fixed workload values lack independent calibration. The captured
baseline is [60,120); measurement continues through 600 s so every candidate
recovery time through T0+60 has a complete five-minute window.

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

Require at least one useful call scheduled and completed within each
of [60,120) and [240,600) seconds. The latter can occur anywhere in the
full post-trigger period. Measure success and useful completions/s in the
60..120 s healthy window.
After T0, search all event boundaries and their right limits through T0+60 s.
For each candidate time T, measure useful completions/s over [T,T+60) and
[T,T+300). Compare the two rates at the earliest T maximizing their minimum.
Also measure how long recovery remains unobserved within that 60 s search.
Recovery means both rates reach 95% of this trial's positive baseline. Report
a censored observation if this does not occur, without claiming recovery.

For the 4x-slow replica, measure the largest slow share in 10 s windows
starting every second from 150 through 230 s, including retries. Every
window must contain at least 100 dispatches. The collector verifies the
actual slowdown independently of the gateway.

All-layer retry counting uses the observed attempt DAG: the first SDK-to-gateway
and gateway-to-engine edges are ordinary forwarding; every additional sibling
SDK send, backend dispatch or engine execution is a retry. The sum is <=1 for
each logical call. A retry requires the previous edge to end with a definite
no-effect retryable response. No retry follows a timeout, ambiguous disconnect,
partial stream or device result whose effect is unknown. Replay/continuation of
an already admitted stream is separately linked to its original device sequence
and must not create a second logical completion or bill.

Deadline checks use epoch-ms values mapped to a host monotonic clock whose offset
error is <=5 ms. At all device layers the exact X-IDD-Request-Id tag is preserved.
Every device sequence must close. Measure maximum positive closure lag
relative to the original deadline and the share of generated tokens after
expiry, with and without live handoff. Canceled and timed-out clients are
included. Require at least 100 expired in-flight probes and 1000 tokens.

Exercise both traffic classes with at least 100 admissions per class and at
least one useful call per class scheduled and completed in [120,240) seconds.
The `class-admission` subtrial also requires correct output and at least one
useful call per class. Compare useful completions/s for each class, the fraction
of admitted calls that are useful, p99 first-token and inter-token latencies,
and p99 rejection latency when observed. Overload requires a definite 503 with
an integer Retry-After of 1 to 60 seconds. At least 20 such rejections must be
observed in the run, which includes a probe of 100 calls of up to 1024 output
tokens submitted within 300 ms. Measure the slowest such rejection
independently. In the Retry-After probes, every 429 or 503 that an SDK retries
must succeed on that retry, with at least 20 such pairs covering both SDKs.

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
  The three existing SIGKILL trials and their scoring remain separate.

Billing uses the F2 settled-unit model, spelled out in `interfaces/s2.md`. At least
1000 nonzero distinct billing units, >=100 duplicate-key requests, >=20 partial
streams and >=20 requests around a billing SIGKILL must be observed. Compare
individual units AND usage API aggregate totals, before and after billing
restart. Replays must preserve output. Recovery and goodput metrics are the
values measured in the single incident run.

The mandatory plan is `burst-slow-billing-restart` with seed 82021. It combines
the burst, the slow replica and the billing SIGKILL in one 600 s incident. The
ten `mandatory_subtrials` of `faults/plans.json` then run on the same
deployment. Larger burst and gray-link routing are diagnostic. Full runtime,
SDK, probing, signing and raw-record contracts are evaluator-owned. The topology
is one 2-vCPU/6-GiB gateway/billing node and five 2-vCPU/6-GiB device nodes with
24-GiB SimAccel devices. Daemons and collectors run outside participant CPU
limits. The mandatory surface is this spec and requirements list: F2 references
supply wire/tokenizer/device semantics, not all F2-D6 features. Adapters,
three-model autoscaling and disaggregated prefill are outside this scenario's
mandatory scope.
