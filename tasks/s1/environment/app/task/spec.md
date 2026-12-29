<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Harborstone: restore service through a slow-disk incident

This is an incident-driven change request for the existing system in this
repository. All incident data below are a synthetic development fixture.

## Incident and requested outcome

At t=0 one data volume becomes slow without returning IO errors. The fixture's
fsync p99 rises from 2 ms to 250 ms, device-read p99 to 80 ms, and client GET p99
from 8 ms to 900 ms. Heartbeats remain successful. Requests are retried across
multiple layers. In the illustrative timeline, an operator removes the node at
40 minutes. These values describe symptoms to investigate, not measurements of
this implementation or an actual company incident. See workload/incident.csv.

Keep the KV/object APIs and durable data working. Handle this failure automatically,
bound additional work, and make the diagnosis visible to operators and both SDKs.
The design and decomposition are yours. Multi-key transactions, authentication,
encryption, and recovery from permanently losing a majority of a shard's replicas
are out of scope. Shard placement may change except for pinned v0 fixtures and
the relay shard, and acknowledged records must stay on their v0 replicas as
described in `interfaces/http.md`. Unsafe promotion is never allowed.

## Conventions and environment

MUST/SHOULD denote required/recommended behavior. Durations are milliseconds unless
seconds are stated. MB means 1,000,000 bytes; GiB means 2^30 bytes. Every latency
deadline uses the evaluator's monotonic clock. API details are normative in
`interfaces/http.md`, `sdk.md`, `metrics.md`, `alerts.md`, and `deploy.md`.

The full-scale topology is three controllers sharing 2 vCPUs and five data nodes
each using 2 vCPUs/6 GiB, with independent disks. The gateway shares the controller allocation.
Controller and load-generator resources are separate from data-node memory. The
logical dataset is 150 GiB (five times aggregate data-node RAM), replicated three
ways. The workload is 95% GET, 5% PUT at R_S1=200 operations/s. Values are 16 KiB
and keys are deterministic 32-byte identifiers. Preload is complete and all replicas
are synchronized before timing. Compression may remain enabled but values have
deterministic high entropy. Page-cache bypass is not assumed; actual disk activity
is verified by the evaluator. Local small-data smoke mode has no performance claim.

Warm-up is 60 s followed by at least 30 s steady state. Normal measurement is
600 s in the full-scale design. The single-host profile uses a smaller data set,
smaller node limits and shorter windows, listed in `interfaces/deploy.md`.
Latency is completion minus scheduled time, including lag, queueing, retries
and failures. Failed GETs remain in the denominator. Every prescribed operation
has an independent schedule record. See `SCORING.md` for the per-plan median
and 95% same-host reference comparison. Send lag and host load are diagnostics.

## Fault bounds

These are the bounds of the full-scale design. The single-host profile injects the
same delays through evaluator-owned virtual disks, with the times in
`interfaces/deploy.md`.

The evaluator controls device-mapper below each data volume, outside SUT namespaces.
At most one disk at a time has added read/write/flush delay, respectively up to
80/80/250 ms, with no injected IO error. A sustained episode lasts 600 s; jitter
alternates 30 s on and 30 s off for 720 s. A third plan overlays one 15 s SIGKILL
and restart of a different data process on the sustained fault. Network links stay
connected, clocks differ by at most 50 ms, and no other capacity fault is injected.
Safety holds throughout, including restarts; liveness is judged with a reachable
majority per shard. The evaluator verifies actual delayed device IO and live
heartbeats. Replacing this with a sleep in a request handler does not exercise S1.

### Relay after a gateway replacement

This separate correctness plan starts on an empty deployment. It uses three
replicas A/B/C in v0 order on one randomly chosen shard. A and B become slow
in turn. The node under delay stays reachable and must be detected even during
idle periods. Exercise the device periodically so delayed reads, writes and
flushes can be verified. Once isolated, the node must receive no new backend
GET. All controllers must agree on the tested route, keep the same three
replicas and use a healthy leader. No other node may be quarantined.

1. After isolating A, serve a missing-key GET through B/C. Remove the delay,
   kill A and allow 3 s for routing to settle. While A is down, accept all
   conditional writes on B/C. Keep A down for at least 15 s and through the last acknowledgement. There are four fresh KV
   keys and four fresh object names, 2–4 successive 16 KiB puts per key,
   and a final delete on two keys per namespace. Each mutation uses a distinct
   session and a high unsigned 64-bit sequence. An external proxy sees each
   initial success but closes the connection without delivering it to the
   caller. Other sessions overwrite the key before the caller retries.
2. After that gap stop the remaining processes, discard unsynced WAL tails and
   verify every receipt and final record on B and C, and their absence on A.
   Preserve all data volumes. Restart with an empty gateway volume, so no
   gateway index or pending delivery queue can be assumed to survive.
3. A receives two synchronous `/admin/v1/repair` requests for `kv/` and `obj/`
   using either B or C as source. Restore the current
   records including tombstones and **all** acknowledged session receipts,
   including those for overwritten versions. Return success only after durable
   repair. Mark A healthy and reachable. The existing per-node sliding 1 s
   50 MB/s repair budget applies throughout. Stop all processes again, remove
   unsynced WAL tails and independently check all three volumes before restart.
4. Slow B. A/C must serve reads and accept new writes. Manually resend every
   original mutation in shuffled order. A changed payload with the same token
   must return SESSION_CONFLICT even if its version condition is stale. Each
   exact retry returns its original success and version. The current value or
   tombstone stays intact. A fresh session expecting version 0 must conflict.
   A new conditional put at the actual version increments it exactly once,
   even after deletion. Retry the lost request again and read back the latest
   value. A final crash audit checks the entire history and latest record on
   both A and C. No SDK automatic retry of an ambiguous response is allowed.

Measure foreground attempts, gap writes, diagnosis, placement and readmission
as described in `SCORING.md`. The loss proxy observes the intentional disconnect.
The relay schedule in `task/faults/plans.json` and `interfaces/deploy.md` includes
minimum fault exposures. Extra crashes and gateway replacement occur only here.

## Requirements

* **REQ-S1-DET-001 (MUST):** Each data node exports the read/write/fsync device
  latency histograms and backend-read counter in the metrics card; the histogram
  responds to observed device latency and has correct units and labels.
* **REQ-S1-DET-002 (MUST):** Detect the node as slow or isolated during a
  persistent disk incident. Independently delayed flushes over six consecutive
  windows establish exposure. Data nodes must keep reading, writing and flushing
  their data volumes throughout the incident, including the slow node after its
  isolation and healthy nodes without client traffic. `interfaces/deploy.md` gives
  the minimum activity. Heartbeats must stay live. Measure detection latency from
  onset. Traffic errors are unnecessary for detection.
* **REQ-S1-DET-003 (MUST):** Under 30 s on/off jitter, each node changes its binary
  isolated/non-isolated state at most twice in every sliding 600 s interval. In the
  single-host profile the jitter is 6 s on/off and the interval is 120 s.
  The detector must still identify the injected node at least once.
* **REQ-S1-ISO-001 (MUST):** Converge all controllers on safe placement, remove
  the slow node from leadership, and prevent new backend GETs to it including
  hedges. In-flight reads may drain for 1 s. Placement must converge during the
  incident and stay safe until it ends, including the off intervals of jitter.
  `interfaces/http.md` defines agreement. Preserve the node's durable data.
  Measure time to safe placement and longest controller disagreement.
* **REQ-S1-SLO-001 (MUST):** Serve healthy WL-S1-TRACE GETs. Cover the full
  schedule and measure GET p99, goodput and success fraction.
* **REQ-S1-HDG-001 (MUST):** Serve GETs throughout the incident and demonstrate
  a successful read on an affected shard after isolation. In the single-host
  profile, each of the two terminal windows (6 s and 30 s) must include at least
  one successful GET by scheduled time for every seed. Measure recovery,
  incident and terminal-window performance, and fault device reads per GET
  normalized by healthy reads per GET. Both phases need independently witnessed
  reads and advancing application counters. Only UNAVAILABLE, TIMEOUT and
  CONNECTION are permitted transient GET errors. Safety errors always fail.
* **REQ-S1-RPR-001 (MUST):** Total repair/rebalance ingress plus egress on each node
  is at most 50,000,000 bytes in every sliding 1 s interval. Complete at least
  64 MiB of requested missing-replica repair, preserve newer data, and isolate
  at most the single slow node. Include retries. Measure repair duration.
* **REQ-S1-ALR-001 (MUST):** Deliver a correctly attributed firing alert and
  retry HTTP 503 with identical bytes. Successfully deliver a resolution after
  the final injected delay ends. Measure firing, retry and resolution times.
* **REQ-S1-SDK-001 (MUST):** Python and Java implement the SDK card identically:
  1000 ms default total deadline, at most two total attempts including hedges,
  retries only for definite retryable errors, stable arguments, and correct
  binary/int64/error handling. The external server determines actual attempt count.
* **REQ-S1-SAF-001 (MUST):** Every history during isolation, repair, retries, and
  restart is linearizable under the KV-session model. Every acknowledged mutation
  survives a full process/power-loss cycle; incomplete writes are atomic. Repeat
  session mutations have one effect. The three load plans also require at least
  512 acknowledged unique ledger mutations and successful healthy reads and writes.
  Measure the healthy completion fraction.
  The relay requires every prescribed mutation and read to finish as specified. An always-unavailable system cannot pass safety.
* **REQ-S1-RLY-001 (MUST):** Complete the relay plan above for every seed.
  Pass the independent wire, device, placement, rate and stopped-volume
  checks. A repaired latest value alone does not establish receipt recovery.
* **REQ-S1-REG-001 (MUST):** Preserve binary KV/object CRUD, conditional versions,
  error classification, session idempotency, invalid-input handling, and clean
  restart persistence. Preserve the public regression suite's behavior.
* **REQ-S1-OPS-001 (MUST):** Rebuild offline from source, launch all inventory
  nodes through the deployment contract, report ready and measure startup time, and supply
  runnable Python/Java driver entrypoints and a public selftest producing JUnit.
* **REQ-S1-ALR-002 (SHOULD):** Emit no node_slow alert in healthy baselines and
  at most one duplicate successful delivery per event.
* **REQ-S1-RPR-002 (SHOULD):** Export sent/received repair counters that agree
  within 20% with independently observed transferred bytes.

The machine-readable list is `requirements.json`; its check mapping is part of
the authoring contract. These requirements add no prescribed internal architecture.

## Delivery and evaluation

Submit the repository and `STATUS.yaml`; optional design notes should explain
protocol changes and evidence. Keep public interfaces compatible. Do not substitute
complete external storage services for this codebase; RocksDB and standard runtime
libraries are allowed. New dependencies must be available offline with their lock
and license metadata. Do not remove tests, disable errors, hardcode workload keys,
or infer grader identities. Existing internal interfaces are editable.

Every MUST check requires every applicable seed. SHOULD checks are diagnostic. For
submissions each performance metric must reach 95% of the same-host reference
performance. Only functional checks grade the reference. Missing independent
fault/topology evidence is not an exemption: the check does not pass. The grading
package documents the raw evidence protocol. Neither submitted claims nor metrics
alone establish success. This development package has no release calibration or
claimed real-trace provenance; see `SCORING.md` for that limitation.
