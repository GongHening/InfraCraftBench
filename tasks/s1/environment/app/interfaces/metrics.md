<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metrics

Every data node serves Prometheus text at `/metrics`. Required histograms are
`s1_disk_latency_seconds_bucket{node,device,op,le}`, `_sum`, and `_count` with
`op` read/write/fsync, `node` inventory id, and `device` exactly the node's
inventory `device` value. Finite bucket boundaries MUST include 0.001, 0.005, 0.01,
0.05, 0.1, 0.5, 1, 5 seconds, followed by `+Inf`. Write the `le` label with exactly
that text, for example `le="1"` and not `le="1.0"`. Values are cumulative and
monotonic within a process epoch; resets are only allowed across observed process
restarts. All operations must be represented, including failed or canceled storage
calls. Sync write duration must not be passed off as a separate measured device
flush duration.

Write each sample as `name{labels} value` with one space before the value and no
timestamp. The histograms and the counters below carry only the labels shown in
this card. No series appears twice. Export every series from the first scrape on,
with zero before the first observation.

The full-scale design uses 5 s device windows. The single-host profile uses 1 s
windows. It scrapes `/metrics` on every data node once per second. Each scrape must
be answered within 350 ms, also on the slow node; a scrape without an answer is
repeated once in the same second. The evaluator subtracts
cumulative buckets of two scrapes and computes the upper-bound p99 from the first
bucket containing ceil(0.99*n) observations. The fault p99 covers a 4 s interval
that starts about 1 s after onset, and the healthy p99 covers the baseline. Reads,
writes and flushes must each complete on the slow node in both intervals. The
counts of all three operations must grow on every data node during the baseline.
The fault p99 is compared with independently measured read/write/flush latencies
from the evaluator's device layer (the virtual disk in the single-host profile).
Counts must change with actual activity. Over the baseline, the count of each
operation on each node must be between half and twice the number of calls recorded by
the device layer. A reported fault p99 must agree
within a factor of ten with the corresponding independent device measurement
to allow for coarse buckets. This checks units and attribution. The healthy
and delayed device latencies are recorded separately.

`s1_backend_reads_total{node}` counts all backend read attempts triggered by client
GETs, including canceled losers and internal retries. Over the baseline it must agree
with the `/internal/get` requests that the witness forwards to the node, within 10%
or 20 reads, whichever is larger. It is not a measure of block IO. Amplification
uses evaluator-owned device counters. The application ratio is also recorded for
diagnosis.
`s1_repair_bytes_total{node,direction}` SHOULD expose repair bytes, with `direction`
`sent` or `received`. It counts the HTTP body bytes of repair transfers.
Heartbeat and service-operation timing metrics may coexist but cannot substitute
for these device measurements.
