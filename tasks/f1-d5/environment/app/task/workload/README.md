<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Workload data

The five descriptors define the measured workload. Fixed key count never grows
during a run; PUT overwrites preloaded keys. The harness owns a deterministic
Zipf(0.99) sampler and Poisson arrival scheduler and must retain scheduled times
for coordinated-omission-free latency. No silently dropped arrivals; every
scheduled operation ends in an outcome or a deadline failure.

Each run preloads 32 keys, uses 8 clients with one connection and one request in
flight each, warms up for 1 s and uses 4 s measurement windows. The 16-byte keys of the
sampler follow a prefix that is unique to the run. All keys are live for the
whole run, so OK is the only expected status. W is closed loop with 8 connections
and measured in three consecutive windows. B is sent to the data endpoint of the
shard's leader, the other workloads to a routing endpoint. A is also replayed with
idle and slow connections open (40 ops/s) and with snapshots being taken (40 ops/s
for latency, 25 ops/s for disk use).

For open-loop latency, pool measurements across 2 windows for A, 13 for B,
1 for A5, 2 with idle connections and 2 with snapshots. Pool each operation
and scenario separately. The disk check and the SCAN diagnostic each use one
window. See [SCORING.md](../../SCORING.md) for the comparison rules.

sample.jsonl is an original small correctness example, not a real production
trace and not the grading dataset. It includes binary keys, conditions,
sessions and boundary values.
