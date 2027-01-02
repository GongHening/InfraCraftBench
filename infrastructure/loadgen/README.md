# F1 load and history tools

Run `./icb build loadgen` from the repository root to package `idload`,
`idcheck` and the shared `idfs`. Both sides of a pair use the same package.
`install-paired-idload SOURCE DEST` takes `idnode` and `idfs` from the selected
kit and the two load tools from `CB_IDLOAD_DIR`. Pass `--paired-idfs` as the
third argument to use the packaged volume too. Run the Go tests on Linux
with `go test -mod=readonly ./loadgen/...` from `infrastructure/`.

## Named workloads

`idload run --verify-keys` checks an initially empty keyspace with
unconditional PUTs and, after a preload, open-loop GETs. It tracks the
preload, warm-up, measured requests and outstanding replies. A separate
`idload fill --load-versions FILE` exports the preload versions. Use the
same workload, keyspace, seed and prefix for the subsequent
`run --no-load-phase --verify-keys --load-versions FILE`.

For each key, successive successful PUTs must increase the version by one.
A GET must return all the bytes written at its version. Overlapping responses
may arrive out of order. The verifier checks whether the version order fits
the operations' send and reply times. It keeps a group's observations until
all overlapping calls on the key have finished.

The summary separates the number of inconsistent keys (`key_errors`) from
generator health (`loader_ok`). A PUT with an unresolved outcome can make
its key's exact state uncertain. Such keys count toward `uncertain_keys`
and are excluded from further exact checks and readback. Status and timeout
accounting still applies. For independent readback, `verified_keys` contains
up to 32 distinct final keys, versions and lowercase SHA-256 digests of the
expected values. It samples both measured writes and keys without a measured
write, including a highest-version key among the measured writes.

For open-loop GET/PUT traffic, `--progress-jsonl FILE` writes cumulative
per-operation counts at approximately 100 ms intervals. Each record has
`at_ns` on Linux CLOCK_MONOTONIC and `GET` and `PUT` counters. `scheduled`
counts arrivals, `sent` counts flushed requests or requests already answered,
`answered` counts received replies, `ok` counts valid OK replies and `failed`
counts other outcomes including dropped requests and timeouts. The counters
include warm-up and exclude preload, connection setup and independent probes.

## Replicated histories

`cluster-history --stop-on-stdin` stops scheduling when the parent closes
the pipe. The earlier of EOF and the duration limit determines `stopped_by`
(`stdin` or `max-duration`). In-flight operations drain before final reads.
The session client records a definite rejection as a failure unless an
earlier attempt still has an unresolved effect. Unexpected statuses also
appear in the summary.

In `cluster-load` histories the value field `v` is the first eight bytes of
SHA-256 over the full value, interpreted as an unsigned big-endian integer.
Use this representation for every merged preload and readback event.
`idcheck` preserves all 64 bits. It leaves unacknowledged operations open
through the history and tracks the earliest feasible time of each step.
If a write restarts at version 1 after a deletion, all later steps in that
order must occur after the minimum tombstone retention period.
