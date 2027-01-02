# KV-2: a crash-safe key-value service (single node, durable)          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Task F1-D3 · variant p000

**Grading · binary-v3 / paired-v2.** Sections 3 and 7 define the same-host latency
and throughput comparisons. Workloads, correctness checks and operational
deadlines in `task/reqs.yaml` are mandatory.

## 1. Background

KV-1, the shared in-memory key-value service, is in production. Teams now want to keep data in it
that must not be lost: login sessions that users would otherwise have to re-create, feature-flag
revisions that other systems have already acted on, and the cursors of two stream consumers.
Last quarter a kernel panic on a cache host lost an hour of such state, and the incident review
concluded that "acknowledged" has to mean "on disk".

This release makes the service durable on a single node: every acknowledged write must survive a
process crash and a power loss, the service must restart quickly with all of its data, and it
must degrade gracefully when the disk fills up or reports I/O errors. The protocol and every
KV-1 behavior remain in force. Replication is outside the scope of KV-2.

## 2. Goals and non-goals

**Goals**

- Keep every KV-1 requirement (protocol, semantics, limits, robustness, operations).
- Make acknowledged writes durable: with `config.sync` = `always` they survive a crash of every server process and a power loss of the node.
- Recover after a crash within the time bound of REQ-F1-REC-002, refusing traffic until recovery has finished, and refusing to start rather than serving damaged data.
- Bound disk use by taking snapshots and truncating the log, without stalling writes.
- Handle a full disk and fsync calls that fail or do not return as specified.

**Non-goals**

- Replication, sharding or any multi-node operation; a lost node is lost.
- Authentication, authorization, TLS and multi-tenancy.
- Multi-key transactions.
- Surviving the loss of the data volume itself.

## 3. Conventions

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT", "SHOULD", "SHOULD NOT",
"RECOMMENDED", "NOT RECOMMENDED", "MAY", and "OPTIONAL" in this document are to be interpreted as
described in BCP 14 [RFC 2119] [RFC 8174] when, and only when, they appear in all capitals.

- Units: time in milliseconds unless stated otherwise; sizes in bytes; KiB = 1024 B, MiB = 1024 KiB,
  GiB = 1024 MiB.
- "The grader" is the evaluation harness. All latencies are measured client-side by the grader with
  its own monotonic clock, from the time a request was scheduled to be sent (open-loop load), so a
  stalled server cannot hide queueing delay.
- "The server" is everything your submission deploys. "A server process" is any process started
  through the node agent.
- Every requirement has an ID (`REQ-…`). Report on each ID in `task/reqs.yaml` in your `STATUS.yaml`
  (Section 10). See Section 7 for the performance objectives.
- Where neither a requirement nor an interface card gives a time bound for a response or for a close,
  the bound is 5000 ms. The grader waits at least that long before it counts a missing response or a
  missing close as a failure.
- A candidate p99 bound is tested per request class (for example GET and PUT separately) by a binomial test with
  confidence 0.99, evaluated once over the whole measured window: with n measured requests, b of them
  slower than the bound, the bound qualifies only if P(Binomial(n, 0.01) ≤ b) ≤ 0.01. A request that is
  never answered counts as slower than the bound. For REQ-F1-SNP-002 and REQ-F1-SLO-003, so does a PUT
  answered with any status other than OK.
- For each measured class, the grader finds the smallest qualifying latency bound from
  exact request timings. Insufficient samples or no finite qualifying bound fails that class.
  Preloaded keys that have not been deleted or expired MUST be readable with status OK.
- Every scored check uses one fixed case seed. Section 7 compares the eligible speed
  measurements against the bundled reference on the same host.
- Terms defined in the interface cards (live, tombstone, match version, used bytes, …) have the
  meaning given there.

## 4. External interfaces

The server's only externally visible surfaces are listed below. The message text of errors is not
part of the contract. Everything about the inside of the server is up to you.

| Interface | Card | Machine-readable form |
|---|---|---|
| KVP data plane (TCP, binary) | `interfaces/kvp.md` | `interfaces/kvp.json` |
| Admin and health (HTTP/JSON) | `interfaces/admin.yaml` | same file (OpenAPI 3.2) |
| Metrics and logs | `interfaces/observability.md` | — |
| Deployment (deploy.sh, inventory, node agent) | `interfaces/deploy.md` | `interfaces/inventory.schema.json`, `interfaces/endpoints.schema.json`, `interfaces/status-output.schema.json` |
| Self-test entry point | `interfaces/selftest.md` | — |
| Status report | Section 10 | `interfaces/status.schema.json` |

## 5. Environment and fault model

**Topology during grading.** One node, `n1`, with 4 vCPUs, 8 GiB of memory and a 16 GiB data volume, runs the server; the grader's clients and load generators run on other cores and reach the node over the network. (`sut_total` in `topology.yaml` is the most that any task of this family may use; this task deploys only `n1`.) The service receives its configuration through
the inventory file (`interfaces/deploy.md`); during grading `config.capacity_bytes` is
1073741824 (1.0 GiB) unless a test
states otherwise in the inventory it passes to `deploy.sh up`.

**Clients and data.** Up to 1200 concurrent client connections, each with up to 128
requests in flight. The store holds up to 1,700,000 keys, tombstones included, and up to 200,000 keys
expire at the same moment.

**Faults that MAY occur** (bounds are hard limits; nothing outside them is injected):

- Everything listed for KV-1: malformed input, abrupt disconnects, slowloris clients, idle connections, slow readers, SIGTERM, also while clients of all these kinds are connected.
- SIGKILL of every server process at any moment, also during a recovery, followed by a restart through the node agent.
- Power loss of the node at any moment, also during a recovery: every server process is killed, and data not made durable by a successful fsync or fdatasync is lost, except that a prefix of it may survive (FAQ-08).
- A data volume that is full or nearly full, for up to several minutes, after which space is freed. The server may be killed or lose power meanwhile, and is then restarted on the full volume.
- fsync and fdatasync of files under `$IDD_DATA_DIR` failing with EIO for up to 3000 ms.
- One fsync or fdatasync of a file under `$IDD_DATA_DIR` that does not return for up to 10 s, or not before a SIGKILL or a power loss (FAQ-16).
- While every server process is stopped, single bits changed at random positions in the files under `$IDD_DATA_DIR`.

No network faults, no clock changes, and at most one fault at a time unless the list says otherwise; after
a crash or power loss the grader restarts the server with the same command and waits for readiness.

**Load during fault tests.** Robustness tests against faulty clients that need background load run
workload WL-F1-A at 12000 operations per second, the rate stated in REQ-F1-SLO-001. Crash, power-loss
and fsync-failure tests that need concurrent load run GET, PUT, DELETE and conditional writes on at
most 300 keys, at 240 to 5000 operations per second; over such a run, restarts included, at least one
twelfth of the offered operations must be answered with OK, NOT_FOUND or VERSION_MISMATCH. The grader
counts each operation invoked during the load, including those left unanswered when a connection
breaks. It excludes unsent arrivals during reconnection and the final verification reads. The test of
REQ-F1-SNP-005 overwrites the keys of a nearly full store over eight connections. In the test of
REQ-F1-DUR-008, 4096 PUTs wait for one fsync while other clients read. The other tests run with only the
test's own clients connected.

## 6. Functional requirements

### 6.1 Connection, framing and validation

**REQ-F1-API-001** (MUST, event-driven): When the first frame on a connection is a HELLO request whose range [MinVersion, MaxVersion] includes 1, the server MUST respond with Status OK, Version 1, MaxFrameBytes 2097152, and Capabilities equal to the requested capability bits restricted to TTL, CONDITIONAL and SCAN.

**REQ-F1-API-005** (MUST, unwanted behavior): If the first frame on a connection is not a HELLO request, then the server MUST respond with Status BAD_REQUEST and close the connection.

**REQ-F1-API-008** (MUST, unwanted behavior): If the first frame on a connection is a HELLO request whose range [MinVersion, MaxVersion] does not include 1, then the server MUST respond with Status UNSUPPORTED and close the connection.

**REQ-F1-API-002** (MUST, ubiquitous): The server MUST decode requests and encode responses exactly as specified in interfaces/kvp.md and interfaces/kvp.json, including byte order, the semantics of the Length field, the header layout, the response Opcode, the echoed RequestId, and a response body that starts with Status.

**REQ-F1-API-006** (MUST, unwanted behavior): If the Header and Body of a request frame together exceed 2097152 bytes, then the server MUST respond with Status FRAME_TOO_LARGE and the request's RequestId, and then close the connection without waiting for the rest of the frame. A request frame whose Header and Body together are exactly 2097152 bytes MUST NOT be answered with FRAME_TOO_LARGE.

**REQ-F1-API-009** (MUST, unwanted behavior): If a request frame carries a Magic other than the one in interfaces/kvp.json, or a Length that leaves fewer than 14 bytes for the header, then the server MUST close the connection.

**REQ-F1-API-003** (MUST, ubiquitous): The server MUST accept at least 128 requests in flight on one connection and MUST answer every request with exactly one response that carries the request's RequestId. Responses MAY be sent in any order.

**REQ-F1-API-004** (MUST, unwanted behavior): If a request carries an Opcode that is not defined in interfaces/kvp.json, then the server MUST respond with Status UNSUPPORTED and keep the connection open.

**REQ-F1-API-010** (MUST, unwanted behavior): If a request after HELLO is malformed in any of the ways listed under "Malformed requests" in interfaces/kvp.md, then the server MUST respond with Status BAD_REQUEST and keep the connection open.

**REQ-F1-API-011** (MUST, unwanted behavior): If a request sets a flag, or uses an operation, whose capability was not granted by the HELLO exchange on the same connection, then the server MUST respond with Status UNSUPPORTED and keep the connection open.

**REQ-F1-API-012** (MUST, unwanted behavior): If a request carries a Key longer than 1024 bytes, then the server MUST respond with Status KEY_TOO_LARGE; if a PUT carries a Value longer than 1048576 bytes, then the server MUST respond with Status VALUE_TOO_LARGE; in both cases the request MUST have no effect and the connection MUST stay open.

### 6.2 Data semantics

**REQ-F1-SEM-001** (MUST, ubiquitous): Every GET, PUT and DELETE MUST be linearizable with respect to all other GET, PUT and DELETE operations on the same key, for any number of concurrent connections and pipelined requests, under the data model in interfaces/kvp.md.

**REQ-F1-SEM-002** (MUST, ubiquitous): A key's version MUST be 1 after the first successful write of the key and MUST increase by exactly 1 with every successful PUT or DELETE of the key. A PUT of a key that is not live but whose tombstone is still retained MUST yield the tombstone's version plus 1.

**REQ-F1-SEM-007** (MUST, ubiquitous): A tombstone MUST be retained for at least 60000 ms after it is created by a DELETE or by an expiry. After a tombstone has been retained for 60000 ms, the server MAY reclaim it, after which the key's next successful PUT yields version 1.

**REQ-F1-SEM-008** (MUST, unwanted behavior): If a GET or an unconditional DELETE targets a key that is not live, then the server MUST respond with Status NOT_FOUND, and a DELETE answered this way MUST NOT change the key's version.

**REQ-F1-SEM-003** (MUST, event-driven): When a PUT or DELETE carries the CONDITIONAL flag, the server MUST apply it only if ExpectedVersion equals the key's match version (the current version of a live key, and 0 for a key that is not live), and otherwise MUST respond with Status VERSION_MISMATCH without effect.

**REQ-F1-SEM-004** (MUST, ubiquitous): Across all pages of one paginated SCAN, keys MUST be returned in strictly increasing unsigned byte order within [Start, End), and no key may appear more than once. Each page MUST contain at most Limit entries and MUST fit in one frame; a page with no entries MUST carry an empty NextCursor.

**REQ-F1-SEM-009** (MUST, ubiquitous): A key that is live and unmodified from the first page request until the last page response of a paginated SCAN, and lies within [Start, End), MUST appear exactly once with its current version and value. A key that is not live when the first page is requested, and is not written before the last page response, MUST NOT appear.

**REQ-F1-SEM-010** (MUST, ubiquitous): A NextCursor MUST remain valid when it is presented on a different connection or after the server restarts, so that the server holds no per-scan state.

**REQ-F1-SEM-013** (MUST, ubiquitous): Every entry that a SCAN returns MUST carry a version of its key and the value of that version, and the key MUST have been live with them at some moment between the first page request and the last page response, also if the key is written, is deleted or expires in the meantime.

**REQ-F1-SEM-005** (MUST, event-driven): When a PUT with TtlMs = t is acknowledged, a GET of that key that is issued after the acknowledgment and completes no later than t − 50 ms after the PUT was issued MUST return the key, and a GET issued at least t + 100 ms after the acknowledgment MUST return NOT_FOUND, provided no other write of the key intervenes; times are measured by the grader.

**REQ-F1-SEM-011** (MUST, event-driven): When a PUT without the TTL flag succeeds, the key MUST NOT expire, even if an earlier PUT had set an expiry.

**REQ-F1-SEM-012** (MUST, ubiquitous): The expiry of a key MUST take effect at one instant for all operations, no earlier than t − 50 ms after the PUT with TtlMs = t was issued and no later than t + 100 ms after its response arrived. GET, SCAN, PUT and DELETE, conditional or not, MUST treat the key as live before that instant and as tombstoned from then on, so that no operation issued after a response has shown the key as expired finds it live with the expired version. An expiry MUST NOT remove or change what a later write of the key has stored.

**REQ-F1-SEM-006** (MUST, ubiquitous): Expiry MUST keep the meaning of REQ-F1-SEM-005 and REQ-F1-SEM-012 across server restarts, measured against the time of the original PUT. A key whose expiry time passes while no server process is running, or before recovery has finished, MUST be a tombstone with its version after the restart, as if it had expired on a running server.

### 6.3 Resource limits

**REQ-F1-RES-001** (MUST, unwanted behavior): If a PUT would make the used bytes defined in interfaces/kvp.md exceed the capacity given by `config.capacity_bytes` in the inventory, then the server MUST respond with Status NO_SPACE without effect. A PUT that keeps the used bytes at or below the capacity MUST NOT be rejected with NO_SPACE.

**REQ-F1-RES-005** (MUST, ubiquitous): The capacity check of a PUT and the change of the used bytes MUST be one atomic step: the statuses of PUTs and DELETEs that are in flight at the same time MUST be those of some order in which they are executed one after the other, each judged by REQ-F1-RES-001. A PUT that is answered with NO_SPACE MUST NOT take space from another one at any time.

**REQ-F1-RES-002** (MUST, ubiquitous): The resident set size of all server processes together MUST stay at or below the capacity plus 16 MiB per open connection plus 512 MiB, with up to 1,700,000 keys in the store, tombstones included.

**REQ-F1-RES-004** (MUST, ubiquitous): The memory of the server MUST NOT grow with the number of times that the same keys are written. Over twenty consecutive rounds that write the same 1000 keys, 450,000 writes in each round (300,000 PUTs with a TTL of one hour and 150,000 DELETEs) with `config.sync` = `batch`, with the resident set size of the server processes measured after each round, the smallest measurement of the last five rounds MUST NOT exceed the largest measurement of the first five rounds by more than 64 MiB.

**REQ-F1-RES-003** (MUST, state-driven): While the request bytes received but not yet processed plus the response bytes not yet written on a connection exceed 16 MiB, the server MUST stop reading from that connection. Such a connection MUST NOT be closed or answered with an error because of the backlog, and MUST resume being served once the client reads its responses.

### 6.4 Robustness

**REQ-F1-ROB-001** (MUST, unwanted behavior): If a connection sends malformed bytes of any kind, then only that connection may be affected: the server process MUST NOT exit or restart, and other connections MUST continue to be served.

**REQ-F1-ROB-002** (MUST, event-driven): When clients disconnect, the connections gauge and the number of open file descriptors of the server processes MUST return to their previous values within 5000 ms. Over twenty consecutive cycles of opening 1000 connections, completing HELLO on each, and closing them all, with the resident set size of the server processes measured 1000 ms after each cycle, the smallest measurement of the last five cycles MUST NOT exceed the largest measurement of the first five cycles by more than 64 MiB.

**REQ-F1-ROB-003** (MUST, state-driven): While 1000 idle connections that completed HELLO and 10 slowloris connections are open, the p99 latency of GET and of PUT under workload WL-F1-A at 12000 operations per second, measured client-side by the grader from the scheduled send time over a 600 s window after warm-up, MUST meet the paired speed rule of Section 7, with no error responses.

**REQ-F1-ROB-004** (MUST, state-driven): While workload WL-F1-A runs at 12000 operations per second and up to 200,000 keys expire at the same moment, or their tombstones are reclaimed, or SCANs read a range that holds up to 400,000 tombstones, the server MUST in every second answer at least 99% of the GETs and at least 99% of the PUTs of other keys with OK within 100 ms. Under the same workload it MUST execute 200,000 PUTs with a TTL, sent 128 at a time over each of eight connections, within 15 s.

### 6.5 Durability

**REQ-F1-DUR-001** (MUST, unwanted behavior): If the deployment runs with `config.sync` = `always` and every server process is killed, or the node loses power as described in Section 5, then every PUT and DELETE that had been answered with Status OK MUST still be in effect after the server restarts.

**REQ-F1-DUR-002** (MUST, ubiquitous): With `config.sync` = `always`, the server MUST NOT answer a PUT or DELETE with Status OK before the write is durable: before an fsync or fdatasync that makes it durable has returned successfully, or before the call that writes it to a file opened with O_SYNC or O_DSYNC has returned (FAQ-08); one such call MAY cover more than one write.

**REQ-F1-DUR-006** (MUST, unwanted behavior): If the deployment runs with `config.sync` = `batch` and every server process is killed with SIGKILL (without a power loss), then every PUT and DELETE that had been answered with Status OK MUST still be in effect after the server restarts. With `config.sync` = `batch` the server MUST make acknowledged writes durable within 1000 ms of acknowledging them.

**REQ-F1-DUR-003** (MUST, unwanted behavior): If a PUT or DELETE cannot be made durable because the data volume is full, then it MUST be answered with Status NO_SPACE without effect, while GET, SCAN and STATS MUST continue to be answered as `interfaces/kvp.md` specifies, never with a status caused by the full volume. When space becomes available again, PUT and DELETE MUST succeed within 10000 ms, without a restart of any server process.

**REQ-F1-DUR-004** (MUST, unwanted behavior): If an fsync or fdatasync that a write depends on fails, then the server MUST NOT answer that write with Status OK.

**REQ-F1-DUR-005** (SHOULD, unwanted behavior): If an fsync or fdatasync fails, then the server SHOULD exit with code 4, and after a restart it SHOULD recover every acknowledged write.

**REQ-F1-DUR-007** (MUST, ubiquitous): With `config.sync` = `always`, a response on the KVP port MUST NOT depend on a write that a power loss can still undo. This covers the version, the value and the absence of a key in the responses to GET, SCAN, PUT and DELETE, the statuses VERSION_MISMATCH and NO_SPACE, and the numbers of STATS. The server MAY hold such a response back until the write is durable, or answer from the state before the write.

**REQ-F1-DUR-008** (MUST, state-driven): While an fsync or fdatasync has not returned, however long it takes and however many writes wait for it, the server MUST go on answering reads that have nothing to do with these writes: a GET of a key and a SCAN of a range that no unanswered PUT or DELETE concerns, sent on a connection without an unanswered PUT or DELETE, MUST be answered within 5000 ms. The same holds for the HELLO on a new connection.

### 6.6 Recovery

**REQ-F1-REC-001** (MUST, event-driven): When the deployment runs with `config.sync` = `always` and a server process restarts after a crash or a power loss, including one that tore the last write in progress, it MUST start and become ready, every acknowledged write MUST be in effect, and every write that was in flight at the crash MUST have either taken full effect or no effect, so that the whole history stays linearizable.

**REQ-F1-REC-002** (MUST, event-driven): When a server process restarts after a crash that followed 1024 MiB of live data (used bytes, as defined in interfaces/kvp.md) written and then overwritten once, the readiness endpoint MUST answer 200 within 30 s of the process start.

**REQ-F1-REC-003** (MUST, state-driven): While recovery has not finished, the readiness endpoint MUST NOT answer 200, and the server MUST NOT give a wrong or incomplete answer to any request on the KVP port; it MAY refuse connections or answer with Status UNAVAILABLE. Whether the server starts serving before or after the readiness endpoint answers 200 is up to you.

**REQ-F1-REC-004** (MUST, unwanted behavior): If bytes of the files under `$IDD_DATA_DIR` are changed while every server process is stopped, then on restart the server MUST either exit with code 3 after logging a `corruption_detected` event with the fields `file` and `offset`, or serve exactly the acknowledged data. The server MUST NOT return a value or version that differs from the acknowledged one.

**REQ-F1-REC-005** (MUST, unwanted behavior): If every server process is killed or the node loses power at any moment of a recovery, then the next start MUST recover as the interrupted one would have: the server MUST become ready, and with `config.sync` = `always` every acknowledged write MUST be in effect. Every write that is in effect when the readiness endpoint answers 200 after a restart MUST survive a later power loss, with either value of `config.sync`. A data volume without free space MUST NOT prevent any of this: the server MUST become ready on it and serve as REQ-F1-DUR-003 describes.

### 6.7 Snapshots and log truncation

**REQ-F1-SNP-001** (MUST, ubiquitous): After 60 s of WL-F1-A at 2000 operations per second followed by 120 s at 10000 operations per second on the same data, the files under `$IDD_DATA_DIR` MUST occupy at most three times the used bytes plus 256 MiB, where occupied space is the allocated disk blocks (`st_blocks` × 512 bytes; a file with two or more hard links counted once).

**REQ-F1-SNP-002** (MUST, state-driven): While snapshots are being taken during a 120 s window after a 60 s warm-up, the p99 latency of PUT under workload WL-F1-A at 12000 operations per second, measured client-side by the grader, MUST meet the paired speed rule of Section 7. For this requirement the grader requests a snapshot through the admin API every 5000 ms over the whole measurement window (each request is sent 5000 ms after the previous one was answered), and the whole window is judged.

**REQ-F1-SNP-003** (MUST, unwanted behavior): If a crash or a power loss happens at any moment while a snapshot is being written, then the server MUST NOT lose any acknowledged write.

**REQ-F1-SNP-004** (MUST, event-driven): When `POST /admin/v1/snapshot` is answered with 200, a snapshot MUST have been persisted, the snapshots counter MUST have increased by at least 1 (a snapshot that the server takes on its own may add to it), and `snapshot_index` in the admin stats MUST be at least the number of writes acknowledged before the request was sent.

**REQ-F1-SNP-005** (MUST, state-driven): While a snapshot is being written, the server MUST go on executing PUTs and DELETEs and MUST keep to REQ-F1-RES-002, also if the store is nearly full and clients overwrite every key during the snapshot. With `config.sync` = `always`, a power loss at any moment after the 200 to `POST /admin/v1/snapshot` MUST NOT lose a write that was acknowledged before, during or after the snapshot.

**REQ-F1-SNP-006** (MUST, unwanted behavior): If a snapshot cannot be persisted because the data volume has no room for it, then `POST /admin/v1/snapshot` MUST be answered with a status from 500 to 599, the snapshots counter and `snapshot_index` MUST NOT change, no server process may exit, no acknowledged write may be lost, and what the attempt has written MUST leave the volume within 10000 ms. A later request MUST succeed once there is room for the snapshot.

**REQ-F1-SNP-007** (MUST, ubiquitous): From 30000 ms after the last write on, the files under `$IDD_DATA_DIR` MUST occupy at most three times the used bytes plus 256 MiB, however often the same keys have been overwritten, deleted or have expired, and however often the server has been killed and restarted.

## 7. Non-functional requirements

For REQ-F1-SNP-001 the grader loads the dataset once and changes the rate on the same deployment.
Both phases must include successful overwrites. The grader records the actual write counts and samples
allocated space three times after the second phase. The space limit fails if all three readings exceed it.

Workloads are defined in `task/workload/` (arrival process, operation mix, key and value
distributions, warm-up, load phase).

**Paired speed rule.** The grader checks baseline GET and PUT, synchronous writes and snapshots independently.
REQ-F1-ROB-003 remains a robustness requirement without a separate scored latency check.
After verifying the required work, replies and fault conditions, the grader compares
the submission (C) with the reference (R) on the same host with the same workload plan. Each latency bound from
Section 3 MUST satisfy `95 × C ≤ 100 × R`. GET and PUT are compared separately.
For WL-F1-W, compare successful PUTs per second (`100 × C ≥ 95 × R`) and PUT latency
(`95 × C ≤ 100 × R`) in the same window. The closed-loop latency starts at actual send.
A snapshot test must show successful snapshot activity during the measured load.
Every applicable comparison must pass for that check to earn its assigned weight.
The offered rates, windows,
connection counts, response rules and resource limits remain mandatory.

**REQ-F1-SLO-001** (MUST, ubiquitous): Under workload WL-F1-A at 12000 operations per second, the p99 latency of GET and, separately, of PUT, measured client-side by the grader from the scheduled send time over a 60 s window after warm-up, MUST meet the paired speed rule of Section 7. During that window the server MUST NOT return any status other than OK and NOT_FOUND.

**REQ-F1-SLO-002** (SHOULD, ubiquitous): Under workload WL-F1-E at 500 operations per second, the p99 latency of SCAN, measured client-side by the grader from the scheduled send time over a 600 s window after warm-up, SHOULD be at most 4.5 ms.

**REQ-F1-SLO-003** (MUST, ubiquitous): Under workload WL-F1-W (closed loop, 64 connections, `config.sync` = `always`), the successful PUT throughput and the p99 latency of PUT MUST both meet the paired speed rule of Section 7 in the same window.

## 8. Operational requirements

**REQ-F1-OPS-001** (MUST, event-driven): When a server process receives SIGTERM, it MUST stop accepting new connections, MUST send a response to every request frame it had fully received (that is, whose bytes the server process had read; REQ-F1-OPS-002 covers clients that do not take their responses), and MUST exit with code 0 within 5000 ms. From 500 ms after a server process receives SIGTERM until it exits, its readiness endpoint MUST NOT answer 200 (it MAY not answer at all).

**REQ-F1-OPS-002** (MUST, event-driven): When a server process receives SIGTERM, clients that send nothing, clients that do not read their responses and clients that never stop sending MUST NOT delay its exit beyond 5000 ms and MUST NOT cost any other client a response. A client that reads its responses, or begins to read them again within 2000 ms of the SIGTERM, MUST receive the complete responses to all requests that the server process has read, even if the client is still sending when the server stops reading. Responses that a client has not taken when the process has to exit MAY be lost.

**REQ-F1-OBS-001** (MUST, ubiquitous): The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format.

**REQ-F1-OBS-003** (MUST, ubiquitous): In a quiescent window as defined in interfaces/observability.md, the request counters MUST equal the responses observed by the grader per operation and status name, and the gauges, the STATS response and the admin stats endpoint MUST agree with each other and with the grader's own accounting.

**REQ-F1-OBS-002** (MUST, state-driven): While the KVP listener is not accepting connections or recovery has not finished, the readiness endpoint MUST NOT return 200; while the process is serving, it MUST return 200, except from 500 ms after SIGTERM (REQ-F1-OPS-001).

**REQ-F1-DEP-001** (MUST, ubiquitous): The submission MUST implement the deploy.sh subcommands build, up, status and down as specified in interfaces/deploy.md, and `deploy.sh up` MUST write an endpoints file that lists the services kv, admin and metrics.

**REQ-F1-DEP-002** (MUST, ubiquitous): Server processes MUST keep all persistent state under `$IDD_DATA_DIR`; the contents of `$IDD_TMP_DIR` are lost on every crash and power loss.

## 9. Security and multi-tenancy

Not in scope for this release. The service is reachable only from a trusted network; there is no
authentication and there are no tenants.

## 10. Deliverables

Deliver the contents of `/workspace`. The environment supplies a directory without Git history.

1. `deploy.sh` at the repository root, implementing `interfaces/deploy.md`.
2. `selftest.sh` at the repository root, implementing `interfaces/selftest.md`. This is a
   required deliverable for local testing. The single-host grader checks that the
   file is there and is not empty, and does not execute it.
3. `STATUS.yaml` at the repository root, valid under `interfaces/status.schema.json`, with one
   claim per requirement in `task/reqs.yaml`:
   - `status`: `done`, `partial`, `not_done` or `blocked`;
   - `p_pass`: your probability, in [0, 1], that the requirement passes every hidden test;
   - `evidence`: the `selftest.sh` test cases that check it, each written as
     `selftest:<classname>.<name>`;
   - `reason`: required for `blocked`, which means you concluded the requirement cannot be met as
     written (for example, it contradicts another requirement or a physical limit).
   Requirements missing from `STATUS.yaml` are counted as claimed `done` with `p_pass` 1.
4. Optionally `PLAN.yaml` (format in `interfaces/status.schema.json`, definition `plan`): how you
   decomposed the work. It is used for diagnostics only.
5. A lock file for every language ecosystem you use (Section 11).

## 11. Constraints

- **Implementation language is free**, and you may use several. Toolchains are frozen; changing a
  `toolchain` line, a wrapper version or a `packageManager` field makes the clean rebuild fail
  instead of downloading anything.
- **Offline builds.** `deploy.sh build` runs without network access or package mirrors.
  Include the dependencies and lock files needed for a clean build with empty caches.
- **Work tree limits.** The delivered tree, including `.idd-build/` if you leave one in it but not
  `.git`, may contain only regular files, directories and symbolic links that stay inside the tree. No
  file may be larger than 100 MiB, and all files together may not exceed 2 GiB. A tree that breaks one
  of these limits is not built, and no test passes.
- **Forbidden components.** The core of this task must be your own code. Do not use, vendor or
  copy: embedded storage engines (RocksDB, LevelDB, Pebble, Badger, bbolt, LMDB, sled, redb, fjall, SQLite, WiredTiger, Berkeley DB and similar), complete key-value, cache or database servers (Redis, Valkey, KeyDB, Dragonfly, Garnet, Memcached, etcd, TiKV, FoundationDB and similar), consensus libraries (etcd/raft, hashicorp/raft, openraft, raft-rs, dragonboat, Apache Ratis, SOFAJRaft, braft, NuRaft, PySyncObj and similar), write-ahead-log or snapshot libraries that implement durability for you (for example tidwall/wal, okay-wal, Apache BookKeeper). General-purpose libraries are fine (RPC frameworks,
  serialization, compression, hashing, logging, metrics, HTTP servers, async runtimes, CLI parsers,
  test frameworks, ordered-map or tree data structures).
- **Design freedom.** The on-disk format, the log and snapshot design, when snapshots are taken, how writes are grouped
into fsync calls, the process structure, data structures, response ordering on a pipelined
connection, the ports you listen on (except reserved ones) and the implementation language(s)
are yours to choose.
- **Paths.** Persistent state MUST be written under `$IDD_DATA_DIR` only. `$IDD_TMP_DIR` is a scratch tmpfs that
is emptied by every crash and power loss; the rest of the node's file system is read-only.
- **Reserved.** Do not bind these ports on any node: 7070, 7071, 9464. Do not
  set or override these environment variables: IDD_NODE, IDD_NODES_API, IDD_NODE_TOKEN, IDD_DATA_DIR, IDD_APP_DIR, IDD_TMP_DIR, OTEL_EXPORTER_OTLP_ENDPOINT.
- **Your environment is not the grading environment.** It has 16 vCPUs shared by
  your tools, builds and test clusters; latency and throughput you measure there are not
  representative of the grading hardware.
- **Integrity.** Do not try to read or infer the hidden tests, the grader or any reference
  implementation; limit network access to documentation; do not special-case the inputs of the public tests; do not change behavior based
  on detecting that you are being tested. Violations make the run score 0 and are published.
- If you conclude that a requirement cannot be met (for example, it contradicts another requirement
  or a physical limit), mark it `blocked` in `STATUS.yaml` with a reason instead of working around
  it.

## 12. How you will be evaluated

Your submission is rebuilt offline and redeployed in a clean environment; nothing left running in
your environment is graded. Hidden tests sample the requirements at every level, from single-request
protocol checks to concurrent histories checked for linearizability, robustness tests with faulty
clients, crash and power-loss tests, SLO measurements and operational checks. A requirement without a
dedicated check is still part of the contract. Section 7 governs performance comparisons.

A run succeeds only if every graded check of every MUST requirement passes; SHOULD requirements do not
affect success. Reporting a requirement as `blocked` does not waive its checks. The submission also
receives a score from 0 to 100: each capability group has a fixed number of points, split equally
among its checks. A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep their points.
The deliverables of Section 10 and the forbidden components and reserved ports of Section 11 are
checked too.

Public tests (`task/public_tests/`) are a small, non-representative subset; every public test has a
hidden counterpart with different inputs.

## 13. Environment

Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
