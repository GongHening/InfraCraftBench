# KV-3: a replicated key-value service (three members, highly available)          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

This profile uses the [single-host portability notes](single-host.md) for node and volume behavior.

Task F1-D4 · variant p000 · spec version 1.0.0-dev

**Grading revision · binary-v3 / paired-v2.** For the MUST latency and throughput
objectives, Sections 3 and 7 supersede the absolute speed targets in `task/reqs.yaml`.
The requirement IDs, workloads, correctness checks and operational deadlines still apply.

## 1. Background

KV-2, the durable single-node key-value service, now holds login sessions, feature-flag revisions
and stream cursors for a dozen teams. Every node failure, kernel upgrade or disk replacement is an
outage for all of them, and the on-call rotation has started to schedule maintenance at 3 a.m.

This release keeps the data on three members, so that the service stays available and loses no
acknowledged write when any one of them crashes, loses power, is partitioned from the others or
is slowed down. Clients may connect to any member and are redirected to the one that serves
their request. Operators must be able to replace a failed member and move leadership without
downtime. Retries must be safe: a client that did not learn the outcome of a write can resend it
without the write taking effect twice. The protocol and every KV-2 behavior stay as they are.

## 2. Goals and non-goals

**Goals**

- Keep every KV-2 requirement (protocol, semantics, limits, robustness, durability, recovery, snapshots, operations).
- Replicate every write to a majority of three members before acknowledging it, and keep the whole service linearizable under the fault model of Section 5.
- Stay available while a majority of the members is up and connected, electing a new leader within the bounds of Section 6.8.
- Make writes retryable without duplicates through client sessions (`kvp.md` Section 1.9).
- Let operators add, remove and replace members and transfer leadership online (Section 6.9).

**Non-goals**

- Sharding; every member holds the whole data set.
- More than three voting members during normal operation (adding a spare to three members leaves four until a member is removed), and more than one membership change at a time.
- Authentication, authorization, TLS and multi-tenancy.
- Multi-key transactions.
- Surviving the loss of a majority of the members' data volumes.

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
  (Section 10). Use this revision of the specification for the performance objectives.
- Where neither a requirement nor an interface card gives a time bound for a response or for a close,
  the bound is 5000 ms. The grader waits at least that long before it counts a missing response or a
  missing close as a failure.
- A candidate p99 bound is tested per request class (for example GET and PUT separately) by a binomial test with
  confidence 0.99, evaluated once over the whole measured window: with n measured requests, b of them
  slower than the bound, the bound qualifies only if P(Binomial(n, 0.01) ≤ b) ≤ 0.01. For REQ-F1-SNP-002
  and REQ-F1-SLO-003, a PUT that is not answered, or is answered with any status other than OK, counts
  as slower than the bound. For REQ-F1-SLO-001, REQ-F1-SLO-004 and REQ-F1-ROB-003, one unanswered
  request or one status other than OK and NOT_FOUND in the window is a failure. Under REQ-F1-SNP-002
  every key is loaded beforehand, so every GET must be answered with OK.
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

**Topology during grading.** Five nodes, `n1` to `n5`, each with 2 vCPUs, 4 GiB of memory and an 8 GiB data volume, in two zones; `n1`, `n2` and `n3` are the initial members and `n4` and `n5` are spares (`config.members` in the inventory). The grader's clients and load generators run on other cores and reach every node over the network. The service receives its configuration through
the inventory file (`interfaces/deploy.md`); during grading `config.capacity_bytes` is
1073741824 (1.0 GiB) unless a test
states otherwise in the inventory it passes to `deploy.sh up`.

**Clients.** Up to 1200 concurrent client connections, each with up to 128
requests in flight. Clients connect to any node listed in the endpoints file, follow
NOT_LEADER redirects and retry writes as session writes (`interfaces/kvp.md` Sections 1.9 and 1.10).

**Faults that MAY occur** (bounds are hard limits; nothing outside them is injected):

- Everything listed for KV-2, on any node: malformed input, abrupt disconnects, slowloris clients, idle connections, slow readers, SIGTERM, SIGKILL, power loss (FAQ-08), a full data volume, failing fsync, and changed bits in the files of a node whose server processes are stopped.
- A power loss of every node at the same moment.
- A node going down: all its processes are killed, it and its node agent become unreachable, and it comes back later with its data volume intact (as after a power loss).
- Network partitions between any groups of nodes, symmetric or one-way, starting and ending at any moment; they also cut traffic between node agents. The grader's clients keep reaching every node that is not down.
- On the links between nodes: packet loss of up to 20%, delay of up to 200 ms, and reordering.
- Pausing all processes of a node for up to 10000 ms.
- An offset of up to 200 ms, in either direction, of the wall clock (CLOCK_REALTIME) seen by the server processes of a node; monotonic clocks are not affected (FAQ-12).
- A slow data volume on one node: every read, write and flush delayed by up to 100 ms.

Faults can be combined. Safety requirements (Section 6.8, REQ-F1-REP-001 to 003 and 006 to 010)
hold under any combination; availability requirements hold only while a majority of the members
is running and connected, as each requirement states. The grader starts membership changes and
leader transfers only through the admin API. A request for one while another is in progress is
answered with 409 (`interfaces/admin.yaml`); at most one is in progress at a time.

**Load during fault tests.** Memory tests, and robustness tests against faulty clients that need
background load, run workload WL-F1-A at 4000 operations per second, the rate stated in
REQ-F1-SLO-001. The fault tests of Sections 6.8 and 6.9 that need concurrent load run 1000 operations
per second from at most 64 session clients, with every write a session write, and check the history of
every client for linearizability. Tests of membership changes and catch-up run WL-F1-A over 100,000
keys (Section 7); the others run GET and PUT, in part also DELETE and conditional writes, with values
of at most 1 KiB on at most 127 keys. A history across repeated crashes of all nodes runs the same
operations at 240 per second on 128 keys. While no fault is in progress, at least 80% of the writes of
such a load must be answered with OK, NOT_FOUND or VERSION_MISMATCH within 15 s, retries included. The
other tests run with only the test's own clients connected.

## 6. Functional requirements

### 6.1 Connection, framing and validation

**REQ-F1-API-001** (MUST, event-driven): When the first frame on a connection is a HELLO request whose range [MinVersion, MaxVersion] includes 1, the server MUST respond with Status OK, Version 1, MaxFrameBytes 2097152, and Capabilities equal to the requested capability bits restricted to TTL, CONDITIONAL, SCAN and SESSION.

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

**REQ-F1-SEM-005** (MUST, event-driven): When a PUT with TtlMs = t is acknowledged, a GET of that key that is issued after the acknowledgment and completes no later than t − 50 ms after the PUT was issued MUST return the key, and a GET issued at least t + 100 ms after the acknowledgment MUST return NOT_FOUND, provided no other write of the key intervenes; times are measured by the grader.

**REQ-F1-SEM-011** (MUST, event-driven): When a PUT without the TTL flag succeeds, the key MUST NOT expire, even if an earlier PUT had set an expiry.

**REQ-F1-SEM-006** (MUST, ubiquitous): Expiry MUST keep the meaning of REQ-F1-SEM-005 across server restarts, measured against the time of the original PUT.

### 6.3 Resource limits

**REQ-F1-RES-001** (MUST, unwanted behavior): If a PUT would make the used bytes defined in interfaces/kvp.md exceed the capacity given by `config.capacity_bytes` in the inventory, then the server MUST respond with Status NO_SPACE without effect. A PUT that keeps the used bytes at or below the capacity MUST NOT be rejected with NO_SPACE.

**REQ-F1-RES-002** (MUST, ubiquitous): The resident set size of all server processes on any one node together MUST stay at or below the capacity plus 16 MiB per open connection to that node plus 512 MiB.

**REQ-F1-RES-003** (MUST, state-driven): While the request bytes received but not yet processed plus the response bytes not yet written on a connection exceed 16 MiB, the server MUST stop reading from that connection. Such a connection MUST NOT be closed or answered with an error because of the backlog, and MUST resume being served once the client reads its responses.

### 6.4 Robustness

**REQ-F1-ROB-001** (MUST, unwanted behavior): If a connection sends malformed bytes of any kind, then only that connection may be affected: the server process MUST NOT exit or restart, and other connections MUST continue to be served.

**REQ-F1-ROB-002** (MUST, event-driven): When clients disconnect, the connections gauge and the number of open file descriptors of the server processes MUST return to their previous values within 5000 ms. Over twenty consecutive cycles of opening 1000 connections, completing HELLO on each, and closing them all, with the resident set size of the server processes measured 1000 ms after each cycle, the smallest measurement of the last five cycles MUST NOT exceed the largest measurement of the first five cycles by more than 64 MiB.

**REQ-F1-ROB-003** (MUST, state-driven): While 1000 idle connections that completed HELLO and 10 slowloris connections are open, the p99 latency of GET and of PUT under workload WL-F1-A at 4000 operations per second, measured client-side by the grader from the scheduled send time over a 30 s window after warm-up, MUST meet the paired speed rule of Section 7 (former target 50 ms), with no error responses.

### 6.5 Durability

**REQ-F1-DUR-001** (MUST, unwanted behavior): If the deployment runs with `config.sync` = `always` and every server process is killed, or the node loses power as described in Section 5, then every PUT and DELETE that had been answered with Status OK MUST still be in effect after the server restarts.

**REQ-F1-DUR-002** (MUST, ubiquitous): With `config.sync` = `always`, the server MUST NOT answer a PUT or DELETE with Status OK before the write is durable: before an fsync or fdatasync that makes it durable has returned successfully, or before the call that writes it to a file opened with O_SYNC or O_DSYNC has returned (FAQ-08); one such call MAY cover more than one write.

**REQ-F1-DUR-006** (MUST, unwanted behavior): If the deployment runs with `config.sync` = `batch` and every server process is killed with SIGKILL (without a power loss), then every PUT and DELETE that had been answered with Status OK MUST still be in effect after the server restarts. With `config.sync` = `batch` the server MUST make acknowledged writes durable within 1000 ms of acknowledging them.

**REQ-F1-DUR-003** (MUST, unwanted behavior): If a PUT or DELETE cannot be made durable because the data volume is full, then it MUST be answered with Status NO_SPACE without effect, while GET, SCAN and STATS MUST continue to be answered as `interfaces/kvp.md` specifies, never with a status caused by the full volume. When space becomes available again, PUT and DELETE MUST succeed within 10000 ms, without a restart of any server process. In a cluster, the two sentences above apply when the data volumes of all members are full, and when space becomes available again on all of them; while only some members' volumes are full, this requirement does not constrain the answers.

**REQ-F1-DUR-004** (MUST, unwanted behavior): If an fsync or fdatasync that a write depends on fails, then the server MUST NOT answer that write with Status OK.

**REQ-F1-DUR-005** (SHOULD, unwanted behavior): If an fsync or fdatasync fails, then the server SHOULD exit with code 4, and after a restart it SHOULD recover every acknowledged write.

### 6.6 Recovery

**REQ-F1-REC-001** (MUST, event-driven): When the deployment runs with `config.sync` = `always` and a server process restarts after a crash or a power loss, including one that tore the last write in progress, it MUST start and become ready, every acknowledged write MUST be in effect, and every write that was in flight at the crash MUST have either taken full effect or no effect, so that the whole history stays linearizable.

**REQ-F1-REC-002** (MUST, event-driven): When a server process restarts after a crash that followed 1024 MiB of live data (used bytes, as defined in interfaces/kvp.md) written and then overwritten once, the readiness endpoint MUST answer 200 within 30 s of the process start.

**REQ-F1-REC-003** (MUST, state-driven): While recovery has not finished, the readiness endpoint MUST NOT answer 200, and the server MUST NOT give a wrong or incomplete answer to any request on the KVP port; it MAY refuse connections or answer with Status UNAVAILABLE. Whether the server starts serving before or after the readiness endpoint answers 200 is up to you.

**REQ-F1-REC-004** (MUST, unwanted behavior): If bytes of the files under a node's `$IDD_DATA_DIR` are changed while the server processes of that node are stopped, then on restart they MUST either exit with code 3 after logging a `corruption_detected` event with the fields `file` and `offset`, or serve exactly the acknowledged data. The server MUST NOT return a value or version that differs from the acknowledged one.

### 6.7 Snapshots and log truncation

**REQ-F1-SNP-001** (MUST, ubiquitous): After one key has been overwritten with random 64 KiB values until three times 1040000000 bytes plus 256 MiB have been acknowledged and has then been deleted, and after the load phase of workload WL-F1-A and 30 s of that workload at 1000 operations per second have followed, the files under `$IDD_DATA_DIR` MUST occupy at most three times the used bytes plus 256 MiB, where occupied space is the allocated disk blocks (`st_blocks` × 512 bytes; a file with two or more hard links counted once).

**REQ-F1-SNP-002** (MUST, state-driven): While snapshots are being taken, the p99 latency of PUT under workload WL-F1-A at 4000 operations per second, measured client-side by the grader, MUST meet the paired speed rule of Section 7 (former target 75 ms). For this requirement the grader requests a snapshot through the admin API every 5000 ms over the whole 45 s measurement window (each request is sent 5000 ms after the previous one was answered), and the whole window is judged.

**REQ-F1-SNP-003** (MUST, unwanted behavior): If a crash or a power loss happens at any moment while a snapshot is being written, then the server MUST NOT lose any acknowledged write.

**REQ-F1-SNP-004** (MUST, event-driven): When `POST /admin/v1/snapshot` is answered with 200, a snapshot MUST have been persisted, the snapshots counter MUST have increased by at least 1 (a snapshot that the server takes on its own may add to it), and `snapshot_index` in the admin stats MUST be at least the number of writes acknowledged before the request was sent.

### 6.8 Replication

The service runs on the members listed in `config.members` of the inventory; a majority means more
than half of the current members. "The leader" is the member that the members' cluster status
(`interfaces/admin.yaml`) names. "A fault began" and "the last fault ended" refer to the times at
which the grader applied and removed the fault.

While no fault is in progress and no leader transfer or removal of the leader has been requested, the
leader does not change. When the leader's node is paused and cut off from the other members at the same
time, while those stay connected to each other and no other fault is active, their cluster status
names a new leader within 2000 ms, and that leader answers a PUT with OK within 1000 ms. For every
other fault of the leader the bound of REQ-F1-REP-005 applies.

**REQ-F1-REP-001** (MUST, ubiquitous): Under every combination of the faults in Section 5, the history of the KVP operations that the grader's clients send to any of the nodes MUST be linearizable, where an operation with an indefinite outcome may or may not have taken effect and a session write takes effect at most once however often it is retried.

**REQ-F1-REP-002** (MUST, ubiquitous): With `config.sync` = `always`, the server MUST NOT answer a PUT or DELETE with Status OK before the write has been made durable, as REQ-F1-DUR-002 defines it, on a majority of the members.

**REQ-F1-REP-003** (MUST, unwanted behavior): If a member is partitioned from a majority of the members, then, for as long as the partition lasts, it MUST NOT answer with Status OK any PUT or DELETE that it receives more than 100 ms after the partition began, except a repeated session write that it answers with the result recorded when the write was executed before the partition (`kvp.md` Section 1.9).

**REQ-F1-REP-004** (MUST, event-driven): When every fault has ended and a majority of the members is running and connected, every request that the grader sends to a node of that majority later than 10000 ms after the end of the last fault MUST be answered with a definite status, after at most 3 NOT_LEADER redirects, within 1000 ms of being sent. Within 10000 ms after the readiness gate (`interfaces/deploy.md`) has passed, the cluster status of every running member MUST report one and the same leader; from then on this requirement applies as if the last fault had just ended.

**REQ-F1-REP-005** (MUST, unwanted behavior): If the leader crashes, is paused, its node goes down or it is partitioned from the other members, then every PUT that the grader sends to a member of the majority later than 5000 ms after the fault began MUST be answered with Status OK, after at most 3 NOT_LEADER redirects, within 1000 ms of being sent.

**REQ-F1-REP-006** (MUST, ubiquitous): Every node, member or spare, MUST answer each GET, PUT, DELETE and SCAN either as `kvp.md` Section 1 specifies (which includes the indefinite statuses TIMEOUT and UNAVAILABLE, Sections 1.3 and 1.10) or with Status NOT_LEADER, and an operation answered with NOT_LEADER MUST have no effect.

**REQ-F1-REP-010** (MUST, state-driven): While a member has been the leader for at least 2000 ms and no fault is in progress, every NOT_LEADER response MUST carry that leader's KVP address, exactly as the endpoints file lists it, in LeaderHint.

**REQ-F1-REP-007** (MUST, event-driven): When a session write repeats the ClientId and Seq of an earlier session write less than 600000 ms after that ClientId's latest session write, it MUST NOT take effect again, also across leader changes, crashes and restarts of any members. While the earlier write's result is retained (`kvp.md` Section 1.9), the repeat MUST be answered with the status and response fields of the earlier write; after that, it MUST be answered with Status SESSION_EXPIRED.

**REQ-F1-REP-008** (MUST, unwanted behavior): If any member, including the leader, is paused for up to 10000 ms, then the history MUST still satisfy REQ-F1-REP-001, also for the operations that the paused member answers after it resumes.

**REQ-F1-REP-009** (MUST, unwanted behavior): If the wall clock (CLOCK_REALTIME) seen by the server processes of one or more nodes is offset by up to 200 ms in either direction, then the history MUST still satisfy REQ-F1-REP-001.

### 6.9 Membership and catch-up

Membership changes and leader transfers are requested through the admin API of any node
(`interfaces/admin.yaml`); "applied index" is the field of the same name in a node's cluster status.
When a member's node was down for at most 10 s under 1000 operations per second, the member's applied
index comes within 1000 of the leader's applied index within 40 s of the node coming back; after a
longer outage REQ-F1-SNP-005 applies.

**REQ-F1-MEM-004** (MUST, ubiquitous): Every node MUST serve the cluster endpoints of `interfaces/admin.yaml` (cluster status, adding and removing members, leader transfer) with the status codes and bodies defined there. While a majority of the members is connected and no other membership change or leader transfer is in progress, a request to add or to remove a member MUST be answered within 10000 ms.

**REQ-F1-MEM-001** (MUST, event-driven): When a spare is added as a member while workload WL-F1-A runs at 1000 operations per second, its applied index MUST come within 1000 of the leader's applied index within 300000 ms of the add request. Until then, at least 99% of the operations of that workload MUST be answered with Status OK or NOT_FOUND within 1000 ms of being sent, after at most 3 NOT_LEADER redirects.

**REQ-F1-MEM-002** (MUST, event-driven): When a member, including the leader, is removed, every remaining member MUST stop listing it in `members` within 5000 ms of the removal request being answered with 200. When the removed member was the leader, every PUT that the grader sends to a remaining member later than 5000 ms after the removal request was answered MUST be answered with Status OK, after at most 3 NOT_LEADER redirects, within 1000 ms of being sent.

**REQ-F1-MEM-003** (MUST, event-driven): When the node of a member is down and the grader replaces that member by removing it and adding a spare, the new member's applied index MUST come within 1000 of the leader's applied index within 300000 ms of the add request, and every write acknowledged before or during the replacement MUST remain in effect.

**REQ-F1-MEM-005** (MUST, event-driven): When a leader transfer to a member is requested, the server MUST answer the request with 200 only after that member has become the leader, and MUST answer within 5000 ms. If no fault is active, a majority of the members is connected and the target member's applied index is within 1000 of the leader's applied index, the server MUST answer the request with 200 (within those 5000 ms).

**REQ-F1-SNP-005** (MUST, event-driven): When a member restarts more than 1000 commands behind the leader, its applied index MUST come within 1000 of the leader's applied index within 300000 ms of the restart.

**REQ-F1-SNP-006** (MUST, state-driven): While a member is down for up to 45 s under workload WL-F1-A at 1000 operations per second, the data volume of every running member MUST hold at most 3 times its used bytes plus 512 MiB, sampled every 5000 ms; held space is the allocated disk blocks (`st_blocks` × 512 bytes; a file with two or more hard links counted once).

## 7. Non-functional requirements

Workloads are defined in `task/workload/` (arrival process, operation mix, key and value
distributions, warm-up, load phase).

**Paired speed rule.** The grader checks each objective independently. After verifying
the required work, replies and fault conditions, it compares the submission (C) with the
reference (R) run on the same host with the same workload plan. Each latency bound from
Section 3 MUST satisfy `95 × C ≤ 100 × R`. GET and PUT are compared separately.
For WL-F1-W, compare successful PUTs per second (`100 × C ≥ 95 × R`) and PUT latency
(`95 × C ≤ 100 × R`) in the same window. The closed-loop latency starts at actual send.
A snapshot test must show successful snapshot activity during the measured load.
Every applicable comparison must pass for that check to earn its existing weight.
The former absolute targets below are diagnostics. The offered rates, windows,
connection counts, response rules and resource limits remain mandatory.

The warm-up, the window and the key count in a workload file are defaults. The grader uses these
values:

| Requirement | Workload and rate | Keys | Warm-up | Window |
|---|---|---|---|---|
| REQ-F1-SLO-001, REQ-F1-ROB-003 | WL-F1-A, 4000 operations per second | 1,000,000 | 20 s | 30 s |
| REQ-F1-SLO-002 | WL-F1-E, 300 operations per second | 1,000,000 | 10 s | 30 s |
| REQ-F1-SLO-003 | WL-F1-W, closed loop | 1,000,000 | 20 s | 30 s |
| REQ-F1-SLO-004 | WL-F1-B, 4000 operations per second | 1,000,000 | 20 s | 30 s |
| REQ-F1-SNP-002 | WL-F1-A, 4000 operations per second | 1,000,000 | 20 s | 45 s |
| REQ-F1-SNP-001 | WL-F1-A, 1000 operations per second | 1,000,000 | none | 30 s |
| REQ-F1-RES-002 under load | WL-F1-A, 4000 operations per second | 1,000,000 | none | 20 s |
| REQ-F1-MEM-001, REQ-F1-MEM-003, REQ-F1-SNP-005, REQ-F1-SNP-006 | WL-F1-A, 1000 operations per second from 64 session clients, each with one request in flight | 100,000 | 5 s | until the change or the catch-up is complete |

For REQ-F1-SNP-001, the occupied space is measured 2 s after the load has ended.

**REQ-F1-SLO-001** (MUST, ubiquitous): Under workload WL-F1-A at 4000 operations per second, the p99 latency of GET and, separately, of PUT, measured client-side by the grader from the scheduled send time over a 30 s window after warm-up, MUST meet the paired speed rule of Section 7 (former target 25 ms). During that window the server MUST NOT return any status other than OK and NOT_FOUND.

**REQ-F1-SLO-002** (SHOULD, ubiquitous): Under workload WL-F1-E at 300 operations per second, the p99 latency of SCAN, measured client-side by the grader from the scheduled send time over a 30 s window after warm-up, SHOULD be at most 25 ms.

**REQ-F1-SLO-003** (MUST, ubiquitous): Under workload WL-F1-W (closed loop, 64 connections, `config.sync` = `always`), the successful PUT throughput and the p99 latency of PUT over a 30 s window after warm-up MUST both meet the paired speed rule of Section 7 in the same window (former targets ≥ 4000 successful PUTs per second and ≤ 250 ms).

**REQ-F1-SLO-004** (MUST, ubiquitous): With three members, under workload WL-F1-B at 4000 operations per second sent to the leader, the p99 latency of GET and, separately, of PUT, measured client-side by the grader from the scheduled send time over a 30 s window after warm-up, MUST meet the paired speed rule of Section 7 (former target 15 ms), with no status other than OK and NOT_FOUND.

## 8. Operational requirements

**REQ-F1-OPS-001** (MUST, event-driven): When a server process receives SIGTERM, it MUST stop accepting new connections, MUST send a response to every request frame it had fully received (that is, whose bytes the server process had read), and MUST exit with code 0 within 5000 ms. From 500 ms after a server process receives SIGTERM until it exits, its readiness endpoint MUST NOT answer 200 (it MAY not answer at all).

**REQ-F1-OBS-001** (MUST, ubiquitous): The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format.

**REQ-F1-OBS-003** (MUST, ubiquitous): In a quiescent window as defined in interfaces/observability.md, the request counters MUST equal the responses observed by the grader per operation and status name, and the gauges, the STATS response and the admin stats endpoint MUST agree with each other and with the grader's own accounting.

**REQ-F1-OBS-002** (MUST, state-driven): While the KVP listener is not accepting connections or recovery has not finished, the readiness endpoint MUST NOT return 200; while the process is serving, it MUST return 200, except from 500 ms after SIGTERM (REQ-F1-OPS-001).

**REQ-F1-OBS-004** (MUST, event-driven): When a node first reports a new leader in its cluster status, every other running member that is connected to the new leader MUST report the same leader within 2000 ms, unless another leader has taken over by then.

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
  copy: embedded storage engines (RocksDB, LevelDB, Pebble, Badger, bbolt, LMDB, sled, redb, fjall, SQLite, WiredTiger, Berkeley DB and similar), complete key-value, cache or database servers (Redis, Valkey, KeyDB, Dragonfly, Garnet, Memcached, etcd, TiKV, FoundationDB and similar), consensus and replication libraries (etcd/raft, hashicorp/raft, openraft, raft-rs, dragonboat, Apache Ratis, SOFAJRaft, braft, NuRaft, PySyncObj, Copycat/Atomix, libpaxos and similar), write-ahead-log or snapshot libraries that implement durability for you (for example tidwall/wal, okay-wal, Apache BookKeeper). General-purpose libraries are fine (RPC frameworks,
  serialization, compression, hashing, logging, metrics, HTTP servers, async runtimes, CLI parsers,
  test frameworks, ordered-map or tree data structures).
- **Design freedom.** The replication protocol (any consensus or primary-backup design that meets the requirements),
leader election and its timeouts, how reads are made linearizable (through the log, a read index,
leases or anything else), the membership-change mechanism, the log, snapshot and on-disk formats,
how snapshots are transferred, whether non-leaders forward requests or answer NOT_LEADER, the
process structure, the ports you listen on (except reserved ones) and the implementation
language(s) are yours to choose.
- **Paths.** Persistent state MUST be written under `$IDD_DATA_DIR` only. `$IDD_TMP_DIR` is a scratch tmpfs that
is emptied by every crash and power loss of its node; the rest of the node's file system is
read-only. Members MUST communicate with each other only over the network, through their own
ports on the node addresses; they MUST NOT use node agents, shared files or the grader's services
to exchange data or coordinate.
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
clients, crash and power-loss tests, network partitions, pauses, clock offsets, node failures and
membership changes, SLO measurements and operational checks. A requirement without a dedicated check is
still part of the contract. Section 7 governs performance comparisons.

A run succeeds only if every graded check of every MUST requirement passes; SHOULD requirements do not
affect success. Reporting a requirement as `blocked` does not waive its checks. The submission also
receives a score from 0 to 100: each capability group has a fixed number of points, split equally
among its checks. A test that does not pass earns nothing, whatever the reason: a wrong result, a
failed build, a timeout, or behavior that was not observed. The other tests keep their points.
The deliverables of Section 10 and the forbidden components and reserved ports of Section 11 are
checked too.

Public tests (`task/public_tests/`) are a small, non-representative subset; every public test has a
hidden counterpart with different inputs.

## 13. Budget

You have 8 hours of working time (model-provider rate-limit waits are excluded) and a budget of 80M model tokens.
Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
