# KV-1: a shared, low-latency key-value service (single node, in memory)          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Task F1-D2 · variant p000

**Grading · binary-v3 / paired-v2.** Sections 3 and 7 define the same-host latency
and throughput comparisons. Workloads, correctness checks and operational
deadlines in `task/reqs.yaml` are mandatory.

## 1. Background

Four internal services keep small, hot pieces of state in their own in-process caches: the
session service (login sessions with expiry), the feature-flag service (configuration blobs that
must be updated with compare-and-set), and two online ranking services (per-user feature values,
listed by key prefix when a model is refreshed). Each team re-implemented expiry, conditional
updates and range listing, each with different bugs, and none of them can share state with the
others.

The platform team will provide one shared key-value service instead. Clients are latency-sensitive
and send many small requests over long-lived connections, so the service speaks a compact binary
protocol, KVP, with request pipelining, instead of HTTP. KV-1 runs on a single in-memory
server. Durability and replication are outside the task. Protocol versioning and capability
negotiation let clients work across deployments with different features.

## 2. Goals and non-goals

**Goals**

- Serve KVP version 1 (interfaces/kvp.md) on one node, with linearizable single-key operations, versioned keys, conditional writes, expiring keys and ordered, paginated range scans.
- Keep memory use within a configured capacity, and keep every misbehaving client from affecting the others.
- Meet the latency objective of Section 7 under the documented workloads.
- Be operable from day one — health and readiness endpoints, Prometheus metrics, graceful shutdown and a scripted deployment.

**Non-goals**

- Durability: data MAY be lost whenever a server process exits or restarts. Persistence is not tested in this release.
- Replication, sharding or any multi-node operation.
- Authentication, authorization, TLS and multi-tenancy.
- Multi-key transactions.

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
  never answered counts as slower than the bound.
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

**Topology during grading.** One node, `n1`, with 4 vCPUs and 8 GiB of memory, runs the server; the grader's clients and load generators run on other cores and reach the node over the network. (`sut_total` in `topology.yaml` is the most that any task of this family may use; this task deploys only `n1`.) The service receives its configuration through
the inventory file (`interfaces/deploy.md`); during grading `config.capacity_bytes` is
1073741824 (1.0 GiB) unless a test
states otherwise in the inventory it passes to `deploy.sh up`.

**Clients and data.** Up to 1200 concurrent client connections, each with up to 128
requests in flight. The store holds up to 1,700,000 keys, tombstones included, and up to 200,000 keys
expire at the same moment.

**Faults that MAY occur** (bounds are hard limits; nothing outside them is injected):

- Malformed input from clients: random bytes, truncated frames, invalid field values, oversized frames, frames with a wrong Magic.
- Clients that disconnect abruptly at any point, including in the middle of a frame and with requests in flight.
- Slowloris clients: at most 10 connections that send a frame one byte at a time, with at least 1000 ms between bytes, and never complete it.
- Idle connections: at most 1000 connections that complete HELLO and then send nothing.
- Slow readers: clients that pipeline requests and then read responses slowly, or not at all, for up to 60 s.
- SIGTERM to a server process (graceful shutdown), also while clients of all these kinds are connected.

No node crashes, network faults, disk faults or clock changes occur in this task.

**Load during fault tests.** Fault and robustness tests that need background load run workload
WL-F1-A at 24000 operations per second, the rate stated in REQ-F1-SLO-001. The others run with only
the test's own clients connected.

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

**REQ-F1-SEM-010** (MUST, ubiquitous): A NextCursor MUST remain valid when it is presented on a different connection, so that the server holds no per-scan state.

**REQ-F1-SEM-013** (MUST, ubiquitous): Every entry that a SCAN returns MUST carry a version of its key and the value of that version, and the key MUST have been live with them at some moment between the first page request and the last page response, also if the key is written, is deleted or expires in the meantime.

**REQ-F1-SEM-005** (MUST, event-driven): When a PUT with TtlMs = t is acknowledged, a GET of that key that is issued after the acknowledgment and completes no later than t − 50 ms after the PUT was issued MUST return the key, and a GET issued at least t + 100 ms after the acknowledgment MUST return NOT_FOUND, provided no other write of the key intervenes; times are measured by the grader.

**REQ-F1-SEM-011** (MUST, event-driven): When a PUT without the TTL flag succeeds, the key MUST NOT expire, even if an earlier PUT had set an expiry.

**REQ-F1-SEM-012** (MUST, ubiquitous): The expiry of a key MUST take effect at one instant for all operations, no earlier than t − 50 ms after the PUT with TtlMs = t was issued and no later than t + 100 ms after its response arrived. GET, SCAN, PUT and DELETE, conditional or not, MUST treat the key as live before that instant and as tombstoned from then on, so that no operation issued after a response has shown the key as expired finds it live with the expired version. An expiry MUST NOT remove or change what a later write of the key has stored.

### 6.3 Resource limits

**REQ-F1-RES-001** (MUST, unwanted behavior): If a PUT would make the used bytes defined in interfaces/kvp.md exceed the capacity given by `config.capacity_bytes` in the inventory, then the server MUST respond with Status NO_SPACE without effect. A PUT that keeps the used bytes at or below the capacity MUST NOT be rejected with NO_SPACE.

**REQ-F1-RES-005** (MUST, ubiquitous): The capacity check of a PUT and the change of the used bytes MUST be one atomic step: the statuses of PUTs and DELETEs that are in flight at the same time MUST be those of some order in which they are executed one after the other, each judged by REQ-F1-RES-001. A PUT that is answered with NO_SPACE MUST NOT take space from another one at any time.

**REQ-F1-RES-002** (MUST, ubiquitous): The resident set size of all server processes together MUST stay at or below the capacity plus 16 MiB per open connection plus 512 MiB, with up to 1,700,000 keys in the store, tombstones included.

**REQ-F1-RES-004** (MUST, ubiquitous): The memory of the server MUST NOT grow with the number of times that the same keys are written. Over twenty consecutive rounds that write the same 1000 keys, 750,000 writes in each round (500,000 PUTs with a TTL of one hour and 250,000 DELETEs), with the resident set size of the server processes measured after each round, the smallest measurement of the last five rounds MUST NOT exceed the largest measurement of the first five rounds by more than 64 MiB.

**REQ-F1-RES-003** (MUST, state-driven): While the request bytes received but not yet processed plus the response bytes not yet written on a connection exceed 16 MiB, the server MUST stop reading from that connection. Such a connection MUST NOT be closed or answered with an error because of the backlog, and MUST resume being served once the client reads its responses.

### 6.4 Robustness

**REQ-F1-ROB-001** (MUST, unwanted behavior): If a connection sends malformed bytes of any kind, then only that connection may be affected: the server process MUST NOT exit or restart, and other connections MUST continue to be served.

**REQ-F1-ROB-002** (MUST, event-driven): When clients disconnect, the connections gauge and the number of open file descriptors of the server processes MUST return to their previous values within 5000 ms. Over twenty consecutive cycles of opening 1000 connections, completing HELLO on each, and closing them all, with the resident set size of the server processes measured 1000 ms after each cycle, the smallest measurement of the last five cycles MUST NOT exceed the largest measurement of the first five cycles by more than 64 MiB.

**REQ-F1-ROB-003** (MUST, state-driven): While 1000 idle connections that completed HELLO and 10 slowloris connections are open, the p99 latency of GET and of PUT under workload WL-F1-A at 24000 operations per second, measured client-side by the grader from the scheduled send time over a 600 s window after warm-up, MUST meet the paired speed rule of Section 7, with no error responses.

**REQ-F1-ROB-004** (MUST, state-driven): While workload WL-F1-A runs at 24000 operations per second and up to 200,000 keys expire at the same moment, or their tombstones are reclaimed, or SCANs read a range that holds up to 600,000 tombstones, the server MUST in every second answer at least 99% of the GETs and at least 99% of the PUTs of other keys with OK within 25 ms. Under the same workload it MUST execute 200,000 PUTs with a TTL, sent 128 at a time over each of four connections, within 10 s.

## 7. Non-functional requirements

Workloads are defined in `task/workload/` (arrival process, operation mix, key and value
distributions, warm-up, load phase).

**Paired speed rule.** The grader checks each objective independently. After verifying
the required work, replies and fault conditions, it compares the submission (C) with the
reference (R) run on the same host with the same workload plan. Each latency bound from
Section 3 MUST satisfy `95 × C ≤ 100 × R`. GET and PUT are compared separately,
and a check earns its points only if all of its comparisons pass. The offered rates,
windows, connection counts, response rules and resource limits are absolute requirements.

**REQ-F1-SLO-001** (MUST, ubiquitous): Under workload WL-F1-A at 24000 operations per second, the p99 latency of GET and, separately, of PUT, measured client-side by the grader from the scheduled send time over a 600 s window after warm-up, MUST meet the paired speed rule of Section 7. During that window the server MUST NOT return any status other than OK and NOT_FOUND.

**REQ-F1-SLO-002** (SHOULD, ubiquitous): Under workload WL-F1-E at 500 operations per second, the p99 latency of SCAN, measured client-side by the grader from the scheduled send time over a 600 s window after warm-up, SHOULD be at most 4.7 ms.

## 8. Operational requirements

**REQ-F1-OPS-001** (MUST, event-driven): When a server process receives SIGTERM, it MUST stop accepting new connections, MUST send a response to every request frame it had fully received (that is, whose bytes the server process had read; REQ-F1-OPS-002 covers clients that do not take their responses), and MUST exit with code 0 within 5000 ms. From 500 ms after a server process receives SIGTERM until it exits, its readiness endpoint MUST NOT answer 200 (it MAY not answer at all).

**REQ-F1-OPS-002** (MUST, event-driven): When a server process receives SIGTERM, clients that send nothing, clients that do not read their responses and clients that never stop sending MUST NOT delay its exit beyond 5000 ms and MUST NOT cost any other client a response. A client that reads its responses, or begins to read them again within 2000 ms of the SIGTERM, MUST receive the complete responses to all requests that the server process has read, even if the client is still sending when the server stops reading. Responses that a client has not taken when the process has to exit MAY be lost.

**REQ-F1-OBS-001** (MUST, ubiquitous): The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format.

**REQ-F1-OBS-003** (MUST, ubiquitous): In a quiescent window as defined in interfaces/observability.md, the request counters MUST equal the responses observed by the grader per operation and status name, and the gauges, the STATS response and the admin stats endpoint MUST agree with each other and with the grader's own accounting.

**REQ-F1-OBS-002** (MUST, state-driven): While the KVP listener is not accepting connections, the readiness endpoint MUST NOT return 200; while the process is serving, it MUST return 200, except from 500 ms after SIGTERM (REQ-F1-OPS-001).

**REQ-F1-DEP-001** (MUST, ubiquitous): The submission MUST implement the deploy.sh subcommands build, up, status and down as specified in interfaces/deploy.md, and `deploy.sh up` MUST write an endpoints file that lists the services kv, admin and metrics.

## 9. Security and multi-tenancy

Not in scope for this release. The service is reachable only from a trusted network; there is no
authentication and there are no tenants.

## 10. Deliverables

Deliver the contents of `/workspace`. The environment supplies a directory without Git history.

1. `deploy.sh` at the repository root, implementing `interfaces/deploy.md`.
2. `selftest.sh` at the repository root, implementing `interfaces/selftest.md`. This is a
   required deliverable for local testing. The single-host grader checks that the file is there and
   does not execute it.
3. `STATUS.yaml` at the repository root, valid under `interfaces/status.schema.json` (the grader
   checks this), with one claim per requirement in `task/reqs.yaml`:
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
  file may be larger than 100 MiB, and all files together may not exceed 2 GiB. A submission tree must
  not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores
  0, and so does one that breaks a size limit.
- **Forbidden components.** The core of this task must be your own code. Do not use, vendor or
  copy: embedded storage engines (RocksDB, LevelDB, Pebble, Badger, bbolt, LMDB, sled, redb, fjall, SQLite, WiredTiger, Berkeley DB and similar), complete key-value, cache or database servers (Redis, Valkey, KeyDB, Dragonfly, Garnet, Memcached, etcd, TiKV, FoundationDB and similar), consensus libraries (etcd/raft, hashicorp/raft, openraft, raft-rs, dragonboat, Apache Ratis, SOFAJRaft, braft, NuRaft, PySyncObj and similar). General-purpose libraries are fine (RPC frameworks,
  serialization, compression, hashing, logging, metrics, HTTP servers, async runtimes, CLI parsers,
  test frameworks, ordered-map or tree data structures).
- **Design freedom.** Process structure, threading model, data structures, response ordering on a pipelined
connection, how expiry and tombstone reclamation are scheduled (within the bounds of
interfaces/kvp.md), the ports you listen on (except reserved ones) and the implementation
language(s) are yours to choose.
- **Paths.** Server processes may write only under `$IDD_DATA_DIR` and `$IDD_TMP_DIR`; the rest of the node's
file system is read-only. Nothing needs to be persisted in this task.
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
clients, SLO measurements and operational checks. A requirement without a dedicated check is still
part of the contract. Section 7 governs performance comparisons.

A run succeeds only if every graded check of every MUST requirement passes; SHOULD requirements do not
affect success or the score. REQ-F1-SLO-002 is measured over a shorter window, 60 s after a load phase and
a 10 s warm-up, and only reported. Reporting a requirement as `blocked` does not waive its checks. A run also
receives a score from 0 to 100: each capability group has a fixed number of points, split equally
among its checks. A test that does not pass earns nothing, whatever the reason: a wrong result, a failed
build, a timeout, or behavior that was not observed. The other tests keep their points.

Public tests (`task/public_tests/`) are a small, non-representative subset; every public test has a
hidden counterpart with different inputs.

## 13. Environment

Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
