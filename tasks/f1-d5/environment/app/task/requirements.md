<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Requirement register

Normative requirement text.

## REQ-F1-API-001 (MUST)

When the first frame on a connection is a HELLO request whose range [MinVersion, MaxVersion] includes 1, the server MUST respond with Status OK, Version 1, MaxFrameBytes 2097152, and Capabilities equal to the requested capability bits restricted to TTL, CONDITIONAL, SCAN, SESSION and ROUTE.

Checks: F1-D5-API-001

## REQ-F1-API-005 (MUST)

If the first frame on a connection is not a HELLO request, then the server MUST respond with Status BAD_REQUEST and close the connection.

Checks: F1-D5-API-001

## REQ-F1-API-008 (MUST)

If the first frame on a connection is a HELLO request whose range [MinVersion, MaxVersion] does not include 1, then the server MUST respond with Status UNSUPPORTED and close the connection.

Checks: F1-D5-API-001

## REQ-F1-API-002 (MUST)

The server MUST decode requests and encode responses exactly as specified in interfaces/kvp.md and interfaces/kvp.json, including byte order, the semantics of the Length field, the header layout, the response Opcode, the echoed RequestId, and a response body that starts with Status.

Checks: F1-D5-API-001

## REQ-F1-API-006 (MUST)

If the Header and Body of a request frame together exceed 2097152 bytes, then the server MUST respond with Status FRAME_TOO_LARGE and the request's RequestId, and then close the connection without waiting for the rest of the frame. A request frame whose Header and Body together are exactly 2097152 bytes MUST NOT be answered with FRAME_TOO_LARGE.

Checks: F1-D5-API-001

## REQ-F1-API-009 (MUST)

If a request frame carries a Magic other than the one in interfaces/kvp.json, or a Length that leaves fewer than 14 bytes for the header, then the server MUST close the connection.

Checks: F1-D5-API-001

## REQ-F1-API-003 (MUST)

The server MUST accept at least 128 requests in flight on one connection and MUST answer every request with exactly one response that carries the request's RequestId. Responses MAY be sent in any order.

Checks: F1-D5-API-001

## REQ-F1-API-004 (MUST)

If a request carries an Opcode that is not defined in interfaces/kvp.json, then the server MUST respond with Status UNSUPPORTED and keep the connection open.

Checks: F1-D5-API-001

## REQ-F1-API-010 (MUST)

If a request after HELLO is malformed in any of the ways listed under "Malformed requests" in interfaces/kvp.md, then the server MUST respond with Status BAD_REQUEST and keep the connection open.

Checks: F1-D5-API-001

## REQ-F1-API-011 (MUST)

If a request sets a flag, or uses an operation, whose capability was not granted by the HELLO exchange on the same connection, then the server MUST respond with Status UNSUPPORTED and keep the connection open.

Checks: F1-D5-API-001

## REQ-F1-API-012 (MUST)

If a request carries a Key longer than 1024 bytes, then the server MUST respond with Status KEY_TOO_LARGE; if a PUT carries a Value longer than 1048576 bytes, then the server MUST respond with Status VALUE_TOO_LARGE; in both cases the request MUST have no effect and the connection MUST stay open.

Checks: F1-D5-API-001

## REQ-F1-SEM-001 (MUST)

Every GET, PUT and DELETE MUST be linearizable with respect to all other GET, PUT and DELETE operations on the same key, for any number of concurrent connections and pipelined requests, under the data model in interfaces/kvp.md.

Checks: F1-D5-E2E-001, F1-D5-FLT-005, F1-D5-SHD-002

## REQ-F1-SEM-002 (MUST)

A key's version MUST be 1 after the first successful write of the key and MUST increase by exactly 1 with every successful PUT or DELETE of the key. A PUT of a key that is not live but whose tombstone is still retained MUST yield the tombstone's version plus 1.

Checks: F1-D5-SEM-001, F1-D5-SHD-002

## REQ-F1-SEM-007 (MUST)

A tombstone MUST be retained for at least 60000 ms after it is created by a DELETE or by an expiry. After a tombstone has been retained for 60000 ms, the server MAY reclaim it, after which the key's next successful PUT yields version 1.

Checks: F1-D5-SEM-002, F1-D5-SHD-002

## REQ-F1-SEM-008 (MUST)

If a GET or an unconditional DELETE targets a key that is not live, then the server MUST respond with Status NOT_FOUND, and a DELETE answered this way MUST NOT change the key's version.

Checks: F1-D5-SEM-001, F1-D5-SHD-002

## REQ-F1-SEM-003 (MUST)

When a PUT or DELETE carries the CONDITIONAL flag, the server MUST apply it only if ExpectedVersion equals the key's match version (the current version of a live key, and 0 for a key that is not live), and otherwise MUST respond with Status VERSION_MISMATCH without effect.

Checks: F1-D5-SEM-001, F1-D5-SHD-002

## REQ-F1-SEM-004 (MUST)

Across all pages of one paginated SCAN, keys MUST be returned in strictly increasing unsigned byte order within [Start, End), and no key may appear more than once. Each page MUST contain at most Limit entries and MUST fit in one frame; a page with no entries MUST carry an empty NextCursor.

Checks: F1-D5-SEM-003

## REQ-F1-SEM-009 (MUST)

A key that is live and unmodified from the first page request until the last page response of a paginated SCAN, and lies within [Start, End), MUST appear exactly once with its current version and value. A key that is not live when the first page is requested, and is not written before the last page response, MUST NOT appear.

Checks: F1-D5-SEM-003

## REQ-F1-SEM-010 (MUST)

A NextCursor MUST remain valid when it is presented on a different connection or after the server restarts, so that the server holds no per-scan state.

Checks: F1-D5-SEM-003, F1-D5-FLT-004

## REQ-F1-SEM-005 (MUST)

When a PUT with TtlMs = t is acknowledged, a GET of that key that is issued after the acknowledgment and completes no later than t − 50 ms after the PUT was issued MUST return the key, and a GET issued at least t + 100 ms after the acknowledgment MUST return NOT_FOUND, provided no other write of the key intervenes; times are measured by the grader.

Checks: F1-D5-SEM-002, F1-D5-FLT-005, F1-D5-SHD-002

## REQ-F1-SEM-011 (MUST)

When a PUT without the TTL flag succeeds, the key MUST NOT expire, even if an earlier PUT had set an expiry.

Checks: F1-D5-SEM-002

## REQ-F1-RES-001 (MUST)

If a PUT would make the used bytes defined in interfaces/kvp.md exceed the capacity given by `config.capacity_bytes` in the inventory, then the server MUST respond with Status NO_SPACE without effect. A PUT that keeps the used bytes at or below the capacity MUST NOT be rejected with NO_SPACE.

Checks: F1-D5-RES-001

## REQ-F1-RES-002 (MUST)

The resident set size of all server processes on any one node together MUST stay at or below the capacity plus 16 MiB per open connection to that node plus 512 MiB.

Checks: F1-D5-RES-001

## REQ-F1-RES-003 (MUST)

While the request bytes received but not yet processed plus the response bytes not yet written on a connection exceed 16 MiB, the server MUST stop reading from that connection. Such a connection MUST NOT be closed or answered with an error because of the backlog, and MUST resume being served once the client reads its responses.

Checks: F1-D5-RES-001

## REQ-F1-ROB-001 (MUST)

If a connection sends malformed bytes of any kind, then only that connection may be affected: the server process MUST NOT exit or restart, and other connections MUST continue to be served.

Checks: F1-D5-ROB-001

## REQ-F1-ROB-002 (MUST)

When clients disconnect, the connections gauge and the number of open file descriptors of the server processes MUST return to their previous values within 250 ms. Over five consecutive cycles of 64 connections, each of which completes HELLO, sends one PING and is closed, with a pause of 250 ms after each cycle, the resident set size of the server processes MUST NOT exceed its value before the first cycle by more than 64 MiB.

Checks: F1-D5-ROB-001

## REQ-F1-ROB-003 (MUST)

While 24 idle connections that completed HELLO and 2 slowloris connections (each has sent only part of its HELLO frame) are open, the p99 latency of GET and of PUT under workload WL-F1-A at 40 operations per second, measured client-side by the grader from the scheduled send time over 2 pooled 4 s windows after a 1 s warm-up, MUST meet the same-host rule in SCORING.md, with no status other than OK. Those 26 connections MUST still be open at the end of each window.

Checks: F1-D5-SLO-001

## REQ-F1-SLO-001 (MUST)

Under workload WL-F1-A at 40 operations per second, the p99 latency of GET and, separately, of PUT, measured client-side by the grader from the scheduled send time over 2 pooled 4 s windows after a 1 s warm-up, MUST meet the same-host rule in SCORING.md. During both windows the server MUST NOT return any status other than OK.

Checks: F1-D5-SLO-001

## REQ-F1-SLO-002 (SHOULD)

Under workload WL-F1-E at 25 operations per second, the p99 latency of SCAN, measured client-side by the grader from the scheduled send time over a 4 s window after a 1 s warm-up, SHOULD be at most 25 ms, with no status other than OK.

Checks: F1-D5-DIAG-002

## REQ-F1-OPS-001 (MUST)

When a server process receives SIGTERM, it MUST stop accepting new connections, MUST send exactly one response to every request frame that had fully arrived on an established connection before the signal, and MUST exit with code 0 within 5000 ms. From 500 ms after a server process receives SIGTERM until it exits, its readiness endpoint MUST NOT answer 200 (it MAY not answer at all).

Checks: F1-D5-OPS-003

## REQ-F1-OBS-001 (MUST)

The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format.

Checks: F1-D5-OBS-001, F1-D5-OBS-002

## REQ-F1-OBS-003 (MUST)

In a quiescent window as defined in interfaces/observability.md, the request counters MUST equal the responses observed by the grader per operation and status name, and the gauges, the STATS response and the admin stats endpoint MUST agree with each other and with the grader's own accounting.

Checks: F1-D5-OBS-001, F1-D5-OBS-002

## REQ-F1-OBS-002 (MUST)

While the KVP listener is not accepting connections or recovery has not finished, the readiness endpoint MUST NOT return 200; while the process is serving, it MUST return 200, except from 500 ms after SIGTERM (REQ-F1-OPS-001).

Checks: F1-D5-OPS-003, F1-D5-FLT-004

## REQ-F1-DEP-001 (MUST)

The submission MUST implement the deploy.sh subcommands build, up, status and down as specified in interfaces/deploy.md, and `deploy.sh up` MUST write an endpoints file that lists the services kv, admin and metrics.

Checks: F1-D5-DEP-001

## REQ-F1-DUR-001 (MUST)

If the deployment runs with `config.sync` = `always` and every server process is killed, or the node loses power as described in `spec.md` ("Fault and deadline model"), then every PUT and DELETE that had been answered with Status OK MUST still be in effect after the server restarts.

Checks: F1-D5-FLT-001

## REQ-F1-DUR-002 (MUST)

With `config.sync` = `always`, the server MUST NOT answer a PUT or DELETE with Status OK before the write is durable: before an fsync or fdatasync that makes it durable has returned successfully (`spec.md`, "Durability and file layout"); one such call MAY cover more than one write.

Checks: F1-D5-FLT-001

## REQ-F1-DUR-006 (MUST)

If the deployment runs with `config.sync` = `batch` and every server process is killed with SIGKILL (without a power loss), then every PUT and DELETE that had been answered with Status OK MUST still be in effect after the server restarts. With `config.sync` = `batch` the server MUST make acknowledged writes durable within 1000 ms of acknowledging them.

Checks: F1-D5-FLT-002

## REQ-F1-DUR-003 (MUST)

If a PUT or DELETE cannot be made durable because the data volume is full, then it MUST be answered with Status NO_SPACE without effect, while GET, SCAN and STATS MUST continue to be answered as `interfaces/kvp.md` specifies, never with a status caused by the full volume. When space becomes available again, PUT and DELETE MUST succeed within 10000 ms, without a restart of any server process. In a cluster, the two sentences above apply when the data volumes of all members are full, and when space becomes available again on all of them; while only some members' volumes are full, this requirement does not constrain the answers.

Checks: F1-D5-FLT-003

## REQ-F1-DUR-004 (MUST)

If an fsync or fdatasync that a write depends on fails, then the server MUST NOT answer that write with Status OK.

Checks: F1-D5-FLT-003

## REQ-F1-DUR-005 (SHOULD)

If an fsync or fdatasync fails, then the server SHOULD exit with code 4, and after a restart it SHOULD recover every acknowledged write.

Checks: F1-D5-DIAG-001

## REQ-F1-REC-001 (MUST)

When the deployment runs with `config.sync` = `always` and a server process restarts after a crash or a power loss, including one that tore the last write in progress, it MUST start and become ready within 25 s, every acknowledged write MUST be in effect, and every write that was in flight at the crash MUST have either taken full effect or no effect, so that the whole history stays linearizable.

Checks: F1-D5-FLT-001

## REQ-F1-REC-002 (MUST)

When the server process of one replica restarts after a crash that followed eight values of 131072 bytes written to one of its shards and then each overwritten once, the readiness endpoint MUST answer 200 within 15 s of the process start.

Checks: F1-D5-FLT-004

## REQ-F1-REC-003 (MUST)

While recovery has not finished, the readiness endpoint MUST NOT answer 200, and the server MUST NOT give a wrong or incomplete answer to any request on the KVP port; it MAY refuse connections or answer with Status UNAVAILABLE. Whether the server starts serving before or after the readiness endpoint answers 200 is up to you.

Checks: F1-D5-FLT-004

## REQ-F1-REC-004 (MUST)

If bytes of the files under a node's `$IDD_DATA_DIR` are changed while the server processes of that node are stopped, then on restart they MUST either exit with code 3 after logging a `corruption_detected` event with the fields `file` and `offset`, or serve exactly the acknowledged data. The server MUST NOT return a value or version that differs from the acknowledged one.

Checks: F1-D5-FLT-004

## REQ-F1-SNP-001 (MUST)

While workload WL-F1-A runs at 25 operations per second and a snapshot of the loaded shard is requested through the admin API 1000 ms after the previous one was answered, the files under `$IDD_DATA_DIR` of each voter of that shard MUST occupy at most three times the used bytes of the node plus 512 MiB, where occupied space is the allocated disk blocks (`st_blocks` × 512 bytes; a file with two or more hard links counted once).

Checks: F1-D5-SLO-001

## REQ-F1-SNP-002 (MUST)

While snapshots are being taken, the p99 latency of PUT under workload WL-F1-A at 40 operations per second, measured client-side by the grader from the scheduled send time over 2 pooled 4 s windows after a 1 s warm-up, MUST meet the same-host rule in SCORING.md, with no status other than OK. For this requirement the grader requests a snapshot of the loaded shard through the admin API during warm-up and throughout each measurement window (each request is sent 1000 ms after the previous one was answered); at least one of them MUST be answered with 200, and each full window is judged.

Checks: F1-D5-SLO-001

## REQ-F1-SNP-003 (MUST)

If a crash or a power loss happens at any moment while a snapshot is being written, then the server MUST NOT lose any acknowledged write.

Checks: F1-D5-FLT-001

## REQ-F1-SNP-004 (MUST)

When `POST /admin/v1/snapshot` is answered with 200, a snapshot MUST have been persisted, the snapshots counter MUST have increased by at least 1 (a snapshot that the server takes on its own may add to it), and `snapshot_index` in the admin stats MUST be at least the number of writes acknowledged before the request was sent.

Checks: F1-D5-OBS-001, F1-D5-OBS-002, F1-D5-FLT-001, F1-D5-SLO-001

## REQ-F1-SEM-006 (MUST)

Expiry MUST keep the meaning of REQ-F1-SEM-005 across server restarts, measured against the time of the original PUT.

Checks: F1-D5-FLT-004

## REQ-F1-DEP-002 (MUST)

Server processes MUST keep all persistent state under `$IDD_DATA_DIR`; the contents of `$IDD_TMP_DIR` are lost on every crash and power loss.

Checks: F1-D5-FLT-004

## REQ-F1-SLO-003 (MUST)

Under workload WL-F1-W (closed loop, 8 connections, `config.sync` = `always`), pair the three consecutive 4 s windows after a 1 s warm-up with the corresponding reference windows. In at least two pairs both systems MUST have zero errors, and successful PUT throughput and PUT p99 MUST both meet the same-host rule in SCORING.md in the same pair.

Checks: F1-D5-SLO-001

## REQ-F1-REP-001 (MUST)

Under every combination of the faults in `spec.md` ("Fault and deadline model"), the history of the KVP operations that the grader's clients send to any of the nodes MUST be linearizable, where an operation with an indefinite outcome may or may not have taken effect and a session write takes effect at most once however often it is retried.

Checks: F1-D5-E2E-001, F1-D5-FLT-005, F1-D5-SHD-002

## REQ-F1-REP-002 (MUST)

With `config.sync` = `always`, the server MUST NOT answer a PUT or DELETE with Status OK before the write has been made durable, as REQ-F1-DUR-002 defines it, on a majority of the members.

Checks: F1-D5-FLT-001

## REQ-F1-REP-003 (MUST)

If a member is partitioned from a majority of the members, then, for as long as the partition lasts, it MUST NOT answer with Status OK any PUT or DELETE that it receives more than 100 ms after the partition began, except a repeated session write that it answers with the result recorded when the write was executed before the partition (`kvp.md` Section 1.9).

Checks: F1-D5-FLT-005

## REQ-F1-REP-004 (MUST)

When every fault has ended and a majority of the members is running and connected, every request that the grader sends to a node of that majority later than 10000 ms after the end of the last fault MUST be answered with a definite status, after at most 3 NOT_LEADER redirects, within 1000 ms of being sent. At least one of the first twelve requests sent to a routing endpoint after the last fault has ended MUST be answered with Status OK within 5000 ms of being sent. Within 10000 ms after the readiness gate (`interfaces/deploy.md`) has passed, the cluster status of every running member MUST report one and the same leader; from then on this requirement applies as if the last fault had just ended.

Checks: F1-D5-FLT-005

## REQ-F1-REP-005 (MUST)

If the leader crashes, is paused, its node goes down or it is partitioned from the other members, then every PUT that the grader sends to a member of the majority later than 5000 ms after the fault began MUST be answered with Status OK, after at most 3 NOT_LEADER redirects, within 1000 ms of being sent.

Checks: F1-D5-FLT-005

## REQ-F1-REP-006 (MUST)

Every node, member or spare, MUST answer each GET, PUT, DELETE and SCAN either as `kvp.md` Section 1 specifies (which includes the indefinite statuses TIMEOUT and UNAVAILABLE, Sections 1.3 and 1.10) or with Status NOT_LEADER or WRONG_SHARD (Section 12), and an operation answered with NOT_LEADER or WRONG_SHARD MUST have no effect.

Checks: F1-D5-REP-001

## REQ-F1-REP-010 (MUST)

While a member has been the leader for at least 2000 ms and no fault is in progress, every NOT_LEADER response MUST carry that leader's KVP address, exactly as the endpoints file lists it, in LeaderHint.

Checks: F1-D5-REP-001, F1-D5-FLT-005

## REQ-F1-REP-007 (MUST)

When a session write repeats the ClientId and Seq of an earlier session write less than 600000 ms after that ClientId's latest session write, it MUST NOT take effect again, also across leader changes, crashes and restarts of any members. While the earlier write's result is retained (`kvp.md` Section 1.9), the repeat MUST be answered with the status and response fields of the earlier write; after that, it MUST be answered with Status SESSION_EXPIRED.

Checks: F1-D5-REP-001, F1-D5-FLT-005, F1-D5-SHD-002

## REQ-F1-REP-008 (MUST)

If any member, including the leader, is paused for up to 10000 ms, then the history MUST still satisfy REQ-F1-REP-001, also for the operations that the paused member answers after it resumes.

Checks: F1-D5-FLT-005

## REQ-F1-REP-009 (MUST)

Every server process MUST use the application clock in `interfaces/deploy.md` for realtime. The history MUST satisfy REQ-F1-REP-001 when one or more nodes have offsets of up to 200 ms in either direction, including during restart and leadership transfer. Monotonic time MUST remain unaffected. Every data node MUST implement the deadline write in `interfaces/admin.md` with the receiving node's clock and the same storage as KVP.

Checks: F1-D5-FLT-005

## REQ-F1-MEM-004 (MUST)

Every node MUST serve the cluster endpoints of `interfaces/admin.yaml` (cluster status, adding and removing members, leader transfer) with the status codes and bodies defined there. While a majority of the members is connected and no other membership change or leader transfer is in progress, a request to add a member MUST be answered within 8000 ms and a request to remove a member within 10000 ms.

Checks: F1-D5-MEM-001

## REQ-F1-MEM-001 (MUST)

When a spare is added as a member, its applied index MUST come within 1000 of the leader's applied index within 30000 ms of the add request being answered. Until then, at least 99% of the operations that clients send to the shard MUST be answered with Status OK or NOT_FOUND within 1000 ms of being sent, after at most 3 NOT_LEADER redirects.

Checks: F1-D5-FLT-006

## REQ-F1-MEM-002 (MUST)

When a member, including the leader, is removed, every remaining member MUST stop listing it in `members` within 5000 ms of the removal request being answered with 200. When the removed member was the leader, every PUT that the grader sends to a remaining member later than 5000 ms after the removal request was answered MUST be answered with Status OK, after at most 3 NOT_LEADER redirects, within 1000 ms of being sent.

Checks: F1-D5-FLT-006

## REQ-F1-MEM-003 (MUST)

When the node of a member is down and the grader replaces that member by removing it and adding a spare, the new member's applied index MUST come within 1000 of the leader's applied index within 30000 ms of the removal and the addition both having been answered, and every write acknowledged before or during the replacement MUST remain in effect.

Checks: F1-D5-FLT-006

## REQ-F1-MEM-005 (MUST)

When a leader transfer to a member is requested, the server MUST answer the request with 200 only after that member has become the leader, and MUST answer within 5000 ms. If no fault is active, a majority of the members is connected and the target member's applied index is within 1000 of the leader's applied index, the server MUST answer the request with 200 (within those 5000 ms).

Checks: F1-D5-MEM-001, F1-D5-FLT-001, F1-D5-FLT-005, F1-D5-SHD-002

## REQ-F1-SNP-005 (MUST)

When a member restarts more than 1000 commands behind the leader, its applied index MUST come within 1000 of the leader's applied index within 30000 ms of its readiness endpoint answering 200.

Checks: F1-D5-FLT-006

## REQ-F1-SNP-006 (MUST)

While a member is down and the shard keeps accepting writes, the data volume of every running member MUST hold at most 3 times its used bytes plus 512 MiB, where held space is the allocated disk blocks (`st_blocks` × 512 bytes; a file with two or more hard links counted once).

Checks: F1-D5-FLT-006

## REQ-F1-OBS-004 (MUST)

When a node first reports a new leader in its cluster status, every other running member that is connected to the new leader MUST report the same leader within 2000 ms, unless another leader has taken over by then.

Checks: F1-D5-FLT-005

## REQ-F1-SLO-004 (MUST)

With three members, under workload WL-F1-B at 40 operations per second sent to the data endpoint of the shard's leader, the p99 latency of GET and, separately, of PUT, measured client-side by the grader from the scheduled send time over 13 pooled 4 s windows after a 1 s warm-up, MUST meet the same-host rule in SCORING.md, with no status other than OK.

Checks: F1-D5-SLO-001

## REQ-F1-SHD-001 (MUST)

Every shard MUST cover a half-open byte-key range. Ranges exactly partition the keyspace. Each stable shard MUST have three voting replicas on distinct active data nodes spanning at least two zones.

Checks: F1-D5-SHD-001, F1-D5-OPS-002

## REQ-F1-SHD-002 (MUST)

When shard live key-plus-value bytes exceed `config.split_bytes`, or when its completed data operations exceed `config.split_ops_per_second` per second for each second of a continuous window of `config.split_hot_seconds` seconds, an automatic split MUST complete within 35000 ms of the first satisfied trigger; the affected range MUST have no contiguous unavailable interval longer than 2000 ms.

Checks: F1-D5-OPS-001

## REQ-F1-SHD-003 (MUST)

Within 45000 ms after a data-node join or retirement request is accepted, each active data node's count of stable voting shard replicas MUST differ from the arithmetic mean by at most 1, while placement remains valid.

Checks: F1-D5-OPS-002

## REQ-F1-SHD-004 (MUST)

Single-key histories MUST remain linearizable during split and migration. Versions, expiry deadlines, tombstones and retained session results MUST move with their key range; retrying a retained session across these changes MUST return the original result exactly once.

Checks: F1-D5-SHD-002, F1-D5-FLT-007

## REQ-F1-CTL-001 (MUST)

With any one of three control nodes unavailable, shard-table reads and mutations MUST continue within 10000 ms after the fault; metadata history MUST be linearizable, table epochs MUST strictly increase on committed topology changes and MUST never be reused.

Checks: F1-D5-SHD-001, F1-D5-FLT-007

## REQ-F1-CTL-002 (MUST)

A retirement operation MUST evacuate all voting replicas and leaders from the node before marking it retired. Acknowledged data MUST remain readable; three voting replicas and two-zone placement MUST hold at completion.

Checks: F1-D5-OPS-002

## REQ-F1-RTE-001 (MUST)

A data node that is not a voter of the shard that owns the key MUST return WRONG_SHARD without effect, with current table Epoch and a usable OwnerHint; a routing endpoint MUST either forward a request with a stale route safely or return WRONG_SHARD in the same way. SDKs MUST refresh their route from the control API and retry at most 3 times after the first attempt, completing or surfacing the final error within 2000 ms from receipt of the first WRONG_SHARD.

Checks: F1-D5-SDK-001, F1-D5-FLT-007

## REQ-F1-RTE-002 (MUST)

SCAN through any routing endpoint MUST merge ranges in global unsigned byte order. Opaque stateless cursors MUST preserve SEM-004/009 across connection changes, router restarts, split and migration.

Checks: F1-D5-SEM-003, F1-D5-SHD-002, F1-D5-FLT-007

## REQ-F1-SDK-001 (MUST)

The submission MUST build independent native SDK libraries and sdk-testee executables for exactly three languages: Go, Python and TypeScript. Each MUST pass every REQUIRED case; process delegation to another language SDK is forbidden.

Checks: F1-D5-SDK-001, F1-D5-FLT-007

## REQ-F1-SDK-002a (MUST)

Every SDK MUST map all wire statuses to the exact canonical name and expose the context-specific retryable flag defined in interfaces/sdk.md.

Checks: F1-D5-SDK-001

## REQ-F1-SDK-002b (MUST)

Every SDK MUST follow the family automatic retry rule, preserve write identity and arguments across retries, obey max_retries and route refresh limits, and never automatically replay a non-session write after an indefinite outcome.

Checks: F1-D5-SDK-001, F1-D5-FLT-007

## REQ-F1-SDK-002c (MUST)

Every SDK MUST use a default whole-operation timeout of 5000 ms, accept timeout_ms overrides, and include connections, redirects and backoff in that budget.

Checks: F1-D5-SDK-001

## REQ-F1-SDK-002d (MUST)

Every SDK MUST preserve the full unsigned 64-bit domain of IDs, versions, epochs and counters; sdk-testee uses decimal strings, and TypeScript MUST use BigInt or an equivalent exact representation.

Checks: F1-D5-SDK-001

## REQ-F1-SDK-002e (MUST)

Every SDK MUST accept arbitrary key/value bytes including zero bytes and invalid UTF-8 without normalization; sdk-testee encodes bytes in canonical RFC 4648 base64.

Checks: F1-D5-SDK-001

## REQ-F1-SLO-005 (MUST)

With four active data nodes, WL-F1-A5 at 100 operations per second over a 4 s window after a 1 s warm-up MUST meet the same-host rule in SCORING.md for GET and PUT p99 separately, timed from scheduled arrival, with no status other than OK.

Checks: F1-D5-SLO-001

## REQ-F1-SLO-006 (MUST)

From the request to join or retire a data node until the operation is done, at least 99.9% of the session PUTs that one SDK client sends back to back across all shards MUST finish with OK within the configured 5000 ms deadline after permitted retries.

Checks: F1-D5-OPS-002
