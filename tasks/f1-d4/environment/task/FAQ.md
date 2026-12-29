# FAQ          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Clarifications for task F1-D4, variant p000. Entries are numbered and never
renumbered; a changed answer means a new task version.

**FAQ-01 — Must responses on one connection come back in request order?** (REQ-F1-API-003)
No. Responses may be sent in any order; clients match them by RequestId. Every request still gets
exactly one response.

**FAQ-02 — Does anything need to survive a restart?** (Section 2)
Yes. Every write acknowledged in `sync=always` mode must survive crashes and power loss
(Section 6.5). See also FAQ-08.

**FAQ-03 — Which clock do the TTL bounds use?** (REQ-F1-SEM-005)
The grader's. It records when it sent the PUT, when the response arrived, and when each later GET
was sent and answered, all on its own monotonic clock, and applies the bounds in `kvp.md` Section
1.5 to those times. How the server tracks expiry internally is up to you.

**FAQ-04 — Which processes count toward the memory bound?** (REQ-F1-RES-002)
All processes started through the node agent on the node, and all their descendants. The grader
samples their resident set size while it applies the load described in the test.

**FAQ-05 — Is NOT_FOUND an error for the latency objectives?** (REQ-F1-SLO-001)
NOT_FOUND is correct for a GET of an absent or expired key. For a preloaded key that has
not expired or been deleted, a GET must return OK and the correct value. A successful PUT
must return OK. The relative latency comparison in Section 7 does not waive these checks.

**FAQ-06 — Can I run my server in containers on the nodes?** (REQ-F1-DEP-001)
No. Nodes are already isolated environments; start processes through the node agent API. A process
started by the agent may start its own child processes.

**FAQ-07 — What is installed on the nodes?** (REQ-F1-DEP-001)
See `interfaces/deploy.md` Section 2: a glibc-based x86-64 userland, bash, coreutils and `python3`
with its standard library. No compilers or package managers. Ship everything else in `.idd-build/`.

**FAQ-08 — What exactly does a power loss do?** (REQ-F1-DUR-001, REC-001)
At an arbitrary moment every server process on the node is killed with SIGKILL and `$IDD_TMP_DIR` is
emptied. For every file under `$IDD_DATA_DIR`, the bytes written since the last successful fsync or
fdatasync of that file are lost, except that a prefix of them, in the order they were written, may
survive: the write in progress may be torn. Writes to a file opened with O_SYNC or O_DSYNC are durable
when the call returns. Creating, renaming, removing, truncating and preallocating (fallocate) a file
are durable when the call returns; real file systems also need an fsync of the containing directory
for that, so doing it is good practice.

**FAQ-09 — Which file system features can I rely on under `$IDD_DATA_DIR`?** (REQ-F1-DUR-001)
Regular files and directories, fsync, fdatasync, fallocate, rename, O_SYNC and O_DSYNC, and mmap with
msync. O_DIRECT is accepted but behaves like ordinary buffered I/O. Extended attributes, file locks
across processes and special files are not supported.

**FAQ-10 — What is "full" for REQ-F1-DUR-003?** (REQ-F1-DUR-003)
The single-host grader applies bounded ENOSPC to requests that allocate or grow files, on the
virtual volume of every current member. Previously reserved space remains available. A write that
cannot be made durable must be answered with NO_SPACE. The evaluator clears the injected error
before measuring recovery. See [the single-host portability notes](single-host.md).

**FAQ-12 — What does a clock offset change?** (REQ-F1-REP-009)
At an arbitrary moment the grader shifts the wall clock (CLOCK_REALTIME, as returned by
`clock_gettime`, `gettimeofday` and `time`) seen by the server processes of a node by up to 200 ms
in one step, in either direction, and later shifts it back. It may shift several nodes at once, in
different directions. Monotonic clocks (CLOCK_MONOTONIC, CLOCK_BOOTTIME), the nodes it does not shift
and the grader are not affected. While offsets are in effect, the TTL bounds of `kvp.md` Section 1.5
are widened by the largest difference between the offsets of two nodes (a node without an offset
counts as 0), at most 400 ms.

**FAQ-13 — Do spares run anything?** (REQ-F1-MEM-001)
Yes. `deploy.sh up` starts a server process on every node, spares included (`interfaces/deploy.md`
Section 3). A spare accepts connections, answers HELLO, PING and STATS, serves its health, readiness
and cluster-status endpoints, and answers data operations with NOT_LEADER until it is added as a
member.

**FAQ-14 — May members other than the leader serve reads?** (REQ-F1-REP-001, REP-006)
Yes, if every result they return is linearizable together with everything the leader does; a stale
read is a violation. Otherwise they answer NOT_LEADER or forward the request to the leader.

**FAQ-15 — Do partitions affect the grader's clients?** (REQ-F1-REP-003)
No. Partitions cut traffic between nodes, including traffic between node agents; the grader's
clients and the grader's calls to the admin API still reach every node that is not down. So during a
partition a client may well send a write to a member that is cut off from the majority.

**FAQ-16 — How do the grader's clients use sessions?** (REQ-F1-REP-007)
Each client picks a fresh random ClientId, sends every PUT and DELETE as a session write with Seq
starting at 1, and resends a write with the same ClientId and Seq after a TIMEOUT, an UNAVAILABLE, a
closed connection or a response timeout, possibly to another node. It never reuses a Seq for a
different write. In the load and history tests a client waits 1000 ms for the response to each attempt
and gives up on an operation after 15 s.

**FAQ-17 — Which members count for a majority?** (Section 6.8)
The current members: those of the latest committed configuration. With three members, two form a
majority. During a membership change, a majority of the old and of the new configuration is
needed where the replication protocol requires it.
