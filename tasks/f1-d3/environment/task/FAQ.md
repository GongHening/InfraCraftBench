# FAQ          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Clarifications for task F1-D3, variant p000. `reqs.yaml` refers to the entries by number.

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
All processes started through the node agent on the node, and all their descendants. A page that
several processes share counts once for each of them. The grader samples their resident set size while it
applies the load of a test, also while a snapshot of a nearly full store is being written, while the server
recovers such a store with no connection open, and with a full store and a single open connection. After
connections have closed, it waits up to 5000 ms for the resident set size to fall to the bound for the
connections that are left.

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

**FAQ-09 — Which file system features can I rely on under `$IDD_DATA_DIR`?** (REQ-F1-DUR-001, REQ-F1-DUR-008, REQ-F1-REC-005)
Regular files and directories, fsync, fdatasync, fallocate, rename, O_SYNC and O_DSYNC, and mmap with
msync. O_DIRECT is accepted but behaves like ordinary buffered I/O. An fsync or fdatasync of a file that has
unsynced data, no matter which process wrote it, needs a descriptor that is open for writing, and fails
with one that is open for reading only. Extended attributes, file locks across processes and special files
are not supported. Until an fsync or fdatasync of a file returns, every other call on that file except
opening and reading it may wait for it, a write too. Calls on other files do not.

**FAQ-10 — What is "full" for REQ-F1-DUR-003?** (REQ-F1-DUR-003)
The grader fills the data volume with a placeholder until no free space is left; space you reserved
before (for example with fallocate) stays yours. Writes MAY keep succeeding while they fit into space
you already reserved; as soon as a write cannot be made durable, it must be answered with NO_SPACE.
The grader then removes the placeholder.

**FAQ-11 — How is REQ-F1-ROB-004 measured?** (REQ-F1-ROB-004)
The store holds the 1,000,000 keys of WL-F1-A, and the workload runs during two observations. In the
first one, two sets of 200,000 keys (16-byte keys, 64-byte values) are stored and expire one after the
other. The 15 s limit starts after the grader has prepared the request frames and includes the last
response from every writer. The grader also overwrites a sample after timing the initial writes. Both
writes target the same expiry, 16 s after the grader began storing the set. Then two connections SCAN
the range of the expired keys for 3 s. The second observation covers the time in which
the tombstones of the two sets reach the age of 60 s. In both of them the grader sends one GET of a key
of the workload and one PUT of an existing key of its own in every millisecond, over 16 connections. A
request is late if it is answered with a status other than OK, or if its response had not arrived 100 ms
after it was sent. The grader counts a request as late only if it is sure of that, so that its own pauses
do not count. In each observation, one second for GET and one for PUT may have more than 1% of late
requests, but not more than 20%.

**FAQ-12 — How does the grader judge operations that compete with an expiry?** (REQ-F1-SEM-012, REQ-F1-SEM-013)
From the times at which it sent each request and received its response. For every key there has to be an
order of all operations on it, each of them placed between its request and its response, and of the
expiries, each of them placed within the bounds of `kvp.md` Section 1.5, that explains every response,
those after a restart included. An entry of a SCAN counts as a GET of its key. If a SCAN is complete and
does not return a key of its range that nobody writes during the SCAN, this counts as a GET answered
NOT_FOUND.

**FAQ-13 — How does the grader know which requests the server had read before it stopped?** (REQ-F1-OPS-001, REQ-F1-OPS-002)
From the responses: a server can read a request only after the requests in front of it on the same
connection. When the connection of a client that reads has ended, the answered requests have to be the
first ones that the client has sent, without a gap, and no response may be cut off. If a client sends
nothing more before the SIGTERM, the grader also looks at the queues of the kernels on both sides: the
server has read the requests that are in neither of them, and has to answer all of these. Otherwise the
requests behind the last answered one count as not read. The 5000 ms exit deadline applies separately
to each process that receives SIGTERM.

**FAQ-14 — How does the grader find a response that shows a write which is not durable?** (REQ-F1-DUR-007)
It delays an fsync while writes are in flight, sends other requests on connections of their own, and then
cuts the power. After the restart it reads which of the writes in flight are in effect. The responses
that arrived before the power loss must be possible in a store that has executed only writes which are
still in effect. A request that got no response before the power loss proves nothing: every one of them
depends on a write in flight, so holding its response back is allowed. FAQ-16 is about the other requests.

**FAQ-15 — When has the data volume no room for a snapshot?** (REQ-F1-SNP-006)
The grader first leaves no space free, with a placeholder as in FAQ-10, and in another attempt half as much
as the live data takes. The values are random bytes. A server that persists the snapshot all the same, for
example in space that it had reserved before, answers 200, and the snapshot has to meet REQ-F1-SNP-004. After
the last attempt the grader cuts the power, fills the volume completely and restarts the server on it
(REQ-F1-REC-005).

**FAQ-16 — What has to go on while an fsync does not return?** (REQ-F1-DUR-008)
Everything that does not depend on that fsync. The grader delays one fsync or fdatasync while 4096 PUTs are in
flight, 128 on each of 32 connections. Other clients then read 1000 keys that none of these PUTs writes, of
which some have been deleted before, with GETs and with a SCAN of their range: on connections that were open
before the delay and on one that is opened during it. Then the power is cut. FAQ-09 says which system calls
can wait for an fsync.
