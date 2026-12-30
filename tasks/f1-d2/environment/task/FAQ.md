# FAQ          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Clarifications for task F1-D2, variant p000. `reqs.yaml` refers to the entries by number.

**FAQ-01 — Must responses on one connection come back in request order?** (REQ-F1-API-003)
No. Responses may be sent in any order; clients match them by RequestId. Every request still gets
exactly one response.

**FAQ-02 — Does anything need to survive a restart?** (Section 2)
No. Data may be lost whenever a server process exits; persistence is not tested in this task.

**FAQ-03 — Which clock do the TTL bounds use?** (REQ-F1-SEM-005)
The grader's. It records when it sent the PUT, when the response arrived, and when each later GET
was sent and answered, all on its own monotonic clock, and applies the bounds in `kvp.md` Section
1.5 to those times. How the server tracks expiry internally is up to you.

**FAQ-04 — Which processes count toward the memory bound?** (REQ-F1-RES-002)
All processes started through the node agent on the node, and all their descendants. The grader
samples their resident set size while it applies the load of a test, and also with a full store and a
single open connection. After connections have closed, it waits up to 5000 ms for the resident set size to
fall to the bound for the connections that are left.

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

**FAQ-08 — How is REQ-F1-ROB-004 measured?** (REQ-F1-ROB-004)
The store holds the 1,000,000 keys of WL-F1-A, and the workload runs during two observations. In the
first one, three sets of 200,000 keys (16-byte keys, 64-byte values) are stored and expire one after the
other. The 10 s write window starts after the grader prepares the batches, just before it sends them,
and includes the last response on every connection. The TTLs of a set end at the same moment, 11 s after
the start of its write window. Then two connections SCAN the range of the expired keys for 3 s. The
second observation covers the time in which
the tombstones of the three sets reach the age of 60 s. In both of them the grader sends one GET of a key
of the workload and one PUT of an existing key of its own in every millisecond, over 16 connections. A
request is late if it is answered with a status other than OK, or if its response had not arrived 25 ms
after it was sent. The grader counts a request as late only if it is sure of that, so that its own pauses
do not count. In each observation, one second for GET and one for PUT may have more than 1% of late
requests, but not more than 20%.

**FAQ-09 — How does the grader judge operations that compete with an expiry?** (REQ-F1-SEM-012, REQ-F1-SEM-013)
From the times at which it sent each request and received its response. For every key there has to be an
order of all operations on it, each of them placed between its request and its response, and of the
expiries, each of them placed within the bounds of `kvp.md` Section 1.5, that explains every response. An
entry of a SCAN counts as a GET of its key. If a SCAN is complete and does not return a key of its range
that nobody writes during the SCAN, this counts as a GET answered NOT_FOUND.

**FAQ-10 — How does the grader know which requests the server had read before it stopped?** (REQ-F1-OPS-001, REQ-F1-OPS-002)
From the responses: a server can read a request only after the requests in front of it on the same
connection. When the connection of a client that reads has ended, the answered requests have to be the
first ones that the client has sent, without a gap, and no response may be cut off. If a client sends
nothing more before the SIGTERM, the grader also looks at the queues of the kernels on both sides: the
server has read the requests that are in neither of them, and has to answer all of these. Otherwise the
requests behind the last answered one count as not read.
