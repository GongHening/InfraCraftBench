# FAQ          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Clarifications for task F1-D2, variant p000. Entries are numbered and never
renumbered; a changed answer means a new task version.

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
