<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# D5 HTTP control and administration

All bodies are UTF-8 JSON, Content-Type application/json, <=2 MiB. Unknown fields
are rejected 400. Identifiers are ASCII [a-zA-Z0-9_-]{1,64}. All u64 fields
(epoch, applied_index, snapshot_index, counters) are canonical decimal strings;
small counts/ports/booleans are JSON numbers/booleans. Base64 uses padded RFC4648.
A missing shard/node is 404, malformed request 400, stale expected_epoch or
conflicting operation 409, missing quorum 503. Errors are exactly
`{"error":{"code":"BAD_REQUEST|NOT_FOUND|CONFLICT|UNAVAILABLE|TIMEOUT",
"message":"...","retryable":false|true}}`. Only UNAVAILABLE/TIMEOUT are retryable.
HTTP 504 is indefinite and uses TIMEOUT. Mutation retries must use operation_id
when returned; a failed 409 has no effect. All listed endpoints exist on the
appropriate admin/control services; GET /healthz and /readyz exist on both.

`GET /admin/v1/shards` on any control endpoint returns a linearizable snapshot:
`{"epoch":"1","shards":[{"id":"s0","start_b64":"","end_b64":"QA==",
"epoch":"1","replicas":["n1","n2","n3"],"leader":"n1"}],
"nodes":[{"id":"n1","zone":"a","state":"active","kv":"10.77.0.11:7001"}],"operations":[]}`.
There are at least four initial ranges; the example shows only one row.
end_b64=null denotes +infinity. Each shard epoch is its last-changing table
epoch. Whole-table epoch increases once or more for each committed state change;
unchanged reads keep epoch. Same epoch must identify identical ranges/voters.
Nodes include active/spare/draining/retired and a required `kv` address from services.data; controller nodes are not data nodes.
Control metadata is linearizable even when one controller fails. Never report
a completed move before ownership, data, sessions and routing agree.

`POST /admin/v1/shards/{id}/split` accepts
`{"split_key_b64":"...","expected_epoch":"..."}`. The key must be strictly
inside the range. It commits two new children partitioning exactly the parent;
parent ID disappears, child IDs are new, and both children keep the parent's
three voters. Child leaders are valid.
`POST /admin/v1/shards/{id}/move` accepts
`{"from":"n1","to":"n5","expected_epoch":"..."}`. It replaces one voting
replica with an active node not already a voter, preserving three stable voters
and zones; leaders move if necessary. Data movement must be real. The move also
completes while one follower of the shard is partitioned from its leader. Once
it is done, the data endpoint of `from` answers WRONG_SHARD for the shard's keys
(`kvp.md` Section 12).
`POST /admin/v1/nodes` accepts `{"id":"n5"}` from inventory spare nodes.
`DELETE /admin/v1/nodes/{id}` retires an active node only after evacuation.
Retiring below three active nodes or making two-zone placement impossible is
409. A retirement also conflicts if the remaining nodes cannot satisfy both
two-zone placement and the required stable voter balance. The 409 leaves the
table unchanged. These four operations return HTTP 202 with
`{"operation_id":"op1","epoch":"2"}`; after admission, completion is polled
at `GET /admin/v1/operations/{id}`:
`{"id":"op1","state":"running|done|failed","epoch":"3","error":null}`.
A failure carries the above error object in error; pending HTTP operations may
be retried only when their identity is known. Split <=35 s, move <=40 s and
join/retire <=45 s, measured from accepted response. A no-op duplicate join is 409.

## Deadline write

Every data node MUST accept `POST /admin/v1/put-before` on its admin endpoint.
The request is `{"key_b64":"aw==","value_b64":"dg==","deadline_ns":"1900000000000000000"}`.
Use each case-sensitive field exactly once. Key and value have the KVP PUT byte limits
(1–1024 and 0–1048576 respectively). The deadline is a canonical u64 string
in Unix nanoseconds. Malformed requests, including bad base64, out-of-range
integers and unknown fields, return 400 without an effect.

After validation and before forwarding or submitting a write, the **receiving**
node samples its [application clock](deploy.md#application-clock) once, even
when it is a follower or spare. This endpoint does not redirect.

- If `wall_ns >= deadline_ns`, return EXPIRED with version `"0"`. Do not submit
  a write or change the value, version, TTL, tombstone or session history.
- Otherwise route and execute one ordinary KVP PUT without flags, in the same
  key space and version sequence as ordinary clients. Apply the same ordering,
  durability, capacity and TTL-clearing rules. The deadline bounds admission
  only. Do not recheck it at another node or cancel an admitted write at the
  deadline. On success return OK with the assigned version. Each invocation
  is a distinct write attempt, without a session or retry identity.

Both outcomes use HTTP 200. The exact fields are
`{"status":"OK","version":"2","wall_ns":"1899999999999000000","monotonic_ns":"1510000000","pid":27}`.
The version and the two readings are canonical u64 strings. The two readings
are the realtime and monotonic nanoseconds of admission. The positive integer
PID identifies the sampling process in the node's PID namespace. Treat each
new process as having a new monotonic origin. Missing capacity is 409,
an unavailable clock, route or quorum before submission is 503, and an
unconfirmed submission is 504. A lost response after forwarding may conceal
a committed write. Use the standard error body above.

## Per-shard administration

Inherited operations below require `?shard_id=s0`, including snapshot and stats;
without it GET stats gives local node totals. Unknown shard is 404. On any data
node, `GET /admin/v1/cluster?shard_id=s0` returns its own state:
`{"shard_id":"s0","leader":"n1","members":[{"id":"n1",
"applied_index":"123"}],"commit_index":"123"}`. It must not fetch another
node's state to conceal disagreement. Leader may be null while no leader exists.
Membership/leader mutations on a follower are forwarded or HTTP 307 with an
absolute Location to another inventory admin endpoint preserving path/query.
At most one same-shard membership change/transfer is active; overlap is 409.

POST /admin/v1/members?shard_id=s0 with {"id":"n5"} adds a voter. DELETE
/admin/v1/members/n5?shard_id=s0 removes it. Both return 200 with the resulting
cluster snapshot, adding within 8 s and removing within 10 s, also while one
follower is partitioned from the leader. Admission may create a temporary
four-voter group; catch-up <=30 s and applied-index gap <=1000. Removing leaders
is supported.
POST /admin/v1/leader/transfer?shard_id=s0 with {"id":"n2"} returns 200 with
cluster snapshot only after n2 is leader, <=5 s. An eligible caught-up member
must succeed when no faults/changes are active.

GET /admin/v1/stats?shard_id=s0 returns
{"live_keys":"0","used_bytes":"0","capacity_bytes":"1073741824",
"connections":"0","wal_bytes":"0","snapshot_index":"0"}.
POST /admin/v1/snapshot?shard_id=s0 on the shard's leader returns 200
{"snapshot_index":"123"} within 8 s and only after persistence; overlapping
snapshot 409. Index >= count of successful writes observed before request. Required counters
are in observability.md. Application logs are JSON lines with ts, level,
service, node, msg; corruption events also include file and offset.
