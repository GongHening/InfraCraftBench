<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# HTTP API v1

All endpoints speak HTTP/1.1 JSON UTF-8. Unknown JSON request fields and trailing
JSON values are rejected. POST bodies are bounded to 24 MiB. Error message text is
not contractual. Binary strings use strict RFC 4648 standard base64 with padding;
64-bit quantities use decimal strings without a leading sign or leading zeroes.

`POST /v1/op` on the gateway accepts:

```json
{"op":"put","key":"aw==","value":"dg==","session":"client-17","sequence":"1","expected_version":"0"}
```

`op` is `get`, `put`, `delete`, `object_get`, `object_put`, or `object_delete`.
KV keys and object names are separate namespaces. Keys decode to 1–4096 bytes.
KV values are 0–1,048,576 bytes; object values are 0–16,777,216 bytes. Gets need only
op and key. Mutations require a 1–128 byte session without slash/NUL, and sequence
in [1, 2^64−1]. Within a session, callers issue one mutation at a time and sequences
increase; retries use exactly the same session, sequence, key, operation, value,
and condition. Session identifiers must not be shared across independent callers.

Success is `{"status":"ok","definite":true,"retryable":false,"version":"1"}`;
GET success also has `value`, which may be omitted for a zero-byte value.
Version starts at 1 and increases once per successful mutation. An identical mutation retry returns the original response without a new
version. Reusing a session/sequence with different content is SESSION_CONFLICT.
`expected_version` is optional; 0 means the key has never been created. Deletes
leave a versioned tombstone, so deleting a missing key is a successful mutation
and a deleted key does not again have version zero. Failed conditions make no change.

Errors have `status:error`, `code`, `definite`, and `retryable`. A definite error
proves that this invocation made no mutation. An indefinite result may have committed.

| Code | definite | retryable | HTTP |
|---|---|---|---|
| INVALID_REQUEST | true | false | 400 |
| NOT_FOUND | true | false | 200 |
| CONFLICT | true | false | 200 |
| SESSION_CONFLICT | true | false | 200 |
| NOT_LEADER | true | true | 200 |
| UNAVAILABLE before admission | true | true | 200 |
| UNAVAILABLE after possible mutation | false | true | 200 |
| TIMEOUT, CONNECTION | false | true | SDK or 200 |
| IO_ERROR | false | false | 200 |
| PROTOCOL | false | false | SDK |

Every successful operation is linearizable. An acknowledged mutation is persisted
on at least two of the shard's three data volumes, with its receipt. After any allowed
restart the acknowledged value/version remains readable unless superseded by a later
legal mutation. Concurrent object overwrites are atomic, never mixed byte ranges.

The outcome of a mutation without an answer stays open until an answer depends on it. A
read may return the value before it or its value. From then on every answer must agree
with that outcome. If another mutation got the version, a retry with the old condition
is a CONFLICT, although a replica that was absent may still hold the record and the
receipt of the first one. This also applies to mutations that v0 left on one replica.

`GET /admin/v1/nodes` on every controller returns an object with `cluster_id` and
`nodes`, an array of exactly five objects containing `id`, `health`
(`ok|slow|isolated`), boolean `reachable`, and `leaders` (shard integers).
`GET /admin/v1/routes` returns an array of exactly 16 records with `shard`,
`leader`, three unique `replicas`, and decimal-string `epoch`. The leader is one of
the replicas. `isolated` marks a slow device. Report a stopped or restarting node
with `reachable:false` instead; in the relay plan every controller must do so by the
end of the 15 s for which the stopped replica is down. Health and placement changes
must preserve safety. While two controllers stay up, the epoch of a shard never
decreases: no controller may show an older epoch than it has shown before, or than
another controller has shown 3 s earlier.

The controllers must converge on one view. Two views agree when the JSON of both
endpoints is equal on all three controllers: the same fields and values, with
arrays in the same order. Leave out values that belong to one controller, such as
local timestamps. The views are polled once per second and each request must be
answered within 350 ms. A request without an answer is repeated once. When the
views of one second differ, all three controllers are asked again about 0.35 s later
and that answer counts. Agreement on a placement without the slow node as leader
must be reached during the incident, and the views must agree when it ends. From
that agreement until the end of the incident the slow node must not lead a shard,
and from 1 s after it no client-driven backend read may reach the slow node. In
the jitter plan the incident includes every off interval. The evaluator measures
the longest disagreement.

Controllers keep nothing on disk, and any one of them can be killed at any time. The
other two must then converge on one view of their own. A restarted controller must not
report `ready:true` before both endpoints answer with the current view.

Existing data-node maintenance API: `POST /admin/v1/repair` with `source` (node id)
and `prefix` (`kv/` or `obj/`) copies missing/older assigned records. It must finish
or return an explicit error, preserve all newer records, and use the same resource
budget as automatic repair. A successful repair returns HTTP 200 with
`{"status":"ok"}` (additional fields allowed). For assigned records covered
by the prefix, restore all session receipts issued since the upgrade, even when
the target already has an equal or newer record. Installing an older receipt
must never restore an old value or erase a tombstone. Conflicting digests
for one token must not be silently overwritten. The target can hold an interrupted
mutation under a version that another mutation owns by now. This is no error: the
repair replaces it with the owner of the version. Evaluators can request at least
64 MiB of missing replica data to exercise the repair limits.

Only SUT members access `/internal/*`. Route client-driven backend reads
through `/internal/get` and repair traffic through paths under
`/internal/repair/` on the inventory URLs so the independent witness can
count them. Every successful client GET takes its value from such a read; the gateway
does not serve values from a copy of its own. The other internal paths and message
formats are editable.

### Durable v0 data on a data volume

Keep a readable RocksDB at the root of the data node's data directory. It must open
read-only with default RocksDB options, with the records in the default column
family. Leave the write-ahead log at its default place and name: files
`<decimal number>.log` directly in the data directory, not in a separate WAL
directory. WAL bytes count as durable only after a successful `fsync` or
`fdatasync` of that file. A crash discards everything behind the last one.

The storage key is `kv/` or `obj/` followed by the lowercase hex of the decoded
binary key. Its FNV-1a 64-bit hash modulo 16 gives shard s. Replica i (i = 0, 1, 2)
is data node number ((s+i) mod 5)+1. The grader samples records directly while the
nodes are stopped. Every mutation acknowledged in a load plan, before or during the
incident, must be found on at least two of these three nodes unless a later one
superseded it.
Preserve these v0 JSON fields and types.

* Each current record has `key`, `value` (padded base64, empty on delete),
  `version` (positive integer), `deleted` (boolean), `session_key`, `digest`
  and `response` for the latest successful mutation.
* Each `session/<session>/<sequence>` key has a JSON receipt with `digest`
  and `response`, even for earlier versions of a key. The latter is the
  original success response with a decimal-string version. Additional
  fields and indexes are allowed, including a receipt-to-record index.
* For mutations of the relay and interrupt plans, the digest is lowercase
  SHA-256 hex of the v0 Go Request JSON. Encode UTF-8 without whitespace, in the
  order `op`, `key`, `value`, `session`, `sequence`, `expected_version`. Omit
  absent or empty optional fields. The sessions of both plans are ASCII
  hexadecimal strings. Treat the condition `"0"` as present. No data-node HTTP
  audit endpoint is required.
