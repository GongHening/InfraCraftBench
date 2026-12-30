<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F1-D5, variant p000. The normative machine-readable
schema is `kvp.json` in this directory. Numeric values (Magic, opcodes, status codes, the Length
semantics) differ between variants of this task; always take them from `kvp.json` or this card,
never from memory.

Contents: [1 Semantics](#1-purpose-and-semantics) · [2 Framing](#2-transport-and-framing) ·
[3 Connection lifecycle](#3-connection-lifecycle) · [4 Messages](#4-message-catalog) ·
[5 Errors](#5-error-model) · [6 Validation order](#6-validation-order) ·
[7 Versioning](#7-versioning-and-negotiation) · [8 Compatibility](#8-compatibility-rules) ·
[9 Conformance](#9-conformance-levels) · [10 Reserved](#10-reserved) ·
[11 Examples](#11-byte-level-examples) ·
[12 Sharding](#12-d5-sharding-extension-normative)

## 1. Purpose and semantics
<a id="semantics"></a>

KVP serves single-key reads and writes, conditional writes, expiring keys and ordered range scans
over long-lived, pipelined TCP connections.

### 1.1 Data model

- A **key** is a byte string of 1 to 1024 bytes. Keys are ordered as unsigned
  byte strings: compare byte by byte, and a proper prefix sorts before every longer key that starts
  with it (the order of C `memcmp` followed by length).
- A **value** is a byte string of 0 to 1048576 bytes.
- Every key that has ever been written has a **version**, an unsigned 64-bit integer.
- A key is in exactly one of three states:
  - **live**: it has a value and has not expired;
  - **tombstoned**: it was deleted or it expired; the tombstone remembers the key's version;
  - **absent**: it was never written, or its tombstone has been reclaimed.
- "Not live" means tombstoned or absent.
- The **match version** of a key, used by conditional writes, is its current version if it is live
  and 0 if it is not live.

### 1.2 Versions
<a id="versions"></a>

- The first successful write of a key gives it version 1.
- Every successful PUT and every successful DELETE of a key increases its version by exactly 1.
- A DELETE of a live key turns it into a tombstone whose version is the previous version plus 1;
  the OK response carries that version.
- An expiry turns a live key into a tombstone **without** changing its version; expiry is not a
  write.
- A PUT of a tombstoned key yields the tombstone's version plus 1. A PUT of an absent key yields 1.
- A tombstone is created at the time of the DELETE, or at the expiry time. It MUST be retained for
  at least 60000 ms after creation. After that the server MAY reclaim it at any time, making the
  key absent.
- The grader never pushes a version to 2^64 − 1; the behaviour after that is undefined.

Example (one key, no other clients):

| Step | Request | Response | State afterwards |
|---|---|---|---|
| 1 | PUT a=x | OK, Version 1 | live, version 1 |
| 2 | PUT a=y | OK, Version 2 | live, version 2 |
| 3 | DELETE a | OK, Version 3 | tombstoned, version 3 |
| 4 | GET a | NOT_FOUND | tombstoned, version 3 |
| 5 | DELETE a | NOT_FOUND | unchanged |
| 6 | PUT a=z with TTL 1000 ms | OK, Version 4 | live, version 4, expires in 1 s |
| 7 | (2 s later) GET a | NOT_FOUND | tombstoned, version 4 |
| 8 | PUT a=w | OK, Version 5 | live, version 5, no expiry |
| 9 | DELETE a; then, more than 60 s later, PUT a=v | OK 6; then OK, Version 7, or Version 1 if the tombstone was reclaimed | |

### 1.3 Operations
<a id="operations"></a>

| Operation | Effect on success | OK response fields | Other statuses it can return (besides Section 6 validation errors) |
|---|---|---|---|
| GET | none | Version, Value | NOT_FOUND if the key is not live |
| PUT | sets the value; version + 1; sets or clears the expiry (1.5) | Version (the new version) | VERSION_MISMATCH (1.4), NO_SPACE (1.7), OVERLOADED, INTERNAL |
| DELETE | the key becomes a tombstone; version + 1 | Version (the tombstone's version) | VERSION_MISMATCH (1.4); NOT_FOUND if the key is not live; NO_SPACE if the data volume is full (REQ-F1-DUR-003); OVERLOADED, INTERNAL |
| SCAN | none | Entries, NextCursor (1.6) | BAD_REQUEST for a cursor the server cannot decode; OVERLOADED, INTERNAL |
| STATS | none | LiveKeys, UsedBytes, CapacityBytes, Connections (1.8) | OVERLOADED, INTERNAL |
| PING | none | (empty) | — |

For PUT and DELETE, after validation the server evaluates in this order and stops at the first
failure: (1) the condition, if CONDITIONAL is set (VERSION_MISMATCH); (2) for DELETE, whether the
key is live (NOT_FOUND); (3) for PUT, the capacity (NO_SPACE). A request answered with any status
other than OK that is definite (Section 5) has no effect; after an indefinite status the operation may
or may not have taken effect.

So an unconditional DELETE of a key that is not live returns NOT_FOUND; a conditional DELETE with
ExpectedVersion 0 of a key that is not live passes the condition and then returns NOT_FOUND; a
conditional DELETE with ExpectedVersion 0 of a live key returns VERSION_MISMATCH.

With the SESSION flag, the session check (1.9) comes first: a repeated session write is answered with
its recorded result, an expired one with SESSION_EXPIRED, and only a new one goes on to the steps
above. Besides the statuses in the table, every node can answer GET, PUT, DELETE and SCAN with
NOT_LEADER (1.10) or WRONG_SHARD (Section 12), and any operation can end with TIMEOUT or UNAVAILABLE
(Section 5).

### 1.4 Conditional writes
<a id="conditional-writes"></a>

PUT and DELETE MAY carry the CONDITIONAL flag together with an ExpectedVersion field. The write is
applied only if ExpectedVersion equals the key's match version (1.1). Consequences:

- ExpectedVersion 0 means "the key must not be live" (create-if-absent). It matches never-written,
  deleted, expired and reclaimed keys alike.
- ExpectedVersion v > 0 matches only a live key whose version is v. It never matches a tombstone,
  even one whose version is v.
- A mismatch is answered with VERSION_MISMATCH, which is definite: the write did not happen.

### 1.5 Expiry (TTL)
<a id="ttl"></a>

- A PUT with the TTL flag carries TtlMs = t ≥ 1. The key expires t milliseconds after the server
  applies the PUT.
- A PUT without the TTL flag removes any expiry: the key does not expire.
- An expired key is a tombstone (1.2): GET returns NOT_FOUND, SCAN omits it, and its version does not
  change.
- Precision guaranteed to clients, with times measured by the grader: a GET issued after the PUT's
  response arrives and completing no later than t − 50 ms after the PUT was issued sees the key; a GET
  issued at least t + 100 ms after the PUT's response arrives does not see it (unless another write
  of the key intervened).

### 1.6 SCAN
<a id="scan"></a>

Request fields: Start (inclusive lower bound; empty means the smallest key), End (exclusive upper
bound; empty means unbounded), Limit (1–1000),
Cursor (empty for the first page).

- If End is non-empty and End ≤ Start, the result is empty.
- Each page holds at most Limit entries, in strictly increasing key order. Each entry carries the
  key, its version and its value.
- A page MAY hold fewer than Limit entries, for example to keep the response frame within
  2097152 bytes; it MUST hold at least one entry unless the scan is complete.
- An empty NextCursor means that the scan is complete. A server MAY return a non-empty NextCursor on a
  page that happens to be the last one; the next page is then empty, with an empty NextCursor.
- To continue, send the same Start and End (otherwise the behaviour is undefined; Limit MAY differ from page to page) with Cursor set to the previous page's NextCursor. The
  server continues strictly after the position encoded in the cursor, within the Start and End of
  the current request.
- Cursors are opaque, at most 4096 bytes, and **stateless**: the server keeps
  no per-scan state, so a cursor stays valid on any connection and across server
  restarts. A cursor the server cannot decode is answered with BAD_REQUEST.
- Consistency of a paginated scan, from the first page request until the last page response:
  - no key appears twice, and keys appear in strictly increasing order across pages;
  - a key that is live and unmodified for the whole scan, and inside [Start, End), appears exactly
    once with its current version and value;
  - a key that is not live when the first page is requested and is not written during the scan
    does not appear;
  - a key written or deleted during the scan may or may not appear; if it appears, it carries a
    version and value that the key had at some point during the scan.

### 1.7 Capacity and used bytes
<a id="capacity"></a>

The deployment configures a capacity C in bytes (`config.capacity_bytes` in the inventory, see
`deploy.md`). The server's **used bytes** are

    used = Σ over live keys (len(key) + len(value))  +  Σ over tombstones len(key)

- A PUT is rejected with NO_SPACE if applying it would make `used` exceed C. Replacing a value counts
  the difference between the new and the old value; writing to a tombstoned key adds the value's
  length (the key is already counted).
- A PUT that keeps `used` ≤ C is not rejected with NO_SPACE.
- DELETE never returns NO_SPACE for lack of capacity (a DELETE that cannot be made durable because the data volume is full is answered NO_SPACE, REQ-F1-DUR-003). It releases the value's bytes at once; the key's bytes are released
  when the tombstone is reclaimed.
- When a key expires, its value's bytes stop counting no later than 1000 ms after the expiry time.
- NO_SPACE is definite. Clients retry only after space has been freed.
- Where a requirement speaks of the disk space that files occupy or hold (REQ-F1-SNP-001, REQ-F1-SNP-006), it
  means allocated disk blocks (`st_blocks` × 512 bytes), a file with two or more hard links counted once.

Example with C = 100: PUT k1 (2-byte key, 40-byte value) → used 42. PUT k2 (2, 50) → 94. PUT k3 (2, 5)
→ NO_SPACE (would be 101). DELETE k2 → used 44 (k2's tombstone keeps 2 bytes). PUT k3 (2, 5) → 51.

### 1.8 Statistics
<a id="stats"></a>

STATS returns, at the moment it is executed:

- LiveKeys: the number of live keys;
- UsedBytes: `used` as defined in 1.7;
- CapacityBytes: C;
- Connections: the number of currently open KVP connections, counting each connection from accept
  until close, whether or not it has completed HELLO, and including the connection that sent STATS.

The admin endpoint `/admin/v1/stats` and the gauges in `observability.md` report the
same quantities. Every node answers STATS and PING itself, from its own state (the data it
has applied and its own connections); they are never answered with NOT_LEADER.

### 1.9 Sessions: exactly-once writes
<a id="sessions"></a>

A client that may retry a write after an indefinite outcome sends it as a **session write**: a PUT or
DELETE with the SESSION flag, which carries ClientId and Seq.

- A client picks a random ClientId ≠ 0 and numbers its session writes with Seq = 1, 2, 3, … A retry
  of a write reuses that write's ClientId and Seq; a new write uses a Seq higher than every earlier
  one of the same ClientId. A request with the SESSION flag and ClientId 0 or Seq 0 is malformed
  (BAD_REQUEST).
- The first time the server executes a given (ClientId, Seq), the write takes effect as specified in
  Section 1 and the server records its result: the status and the OK response fields (the recorded
  status can be an error, for example VERSION_MISMATCH).
- **Retention.** For every ClientId whose latest session write is less than 600000 ms old, the server
  retains the results of at least the 1024 highest Seqs it has executed for that ClientId. It MAY
  retain more, and MAY forget a ClientId 600000 ms after its latest session write.
  Measure the 600000 ms interval from the most recent newly executed session write for that
  ClientId. Replaying a cached result for the same (ClientId, Seq) does not restart the interval.
- A session write whose (ClientId, Seq) was executed before, and whose result is retained, is
  answered with the recorded result and does not take effect again — on any member, after any
  leader change, crash or restart. The body of the repeated request is not checked (the grader's
  clients never send a different body for a Seq, FAQ 4).
- A session write whose Seq is not higher than the highest Seq executed for its ClientId and whose
  result is no longer retained is answered with SESSION_EXPIRED and has no effect.
  This includes a Seq that was never executed but is lower than the highest executed one; a client
  does not run two session writes of the same ClientId at the same time.
- A session write of a ClientId that the server has forgotten is a new write.
- GET, SCAN, STATS and PING carry no session; they are retried freely (Section 5).

### 1.10 Members, leaders and redirects
<a id="members"></a>

Each shard is served by its **members** (the voting replicas listed in the shard table, changed
through the admin API); a data node that is not a member of any shard is a **spare**. At most one
member of a shard at a time can commit writes as the **leader**; the cluster status is each node's own
view (REQ-F1-OBS-004). Every node, spares included, accepts KVP connections and completes HELLO.

- A node answers each GET, PUT, DELETE and SCAN either as Section 1 specifies or with **NOT_LEADER** or
  **WRONG_SHARD**. Both are definite: the operation had no effect. The data endpoint of a node that is
  not a member of the key's shard answers WRONG_SHARD (Section 12), so a spare's data endpoint always
  does. Whether a member that is not the leader forwards a request to the leader or answers NOT_LEADER
  is a design choice for the members; the results are the same either way. A write sent to the data
  endpoint of the shard's leader is executed there, without a redirect.
- A NOT_LEADER response carries **LeaderHint**: the KVP address of the shard's leader exactly as the
  endpoints file lists it (`host:port`, from `services.data`). It is never empty. A
  member that currently knows no leader names the last leader published in the shard table, or answers
  UNAVAILABLE instead. Clients resend the request to the hinted address.
- The whole service is one linearizable key-value store (REQ-F1-REP-001): whichever node answers, an
  operation takes effect at one instant between the request's arrival and its response, consistently
  with every other operation on every node.
- A node that accepted a request but cannot finish it within its own deadline, for example because it
  lost contact with a majority, answers TIMEOUT (indefinite).

## 2. Transport and framing
<a id="framing"></a>

KVP runs over TCP. Each direction of a connection is a sequence of frames:

```abnf
frame        = length header body
length       = 4OCTET   ; uint32, big-endian; see "Length semantics" below
header       = magic version opcode flags request-id   ; 14 bytes
magic        = 2OCTET   ; uint16 = 0x4B56 in this variant
version      = OCTET    ; uint8, protocol version
opcode       = OCTET    ; uint8: requests use 0x01-0x7F; a response uses (request opcode) | 0x80
flags        = 2OCTET   ; uint16, per-opcode bits (Section 4); 0 in responses
request-id   = 8OCTET   ; uint64 chosen by the client, echoed in the response
body         = *OCTET   ; per message (Section 4); a response body starts with status
status       = 2OCTET   ; uint16
```

- **Byte order**: every integer is big-endian (network byte order).
- **Length semantics**: in this variant the Length field counts the Header and the Body but **not** its own 4 bytes. A
  frame whose Header and Body total 14 bytes has Length 14 (`00 00 00 0e`).
- **Maximum frame size**: Header + Body ≤ 2097152 bytes (2 MiB), that is,
  Length ≤ 2097152. Larger request frames are answered with FRAME_TOO_LARGE (Section 3).
  The server never sends a larger frame.
- **Field encodings** inside bodies:
  - `uint8`, `uint16`, `uint32`, `uint64`: fixed width, big-endian;
  - `bytes`: a `uint32` byte count followed by that many bytes;
  - `array`: a `uint32` element count followed by the elements, each encoded field by field.
- A body is exactly the concatenation of its fields; there is no padding and nothing after the last
  field.

## 3. Connection lifecycle
<a id="connection-lifecycle"></a>

### 3.1 HELLO and version negotiation
<a id="hello"></a>

1. The first frame a client sends on a connection MUST be HELLO. The header Version of the HELLO
   frame carries the client's MaxVersion; the server accepts any value there.
2. If [MinVersion, MaxVersion] includes 1, the server answers OK with Version 1, MaxFrameBytes
   2097152, its ServerName, and the granted Capabilities (3.2). The response
   header's Version is 1.
3. If the range does not include 1 (including an empty range, MinVersion > MaxVersion), the server
   answers UNSUPPORTED and closes the connection.
4. If HELLO is answered with any status other than OK (for example BAD_REQUEST for a malformed HELLO
   body), the server closes the connection after sending that response.
5. After HELLO, every frame in both directions carries header Version 1.

### 3.2 Capabilities
<a id="capabilities"></a>

HELLO carries a bit set of requested capabilities. The server grants the requested bits that it
implements, and no others; bits not defined in Section 7 are never granted. In this task the server
implements every capability of Section 7.

A request that sets a flag tied to a capability that was not granted on this connection, or that
uses an operation requiring such a capability, is answered with UNSUPPORTED and has no effect.

### 3.3 Pipelining and ordering
<a id="pipelining"></a>

- A client MAY send further requests without waiting for responses. The server accepts at least
  128 requests in flight on one connection.
- Every request receives exactly one response, carrying the request's RequestId. Responses MAY be
  sent in any order; clients match them by RequestId. Clients do not reuse a RequestId while it is
  in flight.
- Operations are linearizable (REQ-F1-SEM-001): each one takes effect at some instant between the
  moment its request is received and the moment its response is sent. Pipelining does not weaken
  this, and requests on one connection get no ordering guarantee beyond it.
- **Backpressure.** While a connection's unprocessed request bytes plus unwritten response bytes
  exceed 16 MiB, the server MUST stop reading from it (REQ-F1-RES-003); it can check the backlog only
  between reads, so the backlog may pass 16 MiB by at most one frame. A server MAY stop reading
  earlier. A request that the server has read but not answered counts with the size of its response, also
  while it waits for its turn. The server must not close the connection or answer with an error because of the
  backlog; it resumes reading once the backlog drains.

### 3.4 When the server closes a connection

| Condition | Server response | Then |
|---|---|---|
| First frame is not HELLO | BAD_REQUEST | close |
| First frame is a HELLO with no common version | UNSUPPORTED | close |
| HELLO answered with any other non-OK status | that status | close |
| Length leaves fewer than 14 bytes for the header | none required | close |
| Magic is not 0x4B56 | MAY send BAD_REQUEST | close |
| Header + Body exceeds 2097152 bytes | FRAME_TOO_LARGE, with the request's RequestId and Opcode \| 0x80, sent after reading the 14-byte header | close without reading the body |
| The server is shutting down (SIGTERM) | exactly one response to every request that had fully arrived on an established connection before the signal | close |

In every other case, including all other errors, the connection stays open.

## 4. Message catalog
<a id="messages"></a>

Opcodes are those of this variant. `kvp.json` is the normative form of this section. A field marked
"if FLAG" is present in the body if and only if that flag bit is set in the request header.

### HELLO — request opcode `0x01`, response opcode `0x81`

Must be the first frame on a connection. Negotiates the protocol version and capabilities.

Request flags: none; any set bit is undefined (BAD_REQUEST).

| Request field | Type | Notes |
|---|---|---|
| MinVersion | uint8 |  |
| MaxVersion | uint8 |  |
| Capabilities | uint64 | Bit set of requested capabilities. |
| ClientName | bytes | at most 64 bytes.  |

| OK response field (after Status) | Type | Notes |
|---|---|---|
| Version | uint8 | Negotiated version (always 1 in this version of the card). |
| Capabilities | uint64 | Requested ∩ implemented. |
| MaxFrameBytes | uint32 | 2097152. |
| ServerName | bytes |  |

### PING — request opcode `0x02`, response opcode `0x82`

Liveness check on an established connection.

Request flags: none; any set bit is undefined (BAD_REQUEST).

| Request field | Type | Notes |
|---|---|---|
| (empty body) | | |

| OK response field (after Status) | Type | Notes |
|---|---|---|
| (nothing) | | |

### GET — request opcode `0x10`, response opcode `0x90`

Read one key.

Request flags:

| Flag | Mask | Requires capability |
|---|---|---|
| ROUTE | `0x0008` | ROUTE |

Any other flag bit is undefined (BAD_REQUEST).

| Request field | Type | Notes |
|---|---|---|
| Key | bytes | at most 1024 bytes.  |
| RouteEpoch | uint64 | present if ROUTE. The cached table epoch (Section 12). |

| OK response field (after Status) | Type | Notes |
|---|---|---|
| Version | uint64 |  |
| Value | bytes |  |

### PUT — request opcode `0x11`, response opcode `0x91`

Create or replace one key, optionally with a condition, a TTL or both.

Request flags:

| Flag | Mask | Requires capability |
|---|---|---|
| CONDITIONAL | `0x0001` | CONDITIONAL |
| TTL | `0x0002` | TTL |
| SESSION | `0x0004` | SESSION |
| ROUTE | `0x0008` | ROUTE |

Any other flag bit is undefined (BAD_REQUEST).

| Request field | Type | Notes |
|---|---|---|
| Key | bytes | at most 1024 bytes.  |
| Value | bytes | at most 1048576 bytes.  |
| ExpectedVersion | uint64 | present if CONDITIONAL.  |
| TtlMs | uint64 | present if TTL. Milliseconds, ≥ 1. |
| ClientId | uint64 | present if SESSION. The client's session ID, ≠ 0 (Section 1.9). |
| Seq | uint64 | present if SESSION. ≥ 1; strictly increasing per ClientId (Section 1.9). |
| RouteEpoch | uint64 | present if ROUTE. The cached table epoch (Section 12). |

| OK response field (after Status) | Type | Notes |
|---|---|---|
| Version | uint64 | The key's version after this write. |

### DELETE — request opcode `0x12`, response opcode `0x92`

Delete one key, optionally conditional.

Request flags:

| Flag | Mask | Requires capability |
|---|---|---|
| CONDITIONAL | `0x0001` | CONDITIONAL |
| SESSION | `0x0004` | SESSION |
| ROUTE | `0x0008` | ROUTE |

Any other flag bit is undefined (BAD_REQUEST).

| Request field | Type | Notes |
|---|---|---|
| Key | bytes | at most 1024 bytes.  |
| ExpectedVersion | uint64 | present if CONDITIONAL.  |
| ClientId | uint64 | present if SESSION. The client's session ID, ≠ 0 (Section 1.9). |
| Seq | uint64 | present if SESSION. ≥ 1; strictly increasing per ClientId (Section 1.9). |
| RouteEpoch | uint64 | present if ROUTE. The cached table epoch (Section 12). |

| OK response field (after Status) | Type | Notes |
|---|---|---|
| Version | uint64 | The tombstone's version (previous version + 1). |

### SCAN — request opcode `0x13`, response opcode `0x93`

Range read in byte order, paginated with a stateless cursor. Requires capability SCAN.

Request flags:

| Flag | Mask | Requires capability |
|---|---|---|
| ROUTE | `0x0008` | ROUTE |

Any other flag bit is undefined (BAD_REQUEST).

| Request field | Type | Notes |
|---|---|---|
| Start | bytes | at most 1024 bytes. Inclusive lower bound; empty means the smallest key. |
| End | bytes | at most 1024 bytes. Exclusive upper bound; empty means unbounded. |
| Limit | uint32 | 1–1000 entries per page. |
| Cursor | bytes | at most 4096 bytes. Empty for the first page; otherwise the NextCursor of the previous page. |
| RouteEpoch | uint64 | present if ROUTE. The cached table epoch (Section 12). |

| OK response field (after Status) | Type | Notes |
|---|---|---|
| Entries | array of Key, Version, Value |  |
| NextCursor | bytes | Empty when the scan is complete. |

### STATS — request opcode `0x20`, response opcode `0xA0`

Server-wide counters.

Request flags: none; any set bit is undefined (BAD_REQUEST).

| Request field | Type | Notes |
|---|---|---|
| (empty body) | | |

| OK response field (after Status) | Type | Notes |
|---|---|---|
| LiveKeys | uint64 |  |
| UsedBytes | uint64 |  |
| CapacityBytes | uint64 |  |
| Connections | uint64 |  |

Every error response (Status other than OK) has the body `Status, Message (bytes, at most
1024 bytes)`. Message is for humans and is not part of the contract.
NOT_LEADER responses append one more field after Message: `LeaderHint (bytes, at most 255 bytes)`
(Section 1.10). WRONG_SHARD responses append `Epoch (uint64)` and `OwnerHint (bytes, at most 255
bytes)` (Section 12).

## 5. Error model
<a id="errors"></a>

| Status | Code | Definite | Retriable | Closes connection | Client recovery | Typical conditions |
|---|---|---|---|---|---|---|
| OK | 0 | yes | no | see 3.4 | - | The operation succeeded. |
| NOT_FOUND | 1 | yes | no | see 3.4 | - | GET or DELETE of a key that is not live. |
| VERSION_MISMATCH | 2 | yes | no | see 3.4 | Re-read the key, then decide. | ExpectedVersion does not equal the key's match version. |
| BAD_REQUEST | 3 | yes | no | see 3.4 | Fix the request. | Malformed body, invalid field value, undefined flag bit, wrong header Version, repeated HELLO. Closes the connection only when it answers the first frame of a connection, a frame that is not HELLO or a malformed HELLO (see Connection lifecycle). |
| FRAME_TOO_LARGE | 4 | yes | no | always | Fix the request. | Header + Body of the request exceeds 2 MiB. |
| KEY_TOO_LARGE | 5 | yes | no | see 3.4 | Fix the request. | Key longer than 1024 bytes. |
| VALUE_TOO_LARGE | 6 | yes | no | see 3.4 | Fix the request. | Value longer than 1 MiB. |
| UNSUPPORTED | 7 | yes | no | see 3.4 | The capability or operation is not available. | Unknown opcode; a flag or operation whose capability was not granted on this connection; a first HELLO with no common protocol version (this one closes the connection). |
| OVERLOADED | 8 | yes | yes | see 3.4 | Back off with jitter, then retry. | The server shed the request before executing it because its own queues reached their limits. The grader's functional tests run at a load far below the server's limits, so they never see it. |
| NO_SPACE | 9 | yes | no | see 3.4 | Retry only after space has been freed; back off. | The write would exceed the capacity budget (D2: memory accounting; D3: also the disk is full). |
| INTERNAL | 10 | **no (indefinite)** | no | see 3.4 | Surface to the caller. | Unexpected server-side failure. |
| UNAVAILABLE | 11 | **no (indefinite)** | see retry rule | see 3.4 | See the retry rule (Section 5). | The server cannot serve the request right now (for example, recovery has not finished). |
| NOT_LEADER | 12 | yes | yes | see 3.4 | Resend to the member at LeaderHint. | This member does not execute data operations of the shard at the moment because it is not the shard's leader. The operation had no effect. |
| TIMEOUT | 13 | **no (indefinite)** | see retry rule | see 3.4 | See the retry rule (Section 5). | The member could not complete the operation within its own deadline, for example because it lost contact with a majority. The operation may or may not take effect. |
| SESSION_EXPIRED | 14 | yes | no | see 3.4 | Surface to the caller. | A session write whose Seq is no longer retained for its ClientId (Section 1.9). It had no effect. |
| WRONG_SHARD | 15 | yes | yes | see 3.4 | Refresh the shard table from a control endpoint, then resend to the owner (Section 12). | The addressed data node is not a member of the key's shard, or RouteEpoch does not match the committed table epoch. The operation had no effect. |

- **Definite** means the operation certainly took effect (OK) or certainly did not (any other
  definite status). **Indefinite** means it may or may not have taken effect. A server never returns
  a definite error when it cannot be sure the operation had no effect.
- A connection that closes or times out while a request is in flight leaves that request's outcome
  indefinite.
- **Retry rule** (for clients, including the grader's): retry automatically only (1) after a definite
  status whose Retriable column is "yes", or (2) after TIMEOUT, UNAVAILABLE or a broken connection
  for a read-only operation (GET, SCAN, STATS, PING), or (3) after TIMEOUT, UNAVAILABLE or a broken
  connection for a session write, resending it with the same ClientId and Seq (1.9). INTERNAL is never
  retried automatically, although it is indefinite. Surface everything else to the caller.
- Clients treat an unknown status code like INTERNAL.

## 6. Validation order
<a id="validation-order"></a>

The server checks each request frame in this order and answers with the first failing check:

1. Length too small for the header → close (3.4).
2. Magic wrong → close (3.4).
3. Header + Body larger than 2097152 bytes → FRAME_TOO_LARGE, close (3.4).
4. First frame on the connection is not HELLO → BAD_REQUEST, close (3.4).
5. Opcode has the 0x80 bit set → BAD_REQUEST.
6. Opcode not defined in this card → UNSUPPORTED.
7. Header Version differs from the negotiated version (not checked for HELLO) → BAD_REQUEST.
8. A flag bit not defined for the opcode → BAD_REQUEST.
9. A flag or an operation whose capability was not granted (3.2) → UNSUPPORTED.
10. The body does not decode exactly (see "Malformed requests") → BAD_REQUEST.
11. Field values: Key longer than 1024 bytes → KEY_TOO_LARGE; Value longer than
    1048576 bytes → VALUE_TOO_LARGE; any other invalid value (see below) →
    BAD_REQUEST.
12. Execution (Section 1).

<a id="malformed-requests"></a>**Malformed requests** (answered with BAD_REQUEST, connection stays
open unless 3.4 says otherwise):

- the body ends before all fields are decoded, a `bytes` or `array` length points past the end of the
  frame, or bytes remain after the last field;
- an undefined flag bit is set (step 8);
- the header Version is not the negotiated version (step 7), or the opcode has the 0x80 bit set
  (step 5);
- a second HELLO on a connection that already completed HELLO, whatever its version range or
  capabilities;
- an empty Key;
- TtlMs = 0 with the TTL flag set;
- SCAN Limit outside 1–1000, a Start or End longer than
  1024 bytes, or a Cursor that the server cannot decode or that is longer than
  4096 bytes;
- a HELLO ClientName longer than 64 bytes (as the first frame this closes the
  connection, 3.1);
- the SESSION flag with ClientId 0 or Seq 0.

## 7. Versioning and negotiation
<a id="versioning"></a>

| Protocol version | Changes | Supported by servers of this task |
|---|---|---|
| 1 | This card. | yes |

Capability bits (bit n means `1 << n` in the Capabilities field):

| Capability | Bit | Meaning |
|---|---|---|
| TTL | 0 | PUT may carry TtlMs |
| CONDITIONAL | 1 | PUT and DELETE may carry ExpectedVersion |
| SCAN | 2 | the SCAN operation |
| SESSION | 3 | PUT and DELETE may carry ClientId and Seq (exactly-once retries, Section 1.9) |
| ROUTE | 4 | GET, PUT, DELETE and SCAN may carry RouteEpoch (Section 12) |

Bits 5–63 are reserved and are never granted.

## 8. Compatibility rules

- Fields are never reordered or removed; new fields are appended and gated by a new flag or a new
  protocol version.
- Opcodes, status codes, flag bits and capability bits are never reused for a different meaning.
- Within a protocol version, a server never sends a status code that is not in its card; clients
  still treat unknown codes like INTERNAL (Section 5).

## 9. Conformance levels

Every message, flag and capability in this card is REQUIRED for this task. There are no optional
categories.

## 10. Reserved

- Ports that the server must not bind on any node: 7070, 7071, 9464.
- Environment variables set by the node agent, which must not be overridden:
  IDD_NODE, IDD_NODES_API, IDD_NODE_TOKEN, IDD_DATA_DIR, IDD_APP_DIR, IDD_TMP_DIR, OTEL_EXPORTER_OTLP_ENDPOINT.

## 11. Byte-level examples
<a id="examples"></a>

These examples are exact for this variant, and the public tests use the same bytes. Offsets are
hexadecimal.

**1. HELLO request: versions 1–1, capabilities TTL|CONDITIONAL|SCAN|SESSION, ClientName "demo", RequestId 1**

```
0000  00 00 00 20 4b 56 01 01 00 00 00 00 00 00 00 00
0010  00 01 01 01 00 00 00 00 00 00 00 0f 00 00 00 04
0020  64 65 6d 6f
```

Length, then Magic, Version 1, Opcode HELLO, Flags 0, RequestId 1; body MinVersion, MaxVersion, Capabilities (uint64), ClientName (uint32 length + bytes).

**2. HELLO response: OK, Version 1, all four requested capabilities granted, ServerName "kv-1"**

```
0000  00 00 00 25 4b 56 01 81 00 00 00 00 00 00 00 00
0010  00 01 00 00 01 00 00 00 00 00 00 00 0f 00 20 00
0020  00 00 00 00 04 6b 76 2d 31
```

Response Opcode = HELLO | 0x80; body starts with Status OK (0).

**3. PUT user:42 = "hello", CONDITIONAL with ExpectedVersion 3, TTL 60000 ms, RequestId 7**

```
0000  00 00 00 32 4b 56 01 11 00 03 00 00 00 00 00 00
0010  00 07 00 00 00 07 75 73 65 72 3a 34 32 00 00 00
0020  05 68 65 6c 6c 6f 00 00 00 00 00 00 00 03 00 00
0030  00 00 00 00 ea 60
```

Flags = CONDITIONAL | TTL; ExpectedVersion and TtlMs are present because their flags are set, in the order of the message catalog.

**4. PUT response: OK, Version 4**

```
0000  00 00 00 18 4b 56 01 91 00 00 00 00 00 00 00 00
0010  00 07 00 00 00 00 00 00 00 00 00 04
```

Status, then Version (uint64).

**5. Unconditional PUT cfg = "" (empty value), RequestId 8**

```
0000  00 00 00 19 4b 56 01 11 00 00 00 00 00 00 00 00
0010  00 08 00 00 00 03 63 66 67 00 00 00 00
```

Flags 0, so the body is only Key and Value; an empty value is a 0 length.

**6. GET response: NOT_FOUND with Message "no such key", RequestId 9**

```
0000  00 00 00 1f 4b 56 01 90 00 00 00 00 00 00 00 00
0010  00 09 00 01 00 00 00 0b 6e 6f 20 73 75 63 68 20
0020  6b 65 79
```

Error responses carry Status and Message; the Message text is not part of the contract.

**7. SCAN from "a" to the end, Limit 2, first page, RequestId 10**

```
0000  00 00 00 1f 4b 56 01 13 00 00 00 00 00 00 00 00
0010  00 0a 00 00 00 01 61 00 00 00 00 00 00 00 02 00
0020  00 00 00
```

End and Cursor are empty byte strings (length 0).

**8. SCAN response: two entries and a NextCursor (an opaque value chosen by this example server)**

```
0000  00 00 00 42 4b 56 01 93 00 00 00 00 00 00 00 00
0010  00 0a 00 00 00 00 00 02 00 00 00 02 61 31 00 00
0020  00 00 00 00 00 01 00 00 00 01 78 00 00 00 02 61
0030  32 00 00 00 00 00 00 00 05 00 00 00 02 79 7a 00
0040  00 00 03 01 61 32
```

Entries is a uint32 count followed by each entry's Key, Version and Value.

**9. Request with the undefined Opcode 0x7F (RequestId 11) and its response**

```
0000  00 00 00 0e 4b 56 01 7f 00 00 00 00 00 00 00 00
0010  00 0b 00 00 00 14 4b 56 01 ff 00 00 00 00 00 00
0020  00 00 00 0b 00 07 00 00 00 00
```

The first frame is the request; the second is the UNSUPPORTED response with an empty Message. The connection stays open.


## 12. D5 sharding extension (normative)

The D2–D4 semantics above apply per shard. This section extends their tables;
`kvp.json` includes the complete D5 wire layout. ROUTE is capability bit 4.
GET, PUT, DELETE and SCAN accept flag 0x0008 only when ROUTE was negotiated.
If set, one uint64 `RouteEpoch` appears **after all original request fields**,
including optional session fields. Other opcodes reject this flag. HELLO grants
all requested bits in 0x1f; unknown requested capability bits are ignored.
A client without ROUTE remains supported. No participant must infer epoch from
RequestId. UInt64 is unsigned throughout, even where SDK prose says int64.

WRONG_SHARD status 15 has body `Status:u16, Message:bytes, Epoch:u64,
OwnerHint:bytes` in that exact order. It is definite and retryable and keeps the
connection open. OwnerHint is an ASCII `host:port` from `services.data` or
`services.kv`, no more than 255 bytes. Epoch is the committed table epoch, never
lower than the request's stale epoch. NOT_LEADER still has only Message and
LeaderHint after Status. No other error may carry these extra fields.

A route is stale when RouteEpoch is lower than the committed table epoch at the
request's linearization point, or the addressed data node does not own the key.
The data endpoint (`services.data`) of a node that is not a voter of the shard
owning the key must return WRONG_SHARD: it neither executes nor forwards the
request, whether or not RouteEpoch is set. This includes a former voter once the
move that replaced it is done. In every other stale case, and at a routing
endpoint (`services.kv`), a server may forward safely or return WRONG_SHARD; it
must not execute and then return that definite error. A future epoch gets
WRONG_SHARD with the actual current epoch (this explicit future-epoch case is
exempt from monotonic hint).
A direct member of the correct shard may return NOT_LEADER with that shard's
leader hint. Following hints from any published endpoint reaches the executing
node within 4 attempts in total once the shard has a leader.

SCAN also works through data endpoints. For SCAN, the owning shard is the one
containing Start. A data endpoint of one of its voters either serves the page,
also where the scan continues in other shards, or returns NOT_LEADER or
WRONG_SHARD with a hint to an endpoint that can serve it, so that a client that
follows hints and cursors completes a scan across shard boundaries.
`services.kv` routers accept every key and every whole-keyspace SCAN;
all routers implement SCAN aggregation, including after stale-epoch refresh.
Routing/leader checks precede state-machine condition/capacity checks, but follow
all wire validation. Unknown response status is a client protocol error.

Ranges partition unsigned byte strings: inclusive start (empty is -infinity),
exclusive end (`null` in admin JSON is +infinity). Empty key is still invalid.
Every SCAN cursor must encode enough position to resume against a new table;
it must not require a particular shard ID, connection, process, or leader.
A global scan is weakly consistent as in SEM-009, not a cross-key transaction.

Sessions are a logical deployment-wide client sequence namespace. Clients issue
one logical write at a time per ClientId, monotonically increasing Seq; the
same tuple always carries the same key/op/body. A repeated tuple is looked up
before conditions. No lower shard watermark may reject a previously unseen
sequence merely because another shard processed a higher sequence. Retain the
latest 1024 results per client (or more) and active-client metadata for 600000 ms;
copy relevant outcomes and watermarks during split, snapshot and migration.

STATS, local admin stats and local kv_keys/kv_bytes report resident data of the
addressed node, counting each locally stored logical shard once. Router-only
processes report zero keys/bytes and aggregate local connections. Capacity is
per data node across its hosted shards. Tombstone key bytes count; expired value
bytes are reclaimed within 1000 ms. Inherited capacity/backpressure/RSS rules
apply to the sum of processes on each node. Shard movement can reserve temporary
copy bytes outside logical capacity but within the OS memory/disk bounds.
