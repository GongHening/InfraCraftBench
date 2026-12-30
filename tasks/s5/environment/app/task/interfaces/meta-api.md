<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: metadata service HTTP API (`tidemeta`, API v1 as amended for 1.5)

`tidemeta` listens on the metadata node's inventory `url` (on the port of that URL).
Sections 2–4 are the existing 1.4 client contract (amendments are marked **1.5**). Sections 5–8 are
new or completed in 1.5. Everything here is normative unless marked informative.

## 1. Conventions

* HTTP/1.1, JSON UTF-8 bodies. Unknown request fields are rejected with `INVALID_ARGUMENT`.
* Fields typed `u64` are JSON strings of decimal digits without sign or leading zeros (`"0"` is
  allowed) and may use the full range `0 .. 18446744073709551615`. Fields typed `u32` are JSON
  numbers. **1.5:** servers emit every `u64` as a string. Tidewater 1.4 emitted `size` as a JSON
  number; clients MUST accept either form for `size` and MUST NOT lose precision.
* Keys are 1..1024 bytes of valid UTF-8 without NUL. Keys are compared byte-wise; no Unicode
  normalization is applied anywhere. In a URL path the key is percent-encoded: every byte outside the
  unreserved set `A-Z a-z 0-9 - . _ ~` is written as `%XX` with uppercase hex. `+` in a path is a
  literal plus, never a space. Servers decode `%XX` escapes before comparing keys.
* Object identifiers (`object_id`, `u64`) are allocated by the primary and never reused.
* Every error response has an HTTP status and the body
  `{"code": STR, "message": STR, "retryable": BOOL, "definite": BOOL}` plus code-specific fields.
  `definite: true` proves that the request had no effect and will not have one later.

| code | HTTP | retryable | definite | meaning |
|---|---|---|---|---|
| INVALID_ARGUMENT | 400 | false | true | malformed request |
| NOT_FOUND | 404 | false | true | key has no live object; body adds `version` (tombstone version, or `"0"` if never written) |
| OBJECT_GONE | 404 | false | true | object id unknown or already reclaimed |
| UPLOAD_NOT_FOUND | 404 | false | true | unknown or expired upload (§2) |
| TOKEN_CONFLICT | 409 | false | true | upload token reused with different key or size |
| UPLOAD_INCOMPLETE | 409 | false | true | commit lists missing or mismatched chunks |
| NOT_BENEFICIAL | 409 | false | true | migration would not reduce the footprint (§5.3) |
| INVALID_STATE | 409 | false | true | operation not allowed in the object's state |
| MIGRATION_PAUSED | 409 | false | true | migration setting is `paused` |
| MIGRATION_BLOCKED | 409 | false | true | setting is `running` but `blocked_reason` is non-null (§6.2) |
| TOO_LARGE | 413 | false | true | size above 1,099,511,627,776 bytes |
| NOT_PRIMARY | 503 | true | true | this member is not the primary; header `x-tide-primary` carries the primary URL when known |
| UNAVAILABLE | 503 | true | false or true | temporarily unable; `definite:false` when a mutation may have been applied or may still be |

## 2. Upload and commit (client contract)

1. `POST /v1/uploads` with `{"key": STR, "size": u64, "upload_token": STR}`. `upload_token` is
   16–64 characters from `[A-Za-z0-9_-]`, chosen by the client per logical PUT. The reply is
   `{"upload_id": u64, "object_id": u64, "key": STR, "size": u64, "chunk_size": "4194304",
   "committed": BOOL, "chunks": [CHUNKPLAN...]}` where
   `CHUNKPLAN = {"index": u32, "length": u64, "replicas": [NODEREF, NODEREF, NODEREF]}` and
   `NODEREF = {"node": STR, "url": STR}`. Repeating the request with the same token, key and size
   returns the same upload (and, once committed, `committed: true` plus `version`). The same token with
   a different key or size is `TOKEN_CONFLICT`. Replica placement follows §5.2.
2. The client uploads each chunk to `replicas[0].url` (`chunk-api.md` §2), which fans out to the
   other replicas and replies 201 only when all replicas are durable.
3. `POST /v1/uploads/{upload_id}/commit` with `{"chunks": [{"index": u32, "crc32c": HEX8}, ...]}`
   listing every chunk in order. Reply `{"key": STR, "object_id": u64, "version": u64, "size": u64}`.
   The commit makes the object the key's current object; the previously current object of the key,
   if any, stops being live. A retried commit of an already committed upload returns the original
   reply and never creates another version. A zero-byte object has no chunks and an empty list.
4. **1.5:** An upload stays open for `upload_expiry_s` after `POST /v1/uploads` was accepted. During
   that time the commit of a completely stored upload succeeds, and none of its chunks is deleted.
   Later the service ends an upload that is still uncommitted. Until it does, a commit succeeds as
   before and yields an object with all of its chunks. From then on every commit of that upload replies
   `UPLOAD_NOT_FOUND`, also after a failover. The chunks become garbage (§5.5), and the next
   `POST /v1/uploads` with the same token starts a new upload. A successful commit keeps its result:
   repeating it returns the original reply at any age.

`version` is per key, strictly increasing, assigned by commits and deletes, never reused.

## 3. Reading

* `GET /v1/keys/{key}` returns the **object view** of the key's current object or `NOT_FOUND`.
  Each successful call counts as one *read access* of that object (§5.3, §5.4).
* `GET /v1/objects/{object_id}/layout` returns the object view of any object that is still readable
  (live, or not yet reclaimed after deletion/supersession). It is **not** a read access. Clients use it
  to refresh a layout during a read without re-resolving the key. Unknown or reclaimed: `OBJECT_GONE`.

Object view:

```json
{"key": "datasets/a b+c", "version": "17", "object_id": "9223372036854775931", "size": "29360128",
 "chunk_size": "4194304", "live": true, "state": "EC_DURABLE", "layout_epoch": "12",
 "codec": "rs-6-3-cauchy-11d",
 "chunks": [{"index": 0, "length": "4194304", "crc32c": "1a2b3c4d",
             "replicas": [{"node": "c03", "url": "http://10.20.1.13:7500"}]}],
 "stripes": [{"index": 0, "generation": 3, "data_count": 6, "parity_length": "4194304",
              "fragments": [{"frag_index": 0, "node": "c02", "url": "http://10.20.1.12:7500",
                             "peer_url": "http://10.20.1.12:7501"}]}]}
```

* `chunks` lists every chunk with its length and `chunk_crc32c`. `replicas` lists replica locations
  that readers may use. `stripes` lists the committed generation of every stripe and its **stored**
  fragments only (virtual data positions are omitted); `codec` is `null` while `stripes` is empty.
* State rules for readers: `REPLICATED` and `ENCODING` — replicas present, `stripes` empty (candidate
  generations are never exposed to readers); `EC_DURABLE` — both present; `REPLICAS_RECLAIMED` —
  every `replicas` list empty, `stripes` present; `REHYDRATING` — `stripes` present and `replicas`
  lists only new replicas that are already durable.
* `layout_epoch` (`u64`) strictly increases whenever anything in the object's view changes.
* Range semantics (shared by SDKs): reading `length` bytes at `offset` of an object of size `S`:
  `length = 0` and `offset <= S` returns no bytes; `offset >= S` with `length > 0` is
  `INVALID_RANGE`; `offset + length > S` returns the `S - offset` available bytes.

## 4. Deleting

`DELETE /v1/keys/{key}` with optional header `x-tide-request-token: STR` (same alphabet as upload
tokens) writes a tombstone and replies `{"key": STR, "version": u64}`. Deleting a missing or deleted
key also writes a new tombstone version. Retrying with the same request token returns the original
reply. The deleted object stops being live.

## 5. Migration state machine (**1.5**, completes the 1.4 `ec-migrate` prototype)

### 5.1 States and transitions

| from | to | precondition (must be durable in metadata before the effect) |
|---|---|---|
| REPLICATED | ENCODING | eligible (§5.3) or operator-forced; candidate generation and fragment placement of every stripe recorded |
| ENCODING | EC_DURABLE | every stored fragment of every stripe of the candidate generation reported durable (`container-format.md` §1) and verified by its chunk server |
| EC_DURABLE | REPLICAS_RECLAIMED | recorded before the first replica deletion is requested |
| ENCODING | REPLICATED | abort (stall, placement impossible, hot object, recovery decision); candidate fragments become garbage |
| EC_DURABLE | REPLICATED | cancel (hot object before reclaim); fragments become garbage |
| REPLICAS_RECLAIMED | REHYDRATING | rollback requested (operator or hot policy) |
| REHYDRATING | REPLICATED | three verified replicas on three racks durable (§5.2); then fragments become garbage |

No other transition is allowed. Deleting or superseding an object in any state makes it not live and
stops its state machine; its containers become garbage. State and every location change are
replicated to the in-sync standby (`meta-replication.md`) before any effect that depends on them.

**Generations.** Each time a stripe enters a new ENCODING attempt it receives a generation strictly
greater than every generation previously used for that stripe of that object. Exactly one committed
generation per stripe exists in `EC_DURABLE`, `REPLICAS_RECLAIMED` and `REHYDRATING`. Fragments of
any other generation are never used for reads, reconstruction, scrub repair or durability decisions.
`ENCODING` lasting longer than `encode_stall_s` must be aborted or completed.

**Replica cycles.** Track the cycle of the most recent completed rehydration (initially zero).
Record the retiring cycle with the locations when entering `REPLICAS_RECLAIMED`. The restore plan
uses the committed generation of stripe zero for every restored replica. Atomically adopt that cycle
on `REHYDRATING` → `REPLICATED`. The state must be recoverable from replicated metadata even after
the stripe list is cleared. Repairs, cancelled encodings and cleanup retries preserve their original
cycle. Any deletion, including garbage collection after supersession, must use the cycle of the
specific retiring placement (`chunk-api.md` §3). A new copy at the same location is distinct.

### 5.2 Placement

* Replicas of a chunk: three distinct chunk nodes in three distinct racks. Only while fewer than three
  racks have a reachable `up` node may a new PUT use three distinct nodes with at most two per rack.
* Stored fragments of a stripe: distinct chunk nodes, at most three per rack (with three racks every
  full stripe uses exactly three nodes per rack). A full rack loss therefore leaves at least six known
  fragments. New ENCODING is not started for a stripe that cannot be placed this way.
* The rules apply to every location created by PUT, migration, repair, rollback and scrub repair.
  Nodes in state `down` or `lost` are never chosen.

### 5.3 Eligibility (scheduler and forced requests)

An object is *eligible* at time τ when all hold: it is live; its state is `REPLICATED`; `size > 0`;
its EC footprint is strictly smaller than its replicated footprint (`rs-codec.md` §6); the setting is
`running` and not blocked (§6.2). The scheduler additionally requires *coldness*: no read access and no
commit of that object in `(τ - cold_after_s, τ]`, and not within `rollback_hold_s` after a rollback of
that object completed. Read accesses must be reflected in replicated metadata state within 10 s, so a
failover forgets at most the last 10 s of accesses. A forced request (`§6.3`) bypasses coldness only.

### 5.4 Hot objects

Every read access is counted per object. When an object in `ENCODING`, `EC_DURABLE` or
`REPLICAS_RECLAIMED` receives at least `hot_reads_per_60s` read accesses within any 60 s window:
`ENCODING` is aborted and `EC_DURABLE` cancelled. `REPLICAS_RECLAIMED` enters
`REHYDRATING` and reaches `REPLICATED`. Rolled-back objects stay ineligible
for `rollback_hold_s`.

### 5.5 Reclaim ordering

The configured intervals are scheduling parameters. The evaluator verifies the end state and
compares observed cleanup time with the reference.

| containers | configured interval |
|---|---|
| replicas of the retiring cycle, after the object enters `REPLICAS_RECLAIMED` | `reclaim_deadline_s` |
| fragments of an object that returned to `REPLICATED` (rollback or cancel) | `reclaim_deadline_s` |
| fragments of an aborted or otherwise uncommitted generation | `garbage_deadline_s` |
| all containers of a deleted or superseded object | `garbage_deadline_s` after the commit that ended its liveness |
| any other container that neither a layout nor an open upload accounts for | `garbage_deadline_s` after it appeared or its node returned |

The last row covers, for example, the chunks of an expired upload, a chunk that a late client retry
(`chunk-api.md` §2.1) stores after its object was migrated or deleted, the copies of an interrupted
repair or rollback, and whatever a node still holds of deleted, replaced or moved containers when it
comes back. No deletion may touch a container that a layout, a planned location or an open upload
needs, even if another replica cycle or generation of it is garbage.

## 6. Administration (primary only unless stated)

### 6.1 Cluster

`GET /admin/v1/cluster` (answered by every metadata member about itself and its view):

```json
{"cluster_id": "tw-eval", "self": "meta-b", "role": "primary", "meta_epoch": "7", "primary": "meta-b",
 "software_version": "1.5.0", "features": ["wal-v2", "ec-rs63-v1"],
 "members": [{"id": "meta-a", "role": "standby", "reachable": true, "software_version": "1.5.0",
              "features": ["wal-v2", "ec-rs63-v1"], "replication": "in_sync"}],
 "nodes": [{"id": "c01", "rack": "r1", "state": "up"}],
 "migration": {"state": "running", "blocked_reason": null}}
```

`role` is `primary`, `standby` or `candidate`; `replication` is `in_sync`, `lagging`, `out_of_sync`,
`incompatible` or `unknown`; node `state` is `up`, `down` (no heartbeat for 10 s) or `lost` (down for
`repair_delay_s`). `members` lists the other metadata members. On the primary, `reachable: true` with
`replication: "in_sync"` means that the member can take over at once without losing an acknowledged
change, and `out_of_sync` that it misses one (`meta-replication.md` §4).

### 6.2 Migration setting

* `GET /admin/v1/migration` → `{"state": "running"|"paused", "blocked_reason": null|STR,
  "objects": {STATE: u64...}, "logical_bytes": {STATE: u64...}, "migrated_logical_bytes_total": u64,
  "in_flight": u32}`. Counts cover live objects; `migrated_logical_bytes_total` is the cumulative
  logical size of objects that entered `REPLICAS_RECLAIMED`.
* `POST /admin/v1/migration` with `{"state": "running"|"paused"}` stores the **cluster setting** in
  replicated metadata and replies with the GET body. The initial setting of a new cluster is `paused`.
  Pausing takes effect within 10 s: no object enters `ENCODING` later than 10 s after the reply;
  in-flight objects may finish. The setting survives restarts and failover.
* Inventory per-node `features` entries are 1.4 deployment hints. They MUST NOT change the cluster
  setting, before or after a failover.
* `blocked_reason` is non-null while new ENCODING is impossible: `standby_incompatible`
  (`meta-replication.md` §3), `placement_unavailable` (§5.2), or another documented string.

### 6.3 Per-object operations

* `POST /admin/v1/objects/{object_id}/migrate` with `{"force_cold": true}` → 202 `{"object_id": u64,
  "state": STR}`. The object enters ENCODING, with its `pending_stripes` listed, within 5 s of the
  reply. Errors: `NOT_BENEFICIAL`, `INVALID_STATE` (not `REPLICATED` or not live), `MIGRATION_PAUSED`,
  `MIGRATION_BLOCKED`, `OBJECT_GONE`.
* `POST /admin/v1/objects/{object_id}/rollback` with `{}` → 202 `{"object_id": u64, "state": STR}`
  (`REHYDRATING` from `REPLICAS_RECLAIMED`; `REPLICATED` for a cancel from `EC_DURABLE`; aborts
  `ENCODING`). Rollback must reach `REPLICATED` with verified replicas on `up` nodes. This also holds
  when nodes fail that were already chosen for replicas, and when the primary fails in between, as long
  as every rack has an `up` node and every chunk can be read. Errors include `INVALID_STATE` for
  `REPLICATED`, `OBJECT_GONE`.
* `GET /admin/v1/objects/{object_id}/layout` → the object view plus `"pending_stripes"` (candidate
  generations of an `ENCODING` object, same shape as `stripes`), `"reads_60s": u32` and
  `"replica_cycle": u32` (§5.1, last completed cycle even while replicas are absent or being restored).
* `GET /admin/v1/layouts?after=OBJECT_ID&limit=N` (`N` 1..1000, default 500) → `{"objects": [ADMIN
  VIEW...], "next": u64|null}` in ascending numeric `object_id` order, covering every object that
  still has any container or any planned container (live or awaiting reclaim). `after` is exclusive.

## 7. Space accounting

`GET /admin/v1/space` → `{"unit": "bytes", "nodes": [{"id": STR, "replica_bytes": u64,
"fragment_bytes": u64, "pending_reclaim_bytes": u64, "garbage_bytes": u64, "quarantine_bytes": u64,
"physical_bytes": u64}], "totals": {same six fields, "logical_bytes": u64}}`. All values are payload
bytes (container headers and CRC tables excluded) except `quarantine_bytes`, which counts file bytes.

* `replica_bytes`: valid replica containers referenced by a live object's view (`chunks[].replicas`).
* `fragment_bytes`: valid fragment containers of a live object's committed generation, or of the
  candidate generation of a live `ENCODING` object.
* `pending_reclaim_bytes`: containers still present but due for deletion under §5.5.
* `garbage_bytes`: all other `.tdc` files under `tdc/` (invalid or unknown containers, chunks of
  uncommitted uploads).
* `physical_bytes` is the sum of the five categories; totals sum the nodes.
* `logical_bytes`: the sum of `size` over live objects, each counted exactly once in every state.
* At quiescence (30 s without client mutations, migration, repair, rollback or deletion activity)
  every per-node category equals the evaluator's own measurement of the node's files.

## 8. Health and metrics

`GET /healthz` → `{"ready": BOOL, "role": STR}` on every member. `GET /metrics` follows `metrics.md`.
Admin calls other than `GET /admin/v1/cluster` sent to a non-primary reply `NOT_PRIMARY`.
