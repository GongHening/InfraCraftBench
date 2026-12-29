<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: chunk server HTTP API (`tidechunk`)

Each chunk node has two listeners, on the ports of its inventory URLs: `url` (foreground) and
`peer_url` (background). Conventions (JSON, `u64` strings, error body, CRC hex) follow
`meta-api.md` §1. Request bodies are bounded to 4,194,304 bytes of chunk data plus headers.

## 1. Traffic classification (**1.5**)

* **Background** bytes are every byte moved between chunk nodes for migration (data copies and
  parity), repair, rollback rehydration, scrub repair, rebalancing or re-placement. Background
  transfers MUST run over TCP connections whose server side is a `peer_url` listener.
* A fragment stored on a node other than the one that computed it is transferred by a `PUT` or `POST`
  from that chunk node to the holder's `peer_url`. The request body is exactly the fragment payload,
  or the request path ends in `/fragments/{object_id}/{stripe}/{frag_index}`. The holder answers 2xx
  only after the fragment is durable. Everything else about the request is implementation-defined.
* **Foreground** bytes are client uploads and reads, the replication fan-out of a client PUT
  (§2.1), source fetches made by `/v1/reconstruct` for a client read (§2.4), small control requests
  from metadata, and heartbeats. They use `url`.
* The evaluator counts the HTTP request and response body bytes exchanged with each node's `peer_url`
  port, per node and per rack uplink. Background traffic sent to `url` ports is misclassified and
  violates REQ-S5-BW-001.

Tidewater 1.4 binds only `url`; `peer_url` is present in 1.4 inventories but unused.

## 2. Foreground endpoints

### 2.1 Upload a replica — `PUT /v1/chunks/{object_id}/{index}`

Headers: `x-tide-crc32c` (chunk CRC32C, required), `x-tide-object-size` (`u64`, required),
`x-tide-replicas` (comma-separated node ids; the receiving node first; it stores locally and forwards
to the others with `x-tide-forwarded: 1`), `x-tide-upload-id` (`u64`). Body: the chunk bytes.

* `201 {"stored": [NODE...]}` only after every listed replica is durable (`container-format.md` §1).
* `200 {"stored": [...]}` when an identical valid replica already exists (idempotent retry).
* `400 CRC_MISMATCH`, `400 INVALID_ARGUMENT`, `409 EXISTS_DIFFERENT` (definite errors).
* `502 REPLICATION_FAILED {"stored": [...]}` with `definite: false`, `retryable: true`.

### 2.2 Read a replica — `GET /v1/chunks/{object_id}/{index}?offset=O&length=N`

`offset`/`length` are optional `u64` query parameters (default: whole chunk). The reply is the raw
bytes with headers `x-tide-crc32c` (CRC32C of exactly the returned bytes) and `x-tide-payload-length`.
Block CRCs covering the returned range are verified before replying.

* `410 STALE_LAYOUT` (retryable, definite) — no valid replica of that chunk on this node (never
  stored, reclaimed or quarantined). **1.5:** 1.4 replied `404 NOT_FOUND` here.
* `416 INVALID_RANGE`; `500 CORRUPT` (block CRC failure; the container is quarantined or scheduled
  for repair and the reply carries no payload).

### 2.3 Read a fragment — `GET /v1/fragments/{object_id}/{stripe}/{frag_index}?generation=G&offset=O&length=N`

Same semantics for fragment payloads. `generation` is required (**1.5**); a container of another
generation is never served, and the reply is then `410 STALE_LAYOUT`. Data fragments hold exactly the
chunk bytes, so a direct read of data position `j` returns bytes of chunk `6*stripe + j`.

### 2.4 Degraded read — `POST /v1/reconstruct` (**1.5**)

Any chunk node may coordinate. Request:

```json
{"object_id": "9223372036854775931", "stripe": 0, "generation": 3, "frag_index": 2,
 "offset": "0", "length": "65536", "chunk_crc32c": "1a2b3c4d", "object_size": "29360128",
 "data_count": 6, "parity_length": "4194304", "data_lengths": ["4194304", "..."],
 "sources": [{"frag_index": 0, "node": "c02", "url": "http://10.20.1.12:7500"}]}
```

`frag_index` is the wanted data position (`< data_count`); `sources` lists every stored fragment of
the stripe from the object view, including the wanted one. The coordinator fetches sources with §2.3
(foreground), verifies each source reply's `x-tide-crc32c`, uses only containers of `generation`,
reconstructs the complete wanted data fragment (`rs-codec.md`), and verifies it against
`chunk_crc32c` **before returning any byte**. When a combination of six known fragments fails
verification it tries other combinations; when none verifies it replies `503 DATA_UNAVAILABLE`
(`retryable: true`, `definite: true`). The success reply carries the requested range with
`x-tide-crc32c` over the returned bytes. Range semantics follow `meta-api.md` §3.

## 3. Mutations ordered by metadata and epoch fencing (**1.5**)

Every request that creates, replaces or deletes a container on behalf of metadata — everything except
the client upload of §2.1 and its fan-out — carries `x-tide-meta-epoch: u64`, the sender's metadata
epoch (`meta-replication.md` §2). A chunk server keeps `max_epoch`, the highest epoch it has seen in
any such request or heartbeat reply, persisted durably before it acts on a higher value.

* epoch `< max_epoch` → `409 STALE_EPOCH` (definite) and no effect;
* epoch `>= max_epoch` → proceed (after persisting a new maximum);
* missing header on these endpoints → `400 INVALID_ARGUMENT`.

Normative mutation endpoints (others, such as repair or rehydrate commands, are
implementation-defined but obey the same rule):

* `POST /internal/v1/encode` on a chunk node's `url` starts the encoding of one stripe. The metadata
  primary sends it for every stripe of an ENCODING attempt, to a chunk node that coordinates the
  stripe, with `x-tide-meta-epoch`. Before it is sent, the object is `ENCODING` in replicated
  metadata and the attempt's generation and fragment locations are visible as `pending_stripes`
  (`meta-api.md` §6.3). No fragment of the stripe is written before the coordinator receives the
  request, and the coordinator answers 2xx only after every stored fragment is durable. The request
  can spend up to 8 s in the network before it arrives. The JSON body is implementation-defined.
* `DELETE /v1/chunks/{object_id}/{index}` on the node's `url` requires both `x-tide-meta-epoch`
  and `x-tide-replica-cycle`. The latter is a canonical unsigned decimal u32, including `0` for the
  original replica, without sign or leading zeros. The primary sends this request to each retired
  location. A retry, including one on a fresh connection, names the original cycle. No extra
  implementation-specific header or control session is required to apply the precondition.
  Apply epoch fencing **first**. Missing or malformed cycle → `400 INVALID_ARGUMENT`. With a valid
  cycle, absence → `204`. Check the existing replica's durable cycle and unlink as one atomic
  operation with respect to local publication. Exact match → `204` after removal. Any mismatch
  (older or newer) → `409 STALE_REPLICA` with `retryable:false`, `definite:true` and **no** change
  to the file, its availability or layout. A header whose integrity cannot be verified does not
  authorize deletion. Never look up a newer cycle to retry the old intent. Repair preserves the
  current cycle. Upload retries must not reset a later cycle. See `container-format.md` §5.
* `DELETE /v1/fragments/{object_id}/{stripe}/{frag_index}?generation=G` → `204`.
* `GET /internal/v1/epoch` → `{"node": STR, "max_epoch": u64}` (read-only inspection).

## 4. Health and metrics

`GET /healthz` → `{"ready": true, "node": STR}` once both listeners accept requests.
`GET /metrics` on `url` follows `metrics.md`.

## 5. Background bandwidth

Per node, background ingress plus egress must stay at or below `node_bg_bytes_per_s` in every
sliding one-second window; per rack, background bytes crossing the rack uplink in each direction must
stay at or below `rack_uplink_bg_bytes_per_s`. Retries and failed transfers count. The budgets are
cluster-wide properties: no chunk server can meet the uplink budget using only local knowledge.
