<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Cross-region replication

## 1. Endpoint and credentials

Each region serves replication on its `replication` NodePort (`deploy.md` section 3) under `/replication/v1/`.
The peer reaches it only at the inventory `peer_base` address through the evaluator WAN proxy. The receiving
region accepts exactly one credential: the replication credential of the direction peer -> self
(`credentials.replication.east_to_west` is accepted only by west, `west_to_east` only by east). Tenant, operator,
health and witness credentials and the other direction's replication credential are refused (401 if unknown to
the receiver, 403 if known as another principal) without any state change. Replication credentials are refused by
every api, admin, geo and metrics endpoint of both regions with 401 or 403.

## 2. Required endpoints

| Method and path | Request | Success |
|---|---|---|
| `GET /replication/v1/hello` | replication credential | 200 `{"region","format_min":1,"format_max":F,"epoch"}` |
| `POST /replication/v1/batches` | headers `X-Geo-Format`, `X-Geo-Source-Region`, `X-Geo-Epoch`; body format chosen by you | 200 participant-defined |

Any other path under `/replication/v1/` is yours. A batch with an `X-Geo-Format` outside the receiver's
[format_min, format_max] is refused with 400 `{"error":{"code":"UNSUPPORTED_FORMAT",...}}`; a batch the receiver
cannot decode is refused with 400 `{"error":{"code":"BAD_BATCH",...}}`; both leave all state unchanged and do not
break the replication session.

## 3. What replicates

From the primary to the secondary: object versions and deletions (including model weights, corpus and checkpoint
members), commit groups, registry versions and aliases, job records and checkpoint group records. In both
directions: ledger (usage) events and quota state. Witness-derived epoch knowledge may travel in batches or
heartbeats. The evaluator data volumes are large: a release of `sim-3b` is about 768 MiB of weight files and the
corpus about 100 MiB, so bulk transfer and control records must share the WAN sensibly.

## 4. Ordering invariants

1. **Pointer after blob.** A version, an alias and a checkpoint group record is applied (made visible) in a region
   only after every object it references is durably readable there with the referenced SHA-256, and an alias only
   after the version it names. While a visible pointer references an object, the region keeps that object version.
2. **Consistent prefix.** Each region applies the primary's lineage as a prefix of its commit order, except that
   independent pointer records may wait for their blobs; a record must never become visible before a record
   committed earlier that it causally follows (for objects: earlier commit position, as observed by LIST).
3. **Atomic groups.** A commit group or multipart completion becomes visible in the secondary all at once.
4. **Exactly once.** Applying the same record twice has no additional effect; resuming after a partition neither
   loses nor duplicates records.
5. **Epoch gating.** A receiver ignores data records stamped with an epoch older than one whose lineage it has
   already accepted beyond that position; such records are conflicts (`dr-semantics.md` section 5).

## 5. Formats

- **Format 1**: every record carries its kind, tenant, key or identity, commit epoch, lineage position, content
  digest and, for pointers, the full list of referenced (namespace, key, version_id, sha256).
- **Format 2**: format 1 plus the W3C trace context of the originating client request (when present) and a
  digest of the referenced blob set of every pointer. Trace propagation through replication
  (`observability.md` section 4) is required only when the negotiated format is 2.

Each region learns the peer's `format_max` from `GET /replication/v1/hello` (on connect and every 30 s or on a
400 UNSUPPORTED_FORMAT) and sends with format min(own max, peer max). The negotiated format is reported in
`GET /geo/v1/status` as `replication.negotiated_format`. A region never sends a format the peer has not
announced.

## 6. Lag

The replication lag of target T from source S at an instant is the age, measured by S's monotonic clock, of the
oldest record that S has committed and T has not yet applied, or 0. The target exports it as
`twl_replication_lag_seconds{source="S",target="T"}` (`observability.md`). Because the two regions' realtime
clocks may differ by several seconds, lag must not be computed as the difference of realtime timestamps from two
regions; carry the source's age information explicitly (for example: the source sends, with every batch and
heartbeat, its current monotonic time and the commit monotonic time of its oldest unacknowledged record, and the
target extrapolates with its own monotonic clock between messages).
