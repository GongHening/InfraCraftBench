<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Disaster recovery semantics: epochs, fencing, switchover, failover, failback

This card defines the state machine that `spec.md` sections 5-7 and 12 measure. It prescribes observable
behaviour, not an implementation; the recommended mechanisms are marked as such.

## 1. Roles and epochs

At any instant each region believes one epoch e (a uint64, starting at 1 for the first grant of a case) and holds
one role: `primary` (holder of epoch e and its lease is valid), `draining` (primary of e during a switchover;
mutations refused with 503 SWITCHOVER_IN_PROGRESS), `secondary` (not the holder of e), or `fenced` (believes it is
the holder of e but cannot prove the lease is valid; mutations refused with 503 REGION_FENCED). The inventory's
`initial_primary` region acquires epoch 1 at first start.

Every committed mutation is stamped with the epoch under which the primary committed it (`X-Geo-Epoch`) and with
a position in the replication sequence of that epoch's lineage. The **lineage** of epoch e+1 is the lineage of e
up to the position that the new primary had applied at promotion, followed by everything committed in e+1.
Records of epoch e beyond that position are **orphaned**: they are conflicts (section 5) or, for ledger events,
merged (section 6).

## 2. Lease handling (normative bounds, recommended mechanism)

The witness grants lease `twinlake-primary` with a TTL chosen by the platform in [2000, 10000] ms and reported as
`lease_ttl_ms` at `GET /geo/v1/policy`; it is the same in every request of an epoch (`witness.md`). The witness
measures expiry on its own clock from the time it processed the last successful acquire, renew or transfer.

Recommended mechanism: let s be the local monotonic time at which the primary *sent* the last renew that succeeded.
The primary treats the lease as valid until s + TTL x (1 - 0.01) - 250 ms. Every mutation is accepted only if the
commit point (the point after which the mutation is acknowledged) is before that local deadline, checked at the
commit point itself, not only at admission. A process that cannot read a monotonic clock continuous with the
renewal (for example after a freeze) treats the lease as expired. A secondary may acquire a new epoch only after
the witness has reported the old lease as expired or released, and only as section 4 states. Never compare realtime
timestamps of the two regions.

A restarted platform is in the epoch it last knew. If it was the holder of that epoch it is `fenced` until the
witness has confirmed the lease again. If the lease has ended meanwhile and no other region took it, the region may
acquire the next epoch itself.

Fencing token propagation: the regional storage, registry, ledger quota authority and training checkpoint
publisher each reject a mutation stamped with an epoch that is not the region's current valid primary epoch. Old
attempts of training jobs carry their epoch and are refused at publication.

## 3. Planned switchover

`POST /geo/v1/switchover {"to","expected_epoch","max_lag_ms"}`:

1. If `expected_epoch` is not the current epoch: 409 EPOCH_MISMATCH. If the target is unhealthy (not reachable,
   not ready, no working device, or storage unavailable) or its replication lag exceeds `max_lag_ms`: 409
   SWITCHOVER_PRECONDITION with the `reason`. No state changes in both cases.
2. Otherwise enter DRAINING and answer 202 with the state `DRAINING`: the old primary refuses new mutations with 503
   SWITCHOVER_IN_PROGRESS and `Retry-After-Ms`, lets in-flight commits finish, and asks running training jobs to
   checkpoint their last completed step and stop.
3. Wait until the target has applied every committed position (lag 0 by position, not by time).
4. TRANSFERRING: call witness `transfer` (epoch e -> e+1, holder = target) atomically.
5. The target starts accepting mutations under e+1; the old primary becomes secondary and answers mutations with
   421 REGION_NOT_PRIMARY. Training jobs resume in the target from the drain checkpoint. State COMPLETED.
6. If any step fails before the transfer, state ABORTED with `reason`, and the old primary resumes writing under
   e. A target that becomes unreachable is such a failure (REQ-X5-SWO-006). After a successful transfer the
   switchover never aborts. A transfer whose response was lost may have succeeded.
7. Every state is known in both regions while they reach each other. A restart of a platform does not forget a
   switchover: it is completed or ABORTED afterwards.

Failback (`POST /geo/v1/failback`) is a switchover to the former primary that additionally requires: no open
conflict, and the rejoined region applied the lineage up to the current position (409 RESYNC_INCOMPLETE
otherwise).

## 4. Unplanned failover

The secondary detects peer loss (no successful replication or heartbeat exchange for `detection_ms`, at most
30000) and that the witness lease has ended, then acquires epoch e+1 with `expected_epoch` = e. Promotion order:
stop applying records of e, finalise the lineage position, verify that every pointer it exposes references
present objects (it never exposed others), start accepting mutations, resume training jobs from the newest
complete checkpoint generation, update route documents. A secondary that still reaches the witness but not the
primary must not promote while the witness reports the lease as held (WAN-only partition). A primary that loses
the witness must fence itself before its lease can end (section 2), even if clients still reach it.

If the primary loses only its path to the witness, the regions still reach each other. The secondary then acquires
e+1 as well once the lease has ended, although its peer answers. Everything that the fenced primary acknowledged under
e can still reach the secondary, so it applies all of it before it acquires e+1 (REQ-X5-FOV-004). The old primary
learns of e+1 from its peer, becomes `secondary` and replicates from the new primary, all without the witness.

`rpo_bound_ms` (at most 15000) is the platform's declared bound: every mutation acknowledged at least
`rpo_bound_ms` before the loss is in the survivor. A secondary should expose lag continuously so the operator can
see the current exposure.

## 5. Rejoin, conflicts and resynchronisation

A former primary that reconnects first learns the current epoch (from the witness or the peer), switches to
`secondary` before acknowledging anything, and compares its log with the lineage: every tenant mutation it
committed under its last epoch beyond the promotion position is a conflict. A conflict entry
(`conflicts.schema.json`) records tenant, kind (`object`, `delete`, `alias`, `version`, `job`), namespace and key or
model/alias, the `version_id` or `ref` it acknowledged, the SHA-256 or target, and the old epoch. The current primary
serves the complete list, every entry with state `open`, within 15 s after the former primary reports `secondary` in
the current epoch. Platform-internal records (for example checkpoint members of a fenced training attempt) are not
listed and never reapplied.

Resolution: `reapply` re-executes the mutation in the current primary as a new mutation (new `version_id`, new
alias `seq`, new version number for registry versions) with the original content or target; `discard` drops it
permanently. After all conflicts are resolved the former primary replaces its divergent state with the lineage of
the current epoch (resynchronisation). Conflict detection uses only epochs and positions.

One conflict can depend on another: a `version` on the `object` conflicts of its manifest and files, named by
`version_id`, and an `alias` on the `version` conflict that created its target. A reapplied mutation refers to what the
reapplied conflicts created. The new version lists the objects with their new `version_id`, and the new alias points to
the new version number. References to objects and versions of the current lineage stay as they are. While a
conflict that it depends on is open, and after that conflict was discarded, a `reapply` is refused with 409 CONFLICT:
nothing changes, and the entry stays `open` until its own `reapply` succeeds or it is discarded. `discard` has no
dependencies.

## 6. Ledger events

Usage events are not tenant mutations: any region records them, they carry the logical billing unit, the
execution identity and its token counts, and they replicate in both directions as an append-only set merged by
event identity. Reconciliation applies the charging rule of `geo-api.md` section 8 per unit, so a unit executed in
both regions, or reported again by a rejoining region, is charged once. A rejoining region's unreplicated events
are merged, never discarded and never listed as conflicts.

Fencing stops tenant mutations and old training attempts. A reachable, isolated region may still serve
local inference against its available quota. Promotion does not grant the survivor a second copy of its
peer's remaining quota. Section 11 of `spec.md` requires both regions to serve bounded shares after a healthy
reconciliation interval without depending on communication during the second cut.

## 7. Route documents during transitions

Route documents carry the epoch of the issuing region. During DRAINING the issuing regions keep `primary` = the
old primary with `accepting_writes: false`; after COMPLETED, `primary` = the new primary. After promotion the
survivor marks the lost region `healthy: false` and its alias entries `serving: false` (spec REQ-X5-FOV-003).
