<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: metadata replication, leases and version skew

Tidewater runs two metadata members (`meta-a`, `meta-b`) and one witness (`w1`). The inventory names
all three; it does not fix which member is primary. This card documents the 1.4 protocol that is
still deployed during rolling upgrades and states the 1.5 obligations.

## 1. Tidewater 1.4 protocol (existing, informative except where §3 refers to it)

* **WAL pull.** A standby polls the member it believes is primary:
  `GET /internal/v1/wal?from=LSN&max=N` with headers `x-tide-node: <member id>`,
  `x-tide-software-version: <semver>`, `x-tide-features: <comma-separated feature names>` and
  `x-tide-applied-lsn: <u64>`. The primary replies
  `{"primary": STR, "meta_epoch": u64, "commit_lsn": u64, "records": [{"lsn": u64, "type": u32, "body": OBJ}]}`
  or `503 NOT_PRIMARY`. 1.4 members advertise `x-tide-software-version: 1.4.x` and
  `x-tide-features: wal-v2`.
* **Record types in 1.4:** 1 `UPLOAD_BEGIN`, 2 `COMMIT`, 3 `DELETE`, 4 `NODE_STATE`, 5 `LAYOUT_SET`
  (written only by the `ec-migrate` prototype), 6 `EPOCH`. A 1.4 standby **skips record types it does
  not know** and keeps applying later records.
* **Asynchronous shipping.** A 1.4 primary acknowledges client commits after its own local `fsync`;
  the standby catches up on its next poll.
* **Witness lease.** `POST {witness}/v1/lease` with `{"node": STR, "epoch": u64, "ttl_ms": u32}`.
  The witness grants (200) a renewal by the current holder for the current epoch, or a new epoch
  greater than the current one once the current lease has expired; otherwise 409 with the current
  holder. A 1.4 standby requests epoch+1 after 5 s without a successful poll. A 1.4 primary keeps
  serving when renewals fail.

## 2. Epochs and leases (**1.5**)

* `meta_epoch` (`u64`) increases with every promotion and is recorded in the WAL and at the witness.
* A member may accept client mutations, record migration transitions, or send container mutations to
  chunk servers (`chunk-api.md` §3) only while it holds an unexpired witness lease for its epoch.
  A primary that cannot renew stops acting as primary before its lease can have expired at the
  witness and replies `NOT_PRIMARY` from then on.
* After a primary failure (SIGKILL, power loss, partition from the witness), the in-sync standby
  becomes primary with a higher epoch and serves mutations. The evaluator records failover time.
* A restarted former primary rejoins as standby and catches up; it never resumes as primary with its
  old epoch. From the moment `/healthz` reports ready it answers client mutations with `503
  NOT_PRIMARY` (`definite: true`), also while it is still catching up. The same holds for a member
  whose rack has just been reconnected.

## 3. Feature negotiation and version skew (**1.5**)

* Members advertise `x-tide-software-version` and `x-tide-features` on every replication request,
  including when a 1.5 member uses another transport between 1.5 members. Feature `ec-rs63-v1`
  means: the member understands every 1.5 migration record and **refuses** (stops applying and
  reports `incompatible`, never skips) any record type it does not understand.
* The 1.4 pull endpoint of §1 stays available on a 1.5 primary so a 1.4 standby can be detected.
  A primary records the software version and features of the standby from its latest request and
  reports them in `GET /admin/v1/cluster` (`replication: "incompatible"` for a member lacking
  `ec-rs63-v1`).
* While the standby configured in the inventory lacks `ec-rs63-v1` (as last advertised), the primary
  writes no new migration record: `migration.blocked_reason` is `standby_incompatible`, no object
  enters `ENCODING`, and `POST /admin/v1/objects/{id}/migrate` replies `409 MIGRATION_BLOCKED`.
  Client PUT, GET and DELETE continue to work, and records already replicated stay valid.
* A primary never sends a migration record to a member lacking `ec-rs63-v1`, and such a member never
  obtains the lease while any object is in an EC state.
* The cluster migration setting (`meta-api.md` §6.2) is replicated metadata state; inventory
  per-node `features` entries never override it.

## 4. Synchronous replication (**1.5**)

* A client commit or delete reply, and every migration transition, is acknowledged or acted upon only
  after its record is durable on the primary and on the standby while the standby is `in_sync`.
* If the standby is unreachable for more than 2 s, the primary may continue alone only after durably
  recording at the witness that the standby is `out_of_sync`. An `out_of_sync` member cannot obtain
  the lease until it has caught up and been recorded `in_sync` again. No acknowledged commit, delete
  or migration transition is lost by any single metadata failure, including power loss.
* Read accesses used for coldness (`meta-api.md` §5.3) are replicated within 10 s.
