<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# tidemeta

Metadata member and lease witness (`tidemeta --inventory FILE --node ID`). The role comes from the
inventory entry: `meta` members keep the WAL under `<data_dir>/meta`, the `witness` keeps its lease
record under `<data_dir>/witness`.

* `internal/wal` — CRC-framed JSON log. A digest per prefix tells whether two logs agree.
* `internal/state` — state machine rebuilt from the log; record numbers are wire protocol.
* `internal/cluster` — role, lease and write path. A record is logged, confirmed and only then
  applied, so the state never shows a change that a later primary could lack.
* `internal/replication`, `internal/witness` — log shipping, promotion, and the lease record, which
  also names a member that must not take over.
* `internal/api` — client and admin HTTP API (`../task/interfaces/meta-api.md`).
* `internal/migrate` — layout transitions of an object: encoding, reclaim, rollback, deletion.
* `internal/repair` — replacement of lost and damaged containers, rebalancing, durability alerts.
* `internal/sweep` — expiry of open uploads, and deletion of containers that nothing accounts for.
* `internal/placement`, `internal/chunkclient` — choice of nodes and commands to chunk servers.

Containers change in one order: log the locations, do the work, log the result. A new primary goes on
from the log. `Core.Maintain` keeps migration, repair and sweep off the same object.

`go test ./...` runs the unit tests. There are no third-party modules.
