<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# tidemeta

Metadata member and lease witness (`tidemeta --inventory FILE --node ID`). The role comes from the
inventory entry: `meta` members keep the WAL under `<data_dir>/meta`, the `witness` keeps its lease
record under `<data_dir>/witness`.

* `internal/wal` — CRC-framed JSON log; the standby pulls it by LSN (`internal/replication`).
* `internal/state` — state machine rebuilt from the log; record numbers are wire protocol.
* `internal/api` — client and admin HTTP API (`../task/interfaces/meta-api.md`).
* `internal/migrate` — the 1.4 `ec-migrate` prototype (off unless `features.ec_migrate`).
* `internal/repair` — heartbeat liveness and replica repair.

`go test ./...` runs the unit tests. There are no third-party modules.
