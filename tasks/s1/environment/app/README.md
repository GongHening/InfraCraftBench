<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Harborstone 0.7 — S1 starter

Harborstone stores binary KV records and binary objects on five data nodes with
three replicas per shard. A Go gateway obtains placement from three control
services. Data nodes call a Rust static library through cgo; the library uses the
RocksDB C API for synchronous WAL writes, atomic record/session batches, recovery,
and scans. Python and Java clients have separate retry loops. No part of the
control plane's heartbeat path touches a data device.

This is original, compact synthetic legacy code. It has real disk-backed paths,
concurrent HTTP services, replica acknowledgements, conditional updates, persistent
session receipts, a repair endpoint, and working language adapters. It deliberately
does not satisfy the new slow-disk requirements. It is not a production system or a
repackaged F1 ladder solution. The configured primary is static in v0; changing
placement safely is part of the requested incident remediation.

Prerequisites are Linux, Go 1.22+, Rust 1.77+, JDK 17+, Python 3.11+, C/C++ linkers,
`pkg-config`, and RocksDB 8.x development headers/library. The build fetches nothing.
All language code uses its standard library; RocksDB is the sole native external
library. See `toolchains.lock.json` for the build requirements.

```sh
./build.sh
./deploy.sh --local --state-dir /tmp/harborstone-dev
./selftest.sh --endpoints /tmp/harborstone-dev/endpoints.json --out /tmp/harborstone-junit.xml
./stop.sh --state-dir /tmp/harborstone-dev
```

Local mode runs all nine processes on loopback. It is a functional development
convenience, not the isolated scoring topology. To launch one topology node:
`./deploy.sh --config /run/harborstone/inventory.json --node d1`.

`internal/service` contains the original HTTP and replication paths. `engine` owns
RocksDB and memory transferred across the C ABI. `sdk` contains client libraries
and the framed drivers. `tests` contains baseline regression checks, not a complete
acceptance suite. `task/workload` describes explicitly synthetic development data.

See [provenance.md](provenance.md) for the workload's origin and limitations
and [SCORING.md](SCORING.md) for the evaluation rules.
