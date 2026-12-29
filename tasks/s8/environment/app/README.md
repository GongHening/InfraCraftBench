<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lattice FS 0.9.3

Lattice FS is a disaggregated filesystem for training clusters. Training jobs write
checkpoints and datasets through a client library; metadata lives in a sharded,
replicated key-value store; file data lives in chunks on chunk servers.

```text
trainer (Python) --ctypes--> liblattice (C++ core, C ABI)
                                |  LMP/1 (binary RPC)          LCP/1 (binary)
                                v                                 v
                  latmeta x3 (Go, stateless)  ---->  chunkd x4 (C++, chain replication)
                                |  LKV/1
                                v
                  latkv: 4 shards x 3 replicas (Rust, Raft-style, single-shard txns)
latgc (Python): garbage collector daemon and fsck, via latmeta admin HTTP and LCP/1
```

| Directory | Language | Contents |
| --- | --- | --- |
| `kv/` | Rust (std only) | `latkv`: one replica of one metadata shard; WAL, elections, log replication, conditional multi-key transactions within a shard |
| `meta/` | Go (std only) | `latmeta`: namespace operations over the shards (inodes `i/`, entries `d/`, sessions `s/`, write leases `w/`, tombstones `g/`), LMP server, admin HTTP |
| `chunk/`, `common/` | C++17 | `chunkd`: replica files on a volume, chained WRITE/SEAL forwarding, LIST/DELETE for the collector |
| `client/` | C++17 + C ABI | `liblattice.so`: path resolution and caches, sessions, write buffering, chunk I/O |
| `sdk/python/lattice` | Python | ctypes binding used by trainers; `content.py` is the synthetic content stream |
| `ops/latgc` | Python | collector daemon (`latgc daemon`) and `latgc fsck` |
| `tools/` | Python, C11 | the two LTP/1 testee drivers used by evaluators and by `tests/` |
| `scripts/` | Python | per-process launcher and the loopback development cluster |

## Build, run, test

Prerequisites: Linux x86-64, Rust 1.77+, Go 1.22+, a C++17 and a C11 compiler,
Python 3.11+, bash. Every component uses only its standard library; nothing is
downloaded (`toolchains.lock.json`).

```sh
./build.sh                                   # bin/latkv bin/latmeta bin/chunkd bin/lattice-ctestee lib/liblattice.so
./deploy.sh --local --state-dir /tmp/lattice # 20 processes on loopback; prints the inventory path
./selftest.sh --inventory /tmp/lattice/inventory.json --out /tmp/lattice-junit.xml
./stop.sh --state-dir /tmp/lattice
./deploy.sh --inventory INVENTORY.json --process meta-2   # one process, foreground (graded mode)
```

`./selftest.sh --out FILE` without an inventory starts and stops its own loopback
cluster; `--unit` also runs `cargo test` and `go test`. The public tests in `tests/`
cover the original behavior and a small incremental checkpoint example.
The clone test requires the change request and will fail on the legacy code.

## Status

This is the code that ran during the incident described in `task/spec.md`. It works
for its original purpose (single-client checkpoint writes, same-directory renames,
reads of quiet files) and targets the original regression scenarios. It does not implement
the change request: cross-shard operations are not atomic, open files lose their
data after unlink, the collector leaks or deletes the wrong chunks, the client
library caches stale entries and closes asynchronously, ABI v1 lacks staging,
cloning and publication, errors are mapped inconsistently, fsck checks almost nothing, and the
metrics do not follow the observability card. Nothing in this package has been
benchmarked or fault-tested by the task authors; see `provenance.md`.

Start with the assignment, then read `task/spec.md` and the cards in `task/interfaces/`.
