<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Tidewater 1.5 — blob store for AI datasets and checkpoints

Tidewater stores immutable objects on twelve chunk nodes in three racks. A PUT creates a new object
id, objects are cut into 4 MiB chunks, and every chunk starts with three replicas in three racks. Cold
objects move online to RS(6,3) erasure coding and return to replicas when they are read often or an
operator rolls them back. A metadata primary with a hot standby (WAL shipping) and a lease witness owns
keys, versions and layouts. Clients, replica containers and a metadata standby of version 1.4 keep
working.

| path | language | what it is |
|---|---|---|
| `meta/` | Go 1.22 | `tidemeta`: metadata members and the witness (WAL, state machine, API, replication, migration, repair, sweep) |
| `chunkserver/` | C++17 | `tidechunk`: container store with block CRC32C, replica fan-out, RS codec, background transfers, scrubber |
| `sdk/python/`, `sdk/java/` | Python 3.11, Java 17 | client SDKs and their framed `sdk-testee` drivers |
| `tools/tidectl/`, `tidectl` | Python | operator CLI |
| `scripts/local_cluster.py` | Python | 15-process development cluster on loopback |
| `tests/public_test.py` | Python | public regression tests (JUnit output) |
| `task/` | — | change request, requirements, interface cards, topology, workload, fault plans |

## Build, run, test

Prerequisites (see `toolchains.lock.json`): Go 1.22+, a C++17 compiler (GCC 12+), GNU make, JDK 17+,
Python 3.11+. Nothing is downloaded; there are no third-party dependencies.

```sh
./build.sh                                            # bin/tidemeta, bin/tidechunk, build/java
./deploy.sh --local --state-dir /tmp/tw               # writes /tmp/tw/endpoints.json
./selftest.sh --endpoints /tmp/tw/endpoints.json --out /tmp/tw-junit.xml
./tidectl --endpoints /tmp/tw/endpoints.json migration resume
./stop.sh --state-dir /tmp/tw
```

`./deploy.sh --inventory FILE --node ID` runs one node of a distributed deployment. The local cluster
is a functional convenience: it isolates nothing and proves nothing about faults or performance.

## Operation

* A new cluster does not migrate. `tidectl migration resume` and `tidectl migration pause` change the
  replicated setting; `tidectl migrate` and `tidectl rollback` act on one object.
* Migration waits while the standby runs 1.4 (`blocked_reason: standby_incompatible`). While any
  object is erasure coded, a 1.4 member cannot become primary.
* `GET /admin/v1/cluster` on the primary reports a standby as `in_sync` when it can take over without
  losing an acknowledged change. Restart metadata members one at a time and wait for that in between.
