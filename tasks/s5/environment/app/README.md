<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Tidewater 1.4 — blob store for AI datasets and checkpoints

Tidewater stores immutable objects on twelve chunk nodes in three racks. A PUT creates a new object
id, objects are cut into 4 MiB chunks, and every chunk has three replicas in three racks. A metadata
primary with a hot standby (WAL shipping) and a lease witness owns keys, versions and layouts. This
repository is the 1.4 code base, including the unfinished `ec-migrate` prototype that the incident
in `task/spec.md` is about.

| path | language | what it is |
|---|---|---|
| `meta/` | Go 1.22 | `tidemeta`: metadata members and the witness (WAL, state machine, API, replication, prototype migration, repair) |
| `chunkserver/` | C++17 | `tidechunk`: container store with block CRC32C, replica fan-out, prototype RS codec, scrubber |
| `sdk/python/`, `sdk/java/` | Python 3.11, Java 17 | client SDKs and their framed `sdk-testee` drivers |
| `tools/tidectl/`, `tidectl` | Python | operator CLI |
| `scripts/local_cluster.py` | Python | 15-process development cluster on loopback |
| `tests/public_test.py` | Python | public regression tests (JUnit output) |
| `task/` | — | change request, requirements, interface cards, topology, workload, fault plans |

The updated task also exercises a same-primary DELETE retry after a replica location is reused.
See `task/spec.md` §5 and REQ-S5-RBK-003 for the independent event-driven plan. The starting
replica path has no protection against an earlier retirement in the same metadata epoch.

Functional checks carry 80 points and performance items 20. Performance points require all functional
checks to pass, and each measurement must reach 95% of the bundled reference's performance under
matching conditions. See `SCORING.md`.

## Build, run, test

Prerequisites (see `toolchains.lock.json`): Go 1.22+, a C++17 compiler (GCC 12+), GNU make, JDK 17+,
Python 3.11+. Nothing is downloaded; there are no third-party dependencies.

```sh
./build.sh                                            # bin/tidemeta, bin/tidechunk, build/java
./deploy.sh --local --state-dir /tmp/tw               # writes /tmp/tw/endpoints.json
./selftest.sh --endpoints /tmp/tw/endpoints.json --out /tmp/tw-junit.xml
./tidectl --endpoints /tmp/tw/endpoints.json status
./stop.sh --state-dir /tmp/tw
```

`./deploy.sh --inventory FILE --node ID` runs one node of the graded topology. The local cluster is a
functional convenience: it isolates nothing and proves nothing about faults or performance.

## Honest status

* Replicated PUT/GET/range/DELETE, versions, tombstones, idempotent uploads, the WAL, replica
  fan-out, block CRC verification and the public tests are the working 1.4 baseline.
* The erasure-coding path is a prototype behind `features.ec_migrate`. It is known to be unsafe;
  see the incident. Metadata failover, repair, scrubbing, space accounting, metrics and the SDKs'
  read paths have the gaps described in `task/spec.md`.
* No component of this package was built or run while authoring the task; treat comments and
  tests as legacy artifacts of varying quality, and the interface cards as the contract.
