<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Build and deployment card (lattice-deploy-v2)

## Build

`./build.sh` compiles everything offline from the repository and writes:
`bin/latkv`, `bin/latmeta`, `bin/chunkd`, `bin/lattice-ctestee`,
`lib/liblattice.so`. The Python packages (`sdk/python/lattice`, `ops/latgc`) need no
build step. No network access is available during build or deployment.

## Inventory

A deployment is described by an inventory file following `inventory.schema.json`.
It always has exactly 20 processes:

| id | role | count | owns |
| --- | --- | ---: | --- |
| `kv-<shard>-<replica>` | kv | 12 | `data_dir`; shard 0-3, replica 0-2 |
| `meta-1` .. `meta-3` | meta | 3 | `data_dir` (scratch only; no namespace state) |
| `chunk-1` .. `chunk-4` | chunk | 4 | `volume` (`volume-layout.md`) |
| `gc-1` | gc | 1 | `data_dir` |

`params` fixes `lease_ms` 10000, `lease_grace_ms` 5000, `chunk_size` 4194304,
`replication` 3, `shards` 4 and `deadline_ms` 10000. Every component reads these
keys from the inventory; no component substitutes a different default when the key
is present. `host` is the address that other processes and clients use.

In the graded topology, `meta-N` and `kv-<s>-<N-1>` share metadata node `mN`;
`chunk-N` runs alone on chunk node `cN`; `gc-1` runs on the ops node.

## Launch modes

* `./deploy.sh --inventory FILE --process ID` runs exactly one inventory process in
  the foreground. The launched service replaces the shell (`exec`) or stays in the
  shell's process group; it never daemonizes and never starts processes outside
  its process group. SIGTERM stops it cleanly within 10 s; SIGKILL, SIGSTOP and
  SIGCONT may arrive at any time. Restarting it with the same arguments resumes
  from its `data_dir`/`volume`. The evaluator launches all 20 processes this way,
  in the order kv, meta, chunk, gc, without waiting between them.
* `./deploy.sh --local --state-dir DIR` is a development convenience: it writes
  `DIR/inventory.json` with loopback ports, starts all 20 processes in the
  background and returns once all are ready. `./stop.sh --state-dir DIR` stops
  them.

All 20 processes must report ready (`/healthz`, `observability.md`) after
launch and again after a full restart. Readiness times are compared with
the reference as specified in §6.10.

## Clients and tools

* Testees: `tools/testee-py --spec SPEC` and `bin/lattice-ctestee --spec SPEC`
  (`testee.md`). The evaluator builds `SPEC` from the inventory:
  `meta=<meta hosts:ports in a rotated order>;chunk=chunk-1@H:P,...;client=<name>;deadline_ms=10000;lease_ms=10000`.
  It may list the meta processes in any order and expects clients to fail over.
* Garbage collector: launched as inventory process `gc-1`
  (`ops/latgc/latgc daemon --inventory FILE --process gc-1` behind `deploy.sh`).
  The evaluator may pause it with SIGSTOP for up to 60 s at any time.
* fsck: `ops/latgc/latgc fsck --inventory FILE --out REPORT --deep` (`fsck.md`).
* Self-test: `./selftest.sh [--inventory FILE] --out JUNIT.xml` runs the public
  regression suite against an existing deployment, or against a fresh `--local`
  deployment when no inventory is given, and writes JUnit XML. The report has one
  `testcase` for every test function of the published `tests/public_test.py`, named
  after the function; further test cases are allowed. The evaluator also runs its own
  copy of that file against your Python SDK.

## Environment given to every process

`PATH`, `HOME`, `LANG`, `TMPDIR` and `LATTICE_LIB` (absolute path of
`lib/liblattice.so`) only. `LANG` and `TMPDIR` may be unset; `/tmp` is then the
temporary directory. Processes must not rely on other variables, on the
evaluator's files, or on any network address outside the inventory. On the graded
topology the repository is mounted read-only; a process writes only to its own
`data_dir` or `volume` and to temporary files.

## Durable state

File data is durable once `fsync` or `fdatasync`, called through the C library on
that file, has returned 0. The `power-loss` plan drops file data that no such call
covered, including whole files that were never flushed. `O_SYNC`, `msync`, `sync`,
`syncfs` and direct system calls that bypass the C library do not count as a flush.
