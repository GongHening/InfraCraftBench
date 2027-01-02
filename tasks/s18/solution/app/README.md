<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Osprey — data-parallel trainer with sharded optimizer state and checkpoints

Osprey trains OspreyLM, a small GPT with a hashed bigram memory table, on CPU
workers with PyTorch and Gloo. The optimizer state is sharded over the ranks, a
job can continue at another world size, and the result does not depend on the
world size bit for bit. The interfaces are in `task/interfaces/`.

## Components

| path | role |
|---|---|
| `codebase/workload/` | **immutable** training script, model, data, RNG and canonical optimizer math |
| `codebase/osprey/` | the engine that every rank imports: gradient exchange, sharded updates, saves and restores |
| `codebase/osprey_format/` | flat layout and checkpoint formats, shared by engine, controller and inspector (standard library only) |
| `codebase/coordinator/` | the controller: job API, metrics, recovery, resize, retention |
| `codebase/controller/` | Go: the node agent `osprey-agent` and the command-line client `ospreyctl` |
| `codebase/tools/osprey-inspect` | offline checkpoint inspector |
| `codebase/deploy/node.py` | start, stop and status of a node, supervisor of the agent |
| `codebase/tests/` | tests and the JUnit runner used by `selftest.sh` |

## How it works

**Training.** Every rank holds all parameters, but moments and the reduced
gradient only for the blocks it owns. After each slot the ranks send their
gradient to the owners, who add the contributions in slot order. Of the memory
table only the rows that a slot has read travel. The gradients of one slot are
exchanged while the next slot computes. Each owner passes its local gradient
and both moments to the immutable update callback once per active block,
then broadcasts its updated parameters.

**Saves.** `checkpoint()` copies the owned blocks and returns. A background
thread writes and fsyncs the shard. Rank 0 collects the entries of all shards,
adds job state, parity and manifest, and renames the manifest. This rename
decides the save. After a transient storage error the whole file is written
again.

**Attempts.** The controller runs a job as a series of attempts, and between two
attempts no rank exists: the next one starts only after every agent has
confirmed that the rank on its node is gone. In between, a single thread of the
controller finishes commits whose attempt died after the rename, deletes what
the old attempt left behind, and validates the newest checkpoint as a whole. If
it is damaged, the one before it is next. Ranks get the directory of a valid
checkpoint, read only the blocks they own and never reject or delete anything.

**Deletion.** The manifest goes first, then the step directory is fsynced, then
the other files go. No crash leaves a manifest that names a missing file.

**Agents.** Every worker runs one agent and a supervisor that replaces it. All
requests to an agent can be repeated. A new agent finds the rank of its
predecessor through `/proc`, lists it, ends it and reports its end like any
other failure.

**State.** The controller keeps its jobs in memory and runs them one after
another. High availability of the controller is out of scope: after a restart it
does not know earlier jobs, and their checkpoints stay on the volume.

## Build, deploy, test

* `./build.sh` — offline Go build into `bin/` (`osprey-agent`, `ospreyctl`).
* `OSPREY_ROLE=worker OSPREY_NODE_ID=worker-0 ./deploy.sh start|status|stop` on
  each worker, then the same with `OSPREY_ROLE=controller
  OSPREY_NODE_ID=controller` on the controller (`task/interfaces/deploy.md`).
* `./selftest.sh --junit out.xml` — Python tests and `go test ./...`.
  `test_platform.py` runs a controller, agents and ranks on the loopback
  interface and compares the result with a plain single-process run. Tests are
  reported as skipped when the Go toolchain, `bin/` or the frozen runtime is
  missing.
* Submit a job: `bin/ospreyctl -api http://controller:8080 submit job.json`.
* Logs of the daemons and of every rank are in `/data/osprey/logs` on each node.
