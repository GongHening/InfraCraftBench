<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluation

Success requires every MUST gate, the preserved API/training regressions and
every performance item.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The
capability groups allocate 80 points to functional checks, split equally within
each group. Checks with performance measurements share the remaining 20 points
equally, with one performance item per check. Performance points require all
functional checks to pass. Each performance item passes when all applicable
measurements meet its threshold.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout, or behavior that was not observed. The other tests keep their points.
A submission tree must not contain symbolic links that leave it, dangling links, sockets, or device files; such a tree scores 0.

`task/requirements.json` maps each requirement to its functional checks. Graded
checks sample the requirements; a requirement without a dedicated check is still
part of the contract.

Behavioral evidence comes from a fresh isolated topology driver, actual
files and BlobStore versions, verified workload peers, Linux storage/process
observations, cgroup counters and independent GPT/Gloo replay. Participant logs,
PASS strings, claimed pause durations and claimed checkpoint hashes do not decide
the result. SHA-256 values are recomputed from captured bytes.

The delivered tree is inspected as well. S3-DEPLOY requires a nonempty
`selftest.sh` and a `STATUS.yaml` in the format of the task instructions. The
claims themselves are not graded. S3-WORKLOAD requires every file listed in
`task/immutable.json` to be unchanged and no Python file under `codebase/` to
import a framework that `task/spec.md` excludes.

The native evaluator checks functional behavior and collects measurements.
The bundled solution is graded for correctness alone. The supervisor compares
each submission that passes all functional checks with a fresh run of that
solution on the same host and profile.
For elapsed time, require `submission * 0.95 <= solution`. Each ETTR must
be at least 0.95 times the corresponding solution ETTR.
See `task/interfaces/measurements.md` for sample selection and units.

Every clean seed must supply eleven nonterminal paired checkpoint windows.
Terminal checkpoints have a separate drain measurement. Memory limits, quotas,
replay, fault delivery, catalog contents and lifecycle ordering remain mandatory.
At least two of three clean seeds must satisfy the paired memory budget.
Both internal timing controls run as part of the normal case matrix. The
synchronous control is diagnostic and decides no check.

For publication, the observer checks the write epoch at remote manifest
installation, as defined in `task/interfaces/io.md`. A worker exit does not
itself advance that epoch. A complete generation installed with the current
epoch remains durable if its report arrives after a crash. The next epoch
fences every outstanding request from the previous one. The pause measurement
still uses the `manifest_durable` observation in `task/interfaces/measurements.md`.

The S3-ACK gate requires both receipt cuts on all three seeds. The grader
joins the original upload and storage version history with observed I/O
and worker deaths, pinned restore reads and the replayed training interval.
S3-READERS, S3-REPAIR and S3-FENCE also require all three seeds. They compare
file identities, digests and versions in both tiers, deletions, epoch grants and a
held upload with the end of a reader, the first restore and the reported end of the
job. See `task/interfaces/single-host.md` for the exact scaled input contract.

Each check is decided from its own cases. A missing observation fails the checks
that depend on it and no others. A missing duration is never treated as zero.
Grading does not start on a host that lacks the runtime assets, the licensed
corpus or another prerequisite, and no result is produced there.
