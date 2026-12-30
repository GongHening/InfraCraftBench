<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper: checkpoint pauses and incomplete recovery state

This is a synthetic incident-driven change request. The legacy
platform runs four CPU PyTorch/Gloo workers. At a checkpoint boundary its worker
step clocks stall while whole state is saved. An interrupted save can leave a
directory that later appears in the recovery catalog. The qualitative incident
fixture is in `workload/incident.csv`; it is not production telemetry.

Change the platform to meet the requirements below without changing the supplied
training workload. Snapshot preparation, sharding, I/O, commit visibility,
retention and recovery must agree on the same checkpoint generation. Component
languages may change; the Python API, job/CLI contract, storage format and real
four-rank training behavior stay fixed. This task does not add elastic scheduling,
multi-tenancy, a new model or arbitrary world-size support.

The exact normative requirement sentences and check mappings are in
`requirements.json`. They are part of this specification. The interface cards
define their units, state ownership, byte layouts, failure outcomes, measurement
windows and externally observable evidence. No requirement depends on an
unpublished implementation choice.

The single-host driver uses the parameter overrides, validation rules and
mandatory device observations in `interfaces/single-host.md`. The following
sizes and job plans describe the original scale before those overrides.

The environment has one 2-vCPU/4-GiB controller, four 1-vCPU/6-GiB workers, and one
2-vCPU/8-GiB I/O node, shared POSIX fault storage and an evaluator BlobStore. Every
worker has a C++ I/O agent in the legacy design. Model forward/backward uses one
thread, a 4096-token vocabulary, four GPT layers of width 256, four heads,
128-token sequences, microbatch four, and global batch 32. Every rank holds a
resident immutable 1536 MiB uint8 padding tensor. Padding is checkpoint state,
does not participate in compute, and is stored once per checkpoint as four
consecutive rank-owned ranges. Parameters and AdamW state are replicated at every
rank; all four rank-specific RNG, scheduler and loader states are preserved.

The deterministic plan has three seeds, 600-step clean runs with checkpoint
interval 50, and 220-step fault/quota runs with interval 40. It includes worker
kills at snapshot/write/publication boundaries, I/O service death, ENOSPC,
BlobStore 503/truncation, a corrupted pad shard, and a delayed write racing
cleanup and recovery. Two additional cases per seed lose the remote manifest
PUT acknowledgement at different storage boundaries. One leaves an old
server-side request alive after the I/O process exits. The other completes
installation before the crash, even though no client saw a successful reply.
Resolve both outcomes from durable evidence as specified in
`interfaces/checkpoint.md`. Three more cases per seed follow the sections on
readers, damaged copies and the end of a job in that file. In one, readers outside
the platform hold generations while the quota is short and after the job has ended.
In the next, two files of the newest generation go bad in different tiers before a
worker dies. In the last, the job is cancelled while the store still holds an
upload of the killed I/O process. The public plan is `faults/plans.json`; no
fake observations or expected result files are provided. Faults are one-shot
evaluator actions, never workload-visible flags. Paired no-checkpoint runs execute
the identical model, samples, padding and evaluation schedule. A synchronous mixed-fault
control is included for diagnostics. The relative performance comparison uses
the bundled solution under identical conditions. Follow the 95% rule and metric
definitions in `interfaces/measurements.md`.

Submit deploy/build/start/status/stop, meaningful self-tests and `STATUS.yaml`.
The platform may write only `/data`, `/shared` and `/tmp` plus anonymous memfd
objects charged to its node's memory budget. The evaluator installs code and
workload read-only and owns the audit and fault channels. Available general
libraries include Python stdlib, PyTorch CPU/Gloo, numpy, safetensors, Go stdlib,
C++17 and libcurl. Do not use torchrun, torch.distributed.elastic,
torch.distributed.checkpoint, DeepSpeed, Horovod, Ray Train, Accelerate or another
ready-made training/checkpoint platform to solve the task.

Submissions must pass all functional checks and meet each relative performance
requirement. Reference runs check correctness only.
Grading does not start without the evaluator assets.
