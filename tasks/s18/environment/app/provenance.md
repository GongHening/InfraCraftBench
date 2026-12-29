<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and realism limits

Osprey, OspreyLM, the incident, the operations history and every source file in
this repository were written for InfraCraftBench task S18. They are not derived
from any company's system, and the task has no affiliation with the authors of
the public techniques it borrows. No production logs, traces or measurements
are included; all sizes in the incident narrative follow from the model
definition (task/workload/sizes.json), not from observation.

Publicly known ideas borrowed at the concept level only: ZeRO optimizer-state
and gradient partitioning (Rajbhandari et al., SC 2020), the separation of
snapshotting from persistence in asynchronous checkpointing, resharding
checkpoints across world sizes, CRC-32C and SHA-256 checksums, write-temp /
fsync / rename / fsync-directory commits, and hashed n-gram embedding tables. No
code, text or results from those works or from existing frameworks (DeepSpeed,
FSDP, torch.distributed.checkpoint) are reproduced.

The immutable workload follows the InfraCraftBench F3 training conventions (tiny GPT
on CPU, Gloo, PCG64 canonical sampling, SHA-256 dropout seeds, frozen runtime
lock, evaluator audit socket); the model's hashed memory table, the twelve-slot
world-size-independent step, the slot noise streams and the canonical block
AdamW were written for S18.

Realism limits: the legacy system is a compact (~5,000 line) synthetic code
base, far smaller than a production trainer; the corpus is randomly generated
token IDs, not text; the corpus, runtime lock and reference platform are not
part of this repository; thresholds are
uncalibrated; the evaluation plan is synthetic. No build, deployment, training
run, fault experiment or calibration was executed while authoring this task.
