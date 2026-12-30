# F3-D3 evaluator materials

This directory remains evaluator-only. `checks.json` maps 19 MUST requirements to
24 executable gates in verify.py. Every inherited D2 check is rebound explicitly
in the public inheritance.json and in each check's inherit record. Nothing
imports a sibling task or participant module as an oracle. Never mount grading
code, evidence, locks or reference outputs inside the participant namespace.

Use the [task adapter](../test.sh) with the runtime selected in
[task.toml](../../task.toml). See the [maintainer instructions](../../README.md)
for the launcher, host requirements and output paths. The adapter passes the frozen
interpreter, dataset and [driver](../driver) to the grader.

The native grader requires --submission PATH --out PATH. Optional environment equivalents
are INFRACRAFTBENCH_F3_D3_DRIVER, INFRACRAFTBENCH_F3_RUNTIME_LOCK, INFRACRAFTBENCH_F3_DATASET
and INFRACRAFTBENCH_F3_PYTHON. Output must be fresh, disjoint from the submission and
inaccessible to it. Exit 0 means PASS, 1 confirmed FAIL, 2 INCONCLUSIVE. Every
check has a row in result.json with its own status. A check whose observations are
missing is INCONCLUSIVE and earns nothing; the other checks keep their results. A
submission tree with a symbolic link or special file fails every check without a build.
Participant PASS strings or supplied evidence are never accepted.

DRIVER.md specifies f3-d3-driver-v1 and f3-d3-evidence-v1. The external trusted
driver provisions one controller/four worker namespaces, locked runtimes, shared
fault storage and audit/exec/fs/network observers; runs the submitted entrypoints;
and captures raw observations. The grader makes every verdict. A case that misses its
time limit fails the checks that need it. DRIVER.md lists which check needs which case.

`replay.py` starts W independent, isolated Python processes and a real pinned Gloo
process group. Each process recomputes model forward/backward, normative sharding,
flattened SUM reduction, AdamW/scheduler and rank-specific RNG state without an
idtrain import. No claimed reference hash substitutes for this computation. With
fixed W, no skip ranges and exact full-state restoration, a resumed segment is
identical to the corresponding clean segment. Thus the oracle computes the clean
trajectory per (seed,max_steps,W); verify.py compares every attempted/recomputed
step, validates every actual restore source against durable history, and reads
all checkpoint states independently. This checks the legality of the recovery
sequence as well as its numerical result. It does not assume arbitrary recovery
is numerically valid. Recovery cases include an evaluation after restart. The post-commit kill and
the shard-write kill restore a checkpoint containing the earlier evaluation's RNG state.
Several faults follow one another in one job, so that most trajectories consist of
segments of three or four attempts.

`artifacts.py` reads only safe tensor/JSON files, rehashes bytes and independently
evaluates the final model. oracle_workload/ and contracts/ are evaluator-owned
copies of the workload and public contract.

The default plan uses seed 17 and has 14 scenarios. Clean runs use W=1, 2 and 4.
The other scenarios cover controller and worker kills, one of them while the controller
replaces a cohort, kills around a publication, two losses of power, a damaged manifest and
fallback past two corrupt checkpoints, both ENOSPC policies, lifecycle operations with a
full volume in between, a rank zero that stops responding and one that is killed during
a shard write, and three gang-admission outcomes. There are three loader probes
at the two full-corpus epoch boundaries. The W=1 and W=2 runs use 41 steps. The
W=4 runs use 61 steps, including two evaluations and checkpoint-retention turnover.
The independent oracle computes up to three matching reference configurations. It runs
after all participant containers are gone, on the six cores of the set-up pool, and a
replay that fails or times out is started once more.
A W=2 job on the probe deployment supplies two recovery trials: ranks that lose each
other, and a resume after every committed checkpoint was damaged.

External dependencies: verified x86-64-v3 Linux CPU image and exact Python,
torch+Gloo, numpy and safetensors wheels; PyYAML/jsonschema; reviewed licensed BPE
corpus and tokenizer; privileged node/shared-volume fault driver with immutable
raw evidence, clock and import/process tracing. Runtime dependencies are declared in `task.toml` and resolved through
the image and asset catalogs.
The runtime assets include the wheel and corpus manifest digests.
`tests/driver` and `tests/python/multinode/` are the
driver; `tasks/f3-d3/README.md` describes how it collects each observation.
Same-process audit interference is a documented residual risk, not a claimed
security certification.

The `--python` launcher is made absolute without resolving its executable symlink. It
must belong to the interpreter environment that runs grader.py. `tests/test.sh` starts both
from the runtime whose versions the preflight compared with the lock.
