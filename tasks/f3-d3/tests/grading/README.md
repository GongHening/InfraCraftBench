# F3-D3 evaluator materials

This directory remains evaluator-only. `checks.json` maps 18 MUST requirements to
20 executable gates in verify.py. Every inherited D2 check is rebound explicitly
in the participant inheritance.json and in each check's inherit record. Nothing
imports a sibling task or participant module as an oracle. Never mount grading
code, evidence, locks or reference outputs inside the participant namespace.

Use the frozen evaluator interpreter:

```sh
python grader.py --submission /srv/submissions/job/base --out /srv/evidence/new \
  --driver /srv/infracraftbench/f3-multinode-driver \
  --runtime-lock /srv/frozen/f3-runtime-lock.json --dataset /srv/frozen/corpus-v1
```

The required CLI is --submission PATH --out PATH. Optional environment equivalents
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
and captures raw observations. The grader makes every verdict. The provided
audit_collector.py validates PID start times, executable/script and rank identity.
A case that misses its time limit fails the checks that need it.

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

`artifacts.py` reads only safe tensor/JSON files, rehashes bytes and independently
evaluates the final model. oracle_workload/ and contracts/ are evaluator-owned
copies, pinned in evaluator-lock.json along with checker/plan/replay sources. The
base tree may be packaged elsewhere without changing any evaluator import path.

The default plan uses seed 17 and has 13 scenarios. Clean runs use W=1, 2 and 4.
The other scenarios cover controller and worker kills, fallback past two corrupt
checkpoints, both ENOSPC policies, lifecycle operations, a rank-zero kill during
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
raw evidence, clock and import/process tracing. The published image and asset
digests are in `tests/release.json`, the wheel and corpus-manifest digests in
`tests/locks/runtime-lock.json`. `tests/driver` and `tests/python/multinode/` are the
driver; `tasks/f3-d3/README.md` describes how it collects each observation.
Same-process audit interference is a documented residual risk, not a claimed
security certification.

The `--python` launcher is made absolute without resolving its executable symlink. It
must belong to the interpreter environment that runs grader.py. `tests/run` starts both
from the runtime whose versions the preflight compared with the lock.

Evaluator integrity is checked before importing checker/oracle modules or reading
grading contracts. If the locked evaluator files cannot be verified, the grader
writes INCONCLUSIVE with empty check/requirement lists and exits 2; no verdict is
derived from the unavailable evaluator package.
