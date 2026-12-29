# F3-D2 evaluator materials

This directory is evaluator-only. Never mount it in a participant container or
copy it into the participant Git repository. `checks.json` is the complete
requirement-to-check map; each entry names an implemented predicate in `verify.py`.
No check accepts participant completion claims or PASS strings.

Run, in the frozen evaluator Python environment:

```sh
python grader.py --submission /srv/submissions/job/base --out /srv/evidence/run-new \
  --driver /srv/infracraftbench/f3-node-driver \
  --runtime-lock /srv/frozen/f3-runtime-lock.json \
  --dataset /srv/frozen/corpus-v1
```

`--out` must be absent or empty, outside the submission, and inaccessible to its
processes. It receives `request.json`, a fresh driver capture, numerical reference
trajectories, logs, and `result.json`. Exit 0 means PASS, 1 means a confirmed
submission FAIL, 2 means INCONCLUSIVE. Running with just the required submission
and output arguments performs source-integrity verification and reports every
unavailable behavioral check INCONCLUSIVE; it cannot manufacture a score.

The optional driver/runtime/dataset arguments have environment equivalents:
`INFRACRAFTBENCH_F3_D2_DRIVER`, `INFRACRAFTBENCH_F3_RUNTIME_LOCK`, and
`INFRACRAFTBENCH_F3_DATASET`. These are evaluator configuration, not submission inputs.
The driver must be outside the submission. It implements the exact protocol in
[DRIVER.md](DRIVER.md), executes real jobs/faults, and returns observations, not
judgments. `audit_collector.py` implements the UNIX peer-validated collection
component. Kernel/cgroup/flush/fault-volume orchestration is an external harness
integration; this directory does not pretend a local subprocess can prove those
properties. A missing or incomplete driver produces explicit INCONCLUSIVE results.

`replay.py` independently runs the canonical GPT math and sampling without loading
any submitted module. It has its own optimizer, scheduler, RNGs, and data cursor,
and derives the expected trajectory and full state at every step. `artifacts.py`
loads actual safe-tensor files and verifies their content independently of the
platform's manifest/digest claims. The final model is also evaluated directly.
Oracle/model/sampler code is an evaluator-owned copy in `oracle_workload/`;
schemas and immutable hashes are in `contracts/`. `evaluator-lock.json` pins those
copies. Neither source of truth is imported from `--submission` or its neighboring
participant base directory. The model definition is deliberately the same frozen
workload; the platform implementation is entirely independent.

The default suite requests seven 61-step scenarios at seed 17: one clean run,
two kill runs with two kills each, one run with two corruptions, two ENOSPC policy runs
and one operations run. Additional schema and CLI probes use the submitted entrypoints. The
ENOSPC fail case records the failed state and then explicitly resumes. The
automatic-kill cases recover without a manual command.

Reference trajectories are computed for the (seed,max_steps) pairs of the collected
cases, as independent parallel replay processes. `--reference-cache DIR` (or
`INFRACRAFTBENCH_F3_REFERENCE_CACHE`) keeps them between runs in an evaluator-owned
directory outside the submission; an entry is reused only for the same oracle
sources, runtime lock and job, and `references.json` records which were cached.

A predicate reports FAIL from a counterexample in independently collected
observations, and INCONCLUSIVE when an observation it needs is missing. PASS requires
all of them; DRIVER.md lists what each check needs. The overall status follows from the
checks alone: FAIL if any check failed, PASS if all passed, otherwise INCONCLUSIVE.
`infrastructure` in `result.json` lists what went wrong on the evaluator's side; it
changes no status. When a submission does not build or never becomes ready, DEPLOY is
FAIL and the checks that needed a deployment are INCONCLUSIVE.

Required evaluator packages are the frozen torch/numpy/safetensors distribution,
PyYAML, and jsonschema; the driver additionally requires Linux process/cgroup and
fault-volume privileges. The grader process itself must use the frozen interpreter.
The dataset and runtime lock come from the pinned runtime image. No model reduction
or fabricated corpus is an acceptable fallback.

The single-host profile drives the suite with `tests/container_observer.py`, a Docker
observer built on `shared/cbtools/runtime/f3/`; `tasks/f3-d2/README.md` describes both.
Used by itself, `shared/cbtools/runtime/f3/` is a host-local development driver: its
path namespace is PRoot and it runs as the evaluator's user, so it is not the isolated
driver DRIVER.md asks for. The audit client shares a process with the participant's
`idtrain`, so the observer also records process, file-operation and deserialization
evidence that does not pass through that client.

The `--python` launcher, which runs the replay, is made absolute without resolving its
executable symlink. A replay that fails or exceeds 1800 s is started once more.

`frozen_authoring()` compares this directory with `evaluator-lock.json`. The adapter
`tests/run` calls it, and verifies the runtime with `tests/verify_runtime.py`, before it
touches a submission.
