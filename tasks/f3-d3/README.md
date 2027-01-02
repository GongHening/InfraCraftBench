# F3-D3 · Multi-node data-parallel training

[Task specification](environment/app/task/spec.md) · [Scoring](environment/app/SCORING.md) · [Profile](tests/profile.json) · [Rubric](tests/rubric.json)

Set `CB_F3_D3_SCRATCH` to a dedicated absolute directory owned by the caller with 40 GiB free.
From the repository root run `./icb grade --task F3-D3 --out NEW_DIR` for the reference.
Add `--submission DIR` to evaluate an implementation. See [grading](../../docs/grading.md) for
the host options, output and exit codes.

## Task and reference

The [statement](instruction.md) asks for a controller, four worker agents, the `idtrain` library,
`trainctl`, HTTP read APIs, deployment and self-test scripts, `PLAN.yaml` and `STATUS.yaml`.
There are 19 mandatory [requirements](environment/app/task/requirements.json).
The [starter](environment/app/) contains incomplete platform interfaces and a frozen
[training program](environment/app/codebase/workload/). The missing platform is intentional.
There is no planted application defect. The immutable workload runs real PyTorch training and
Gloo collectives. A job with world size 1, 2 or 4 can run. A valid request for eight ranks is
accepted but cannot form a group on this topology.

For a reference run the adapter copies the starter and applies [solve.sh](solution/solve.sh).
The [platform](solution/app/codebase/trainplat/) keeps the authoritative job history in SQLite.
Workers reject retired launches and start each rank on its assigned node. Recovery replaces the
entire group. Rank zero collects every rank's state for the same step, publishes the checkpoint
directory and flushes its parent. A persisted pending-publication record lets recovery distinguish
a rename awaiting cohort confirmation from an already confirmed checkpoint whose catalog entry
is incomplete. The controller checks restore candidates newest first and records the selected
source before progress resumes. See the [reference claims](solution/app/STATUS.yaml) for known
limits, including YAML parsing and detection of stalls that leave a heartbeat thread running.

## Host and runtime

- Use an x86-64-v3 Linux host with 20 physical cores. The default allocation uses three disjoint
  six-core pools and two evaluator cores. Each deployment assigns two cores to the controller and
  one to each worker. The memory limit is 4 GiB per role. The CPU pools use one hardware thread
  per core. [host_cpus.py](tests/host_cpus.py) selects them.
- [task.toml](task.toml) selects the `toolchain` image and `f3-d3-assets` through the
  [image](../../images/catalog.toml) and [asset](../../assets/catalog.toml) catalogs.
  The launcher supplies `CB_F3_D3_IMAGE`, `CB_F3_RUNTIME`, `CB_F3_D3_CORPUS` and an offline
  Go module cache for the FUSE helper. The runtime contains the frozen interpreter, wheels
  and runtime description. Use the same absolute scratch path on the Docker host.
- The privileged grader needs root-mode Docker bridge networks, loop-backed ext4, FUSE,
  cgroup v2 freezing, pidfds, network namespace entry and tracefs. The process and file
  observers use x86-64 kprobes, uprobes, scheduler and task events. The takeover observer
  correlates `execve` and `execveat` with successful training execs.
- Network observation needs the iptables conntrack, comment, string and owner matches,
  NAT OUTPUT redirection, IPv4 `SO_ORIGINAL_DST` and TCP acknowledged-byte counters.
  The relay is scoped to the controller's test network and the advertised worker ports.
  [Preflight](tests/python/multinode/multinode_preflight.py) exercises the observer setup
  on an empty deployment. A host unable to support the measurements cannot provide a grade.

## Execution and scoring

[tests/test.sh](tests/test.sh) prepares the toolchain filesystem, builds the shared-volume helper,
checks the runtime and launches [grader.py](tests/grading/grader.py). The grader sends an
evaluator-owned request to [the driver](tests/driver). The driver builds once, runs the
submission's self-test and collects readiness, schema, CLI, loader and recovery probes.
It launches each planned job in a fresh deployment with independent process, storage, network
and audit observers. The [driver contract](tests/grading/DRIVER.md) specifies who observes
each fact, which clock to use and how observations are attributed to checks.

Profile `single-host-v5` uses seed 17. Its 14 scenarios feed 24 mandatory checks.
[checks.json](tests/grading/checks.json) binds each requirement to a predicate in
[verify.py](tests/grading/verify.py). The eight scoring groups retain their fixed point budgets.
Checks within a group split its points equally. An unobserved case cannot earn credit for a
dependent check. A submission violation and a failed observation have distinct native statuses.
The supervisor issues the final [binary-v3](../../docs/scoring.md) result.

| Scenarios | Main observation |
| --- | --- |
| `single-17-w1`, `single-17-w2`, `single-17-w4` | Compare data sharding, all-rank state, evaluations and the clean trajectory at each world size. |
| `kill-17-1` | Replace the controller during compute, then kill a rank and interrupt the next launch. Deliver a delayed request after a successor starts. |
| `kill-17-6` | With one checkpoint retained, inspect the rename, durable commit and completion windows separately. |
| `power-17` | Cut power on all nodes twice, during compute and after a rename before the directory flush. Roll back unflushed local file contents and shared checkpoint names. Verify job identity, queued work and previously visible results. |
| `corrupt-17-2` | Damage the only manifest, then damage the two newest optimizer shards. Check initialization and fallback to a valid older commit. |
| `enospc-retry-17`, `enospc-fail-17` | Observe actual storage exhaustion and the configured retry or failure policy. Check existing commits and explicit resume. |
| `operations-17` | Exercise cancellation, repeated operations, rejection of invalid transitions and resume, including an interrupted retry. |
| `rank-kill-17-0` | Stop rank zero during publication, kill a peer before a later publication, then kill rank zero during a shard write. Verify fencing and restoration. |
| `gang-late-17`, `gang-absent-17`, `gang-capacity-17` | Delay a worker for 45 or 75 seconds or request more slots than exist. Check the 60-second deadline and cleanup. |

[plan.py](tests/grading/plan.py) gives each case 600 seconds plus 120 seconds per planned
fault to reach a terminal state. This budget starts after submission returns a job ID and
the observers are set up. It runs through power outages, which reset only the separate
30-second status timer. See the [public timing rules](environment/app/task/spec.md#evaluation-and-deliverables).
This does not extend the public operation deadlines. The additional
two-rank trials cover a peer partition and a resume with every committed checkpoint damaged.
Three [loader probes](environment/app/task/interfaces/deploy.md#loader-probe-deployment)
exercise the boundaries of full-corpus epochs.

### Evidence and replay

The takeover driver delays the last distinct worker launch so sequential launchers can make
progress. The [deployment contract](environment/app/task/interfaces/deploy.md#launch-placement-and-rendezvous)
describes the HTTP observation limits. The driver preserves a request fingerprint and verifies
acknowledgment of the full byte count at the original worker before releasing that worker's
next launch. A TCP acknowledgment shows
delivery to the destination stack. Native exec records and authenticated process identities
establish whether a rank actually started. A missing delivery witness cannot establish success.

A stopped process needs two matching all-thread observations. At completion an already exited
rank can be recorded without another signal only when the kernel confirms its exit. Each
recovery report is matched to the job, restore source, first step, event sequence and a
distinct observed interval. A nullable attempt ID does not allow an earlier report to be
reused. The observer retains complete page histories around each first step. The polling
boundary cannot establish the exact order of two events between observations.

[replay.py](tests/grading/replay.py) starts independent processes for the same seed, world size
and step count. It recomputes the Gloo reduction, optimizer and scheduler, rank RNG state,
evaluation and final model using the evaluator's copy of the workload. This compares every
completed and recomputed step with the same-world trajectory. [artifacts.py](tests/grading/artifacts.py)
reads checkpoint bytes independently. The short runs have 41 steps, the four-rank jobs 61.
The grader's API observations and the participant's logs cannot replace numerical replay.

## Evidence location and diagnosis

Use `result.json` for the final score. `f3-d3-evidence/` includes the preflight and run logs,
the request, case summaries, seed coverage, container receipts and the native result.
`raw-directory.txt` points to the scratch directory containing `grading/capture/capture.json`,
case evidence and replay logs. These raw files may be much larger than the summarized report.
If execution is interrupted, inspect the run's mounts, loop devices and network namespaces
before removing its scratch directory. Scope cleanup to the run label and that directory.

### Independent throughput trial

[throughput.py](tests/throughput.py) runs a separate diagnostic on an idle grading host.
It runs the three clean world sizes serially for the reference and the submission with the
same six cores and two evaluator cores. It uses the same role containers and replay.

```sh
CB_DOCKER="sudo -n docker" python3 -I -B tasks/f3-d3/tests/throughput.py \
    --submission /path/to/app --out /scratch/f3-d3-trial
```

Timing runs from the earliest step-zero `step_begin` until the evaluator first observes success.
It includes checkpointing, evaluation, publication and worker exit. The global batch is counted
once. Replay occurs outside the timed interval. `throughput.json` reports raw times, rates and
ratios. Throughput contributes no points and does not change the pass criteria.
