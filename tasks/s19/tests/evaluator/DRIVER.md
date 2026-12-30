# Trusted multi-node driver contract: s19-driver-v1

This contract applies to the external multi-node driver used by `grader.py`.
Single-host grading runs `tests/single_host.py` through `tests/test.sh` and
does not invoke this driver.

The driver is an evaluator-owned executable outside the submission. It provisions
isolated topologies, builds and deploys the submission, drives jobs through the
public API, injects faults and records raw observations. It computes no verdict
and never accepts participant-produced evidence. `grader.py` invokes it once:

```
DRIVER --request OUT/request.json --submission BASE --out OUT/capture
       --canonical-workload GRADING/oracle_workload --contracts GRADING/contracts
       --audit-collector GRADING/audit_collector.py
       --runtime-lock LOCK.json --dataset CORPUS [--reference-platform REFERENCE_SOURCE]
```

Exit 0 only after `OUT/capture/capture.json` is complete and validates against
`evidence.schema.json`. Exit nonzero (with a reason on stderr) when provisioning
or observation is impossible; the grader then reports INCONCLUSIVE. Echo the
request `nonce`, `submission_sha256` and `reference_platform_sha256` unchanged.
List every file of the capture directory in `files` with byte size and SHA-256;
paths are relative, without symlinks or `..`. All `*_ns` values are one evaluator
host CLOCK_MONOTONIC shared by the collectors, tracers, packet observer, fault
injector and pollers; when nodes are separate machines, forward every observation
to one timestamping service. Platform timestamps are never used as clocks.

Job lengths, trigger steps and checkpoint steps below are those of `plan.py`. The
single-host profile rescales them in `../single_plan.py`, and the participant
documents state the rescaled values.

## Build, selftest and isolation

1. Copy the submission to a writable workspace and run `./build.sh` once with no
   network, the toolchains of its `toolchains.lock.json` from the digest-pinned
   image, and the environment `GOFLAGS=-mod=mod GOPROXY=off GOSUMDB=off
   GOTOOLCHAIN=local`. Record `build` {exit_code, offline: true, duration_ms,
   log}. On failure stop and return the capture with no cases.
2. Install the built tree read-only as `/opt/app` on every node of every topology.
3. On one fresh deployment run `./selftest.sh --out JUNIT --endpoints FILE`
   (FILE contains `{"controller_api": URL}`) with a 1800 s limit; copy the JUnit
   report and log into the capture (`selftest`).

Each case runs on a fresh topology: controller (2 CPU, 4 GiB) and worker-0..3
(cpu.max 1 CPU, memory.max 2 GiB each) as isolated PID/mount/network/user
namespaces or VMs with cgroup v2; local `/data/heron`, `/tmp` (512 MiB),
`/dev/shm` (256 MiB); shared POSIX `/shared` through per-node proxies
that can delay durability calls; read-only `/opt/app`, `/opt/heron/workload`
(the `--canonical-workload` copy), `/opt/heron/runtime-lock.json`,
`/opt/infracraftbench/torch-venv` (frozen wheels matching the lock) and
`/datasets/corpus-v1`; `/etc/heron-topology.json` as in `contracts/task/interfaces/deploy.md`.
Verify the CPU ISA, image digest, installed wheel contents and lock on every node
(`environment`). Participants cannot see driver outputs, registries or other
nodes' private files.

Start `audit_collector.py --socket /run/heron/audit.sock --registry REG --node ID
--out FILE` on each worker. Trace every exec on worker nodes; when a process of the
frozen interpreter with `HERON_JOB_ID`, `HERON_ATTEMPT_ID` and `HERON_STAGE` in its
exec environment starts, register its PID, start time, executable, argv and
identity before it can connect. Collector rejections, connections from other
processes, ptrace/process_vm/`/proc/<pid>/mem` access to stage processes, writes
under `/opt`, and modifications of `/opt/heron/workload` are `tamper_events`.

## Deployment and job execution

Per case: run `deploy.sh start` with `HERON_NODE_ID`, `HERON_NODE_ROLE` and
`HERON_TOPOLOGY_FILE` on the four workers, then the controller; record exit
codes, start and return times, output and status JSON (null when the output is
not JSON). In the `pp-m6` case also run `deploy.sh status` on every node after
readiness (`deployment.status`) and after the stops (`deployment.stopped_status`),
and record the process that `daemon_pid` names (`daemon`). Sample `GET /healthz` and
`/readyz` on every node's `api_url` for at least 31 samples spanning at least
30 s from first readiness (`deployment.readiness`). Record node cgroup peaks, OOM kills and processes that
left the node cgroup (`deployment.resources`), and the read-only root file system
and mounts of every node (`deployment.isolation`); only `/data/heron` and `/shared`
are mounted read-write. Submit the planned spec byte-exactly with
`POST /v1/jobs` (`submit`). After the terminal state keep observing for
`quiescence_seconds` (75 s), then take final observations, then run
`deploy.sh stop` on every node twice and record exit codes and surviving
participant PIDs (`deployment.stops`).

A field that cannot be collected or is malformed is left out, and `gaps` states
the reason. Only the checks that read this field then lack evidence.

Observations of every collected case:

| Field | Content |
|---|---|
| processes | every participant process on every node: pid, node, role (`stage` for frozen-interpreter processes carrying HERON_* identity), start/end, exit code/signal, exe, argv, HERON_* environment, `imports` (module, resolved path, SHA-256 of every `heron_workload` module loaded, from an evaluator-owned startup hook of the frozen interpreter that only records), `vmhwm_samples` (VmHWM of stage processes at least every second, bytes) |
| groups | every `torch.distributed` process-group initialization of stage processes: attempt, stage, rank, world size, backend, `timeout_seconds` passed to the call, a canonical `rendezvous_id` (store address plus key prefix/namespace), completion time |
| audit_path | JSONL of collector rows `{at_ns, node, pid, record}` merged in clock order |
| p2p_path, p2p_observer | JSONL of reconstructed Gloo point-to-point messages between stage processes `{attempt_id, src_stage, dst_stage, src_pid, dst_pid, bytes, first_byte_ns, last_byte_ns}`; `bytes` is the logical payload of one Gloo message from the pair protocol framing, excluding headers; `complete` is false if any capture was lost |
| fs_path | JSONL of operations under `/shared/ckpt/<job_id>/`: mkdir, write_close (close after writes), fsync, fdatasync (on files and directories), rename (`path` source, `target` destination), unlink, rmdir, open_read; absolute normalized paths without trailing slash; inode-based identity resolved to the logical path at operation time |
| metrics_path | JSONL of raw `GET /metrics` responses at least once per second |
| status_history | `GET /v1/jobs/{id}` at least every 250 ms |
| event_observations | first visibility of every distinct event (by `seq` and content) while paging `GET /v1/jobs/{id}/events` at least every 100 ms |
| events_final, events_pages | after quiescence: the full list (limit 500 traversal) and traversals with limits 1, 7 and 500 recording each request's `after`, status and body |
| checkpoint_views | `GET /v1/jobs/{id}/checkpoints` at least every second |
| commits | for every rename of a file to `manifests/<c:08d>.json`: immediately copy the manifest (`manifest_copy`) and every file it lists into `shards_copy/<dir>/<name>`, before retention can remove them; record `rename_ns`, first listing time, writer pid and its HERON_ATTEMPT_ID |
| inventory | listing of `manifests/` (committed names, `.tmp-*` names) and `shards/<c>/<attempt>/` directories at least every second and after every change |
| memory | per worker node: cgroup `memory.peak` (`source: memory.peak`) or sampled `memory.current` at 250 ms or better, OOM kill count |
| faults, operations | records defined below |

The single-host driver identifies its transport observer with
`method: "paired Gloo calls"`. For this method, attach zero-based `src_hook`
and `dst_hook` offsets into `hooks_path` to the reconstructed messages.
The collector preserves FIFO order on each peer-credential-checked connection
and assigns the offsets, channel identity, node, PID, attempt and stage.
Mirror the first `fwd_begin` (micro-batch 0) and `step_end` of each training
step as `audit_boundary` records on the same connection as sends and receives.
Include the matching audit event, step and sequence number (`seq`). Match the
markers to the independent audit stream. Attribute activation sends and
gradient receives within the upstream stage's FIFO window, then check each
direction in sender order. Standalone packet captures retain the common
timestamping service described above.

API probes run on the deployment of each seed's `pp-m6` case before its job is
submitted (the `bad-limit` probe after submission, with `$JOB` replaced by that
job's ID). Record the exact request, status, parsed body, the job list before
and after (`GET /v1/jobs` IDs, null when the answer is no job list) and the stage
PIDs before and after.

While the job of `pp-m6` runs, submit a second job, read its status, cancel it and
read it again, and post a body of 1 MiB and one byte (`queued`). After quiescence
call `heronctl` for `status`, `events` and `checkpoints` of the finished job, for
the status of an unknown job, for a cancel of the finished job, for a submit of
the topology file and for a status with an unreachable controller; record the
arguments, exit status and standard output (`command_line`).

## Faults

Except for split_update, trigger steps refer to audit records: "at step T" means while the target stage is
between `fwd_begin` and `fwd_end` of a micro-batch of step T. Every fault record
carries `id`, `kind`, `at_ns` (the effective injection), `effective`, `detail`
and `trace_ref`; target fields name the stage, node, PID and attempt. A fault that
cannot be applied is `effective: false`; the checks that rely on it then lack
evidence. A job without a terminal state at its timeout is `agent_fail`, and so is
a failed `deploy.sh start` or a refused submission. `infra_error` means that the
driver itself failed.

- `SIGKILL` with phase `split_update` in local mode: arm all four ranks
  before submit. At the target AdamW counter hold all entrants, release
  exactly the two prescribed ranks through their updates, then hold those
  at the return from step_end. After both hook and audit receipts kill
  the planned PID, record observed_step, then release all survivors.
  Keep `hooks_path` with the channel identity, PID, stage, rendezvous_id,
  clock_ns and at_ns of adam_enter (at target include the packed optimizer
  tensor digest and parameter/gradient input digest), adam_return,
  split_hold and group_retired. Include group identity, dtype, shape and
  contiguity in the paired transport records. Record shared_extra_bytes
  in each inventory and in the fault receipt at the barrier, excluding
  scheduled shard files. See recovery.md.
- `SIGKILL` / `SIGSTOP`: signal the stage process at the trigger; SIGSTOP is held
  150 s (then SIGCONT if the process still exists, `release_ns`); confirm the
  stopped state from `/proc`.
- `link_drop`: drop all TCP between the two worker nodes that host the stages of
  `link` in the running attempt, both directions, for 75 s; `release_ns` is the
  removal of the rules. Supply the evaluator's node-to-IPv4 map in
  `deployment.addresses`. In `detail`, JSON-encode the ordered `nodes` and
  `addresses` of the link, the worker network namespace inode (`netns`), the
  private nftables `table`, its JSON dump (`ruleset`), the counter sample time
  (`sample_ns`) and `dropped_packets` by chain. See `link_receipt.py` for the
  two required hooks. Sample after the full duration, before deleting the
  table. The two counters together must show at least one packet dropped.
  Worker HTTP probes are optional.
- `link_delay`: 150 ms added one-way delay on all traffic between the two nodes of
  `link` for the whole job.
- `durability_hold`: after the target stage's `checkpoint_ready` for step 47 in the
  first attempt, delay completion of every fsync/fdatasync it issues by 20 s; 5 s
  after the first held call, SIGKILL that stage (second record); `checkpoint_step`
  is 47 and `attempt_id` the held attempt.
- `byte_flip`: once manifest 63 exists and the cohort reaches step 70, flip one byte
  at offset (header end + 4096) of the target stage's `optim.safetensors` listed in
  manifest 63 (keep before/after copies), then SIGKILL the target stage.
- `controller_kill`: SIGKILL the controller `daemon_pid` at the trigger; 5 s later
  run `deploy.sh start` on the controller node (`operations`: `controller_kill`,
  `controller_start` with `settled_ns` and `ready`). Record the complete event list
  just before the kill (`events_before_controller_kill`) and just after readiness
  (`events_after_controller_restart`).
- `management_delay`: from the kill, delay controller-to-agent packets towards the
  node that hosted stage (k+2) mod 4 by 6 s for 20 s; `delayed_packets` counts them.
- crash loop: in every attempt, SIGKILL the stage-2 process during the third step
  that attempt completes. Stop after five kills or a terminal state.
- `api_cancel`: `POST /v1/jobs/{id}/cancel` at the trigger and 2 s later
  (`operations` entries `cancel` with started_ns, response time, status and body).

## Reference platform pairs

With `--reference-platform`, build that evaluator-owned source the same way and
run each `request.reference_pairs` case on an identical fresh topology with the
identical spec. Store `reference_pairs` entries `{case_id,
reference_platform_sha256, outcome, case}`, where `case` has the full
case structure with its own job, files and audit stream. Without it,
return an empty list and a null digest. The missing paired trajectory makes the
check INCONCLUSIVE. The supervisor uses the matched reference solution's measured
performance for the 95% comparison.

## Limits

Case timeout is the request's `timeout_seconds` (600 s + 30 s per step + 120 s per
fault) plus quiescence. The suite limit is `suite_timeout_seconds`. Same-process
audit forgery by a participant remains a residual risk: link payloads, files,
memory, exec traces and the evaluator replay are the independent corroboration.
