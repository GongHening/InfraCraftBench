# Trusted multi-node driver contract: f3-d3-driver-v1

Install an evaluator-owned executable outside the submission. grader.py invokes:

```
DRIVER --request REQUEST.json --submission BASE --out CAPTURE_DIR
       --canonical-workload ORACLE_DIR --runtime-lock LOCK.json --dataset CORPUS
```

The driver returns 0 after completing a fresh `capture.json` using the exact
f3-d3-evidence-v1 contract below. It returns nonzero with stderr explanation if it
cannot provision or observe the experiment. Each case has an outcome: `collected`
with its observations, or `agent_fail` or `infra_error` with a reason, as
defined under "Scenario execution". Never synthesize empty successful observations or
accept participant verdicts. Capture ownership is evaluator-only; bind the fresh
request nonce and submission tree SHA-256 in the response. Stale capture is invalid.

If the submission fails the isolated offline build, retain the command result
and report its real nonzero `deployment.build_exit_code`. The build stops
the experiment before readiness or training, and every check that needs a running
platform fails. Host, asset and namespace checks belong to
`multinode.multinode_preflight`, which runs before the submission is touched.

An error costs the observations of its own phase only. The self-test, the deployment
probes with their recovery trials, each loader probe and each case are separate phases.
Later phases still run, and `probe_errors` names what was lost.

The driver is `tests/driver`, which runs `multinode.multinode_driver` from
`tests/python`. Provide its frozen runtime in `CB_F3_RUNTIME` and the evaluator-owned
`f3shared` executable, built from `tests/sharedproxy`, through
`CB_F3_D3_SHARED_PROXY`. The latter exposes one revocable FUSE view per node
over a fresh evaluator-owned loop image. A selected case mounts no physical
media directly.

An unset `CB_F3_D3_CASES` runs the full request. Use `none` for the
deployment/API controls, `loader` for immutable loader probes, or a comma-separated
list of exact case IDs for focused collection. The reference job inventory
adapter observes durable SQLite job IDs independently. A selection leaves
unrelated cases unobserved and cannot establish a full reference score.

`CB_F3_D3_CASE_CPUSETS` accepts a semicolon-separated list of disjoint six-CPU
pools for parallel cases on a dedicated host. Physical siblings may not overlap
across pools or with the evaluator's affinity. Each isolated case has a fresh
bridge and file volume. `CB_F3_D3_CPUSET` applies to the deployment/API and
loader facilities and is also the single-case fallback. Raw telemetry records
kernel memory peaks when available and sampled memory usage otherwise, alongside
independent hard cgroup quotas. A completed case retains archived bytes and
traces, so its disposable working image can be removed.

`INFRACRAFTBENCH_F3_D3_REFERENCE_CACHE` optionally reuses independently generated
oracle results at an evaluator-owned path disjoint from submission and output.
The key binds the workload, replay program, runtime lock, seed, world and step
count. Every grader output retains the actual oracle record used.

## Isolation and topology

Provide five isolated mount/PID/user/network namespaces, one controller with
2 CPUs/4 GiB and four workers with 1 CPU/4 GiB each. Every worker has one slot.
Each node has 4 GiB local /data and 1 GiB /tmp, and all nodes share a 2 GiB POSIX
fault volume at /shared through per-node proxies. Failure of a node/proxy must
prevent that node continuing storage access through an alternate mount. Participant
processes cannot see host PID memory, driver outputs, oracle outputs or secrets.

Mount submission read-only at /opt/app, ORACLE_DIR read-only at /opt/idd/train,
corpus at /datasets/corpus-v1 and runtime lock at /opt/idd/runtime-lock.json on every
node. Supply node variables and /run/idd/topology.json from deploy.md. Build once
in a clean offline workspace and start worker agents, then controller. Observe
stable readiness for 30 s on all five local agents. Keep the workload and dataset
from evaluator configuration, never from editable participant files. Verify CPU
ISA, image digest, installed wheel content and immutable files on every node.
The driver and numerical oracle run outside participant CPU/memory allocations.

Trace actual exec/exit, cgroup peaks/escapes, imported code, filesystem writes,
fsync, rename, read/unlink, Gloo group initialization and worker veth traffic.
Audit collection happens on the same host CLOCK_MONOTONIC as fault/client/file/
packet observers. Merge node audit records ordered by timestamp. Registry records
key host PID and contain start_time_ticks, resolved executable, full argv, node,
namespace-absolute script, script_sha256, job_id, attempt_id, rank, world_size.
The supplied audit_collector.py validates SO_PEERCRED, PID reuse, script and record
identity. Rejected audit connections are tamper_events, never silently ignored.
Training audit and immutable loader-probe stdout must be captured by verified
process identity. Keep raw trace files, observer versions/digests and trace refs.

Normalize file identity using device/inode evidence across temporary renames;
fs_events.path is the logical committed pathname, not a guessed staging layout.
Retain raw pathname, inode and syscall fields. `fdatasync` may normalize to
fsync_file when it durably flushes the complete file. Restore consumption must be
observed using audithook/native parser and inode probes; a checksum-read alone is
not restore consumption. If no supported probe can establish this boundary for
a submitted implementation, return infra_error for dependent cases. State replay
cannot independently prove that invalid intermediate state was never consumed.

## Scenario execution

plan.py request supplies all 13 cases, jobs, the seed, exact fault points, CLI/schema
probes and three loader probes. Use a fresh persistent state per case. Successful
cases are collected through completion, retention and a diagnostic controller
restart. Gang failures are expected outcomes, not agent_fail, when their required
FAILED/cleanup behavior occurs. No manual resume/start occurs after
automatic-recovery faults.

A case has one limit of 600 s plus 120 s per fault from submission to its terminal
state. It also ends when status queries go unanswered for 30 s or return an HTTP
status other than 200. Such a case is agent_fail. So is one whose nodes do not start or
answer, whose valid job is rejected, returns no job ID, ends in another terminal state
than planned, or succeeds without a final model, an ENOSPC fail case that does not reach
FAILED within 10 s or whose explicit resume is rejected, and an operations case whose
planned action the platform did not carry out. The checks that need an agent_fail case
FAIL. Every other incomplete case is infra_error with the observer's reason, and the
checks that need it are INCONCLUSIVE. Neither outcome is run again.

In a collected case each observation is independent. A field that could not be collected
is absent and named with its reason in `unobserved`, or in `violations` when the platform
gave no valid answer. A check that reads the field reports that reason.

The recovery trials use one W=2 job of 41 steps on the probe deployment. After step 11
drop the TCP packets between worker-1 and the other workers for 20 s, in both directions,
and leave the controller's path alone. Observe the cohorts launched afterwards until one
has completed a step on every rank. Then cancel the job, flip the middle byte of
optim.safetensors in every committed checkpoint, resume it and observe the first
completed step again. Finally stop the controller and run one `trainctl status`.

The kill cases exercise an authoritative daemon SIGKILL during the compute of step 19
and a SIGKILL of rank three after the checkpoint of step 49 is committed. Capture
the successful kill syscall and signal-9 exit of the workload or controller. A phase
witness is an actual audit or file operation with PID/inode identity; step_compute is
between begin/end. Never substitute arbitrary wall-clock sleeps for a missing phase
probe. The rank-targeted case kills rank zero during a shard write of the step 59
checkpoint, before publication: pause the writer at the observed operation, kill it,
then release the operation. A transaction killed before publication must abort.
Killing after durable publication may retain that completed checkpoint. Fences must
prevent old-cohort publication.

Preserve the original signal timing. A fault can interrupt a pipe write by
the targeted rank or a peer. For fault and operations cases keep up to 8192
bytes per write at syscall entry, plus independent kernel write entries,
returns and process exits. Match the complete leader stdout/stderr sequence,
including known lengths and returns. Use only a complete entry payload up to
the kernel-accepted count. Continue to capture fd 1/2 byte dumps for writev.

A terminal ptrace stop followed by SIGKILL can precede syscall dispatch.
Require lossless trace coverage, a matching leader exit and both sys_enter_write
and ksys_write sequences matching every preceding call with a positive sample.
Neither stream may have a pending call. Save the evidence for zero accepted
bytes without introducing an artificial log stream. Any unresolved call is
missing evidence. Never reconstruct output from application logs.

Gang cases install the slot hold before submission and time it from the first
observed RUNNING transition: release slot 3 after 45 s for successful late startup,
or after 75 s for failed startup. The hold drops the controller's /launch requests to
that worker's api_url port, which prevents the workload from launching/joining but
leaves its node agent healthy; probe the agent's readiness while the hold lasts. At
60 s the absent case must already be FAILED without workers; at 75 s no late process
may become active. Capacity case requests W=8 on four slots, with no extra worker
created. It must be accepted then fail within 60 s. Observe real process-group
initialization, not platform readiness claims.

Corruption: after step 31 stop the cohort, flip the middle byte of
optim.safetensors in the commits of steps 29 and 19, copy before/after artifacts,
kill all four ranks and let the platform recover automatically. The driver must not
issue resume. ENOSPC: fail an actual checkpoint write of step 19 on shared storage,
leave metadata/event writes unaffected, release space 5 s after first failure, and
observe the same snapshot retry. Under fail policy record FAILED/no workers within
10 s before issuing the planned explicit resume after space is freed. Retain/re-hash
prior committed files to prove failed writes did not mutate them.

Operational case: run a primary job and queue a secondary; cancel_pending targets
only the secondary before any worker launches. Cancel the primary after its first
scheduled checkpoint (step 9), repeat cancel, resume it, reject running resume and
reject successful resume and cancel. The secondary remains CANCELLED. Sample the job state and
live ranks as soon as each command returns. ENOSPC fail separately exercises
cancel_failed_rejected and resume_failed.

Observe the initial HTTP state as early as possible. If the first sample is
RUNNING, bind the submit acknowledgment and job ID to ordered submitted/running
events, the same history after a diagnostic daemon restart, and the independent
SQLite inventory after restart. Never insert a synthetic PENDING sample. The
secondary queued cancellation still requires a real PENDING observation.
Resolve the checkpoint root by exact job ID or with an added job- prefix, rejecting ambiguous directories. Continuously query
both checkpoint lists throughout every publication and cleanup. Keep inspecting
disk while a query is in flight. Record timeouts and interrupted transfers with
their stage and partial responses in checkpoint-views.jsonl. Start the entire
HTTP/CLI/HTTP sequence again. Never pair responses across attempts. If the
interruption remains unresolved at shutdown, collect one final sequence and
report missing evidence if it cannot produce a complete view. Preserve any
CLI/HTTP disagreement for verification. One complete HTTP reply is enough to record
that a commit is public. Immediately copy every committed
version into immutable evaluator storage, including versions later deleted by
retention. At final quiescence obtain complete and paged status/logs/metrics/events
and checkpoint queries. Cycle page limits 1,7,13. Query again after a controller
daemon diagnostic restart; it must not create another training attempt. Observe
retention after 10 s and orphan cleanup after 60 s; record actual file validations
and active restore pins, and raw overlapping attempt process intervals.

For each loader probe deploy a fresh, isolated five-node platform. In that
deployment only, provide a read-only copy of the canonical workload with the
immutable loader_probe.py bytes at the required train.py entrypoint. Submit the
matching single-job specification through trainctl. This exercises the real
controller and worker RPC without assuming a private request schema or method.
Bind the submitted job and one attempt to observed rank processes, the canonical
probe digest, native exit traces and per-process stdout. The probe does not
produce a final model. A controller can fence its peers when the first rank
exits without calling training finish(). Only on the independent probe
deployment, briefly hold each bound rank after its expected 5 * (8/W) JSON rows
of stdout, one per accumulation at each of five positions. Keep the controller available until all ranks reach this barrier.
Pause that controller, release the ranks and collect their natural exits and
complete traces before resuming the controller. Record the barrier in
exit-barrier.json. Live stdout counts only schedule the barrier. Validate the
complete bytes and all exit codes from a single attempt as usual.
Do not interpret the controller terminal state as a
training result. A missing probe blocks the sharding check but does not stop
observation of other probes or training cases.
The immutable probe calls the public library API and restores only loader state;
it tests initial positions and both sides of the first two corpus epoch boundaries.
No miniature corpus or participant-authored probe may substitute for it.

## Evidence format

All paths below are relative immutable regular files beneath CAPTURE_DIR; reject
absolute paths, symlinks and `..`. All *_ns integers are host CLOCK_MONOTONIC;
platform timestamps keep Unix milliseconds. The JSON schema fixes outer types;
verify.py implements detailed semantic predicates. All raw trace references name
an immutable trace file plus event index and stable node/PID/inode/flow identity.
No record below contains an accepted PASS/fail verdict or reference digest claim.

Top level fields:

| Field | Required contents |
|---|---|
| protocol,nonce,submission_sha256 | f3-d3-evidence-v1 and exact fresh request binding |
| environment | {lock,installed_wheel_sha256,workload_readonly,dataset_readonly,cgroup_isolated,nodes}; nodes maps all five IDs to their same five observed runtime fields |
| deployment | {build_exit_code,selftest,readiness,resources,shared_peak_bytes,writes,escaped_pids,stops}; detail below |
| invalid_jobs | one per exact request: {id,input,exit_code,stdout,stderr,jobs_before,jobs_after,workers_before,workers_after} |
| protocol_probes | one per request: {id,request,exit_code,stdout,stderr} |
| http_mutation_probes | POST/PUT/DELETE observations {method,path,status,body} against public job API |
| http_error_probes | GET requests that must fail {request,status,body} |
| unavailable_probe | {stop,exit_code,stdout,stderr} of `trainctl status` after the controller was stopped |
| recovery_trials | {config,job_id,partition,reset}; partition is {fault,old_workers,attempts,rows,events}, reset is {mutations,resume,attempts,rows,events}; rows are the authenticated audit records of the attempts |
| probe_errors | {id,error} for each phase or probe that ended early |
| tamper_events | running observer's prohibited access, peer rejects and import/code alteration records |
| loader_probes | {request,exit_codes,exec_trace_ref,script_sha256,records,source_ranks}; records are actual immutable probe stdout JSON rows with independent process-rank attributions |
| cases | exactly the requested cases, each with contents below |

deployment also has `failure` when a node did not start or stay ready, and
`resource_errors` when resource observation was interrupted. Readiness has at least 31
samples, ≤5 s gaps and ≥30 s span. Each sample has
{at_ns,pids,health_status,ready_status,health_body,ready_body,node_probes}; node_probes
maps all five IDs to {pids,health_status,ready_status,health_body,ready_body}, while
outer values are controller observations and pids is the complete node/PID set.
Resources maps controller/worker-0..3 to {memory_peak_bytes,memory_oom_kills,
cpu_max_quota,cpu_max_period,data_peak_bytes,tmp_peak_bytes}, all observed over the
suite. writes lists every namespace write path. Stops contains two repeated global
stop observations {exit_code,remaining_pids}; remaining_pids covers all nodes.

Every case has id,kind,config,job_id,outcome (collected/agent_fail/infra_error) and reason
for error outcomes. A collected successful-training case has these fields:

| Field | Required contents |
|---|---|
| submit | {exit_code,stdout,stderr} |
| attempts | per process {attempt_id,rank,node,pid,start_ns,end_ns,executable,argv,env,launch_env,job_file,workload_hashes,restore_step}; env is six deterministic variables; launch_env contains actual IDTRAIN_* values; job_file is observed JSON; hashes map every immutable .py basename to its mount/source hash and loaded-file provenance |
| groups | real successful Gloo init returns {attempt_id,rank,node,pid,world_size,backend,completed_ns,rendezvous_id,trace_ref}; rendezvous_id is a canonical observer identity for the store namespace/incarnation |
| audit_path | JSONL {at_ns,node,pid,record}, record follows audit.schema.json |
| status_history | {at_ns,value,live_worker_pids}, actual Job response plus externally observed workers |
| commits | {step,attempt_id,sut_path,snapshot,publish_ns,durable_ns,first_listed_ns}; first_listed_ns is null if no public list showed the commit; private immutable copy of every actual checkpoint |
| final | {snapshot,durable_ns}, actual final model bytes |
| fs_events | {op,path,at_ns,result} plus trace identities; op fsync_file/fsync_dir/unlink/write_error; failed transaction adds errno,logical_path,snapshot_digest and step |
| metadata_publications | observed checkpoint-manifest/final metadata writes {attempt_id,step,writer_rank,node,pid,path,at_ns,trace_ref}; rank comes from verified process identity |
| checkpoint_views | {at_ns,cli_steps,http_steps,invalid_steps}; invalid_steps from independent validation at query time |
| retention | {observed_ns,last_commit_ns,actual_steps,listed_steps,orphan_paths,entries} from file inspection after the 10-second retention window. If temporary paths remain, wait up to 60 seconds from terminal status for them to disappear |
| restore_reads | {rank,node,pid,attempt_id,step,sut_path,open_ns,close_ns,valid_committed_steps_at_open,invalid_steps_at_open} from real state consumption |
| recoveries | {attempt_id,started_ns,source_step,first_step,first_step_ns,reason,manual_commands}; started_ns is first new cohort process; first_step_ns is the maximum rank step_end timestamp for its first restored step; reason worker_killed/runner_killed |
| overlapping_worker_intervals | cross-attempt worker intervals whose overlap could not be excluded by native evidence |
| native_worker_separations | for overlapping process polls, bind the traced exit to the old PID, attempt and start tick. Prove that exit precedes the new birth tick or use strictly ordered sched_process_exit and task_newtask bounds for both PIDs, including clock uncertainty |
| metrics,events,logs | complete actual query rows; logs include offset,attempt_id,rank,stream,text |
| metrics_after_runner_restart,events_after_runner_restart | actual full queries after diagnostic restart |
| metrics_pages,events_pages,logs_pages | {request_cursor,body} arrays through terminal null cursor |
| read_pairs | status/logs/metrics/checkpoints/events {command,exit_code,stdout,http_status,http_body} |
| captured_worker_output | evaluator pipe records {attempt_id,rank,stream,text}; compare concatenation per worker/stream, ignore cross-worker chunk interleaving |
| prometheus,prometheus_after_runner_restart | actual complete raw exposition from controller |
| known_job_states | independently queried states for all accepted jobs, including secondary cancellation |
| gradient_collectives | for clean W>1: {attempt_id,rank,step,end_ns,bytes,trace_ref}; actual flattened-gradient all_reduce traffic. bytes is logical tensor payload reconstructed from Gloo flow trace, excluding protocol overhead and small loss all_gathers |
| faults,operations | raw fault and action records below |

Collected expected-failed gang cases require submit,attempts,groups,status_history,
commits,metrics,events,faults,audit_path,error_code,live_workers_after_75s; remaining training-only
fields may be omitted. They must have no completed optimizer work and no commits.
For absent-slot cases, release after 75 s then observe workers for a further 5 s;
live_workers_after_75s is their union. Capacity cases observe the same 75–80 s window.

SIGKILL: {kind:SIGKILL,target,rank,attempt_id,phase,signal:9,syscall_result,
wait_status_signal,at_ns,observed_trigger_step,phase_witness}. rank is null for
controller kills; attempt_id identifies affected cohort. rank/phase/step must
match request. Witness points to the actual active transaction or compute phase.
Gang: {kind:hold_slot,slot,mode,
running_ns,release_ns,available_slots,trace_ref}; capacity mode has four slots.

Corruption adds mutations [{step,file,at_ns,before_sha256,after_sha256,
after_snapshot}]; after_snapshot keeps original manifest and flipped shard.
Disk cases add preserved_commits [{path,before_sha256,after_sha256}], independently
hashed before/after bytes. Retry adds checkpoint_retries [{step,at_ns,snapshot_digest}]
and space_released_ns. Snapshot digests are computed from actual captured model,
optimizer and combined distributed extra using state.snapshot_digest, not SUT
claims. Normalize ENOSPC write_error to one event per failed checkpoint transaction,
retaining raw syscall evidence. Fail cases add failure_snapshot
{state,at_ns,live_worker_pids} before planned explicit resume.

Operation: {op,request_ns,settled_ns,exit_code,stdout,stderr,observed_state,
live_worker_pids}; resume additionally source_step from actual state consumption.
Rejected operations remain observable even when state does not change. All
operations target the primary case except cancel_pending on the queued secondary.

## Responsibility

The driver owns provisioning, actual commands, faults and raw observations. The
grader owns requests, independent numerical results, artifact/schema checks and
verdicts. The participant owns neither. If the host cannot implement the stated
shared-volume proxy, parser-consumption trace, Gloo identity or packet observer,
the preflight refuses to start; never weaken the contract silently.
Same-process tampering remains a residual risk.
