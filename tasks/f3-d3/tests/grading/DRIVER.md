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
The driver's own collector takes the peer from SO_PEERCRED and checks PID reuse,
script and record identity against the registry. Rejected audit connections are
tamper_events, never silently ignored. Training audit and immutable loader-probe
stdout must be captured by verified process identity. Keep raw trace files, observer
versions/digests and trace refs.

Normalize file identity using device/inode evidence across temporary renames;
fs_events.path is the logical committed pathname, not a guessed staging layout.
Retain raw pathname, inode and syscall fields. `fdatasync` may normalize to
fsync_file when it durably flushes the complete file. Restore consumption must be
observed using audithook/native parser and inode probes; a checksum-read alone is
not restore consumption. If no supported probe can establish this boundary for
a submitted implementation, return infra_error for dependent cases. State replay
cannot independently prove that invalid intermediate state was never consumed.

## Scenario execution

plan.py request supplies all 14 cases, jobs, the seed, exact fault points, CLI/schema
probes and three loader probes. Use a fresh persistent state per case. Successful
cases are collected through completion, retention and a diagnostic controller
restart. Gang failures are expected outcomes, not agent_fail, when their required
FAILED/cleanup behavior occurs. No manual resume/start occurs after
automatic-recovery faults, except the start of every node after a loss of power.

After submission returns a job ID and the case observers are set up, allow 600 s plus
120 s per planned fault to reach a terminal state. This clock runs through power outages.
End the case if a job status query returns an HTTP status other than 200 or the job state
remains unreadable for more than 30 s. A power loss resets this separate 30 s timer.
Resume polling after the last `deploy.sh start` returns.
Record either timeout or a non-200 status as `agent_fail`. The same applies to a case
whose nodes do not start or answer, whose valid job is rejected, returns no job ID,
ends in another terminal state
than planned, or succeeds without a final model, one whose nodes do not come back after a
loss of power, an ENOSPC fail case that does not reach FAILED within 10 s or whose explicit
resume is rejected, and an operations case whose planned action the platform did not carry
out. The checks that need an agent_fail case FAIL. Every other incomplete case is
infra_error with the observer's reason, and the checks that need it are INCONCLUSIVE.
Neither outcome is run again.

In a collected case each observation is independent. A field that could not be collected
is absent and named with its reason in `unobserved`, or in `violations` when the platform
gave no valid answer. A check that reads the field reports that reason.

The recovery trials share one W=2 job of 41 steps on the probe deployment and the
same 600 s plus two fault extensions as the other two-fault jobs. After step 11
drop the TCP packets between worker-1 and the other workers for 20 s, in both directions,
and leave the controller's path alone. Observe the cohorts launched afterwards until one
has completed a step on every rank. Then cancel the job, flip the middle byte of
optim.safetensors in every committed checkpoint, resume it and observe the first
completed step again. Finally stop the controller and run one `trainctl status`.

Gang cases install the slot hold before submission and time it from the first
observed RUNNING transition: release slot 3 after 45 s for successful late startup,
or after 75 s for failed startup. The hold drops the controller's /launch requests to
that worker's api_url port, which prevents the workload from launching/joining but
leaves its node agent healthy; probe the agent's readiness while the hold lasts. At
60 s the absent case must already be FAILED without workers; at 75 s no late process
may become active. Capacity case requests W=8 on four slots, with no extra worker
created. It must be accepted then fail within 60 s. Observe real process-group
initialization, not platform readiness claims.

Operational case: run a primary job and queue a secondary; cancel_pending targets
only the secondary before any worker launches. Cancel the primary after its first
scheduled checkpoint (step 9), repeat cancel, resume it and reject running resume. Then
deliver the disk-full fault of the plan: once its write has failed and the space is free
again, cancel the primary (cancel_blocked). The ranks are waiting then, since a retry comes
at least 60 s after the failure. Resume the job (resume_blocked) when it is CANCELLED, also
when that took longer than allowed, or FAILED, when the platform had given it up. Reject
successful resume and cancel. The secondary remains CANCELLED. Sample the job state and
live ranks as soon as each command returns. ENOSPC fail separately exercises
cancel_failed_rejected and resume_failed.

Time submit from launch through command exit, independently of HTTP polling. Stop a
valid submission that exceeds 60 s and record an agent failure for that case.
Observe the initial HTTP state as early as possible. If the first sample is
RUNNING, bind the submit acknowledgment and job ID to ordered submitted/running
events, the same history after a diagnostic daemon restart, and the independent
SQLite inventory after restart. Never insert a synthetic PENDING sample. The
secondary queued cancellation still requires a real PENDING observation.
Resolve the checkpoint root by exact job ID or with an added job- prefix, rejecting
ambiguous directories. Continuously query both checkpoint lists throughout every
publication and cleanup. Keep inspecting disk while a query is in flight. Record
timeouts and interrupted transfers with their stage and partial responses in
checkpoint-views.jsonl. Start the entire HTTP/CLI/HTTP sequence again. Never pair
responses across attempts. If the interruption remains unresolved at shutdown, collect
one final sequence and report missing evidence if it cannot produce a complete view.
Preserve any CLI/HTTP disagreement for verification. One complete HTTP reply is enough to
record that a commit is public. Immediately copy every committed version into immutable
evaluator storage, including versions later deleted by retention. At final quiescence
obtain complete and paged status/logs/metrics/events and checkpoint queries. Cycle page
limits 1,7,13. Query again after a controller daemon diagnostic restart; it must not
create another training attempt. Check every durable publication against the removal
times of excess valid generations, allowing 10 s for cleanup after publication or the
last active restore pin. Match incomplete names and inodes to their removal times and
allow 60 s after recovery. Also record a final inventory and overlapping process intervals.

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
of stdout, one per accumulation at each of five positions. Keep the controller available
until all ranks reach this barrier. Pause that controller, release the ranks and collect
their natural exits and complete traces before resuming the controller. Record the barrier
in exit-barrier.json. Live stdout counts only schedule the barrier. Validate the
complete bytes and all exit codes from a single attempt as usual.
Do not interpret the controller terminal state as a
training result. A missing probe blocks the sharding check but does not stop
observation of other probes or training cases.
The immutable probe calls the public library API and restores only loader state;
it tests initial positions and both sides of the first two corpus epoch boundaries.
No miniature corpus or participant-authored probe may substitute for it.

## Faults

Faults run in plan order. Each needs a phase in an attempt that started after the previous
fault. Preserve one record per planned fault even if an observation fails. For a missing
injection record `undelivered` and distinguish a proved submission `violation` from an
observer error. A checkpoint gate still absent after the observer's 30 s budget is missing
evidence. That budget is internal to the collector. A later fault can still be attempted
when its predecessor did not reach its phase.

A phase witness is an actual audit or file operation with PID/inode identity. Never
substitute arbitrary wall-clock sleeps for a missing phase probe.

| Phase | Moment |
|---|---|
| step_compute | Every rank has reported the step_begin of the trigger step, and none its step_end |
| shard_write | The write that completes the model shard of the trigger step's staging directory is held |
| before_publish | The flush of the staged manifest is held; every shard and the manifest are complete |
| published | The rename that names the checkpoint has taken effect, and its reply is held, so that no flush of the job directory can have followed |
| after_commit | Every rank has reported checkpoint_done for the trigger step |
| completion | The first removal or rename in the job directory after the last commit has taken effect, and its reply is held |
| relaunch | At least one replacement rank is live and the complete launch for the last distinct worker target is held by the evaluator |

A held operation belongs to the FUSE view of worker-0. Its caller must be a thread of rank
zero. A signal to that rank acts when the operation returns, so release the operation right
behind the signal. When a different rank is killed before publication, keep the
manifest flush held until the target's exit is observed. Check the trace for any
publication of the old staging directory, including a transient rename.

**Process kill.** Establish the original node, PID and start tick. Use the open pidfd to
signal that process and record exit and wait evidence. A controller kill targets the
authoritative daemon identified by `deploy.sh status`. A checkpoint interrupted before
publication must abort. After the rename it may be completed or removed, but becomes a
commit only after a directory flush. The sole exception to observing signal 9 is the
`completion` phase. If rank zero has already exited, preserve its identity plus the
kernel observation of absence or exit. A mismatched node, a reused PID or an arbitrary
failure to read process metadata cannot establish that exception.

**Controller takeover.** Arm the evaluator's relay before killing the rank. It observes
the controller's connections to the advertised worker endpoints in this deployment alone.
Identify plain HTTP `/launch` by path, independently of the method or submission-specific
body. The fourth distinct destination is the hold target (`hold_order`). This allows
sequential as well as parallel startup. Keep the complete selected request in memory.
Record only its size, digest and endpoint and timing observations.

Kill the controller only once another rank of the partial replacement cohort is live.
Wait for the first process of a different successor attempt on another worker. Forward the
original bytes to the held worker, witness an increase in TCP acknowledged bytes equal to
the complete request, and only then allow the new launch at that endpoint. An acknowledgment
proves delivery to the worker's TCP stack. It says nothing about application acceptance.
Correlate successful training execs with authenticated rank identities, including starts
between process polls. Check for an unexpected start on the held worker or a resurrected
old attempt throughout recovery.

The relay recognizes HTTP/1.0 and HTTP/1.1 requests, including chunked HTTP/1.1 bodies.
It reads up to 64 KiB of headers including the request line and can retain up to 16 MiB
for the entire request including framing. It forwards other traffic. These observation
limits do not impose a payload limit on submissions. An unsupported frame, an unobserved
cohort, a new launch order that requires the blocked worker first or a missing acknowledgment
can prevent this observation. Preserve `late_unobserved` or the collector error and all available timing.
The check needs both takeover and delivery evidence. The evaluator's own hold cannot by
itself establish that a submission missed its deadline.

**Stopped rank.** Record a successful SIGSTOP immediately, release the file gate and
take two consecutive, complete observations of the same nonempty set of stopped threads.
Include the group leader and verify the start ticks and node. Wait for the process to
exit. If it survives, cleanup uses the original pidfd, including when collection fails.
A cleanup SIGCONT cannot establish recovery. The cleanup wait of 45 s does not extend the
30 s launch or 90 s first-restored-step deadline.

**Loss of power.** After the preceding checkpoint, collect client-visible state and queue a second
job ahead of the first cut. Use the complete rank audit for the affected attempt to confirm
all ranks began the target step and none had finished it at the cut. At the second cut,
query the state with the unflushed rename held. Bind that rename and its rollback to the
same caller, paths, inode and file trace. Freeze and kill the platform processes on all five nodes, release the file
gate, empty each `/tmp` and roll back names without a subsequent directory flush under
`/shared`, `/shared/ckpt` and the job directory. Correlate the publication and rollback
with the affected attempt. Keep the two cuts and their evidence separate.

Run `deploy.sh start` on each node in original order. Verify endpoint continuity, process
identity and health. The last successful start command's return time anchors recovery,
even when a later probe establishes readiness. Check both jobs and cancel the queued
job after the first cut. Preserve already visible results, including individual log records.
A missing response during the actual outage is expected. A failed or malformed page
outside that interval needs attribution to the service or the collector.

For this case only, the proxy also observes each node's separate 4 GiB `/data`
volume. Save the contents of a regular file on each successful fsync or fdatasync
and on synchronous writes. After all processes exit, restore each surviving inode
to those bytes, or to zero bytes if there was no flush. Verify the result through
the node's mount before starting any node. Record each node's checked_ns, files,
flushed and restored in `local_volumes`, including before and after digests of
changed files. This model retains local directory names. The shared-volume trace
independently establishes the ordering of publication and directory flushes.

Corruption: stop the cohort after the trigger step, change the first or the middle byte of
the named file in each named checkpoint, copy before/after artifacts, kill all ranks and
let the platform recover automatically. The driver must not issue resume.

ENOSPC: identify the write completing the staged extra-state JSON across sequential
requests. Reconstruct the snapshot from the held request and already written bytes.
Fail that write on shared storage, leave metadata and event writes unaffected and
release space 5 s after the first failure. Measure backoff to the entry of the first
successful write to the same staging path, including a continuation of extra.json.
Compare the committed retry with the failed snapshot. Under fail policy record FAILED/no workers within 10 s before
issuing the planned explicit resume after space is freed. Retain/re-hash prior committed
files to prove failed writes did not mutate them.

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
missing evidence. Never reconstruct output from application logs. A rank that was
killed before its observer was attached is named in `untraced_ranks`, and its output
is not compared.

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
| recovery_trials | {config,job_id,partition,reset}; partition is {fault,old_workers,attempts,rows,events,recovery_event_views}, reset is {mutations,resume,attempts,rows,events,recovery_event_views}; rows are the authenticated audit records of the attempts |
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
| attempts | per process of the job {attempt_id,rank,node,pid,start_ns,end_ns,executable,argv,env,launch_env,job_file,workload_hashes,restore_step}; env is six deterministic variables; launch_env contains actual IDTRAIN_* values; job_file is observed JSON; hashes map every immutable .py basename to its mount/source hash and loaded-file provenance |
| stray_attempts | the same for processes of another job; empty when the second job never trained |
| groups | real successful Gloo init returns {attempt_id,rank,node,pid,world_size,backend,completed_ns,rendezvous_id,trace_ref}; rendezvous_id is a canonical observer identity for the store namespace/incarnation |
| audit_path | JSONL {at_ns,node,pid,record}, record follows audit.schema.json |
| status_history | {at_ns,value,live_worker_pids}, actual Job response plus externally observed workers |
| commits | {step,attempt_id,sut_path,snapshot,publish_ns,durable_ns,removed_ns,interrupted,first_listed_ns}; a private immutable copy of every checkpoint that became durable. durable_ns is the first flush of the job directory by the thread that renamed. If its process ended before that, the publication is interrupted and durable_ns is the first later flush by anybody; one that was removed before any flush, or that a loss of power took back, is not listed. removed_ns is null while it exists, and first_listed_ns when no public list showed it |
| final | {snapshot,durable_ns}, actual final model bytes |
| fs_events | {op,path,at_ns,result} plus trace identities; op fsync_file/fsync_dir/rename/unlink/write_error; failed transaction adds errno,logical_path,snapshot_digest and step |
| metadata_publications | observed checkpoint-manifest/final metadata writes {attempt_id,step,writer_rank,node,pid,path,at_ns,trace_ref}; rank comes from verified process identity |
| checkpoint_views | {at_ns,cli_steps,http_steps,invalid_steps}; invalid_steps from independent validation at query time |
| retention | {observed_ns,last_commit_ns,actual_steps,listed_steps,orphan_paths,entries} from file inspection after the 10-second retention window. If temporary paths remain, wait up to 60 seconds from terminal status for them to disappear |
| restore_reads | {rank,node,pid,attempt_id,step,sut_path,open_ns,close_ns,valid_committed_steps_at_open,invalid_steps_at_open} from real state consumption |
| recoveries | Per automatic replacement, record {fault,attempt_id,previous_attempt_id,started_ns,source_step,first_begin_step,first_begin_ns,first_step,first_step_ns,reason}. The fault index is null for an uncaused restart. The first process establishes started_ns. The first authenticated step_begin and the latest step_end of the first complete all-rank step are separate boundaries. A step that never begins or never completes leaves its respective fields null. A null source_step denotes initialization or a missing common restore source. |
| recovery_event_views | {histories,polls,last_error}. Each poll has {request_ns,at_ns,clock,history}. The index selects one complete paginated history. The clock records mono_ns, wall_ns and uncertainty_ns. |
| launch_execs | Takeover only. Each {pid,called_ns,exec_ns,trace_ref} binds the public training command to a successful exec. trace_ref identifies file, call_line and exec_line. |
| overlapping_worker_intervals | {old_pid,new_pid,start_ns,end_ns,classification} of cross-attempt worker intervals whose overlap could not be excluded by native evidence |
| native_worker_separations | for overlapping process polls, bind the traced exit to the old PID, attempt and start tick. Prove that exit precedes the new birth tick or use strictly ordered sched_process_exit and task_newtask bounds for both PIDs, including clock uncertainty |
| metrics,events,logs | complete actual query rows; logs include offset,attempt_id,rank,stream,text |
| metrics_after_runner_restart,events_after_runner_restart | actual full queries after diagnostic restart |
| metrics_pages,events_pages,logs_pages | {request_cursor,body} arrays through terminal null cursor |
| read_pairs | status/logs/metrics/checkpoints/events {command,exit_code,stdout,http_status,http_body} |
| captured_worker_output | evaluator pipe records {attempt_id,rank,stream,text}; compare concatenation per worker/stream, ignore cross-worker chunk interleaving. Only the attempt that ran when the power went off may lack the end of its output in the logs |
| untraced_ranks | {attempt_id,rank,pid} of processes that ended before their output could be captured |
| prometheus,prometheus_after_runner_restart | actual complete raw exposition from controller |
| known_job_states | independently queried states for all accepted jobs, including secondary cancellation |
| gradient_collectives | for clean W>1: {attempt_id,rank,step,end_ns,bytes,trace_ref}; actual flattened-gradient all_reduce traffic. bytes is logical tensor payload reconstructed from Gloo flow trace, excluding protocol overhead and small loss all_gathers |
| faults,operations | raw fault and action records below; faults has one row per planned fault, in the order of the plan |

Collected expected-failed gang cases require submit,attempts,groups,status_history,
commits,metrics,events,faults,audit_path,error_code,live_workers_after_75s; remaining training-only
fields may be omitted. They must have no completed optimizer work and no commits.
For absent-slot cases, release after 75 s then observe workers for a further 5 s;
live_workers_after_75s is their union. Capacity cases observe the same 75–80 s window.

### Recovery event timing

An independent reader samples the event history every 250 ms. A second reader requests
a view at the first step of each cohort. Neither blocks training on an HTTP query.
Ordinary runs use the earliest native send of an authenticated `step_begin`. The short
two-rank trials use the authenticated receive time. Every observed prefix must agree
with the complete event history. Exclude the pre-fault prefix and close the window at the
next fault. Match the job, restore source, next step, sequence number and any non-null
attempt ID. An event can establish only one recovery, including when the checkpoint repeats.

An early complete view is direct evidence of visibility. A report can also be emitted at
the last callback immediately before the first step. If the early poll misses it, the first
query initiated after the boundary must contain it and the response must arrive by completion
of that step when it completes. Check the reported time against the independent clock anchors.
Sampling cannot order two events exactly inside that interval. A final history alone cannot
supply the missing observation.

### Fault records

A delivered fault identifies `kind`, `target`, `rank`, `phase`, `observed_trigger_step`,
`attempt_id`, `at_ns`, `phase_witness` and `trace_ref`. The controller and all-node targets
have no rank. The relaunch witness includes a nonempty list of authenticated ranks, the
controller address, the worker endpoint map and the captured request metadata. Keep
`observer_error` and `cleanup_error` separate from evidence of a submission violation.

| Fault | Fields |
|---|---|
| SIGKILL of one process | {signal:9,pid,start_time_ticks,exit_observed_ns,wait_status_signal,wait_trace_ref}. At completion only, a null signal requires the original identity, exit_observed_ns and exit_observation equal to pidfd_open or pidfd_exit. |
| Controller during relaunch | hold records armed_ns, targets, waiting_ns and release_ns. late_request records after_attempt, after_start_ns, delivery and fresh. Bind the source port, worker, path, endpoint, byte count and SHA-256 of the retained launch to its delivery, acked_before, acked_after, sent_ns and arrived_ns. The fresh request has its own source port, header_ns and sent_ns. |
| SIGSTOP | {signal:19,pid,start_time_ticks,stopped_ns,stopped_threads,continued_ns,ended_ns}. Each thread is [tid,start_tick]. |
| Loss of power | {signal:9,killed,killed_by_node,shown,undone,local_volumes,start_ns,ready_ns}. Each killed_by_node entry records pid, start_time_ticks and the corresponding signal at_ns. The client view has {at_ns,end_ns,status,checkpoints,events,metrics,logs}. Rollback records include restored_inode and undone_ns. The last successful start return establishes ready_ns. A failed restart records deploy_error. |
| corrupt_then_kill | {mutations:[{step,file,at_ns,offset,before_sha256,after_sha256,after_snapshot}],kills}; after_snapshot keeps the checkpoint with the changed byte |
| ENOSPC | {dispatch_ns,gate,error,injection,released,preserved_commits,failed_snapshot} |
| hold_slot | {slot,mode,running_ns,release_ns,available_slots,trace_ref}; capacity mode has four slots |

Corruption cases also have all mutations in `mutations`. Disk cases add preserved_commits
[{path,before_sha256,after_sha256}], independently hashed before/after bytes, and
space_released_ns. Retry adds checkpoint_retries [{step,at_ns,snapshot_digest,trace_ref}]. Snapshot
digests are computed from actual captured model, optimizer and combined distributed extra
using state.snapshot_digest, not SUT claims. Normalize ENOSPC write_error to one event per
failed checkpoint transaction, retaining raw syscall evidence. Fail cases add
failure_snapshot {state,at_ns,live_worker_pids} before planned explicit resume.

Operation: {op,job,request_ns,end_ns,settled_ns,exit_code,stdout,stderr,observed_state,
live_worker_pids}. Time cancel and resume to end_ns (command exit) independently
of settled_ns (subsequent observation). Resume also has source_step from actual state consumption.
cancel_pending adds queued_submit, queued_status and primary_status, the answers for both
jobs before the cancellation. Rejected operations remain observable even when state does
not change. All operations target the primary case except cancel_pending on the queued
secondary.

## What each check reads

Every planned fault is judged by one check, so that one defect does not cost several of
them. A check over all jobs looks at each one that came to its end, whatever happened to
it on the way. A job that did not is charged to the check of its fault.

| Check | Cases it needs |
|---|---|
| CHECKPOINT, TRAJECTORY, METRICS, RANKS, SHARDING, DISTRIBUTED-METRICS | The single cases and at least one job in which a cohort was replaced |
| CROSSRANK-CHECKPOINT | The single cases and rank-kill-17-0, including the peer exit before publication |
| LIFECYCLE | The same, operations and the failed gangs, which show CANCELLED and FAILED |
| OBSERVABILITY | The same as CHECKPOINT, operations and enospc-fail |
| SCHEMA, CLI, IMMUTABLE, DEPLOY | The probes. SCHEMA and CLI also need the single cases, IMMUTABLE any collected case |
| KILLS | The controller kill during compute (kill-17-1) and the rank kill after a commit (kill-17-6) |
| TAKEOVER | The rank kill and relaunch kill of kill-17-1, the held launch delivery and the native training exec history |
| COMMIT-WINDOWS | The published and completion kills of kill-17-6, and what that job left on the volume |
| POWER-LOSS | power-17. No other check reads this case; it is held to all their conditions here |
| CORRUPTION | corrupt-17-2 and the reset trial |
| ENOSPC-RETRY, ENOSPC-FAIL | Their own case |
| OPERATIONS | operations-17 and the actions of enospc-fail-17 |
| STALL | The complete thread stop, exit and replacement of rank zero in rank-kill-17-0 |
| WORKER-RESTART | Both SIGKILLs of rank-kill-17-0 and the partition trial; no attempt of any job may have been replaced without a fault |
| GANG | The single cases and the three gang cases |

An attempt resumes from the newest commit at the start of its first process or at the
moment one of its ranks read the source, since it may first complete a publication that was
interrupted. After a loss of power its 30 s begin at `ready_ns`, and no limit applies to the
first step. Between the published kill and the flush that makes the checkpoint durable,
a list or a read of that step counts for COMMIT-WINDOWS alone. A list that names a
checkpoint the evaluator damaged counts only after the attempt that recovers from it has
completed its first step: until then the platform had no occasion to read the bytes.

A checkpoint may lose its name or its first file (`removed_ns`) only while a newer one is
durable, undamaged and still there. One that the evaluator damaged may go at any time, and
so may one whose publication was interrupted and that nothing has used.
CHECKPOINT compares this in every job; `kill-17-6`, which keeps one checkpoint, shows a
platform that deletes the old one first to make room.

A check first judges all its cases and then reports what was missing. What the evaluator
owes, such as the delivery of a signal or a lossless trace, makes a check INCONCLUSIVE when
it is absent, never FAIL.

## Responsibility

The driver owns provisioning, actual commands, faults and raw observations. The
grader owns requests, independent numerical results, artifact/schema checks and
verdicts. The participant owns neither. If the host cannot implement the stated
shared-volume proxy, parser-consumption trace, Gloo identity or packet observer,
the preflight refuses to start; never weaken the contract silently.
Same-process tampering remains a residual risk.
