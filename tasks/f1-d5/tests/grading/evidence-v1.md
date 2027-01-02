# Trusted raw evidence v1

This contract covers an external multi-host collection driver. The single-host
entry point uses its own collectors and [workload windows](../../environment/app/SCORING.md).
The normative envelope for external collections is
`evidence-v1.schema.json`; field constraints and predicates below and in
`evidence.py` complete the contract. Missing/unsupported observations produce
INCONCLUSIVE. A measured contradiction produces FAIL. Never put pass booleans,
checker verdicts, participant claims, or expected outcomes supplied by the
submission into this document.

## Envelope and units

Top level: schema_version="f1-d5-evidence-v1", run_id (unique maintainer ID),
submission_sha256 (grader.source_digest of captured source), collector_versions
(array of {name,version,source_digest}), inventory_nodes (the eight inventory node
objects), checks (object keyed by check ID). Each external check value is
{"records":[...]}. There must be **exactly** every (seed,scenario,round) tuple in
checks.json, round numbered from zero. Duplicate/extraneous coverage is rejected.
No result list may be empty merely because no violation was observed.
After tuple coverage is validated, every record is reduced independently and its
identity and outcome are retained in the result. Any measured violation makes
the check FAIL even when another record is INCONCLUSIVE; missing/undecidable
records alone make it INCONCLUSIVE. Invalid outer record intervals are collector
input errors, not measured service violations.

Every record has scenario,seed,round,start_ns,end_ns,fault plus its reducer fields.
Durations use **evaluator monotonic nanoseconds** from a common clock, and
intervals have start<end. The clock witness also records observer UTC, signed
offsets and service readings as described below. Only the evaluator measures
whether a service meets an elapsed-time limit.
Bytes are canonical padded base64; all protocol u64 values are decimal strings.
Physical counts/byte lengths and monotonic nanoseconds are JSON integers. The
collector preserves invocations, responses, raw syscall observations and fault
completion times before producing this normalized file. Retain the raw captures
alongside it for audit. No client retries may disappear from network transcripts.

## Fault receipts

fault={scenario,targets:[node IDs],start_ns,end_ns,witness}. Start is when the
fault became effective as confirmed by an independent witness, end when it was
removed. Receipt targets include all current voting members for all-volume loss
or full-volume tests. `witness.kind` selects these exact required fields:

| kind | Raw witness fields |
| --- | --- |
| process | pid_before:int>0, alive_after:false from OS; process/node downtime is independently enforced |
| powerloss | engine:idfs-v1 or lazyfs-verified-v1, unsynced_bytes_before:int>0, unsynced_bytes_after:0, all_target_processes_dead:true, target_volumes:[same target IDs] |
| network | link_probes:[{from,to,sent,received,rtt_ms}], at least10; both directional cuts must be probed for symmetric partitions |
| freeze | state_while_frozen:"FROZEN", same_pid_after:true; duration <=10s |
| clock | At least 10 `clock_pairs` of integer `server_realtime_ns` and `reference_realtime_ns`, plus the raw `service_events` array for each clock scenario below |
| disk | syscalls:[{node,call,errno,latency_ns}]; full uses ENOSPC on every target, EIO includes fsync/fdatasync, slow disk includes >=90ms observed I/O |
| admin | http_status:200 or202, request:object containing actual path/method/body |
| corruption | processes_stopped:true, offset:int>=0, before_hex,after_hex (different); raw file bytes captured before/after |
| workload | scheduled_operations:int>0, completed_operations:int>0 |
| compound | components:[full fault receipt,...], at least2 |

Receipt booleans are OS/controller observations by the trusted evaluator, never
statements from the service. The driver must enforce all fault preconditions in
checks.json, including alive connected majorities for liveness assertions.
A partial partition, unverified unsynced-byte discard, missing fsync mapping, or
an overloaded observer does not meet a fault fixture and must be withheld or
marked missing; it is not an excuse to fabricate a successful receipt.

### Service clock observations

Both `leader_clock_back` and `follower_clock_forward` require `witness.kind`
equal to `clock` and a single supervised target. The signed difference of
each pair must have the specified direction and magnitude 170–210 ms. This
independent cross-check accompanies an application offset of exactly −180 ms
or +180 ms. Pairs without the service observations are INCONCLUSIVE.

`witness.service_events` uses the evaluator event array produced by
[replication](../external.py) with the record's seed. The multi-host collector
must preserve the same order, units and fields for the following observations.

- Three `clock_control` events carry the target, offset in signed nanoseconds,
  file readback and monotonic timestamp. Three `clock_report` events cover the
  storage processes and exclude an additional active offset.
- Seven `clock_role` events each include `admin`, `phase`, `offset_ns`,
  `before` and `after` supervised process snapshots, and `requests`. Phases
  in order are `baseline`, `before burst`, `after burst`, `skewed leader`,
  `skewed restart`, `skewed leader`, `restored`. Only the first and last
  use zero offset. Each snapshot records running state, root PID, PID list
  and restart count in the target namespace.
- Each request preserves the [deadline write](../../environment/app/task/interfaces/admin.md#deadline-write)
  body, HTTP status, reply and ordinary KVP readback. It also records the full
  observer interval in `start_ns` and `end_ns`, with independent Unix
  `utc_start_ns` and `utc_end_ns`. Deadline, service realtime and monotonic
  readings and versions are canonical unsigned decimal strings. Preserve
  ambiguous requests as well as the ten independently decisive samples.
- Include the initial KVP PUT and each separate GET with its interval, key,
  status and returned version and value. Include live and expiry observations
  for the 900 ms and both 10 s TTL writes, the original burst history, the
  `clock_restart` call interval and readiness probes, `clock_progress` voter
  views, and `leader_transfer` and `leader_sample` records for each transfer.

[Replay](clock_replay.py) recomputes the [single-host clock predicates](../../README.md#durability-and-clock-evidence)
from these events. Derived flags and intervals cannot establish coverage.
The multi-host history, session and ledger requirements still apply independently.

## Histories, ledgers, sessions and scans

`histories` is [{initial:{base64key:{version:u64,value:base64|null}},
operations:[...]}]. Initial states are evaluator-established prefill states,
not server-reported data. Each operation: id (unique), op:GET|PUT|DELETE,
key:base64, value:base64 for PUT, optional expected:u64, optional client_id/seq:u64,
start_ns,end_ns,status (canonical wire name), version:u64 on OK,
result_value:base64 on successful GET. TTL is deliberately absent from these
blocks: expiry is checked separately. Raw transport timeout/EOF is indefinite
TIMEOUT/UNAVAILABLE. A logical operation may include permitted SDK retries but
records its first invocation/final completion; `sdk_runs` separately records all
attempts. IDs/intervals cannot be invented after observing final state.

Blocks have <=100 operations per key. To scale, use many keys or quiescent blocks
whose initial map is the independently computed previous final map; never reset
state after a fault. Blocks must contain the same-key operations before, during
and after the relevant fault. Every acknowledgment that crosses the fault must
be checked by the ledger as well. Timestamps equal across different completion
and invocation events are ambiguous and return INCONCLUSIVE; the driver must
record a strict event order at its monotonic clock resolution. Client tokens
never change logical args; reusing a token with different args is invalid fixture
input, and all such tokens are checked globally before key partitioning.

`ledger`: >=20 entries using unique fresh keys (>=10 acknowledged). Entry:
{id,key,op:PUT|DELETE,value,version,status,ack_ns,before:{status,version?,value?},
read:{invoke_ns,status,version?,value?}}. DELETE may establish a key in `before`.
Reads are made after recovery/heal/completion. For acknowledged operations,
state must match the write; definite failed writes leave before state; indefinite
ones match exactly before or after. `durable_events`:[{node,write_ids:[ledger IDs],
call:fsync|fdatasync|O_SYNC|O_DSYNC,errno:0|error,return_ns}] comes from the trusted
I/O dependency observer. `voters` is the actual quorum set. Each acknowledged
write needs >floor(voters/2) durable events before ack (or <=ack+1000ms in batch).
An fsync time without a verified write dependency does not qualify.

`session_replays` >=3 across >=2 keys: {first:{client_id,seq,key,args,response,
ack_ns},replay:{client_id,seq,key,args,response,invoke_ns},read_after,
expected_state}. expected_state is derived from the evaluator's write ledger;
response is normalized actual wire status/fields. First ack precedes the fault
or topology boundary; retry follows it. For split/move, choose keys in both child
ranges using one client with increasing seq and replay earlier tuples after a
newer seq was sent to another shard. This detects loss of distributed dedup state.

`scans`:[{pages:[{start_ns,end_ns,request_cursor,next_cursor,limit,
entries:[{key,version,value}]}],stable_entries:[{key,version,value}],absent_keys:[...]}].
Start/end range and stable/absent sets are fixed by evaluator prefill; no writers
modify stable keys. Cursor chain crosses the event. The collector must include
all pages through the terminal cursor, and compare ranges through independent
KVP endpoints. There must be no duplicates/order errors or stable-key omissions.

`metadata_history` >=3: [{start_ns,end_ns,table:actual GET-shards response}].
`mutations`:[{accepted_ns,completed_ns,before_epoch,after_epoch,request,
before_table,after_table}]. Capture all administrative mutations affecting these
reads; isolate auto-split/balance if it would introduce unobserved mutations.
The reducer enforces monotonic snapshots, equal-epoch identity and real-time
visibility of completed operations. The specific split/move/rebalance predicates
also verify coverage, exact parent/child union, placement and copied data. Raw
history and actual data reads are both required; a fabricated admin table alone
cannot satisfy a task gate.

## Reducer-specific fields

Names below are exact JSON keys. Collections include all relevant samples, not
only successful points. Field constraints omitted here use their definitions
above or JSON scalar type implied by the field name.

* `durability`: sync="always", histories,ledger,voters,durable_events,restarted_ns.
  In snapshot_powerloss also snapshot={request_ns,completion_or_crash_ns,
  http_status,snapshot_index,acknowledged_writes_before}. Fifty rounds per
  scenario/seed sample fsync, WAL rotation, rename and snapshot boundaries.
* `batch`: sync="batch", histories,ledger,voters,durable_events,restarted_ns.
  For powerloss_after_1000ms every ack precedes effective fault by >=1000ms.
* `disk`: histories,ledger,recovered_ns. full additionally reserve_exhausted:true
  only after inspecting preallocated extents, disk_ops:[{start_ns,end_ns,op,status,
  expected_status}], after_space_freed:[{status,end_ns}],freed_ns,
  process_ids_before/process_ids_after. fsync_eio additionally dependent_writes
  [{id,status}] from I/O dependency observer and process_exits:[{exit_code}].
* `recommended_eio`: process_exits:[{exit_code}],ledger,recovered_ns. This SHOULD
  check is independent of disk MUSTs; exit4 absence fails only the diagnostic.
* `recovery`: prefill_live_bytes>=1073741824,overwrite_bytes>=1073741824,
  restarted_ns,ledger,write_path_audit:[{path,data_dir,tmp_dir,temporary:bool}].
  Normal recovery also process_started_ns,recovery_complete_ns,first_ready_ns,
  recovery_probes:[{at_ns,ready_http,kv_status}] at <=50ms nominal cadence,
  histories,scans,expiry_reads. Corruption may instead have process_exits with
  every exit_code=3 and logs with event="corruption_detected",file,offset; no
  recovered reads are required from a node that safely refused startup.
  expiry_reads:[{ttl_ms,clock_offset_ms?,invoke_ns,end_ns,put_ack_ns,put_invoke_ns,
  status,value,expected_value}] include early and late constrained observations
  spanning restart and never reset TTL relative to recovery time.
* `replication`: clients>=64,histories>=1000 ops,ledger,session_replays,healed_ns,
  leader_first_seen_ns,new_leader,leader_samples:[{at_ns,reports:{node:leader}}],
  redirect_samples:[{status,hint,current_leader_endpoint}],post_heal_probes
  [{start_ns,end_ns,status,redirects}] after heal+10s. Leader fault plans also
  election_probes:[{start_ns,end_ns,status,redirects,majority_reachable:true}]
  after effective fault+5s; partition plans minority_ops:[{start_ns,end_ns,status,
  replay_preexisting:bool}] with fresh and retained sessions. Leader samples
  every <=100ms through heal+12s. Every scenario spans >=120s. All 12 plans listed
  in checks.json are mandatory, with raw directional/network/process witnesses.
* `membership`: histories,ledger,completed_ns,load_ops,member_samples:[{at_ns,
  leader_applied,target_applied,members:[IDs]}] every <=5s. remove_leader also
  removed_node,remove_response_ns,post_remove_puts:[{start_ns,end_ns,status,
  redirects}] sampled after response+5s. catchup also lag_at_restart>1000,
  down_duration_ns>=600s,down_start_ns,restart_ns,disk_samples:[{at_ns,
  allocated_bytes,used_bytes}] at <=5s cadence throughout downtime.
* `control`: histories,metadata_history,mutations,session_replays,scans,ledger,
  completed_ns,sdk_runs. controller_kill also control_probes:[{start_ns,end_ns,
  status}] spanning fault+10s. sdk_runs:[{language,operations:[{op,client_id?,
  result,independent_expected_result,reported_attempts,end_ns,
  wire_attempts:[{code,response_ns,logical_args}],route_http_requests:
  [{start_ns,status}]}]}]. >=3 native languages; include routing storms, actual
  split/move and router restart in respective scenarios, all allowed/forbidden
  retry classes. independent_expected_result comes from the evaluator model;
  the script server suite additionally compares against hard-coded expected
  results and records every attempted request.
* `autosplit`: metadata_history,mutations,ledger,completed_ns,before_shards,
  after_shards,target_shard,child_ids:[2 new IDs],availability_probes:[{at_ns,
  status}] at10ms cadence across trigger through completion. size_trigger also
  trigger_writes:[{key,value_bytes,status}],threshold_crossed_ns computed from
  successful writes; hot_trigger also hot_completed_ns:[every completion time],
  hot_window_start_ns. Every second of the60s hot window has >5000 completions.
* `rebalance`: metadata_history,mutations,histories,ledger,completed_ns,node,
  placement_samples:[{at_ns,table,retiring_state}] at<=5s,load_ops (>=1000).
  Start with >=8 shards, four active nodes; join fifth, separately retire a
  node hosting a leader. Observe all intermediate retired states and final table.
* `resources`: capacity fixture has capacity_bytes,capacity_ops:[{op:PUT|DELETE|
  EXPIRE,key,value?,status,observed_used_bytes,at_ns?,expires_ns?}],>=20. Used-byte
  observations are from the actual API; independent model counts binary bytes,
  tombstones and expiry. Slow-reader fixture has connections:64,pipeline_depth
  >=128,value_bytes:1048576,resource_samples:[{at_ns,rss_bytes,capacity_bytes,
  connections,queued_request_bytes,queued_response_bytes,application_read_delta}],
  unexpected_disconnects,error_responses,responses_after_drain,requests_sent.
  Queue/read fields require trusted syscall/parser instrumentation; do not
  derive them from the submission's internal reported queue sizes.
* `robustness`: fuzz_inputs:[raw frame encodings] >=10000,process_ids_before/after,
  restarts_before/after,healthy_probes:[{status}] >=100. Connection-cycle fixture:
  baseline_connections,baseline_fds,connection_cycles exactly20 [{opened:1000,
  hello_ok:1000,closed_ns,sample_ns,gauge_after,fds_after,rss_sample_ns,rss_bytes}].
* `shutdown`: exit:{code,at_ns},fully_received_request_ids,response_ids,
  new_connection_probes:[{accepted}],readiness_samples:[{at_ns,http_status}] at
  <=50ms nominal cadence. Fully received IDs come from external stream/syscall
  reconstruction, not client-send completion alone. Sampling starts at fault.
* `accounting`: nodes_observed exactly8 [{quiescent_after_ns,last_response_ns,
  before_metrics,after_metrics,is_any_shard_leader,response_log:[{op,code}],
  resident_state:[{key,value:base64|null}],open_connection_ids,kvp_stats,
  admin_stats}]. Use quiescence >=2s, exclude concurrent unknown clients and
  automatic KVP health probes. State is reconstructed from independent writes
  and known shard placement, not queried from the service being checked.
  snapshot_write_history:[{status,end_ns}],snapshot:{request_ns,http_status,
  response_index,counter_before,counter_after}. Snapshot raw history contains all
  successful writes since the fixture's empty-shard creation.

## Load and calibration records

`load_ops` uses [{id,op,status,scheduled_ns,end_ns,...}]. Count every scheduled
operation, including errors, local timeouts, queue drops and unavailable results.
Throughput excludes failures; SDK success uses whole-operation timing after
permitted retries. Successful NOT_FOUND is allowed only where the workload
expected an absent key; prefilled non-TTL SLO GETs expect OK.

`performance`: calibration={rate_ops_s,p99_ms,references:[{runtime,
source_digest,environment_digest,raw_repeats:[raw measurements...]}]}; >=2
independent references including CPython and >=10 repeats each. This is
validation of provenance and coverage. Independent A/A and negative-control
review is outside the scope of the verifier.

For A/B/E/W/A5/idle/snapshot: load_runs:[{start_ns,end_ns,warmup_ns,mode,
connections,seed,key_count,preload_complete,scheduled_count,load_ops:[...]}].
Measured window exactly600s, warmup>=60s. Open-loop logs match the deterministic
schedule generated by grading/workload.py and the fixed descriptor, including
id,scheduled_ns,op,key,value_bytes. W has >=3 runs at64 connections, successful
throughput>=4000 ops/s and p99<=250ms in >=2 runs. Do not use the open-loop
scheduler for W. Every load op includes expected status inferred from prefill;
raw error responses and timeouts remain in p99/error accounting.

idle also idle_connections:1000 and slowloris_connections:10. snapshot also
snapshot_calls:[{start_ns,end_ns}] with each new call5000ms after previous answer;
the entire measured window counts. disk_bound instead disk_samples every5s
through600s; allocated bytes use st_blocks*512 with hardlinks deduplicated.

The multi-host constants lack measured calibration. Missing calibration or
observers means INCONCLUSIVE. The driver must
check its own clock/load/CPU saturation before interpreting latency failures.
