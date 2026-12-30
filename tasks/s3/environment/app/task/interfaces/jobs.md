<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# External jobs, CLI and deployment

Job JSON follows `job.schema.json` at original scale. When the driver sets
`IDD_CHECKPOINT_PROFILE=juniper-single-host-v4`, apply the parameter overrides
in `single-host.md` to job validation, manifests and padding ranges. The fixed fields are script
`/opt/idd/train/train.py`, args=[], world_size=4, data=corpus-v1, state_pad_mb=1536,
tenant/team=default and priority=0. `ckpt_quota_gb` is a JSON number in decimal
GB, 1 GB=1,000,000,000 bytes; 1 MiB=1,048,576 bytes. No unit conversion by 2^30 is
valid for this field. The evaluator submits one job at a time. Unsupported fields,
invalid types and values return 400 JSON `{"error":"invalid_job"}`.

The controller's HTTP/JSON routes are:

| Request | Response |
| --- | --- |
| GET /healthz or /readyz | 200 {ok:true} for a healthy ready controller/worker |
| POST /api/v1/jobs | 201 Job with unique id and QUEUED or RUNNING state |
| GET /api/v1/jobs/{id} | 200 Job; unknown id 404 {error:not_found} |
| GET /api/v1/jobs/{id}/metrics | 200 object keyed by decimal step, each canonical metrics object |
| GET /api/v1/jobs/{id}/events | 200 ordered array of objects with type, detail and at_unix_ns |
| GET /api/v1/jobs/{id}/checkpoints | 200 {job_id,steps:[ascending distinct valid committed steps]} |
| POST /api/v1/jobs/{id}/cancel | 200 {accepted:true}; repeated cancel is harmless |

A Job has id,state,attempt_id,spec,events,metrics; spec echoes the accepted
configuration. Terminal states are COMPLETED,FAILED,CANCELLED. CANCELLED and
FAILED appear only after the write authority of the last cohort has ended, as
described in `checkpoint.md`. Metrics loss_global,
loss_rank,lr and scheduled eval_loss match the audit's exact float values;
recomputation replaces the same step instead of duplicating it. Events include
submitted,attempt_started,attempt_failed,completed/cancelled or failure cause, plus
checkpoint_rejected with step and reason for corrupt state, either in the event
itself or in its detail object. Event timestamps are
diagnostic and are never used as evaluator clocks. Each worker also keeps
`GET /worker/status` on its api_port, a 200 JSON object whose boolean `running`
is true while its local training process is alive. All four must report false
once the job is terminal. Other internal routes are private. Every HTTP reply
must arrive within 8 seconds.

`codebase/trainctl submit JOB.json --json`, and
`trainctl status|metrics|events|checkpoints|cancel JOB_ID --json` use TRAIN_API_URL.
Successful reads return exactly the corresponding API JSON, exit zero and write
one JSON value to stdout. Errors exit nonzero. This is a preserved public ABI.

`deploy.sh build` compiles offline in a writable workspace. Artifact code is then
installed read-only at `/opt/app`. `start|status|stop` act on one node and preserve
durable state; start/stop are idempotent. status is JSON with ready,node_id,role,
api_url,runner_pid,pids. Report true authoritative PID identities, not proxy dummy
processes. The pids include runner_pid and are numbered as inside the node's
container. After stop, ready is false. Stop terminates all descendants, including
training and writer groups, also while a job is running.
Build may take at most 240 seconds and each start, status or stop call 60 seconds.
The single-host driver samples all six nodes six times, one second apart,
and repeats start after the first sample. Health and PID identities must remain
stable. Each stop must succeed and leave no local descendants. Stop duration
is compared under the rule in `measurements.md`.

Environment: IDD_NODE_ID, IDD_NODE_ROLE, IDD_TOPOLOGY_FILE=/run/idd/topology.json,
IDD_DATA_DIR=/data, IDD_CKPT_ROOT=/shared/ckpt, IDD_BLOBSTORE_URL and scoped token.
Topology nodes have id,role,address,api_port; io_address is host:9100. Train argv is
the frozen interpreter plus `/opt/idd/train/train.py --job /data/jobs/<id>/job.json`.
IDTRAIN_JOB_ID, ATTEMPT_ID, RANK, WORLD_SIZE, JOB_SPEC, RESUME_STEP and RENDEZVOUS
are real launch values. PYTHONPATH includes editable idtrain and immutable workload
modules without shadowing stdlib/runtime packages. The six deterministic variables
in train.py are fixed. All worker ranks in an attempt share one rendezvous.

At original scale each node gets /data (8 GiB), /tmp (1 GiB), and shared /shared
(64 GiB total). `single-host.md` lists the capacities of the single-host driver.
Anonymous memfd and shared buffers are charged to node cgroups. CPU/wheel/image/
dataset locks follow runtime-lock.schema.json. Corpus is the real licensed BPE
corpus-v1 mounted read-only on workers. No replacement data is permissible.
