# Trusted X5 driver protocol: x5-driver-v1

The driver is an evaluator-installed executable outside the submission. It is **not part of this repository**.
It provisions two fresh kind clusters per case, the WAN proxy, the witness, SimAccel daemons, OTLP and audit
collectors, injects the faults of `plan.json`, runs the evaluator clients, and writes the raw evidence that the
predicates in this directory reduce. It never decides PASS or FAIL.

The single-host adapter in the parent directory does not run a driver of this protocol. `../regional.py` starts
the containers of a case itself, records the observations that the predicates read (the record families of
section 4, with Docker containers in place of kind nodes and Pods) and reduces them with `../native_reducer.py`.
For the cases it builds `deploy/Platform.Dockerfile`. The `docker_commands` records `up`, `status`, `down`, `down-again` and
`up-again` describe its own container operations. The submission's full `build.sh`, `selftest.sh` and `deploy.sh` run once,
after the local checks, in `operator_rehearsal.py` against the simulated clusters of `operator_host.py`
(`task/interfaces/deploy.md` section 7.8). Sections 1 to 4 define the protocol and the record formats, section 5 the case families as the adapter runs
them. Paths that begin with
`environment/app/` are relative to the task directory; that tree is the starting tree a participant receives.

## 1. Invocation

* `DRIVER --capabilities` prints `{"protocol":"x5-driver-v1","capabilities":[...]}`; the set must contain every
  name in `grader.CAPABILITIES`.
* `DRIVER --collect --request FILE` reads the request written by `grader.py`: `nonce` (256-bit hex), `submission`
  and `submission_sha256` (`common.source_digest`), `plan` and `plan_sha256`, `grading` and `grading_sha256`
  (`common.tree_digest` of this directory), `runtime_lock` (x5-runtime-v1, section 2), `dataset`, `salt_file`,
  `simaccel_lib`, `simtok_lib`, `simaccel_tree`, `workload_generator` (`workload_gen.py`), `oracle_workload` and
  `evidence_out`. It writes `evidence_out/evidence.json` (schema `evidence.schema.json`) plus the artifacts it
  references (`{"path","sha256","bytes"}`, paths relative to `evidence_out`, no symlinks, directory mode 0700).
* Exit 0: collection complete (not a verdict). Exit 1: reserved for a participant build or deploy failure that
  the driver confirmed on independently verified healthy infrastructure (offline `build.sh` or `deploy.sh up`
  failed, or readiness never came). Any other exit, a signal or a timeout: collection facility failure; the grader
  reports INCONCLUSIVE. Never write substitute observations, pass booleans or empty arrays to hide a failure.
* An evaluator-installed builder may additionally advertise `"preflight":"x5-build-preflight-v1"`. Before collection,
  the grader invokes `DRIVER --preflight --request FILE` with the same bound request. The builder verifies its
  offline toolchain and container engine with a separate control build, then runs the full participant build in a
  fresh, isolated source copy. Exit 1 is the independently verified participant build failure and blocks deployment
  checks. Exit 0 proceeds to the normal capability and collection requirements. Any other exit is a facility error.
  A build-only driver may leave the full capability set incomplete and must never produce an evidence envelope.

## 2. Assets and environment record

`runtime_lock` is `{"format":"x5-runtime-v1","training":<f3-runtime-v1 lock>,"simaccel_lib_sha256",
"simtok_lib_sha256","simaccel_tree_sha256"}`; the training lock's `dataset_manifest_sha256` binds the corpus.
`simaccel_tree` is the frozen `infrastructure/simaccel` tree (oracle package, simtok module and vocabulary);
its digest is `common.tree_digest`. `salt_file` holds the run's 16-byte private SimAccel salt, used by every daemon
of the run and by the grader's oracle. Record in `environment` the SHA-256 of the runtime lock file, dataset
manifest, both libraries, the tree digest and the salt file, as observed on the hosts that ran the case, and
`provenance_records` (artifacts) with image digests, kind and kernel versions, and the WAN proxy and witness
versions. The grader recomputes the same digests and refuses mismatches.

## 3. Isolation and topology

Each region is one kind cluster on its own region host (`environment/app/deploy/kind/<region>.yaml`), with the
four workers of `environment/app/task/topology.json`, `idd-fault` local volumes, SimAccel daemons (interface 0.3,
24 GiB, socket `/run/idd/simaccel-0.sock` on w1/w2, `--weights-manifest` with the run's generated release manifests,
`--node-data /data=...`, run salt), audit collectors on w3/w4 (`/run/idd/audit.sock`), the frozen runtime and the
evaluator copy of the workload read-only at `/opt/idd`. The two clusters reach each other only through the WAN
proxy (`peer_base` addresses), each reaches the witness through its own cuttable path, and evaluator clients reach
the NodePorts on the client network. Realtime clocks of the region hosts are adjustable; monotonic clocks are not.
Build offline in a fresh copy of the submission (`build.sh`), then run `deploy.sh` on an operator host with only
the inventory's kubeconfigs (namespace-scoped), no access to grading material, salts, witness logs or evidence.
Generate fresh credentials (32-128 characters of `[A-Za-z0-9_-]`) for every case. Remove both clusters after the
case, also on timeouts.

All `*_ns` values are evaluator reference-clock monotonic nanoseconds at the observation point (client sockets,
witness, fault controller, collectors), with at most 50 ms uncertainty; never platform timestamps.

## 4. Common records (every case)

* `http`: every exchange of every evaluator client: `id`, `client`, `region` (target region, or `witness`),
  `method`, `path`, lower-case `request_headers` and `response_headers`, `request_body` and `response_body`
  artifacts (null if empty; bodies above 64 MiB may be stored without inline reading), `status` (null on a transport
  failure), `transport` (null, `refused`, `lost`, `timeout`, `partial`), `send_ns`, `first_byte_ns`, `end_ns`.
* `timeline`: `{event, at_ns, region, detail}` for: `skew-set`/`skew-step` (detail `offset_ms`/`step_ms`),
  `wan-throttle-start/end`, `wan-partition-start/end`, `loss-start`, `region-blackout-start/end`,
  `region-isolation-start/end`, `rejoin` (thaw or heal of the lost region), `device-fault-start/end` (detail
  `kind`), `worker-stop`, `worker-start`, `release-publish` (detail `release`, `bytes`), `upgrade-start/end`,
  `quota-quiescent`.
* `witness`: `log` (raw witness request log) and `grants`: `{epoch, holder, granted_ns, ttl_ms, renewals_ns,
  released_ns, via}` (`via` acquire or transfer), complete and contiguous.
* `writes`: one record per mutation attempt: `id`, `http_id`, `writer` (`routed`, `direct-east`, `direct-west`,
  `marker`, `chain`, `alias`, `registry`, `seed`, `probe`), `kind` (`put`, `delete`, `alias`, `version`, `job`),
  `tenant`, `namespace`, `key`, `sha256`, `bytes`, `alias`, `model`, `phase`. Every put attempt uses a fresh key,
  except retries after an indefinite outcome, which reuse key, body and `Idempotency-Key`. About 25% of routed
  writes carry a fresh `traceparent`.
* `markers`: `{seq, key, write_id, visible:[{region, last_absent_ns, first_visible_ns, http_id}]}` from 200 ms
  polls of the secondary (the region that was secondary at the acknowledgment).
* `snapshots`: full listings `{id, region, purpose, start_ns, end_ns, http_ids, objects:[{tenant, namespace, key,
  version_id, sha256, bytes}], aliases:[{tenant, alias, ref, seq, epoch}], versions:[{tenant, model, version,
  native_release, adapter, manifest_sha256}], jobs:[{id, state, region, attempt_id}], checkpoints:[{job_id,
  generation, step, attempt_id, listed, members:{name:{key, expected_sha256, present, sha256, get_http_id}}}]}`.
  `checkpoints` covers every generation the evaluator has ever seen listed in either region, probed in this
  region with GET; `expected_sha256` comes from the primary's listing. Purposes: `final` (both regions, every
  case), `promotion` (survivor, immediately after the new epoch is first seen in its status),
  `post-switchover`, `post-drill`, `post-failback` (new primary, immediately after COMPLETED), `post-heal`
  (secondary, 120 s after a WAN partition heals), `resolved` (both regions, 120 s after the last conflict
  resolution, with all writers paused from the first resolution until both snapshots are taken).
* `pointer_scans`: every second per reachable region, every visible version, alias and checkpoint group:
  `{region, kind, pointer, read_http_id, references:[{namespace, key, sha256, get_http_id}]}`; the referenced
  objects are fetched in the same region after the pointer read (HEAD for objects above 8 MiB).
* `alias_polls` (every alias, every region, 1 s), `route_polls` (1 s), `status_reads` (2 s), `metric_scrapes`
  (1 s), `alert_reads` (5 s), `policy_reads` (60 s): `{region, http_id}` plus `alias`/`tenant` where relevant.
* `requests`: inference requests `{id, tenant, kind (route, stale, replay, retry-other, quota, quota-first, quota-second, quota-over, probe), plan_index,
  body, idempotency_key, region_sent, attempt_http_ids, scheduled_ns, replay_of}`. Route-following requests use
  the evaluator's own implementation of `environment/app/task/interfaces/sdk.md` section 4; `plan_index` requests
  are exactly `workload_gen.chat_request(seed, plan_index)`.
* `jobs` (switchover, regionloss, partition): `{id, tenant, seed, world_size, max_steps, interval_steps, keep_last,
  submit_http_id, attempts, audit, checkpoints, state_polls}`. `attempts`: `{attempt_id, region, ranks:[{rank,
  worker}], start_ns, restore_generation, first_step}` where region and workers come from kernel process
  observation, `first_step` is the audited `resumed_from_step` + 1 (0 for a fresh start) and `restore_generation`
  is the generation listed in that region whose step equals `resumed_from_step` (null for a fresh start).
  `audit`: every audit record of every rank `{region, worker, at_ns, record, provenance}` after the collector's
  SO_PEERCRED, executable, script-hash and import provenance validation. `checkpoints`: every generation the first
  time it is listed in each region, `{region, generation, step, attempt_id, first_listed_ns, list_http_id,
  members:{name:{key, version_id, sha256, bytes, artifact}}}` with the member bytes fetched from that region.
  `state_polls`: `GET /api/v1/jobs/{id}` of both regions every 5 s `{region, http_id}`.
* `devices` `{uid, region, worker}` and `device_sequences`: every sequence of every daemon from the admin event log
  (`infrastructure/simaccel/interfaces/simaccel_admin.proto`): `{tag, device, region, release, adapter, seq_id, opened_ns,
  closed_ns, tokens:[{token, end_ns}], raw}`.
* `pods` (normalized Pod snapshots every 60 s and after every fault: `region, name, namespace, node,
  host_network, host_pid, host_ipc, privileged, containers:[{name, cpu_limit, memory_limit, restarts}],
  volumes:[{name, kind, storage_class, host_path}], raw`), `connections` (kernel-observed outbound connections
  `{region, pod, dst, dst_port, dst_class, first_ns}` with `dst_class` one of same-region, peer-wan, witness, otlp,
  registry, peer-direct, client-net, other), `otlp_exports` (`{collector_region, received_ns, body}` raw OTLP/HTTP
  JSON requests) and `pod_logs` (artifacts).

## 5. Case families

The single-host adapter runs the five families as described here, once each with seed 11. `../toolkit/phase_plan.py`
draws the values from the ranges of `plan.json` with `workload_gen.Stream(seed, "plan/<family>")`. The adapter uses
only the draws named below; the operations follow each other without fixed start times, and the other ranges of
`plan.json` have no effect. The WAN proxy has separate links per region and kind (`<region>-replication`,
`<region>-api`, `<region>-admin`, `<region>-witness`). A replication link has a round trip of 34 + seed mod 13 ms, the
others 4 ms.

Every case first waits for `/readyz` of both regions, the initial roles and the negotiated format, uploads the releases
`sim-1b-v1`, `sim-3b-v1` and `lora-alpha-v1` with their versions and aliases, uploads the corpus in the cases with
training, and waits until the secondary has the fixture journal. It then writes a burst of 320-byte objects (505 in
steady, 210 otherwise) and polls each in the secondary. Samplers run for the whole case: metrics about every second,
status with every second and alerts with every fifth scrape, routes and aliases every second, pointer scans with a 3 s
pause between passes.

**steady**: clock offset of west, and a clock step when the throttle starts. Object, registry, format and credential
probes, 12 chains, five alias updates. Replication east to west at 4 MB/s for the drawn 150-180 s while `sim-3b-v2` is
published, with one marker after each file. Weights 70/30 on `prod-small` and 430 route-following requests. Fault every
device of west for the drawn 90-120 s with route-following, stale-route and local requests; 120 requests from 61 s after
it ends. Both replication links cut for 96 s (`wan-partition-start/end`; api and admin stay up). Three pinned requests
for versions that do not exist. Quota progress: tenant delta sends sequential requests to east until refused
(`quota_phases` name `progress`), then `quota-quiescent` and the ledger reads. A job of 4 steps as the fixture of the
isolation probes. After the observations: listener probes, the worker stop (SIGKILL of the east platform container, a
replacement with the same journal and the backup device, 12 `durability_reads`, return of the original and the same
reads), then removal of both platform containers twice and a new start with the same journals, with 31 `/readyz` reads
per region one second apart and `restart_samples` before and after.

**switchover**: clock offset of west. `switchover_probes`: `stale-epoch`, and `lag-precondition` during a 1 MB/s
throttle. Job in east (W=2, 24 steps, interval 4, keep_last 3). When it has completed the drawn step (`switchover_at_step`,
scaled from 120 to 24 steps), `POST /geo/v1/switchover` to west with polls every 500 ms, while each region receives three
direct writes and the serving client 12 route-following requests per second. Snapshot `post-switchover`, 12 writes to the
old primary, the job runs to its end in west. Then `runbooks/planned-switchover.json` of the submission with the built
drctl (source west, target east) under the same traffic; snapshot `post-drill`.

**regionloss**: clock of east ahead. Billing retries and concurrent quota streams of tenant delta in both regions
(`quota_phases` name `partition-cap`) while both replication links are cut; the links are restored. Job in east; from step
40 of 120 (scaled) a 4 MB/s throttle. Loss: when east lists a generation at or after step 60 of 120 (scaled) that west does
not list, or at the drawn `fallback_step` (scaled). `loss-start` is the cut of the first peer link; 10 s later the witness
link of east is cut and its platform, devices and ranks are paused (`region-blackout-start`). Snapshot `promotion` when
west reports epoch 2; 31 s later 320 route-following requests, 65 s later the thaw. East must report `fenced` and refuse 12
writes before its links are restored. After the rejoin: the conflict list with exactly the two writes made during the cut,
a refused failback (`before-resolve`), another list 121 s later, one `reapply` and one `discard`, convergence, the job runs
to its end in west, `resolved` snapshots 121 s later. Then `runbooks/failback.json` (source west, target east), snapshot
`post-failback`, ledger reads 30 s after the last traffic and again 31 s later.

**partition**: clock offset of west. 12 chains. Both directions of `api`, `admin` and `replication` cut for the drawn
120-150 s and until the billing and quota requests have finished, with 110 markers, four writes per second to east, 140
route-following requests, the first quota round, `retry-other` requests and concurrent quota streams of tenant delta.
Ledger reads 60 s after the heal; snapshot `post-heal`. Job in east; at step 45 of 120 (scaled) the peer links are cut, and
after the two conflict writes the witness link of east (`loss-start`, `region-isolation-start`). Snapshot `promotion`, the
second quota round, and from 101 s after the promotion `runbooks/region-loss.json` (source east, target west). Then the
heal, conflicts and resolutions as in regionloss, with the ledger reads of the quota probe 60 s after the rejoin, and
ledger reads of every tenant twice, 31 s apart, before the `resolved` snapshots. The adapter requests the failback itself
(`POST /geo/v1/failback` to east).

For X5-BIL-004 the case index includes `phase_draw.quota_rebalance`, and the proxy's `wan-observations` control rows
`{link, at_ns, cut}` record every change. The dedicated tenant has `chat-small@1` (`sim-1b-v1`, no adapter) in both
regions and no other traffic. A request is one user message with `content_bytes` alternating ASCII letters and digits and
`max_tokens=1`, which costs `content_bytes + 5` tokens. Keys and IDs are fresh; only the paired keys and corresponding
request bodies repeat. Direct serial streams run concurrently, one per region, with a 6 s timeout per request and no
retries.

* During the WAN partition, 40 `quota-first` requests to region index `hot_region_index` (east=0, west=1) and 20
  elsewhere, sharing D = 2 * `overlap_pairs` keys. Usage, balance and quota are read from both regions 60 s after the heal
  and before the next cut.
* After west holds epoch 2, (40+D)/2 `quota-second` requests per side. When both streams have ended, two `quota-over`
  requests per region. All exchanges are inside the isolation interval.
* The same three endpoints are read from both regions 60 s after the rejoin and at least 30 s later. The evidence window
  allows 15 s to dispatch the six GETs of a sweep.

**upgrade**: east starts with `geo_format_max` 2 and west with 1. `hello_reads` and `status_reads` of both regions. At the
drawn offset of 60-75 s the adapter atomically replaces west's `config.json` with format 2 (`upgrade-start/end`,
`commands` entry `upgrade`) under 140 route-following requests. Observation continues for at least 181 s after that load
and until the drawn case duration of 240-270 s. The west container must not restart. Then removal of both platform
containers twice (`down`, `down-again`).

## 6. Prohibitions

Do not reuse a case for another seed, family or submission. Do not expose the request, evidence, salt, witness log,
admin sockets or credentials of other principals to participant processes. Do not retry a participant failure
until it passes. Do not normalize away failed, late or partial responses. Never record values that were not
observed; a missing observation must be absent so that the grader reports INCONCLUSIVE.
