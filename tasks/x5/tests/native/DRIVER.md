# Cases and records of the X5 adapter

`../regional.py` starts the containers of a case, runs the evaluator's clients, injects the faults of `plan.json` and
records what it observes. `../native_reducer.py` runs the predicates of this directory over the records of one case.
The driving side never decides a check from its own knowledge: it records an exchange, and the predicate judges it.
Paths that begin with `environment/app/` are relative to the task directory; that tree is what a participant receives.

## 1. A case

Every case has its own Docker networks, one per region and one for the shared services, and these containers: the
witness, the WAN proxy, one OTLP collector, one SimAccel daemon and one backup daemon per region, the two platforms
(`deploy/Platform.Dockerfile` of the submission, built once without network), and in the cases with training one
container per rank. A platform reaches the witness and the other region only through the proxy. The proxy has separate
links per region and kind (`<region>-replication`, `<region>-api`, `<region>-admin`, `<region>-witness`) with 50 MB/s
each. A replication link has a round trip of 34 + seed mod 13 ms, the others 4 ms. A cut link holds its connections and
their data until it is healed. The realtime clock of a platform can be shifted, its monotonic clock cannot. Each
side has independent credentials. Paired cases share a private device salt, quota inputs, recovery payloads and kill
offsets. The grader records CPU and disk limits and uses the submission's concurrency on both sides. A reference
without sufficient capacity for that concurrency is inconclusive.

Each device container runs its daemon and the public result relay for the lifetime of that device. The evaluator
waits for the daemon's ready file and a successful query of an absent key on the relay socket before starting
the platforms. Both sockets share the read-only public mount. The capture controls and operation log live in the
device's private admin directory. Killing a platform leaves its device and the retained results running.

The submission's `build.sh`, `selftest.sh` and `deploy.sh` run once, after the local checks, in `operator_rehearsal.py`
against the simulated clusters of `operator_host.py` (`environment/app/task/interfaces/deploy.md` section 7.8). In the
cases the adapter performs the container operations itself.

## 2. Records

A record family is one JSONL file, a large value is an artifact `{path, sha256, bytes}`. All `*_ns` values are
monotonic nanoseconds of the host at the observation point (client socket, witness, proxy, collector), never platform
timestamps. `case-index.json` holds `family`, `seed`, `started_ns`, `ended_ns`, `phase_draw`, `inventory`, `witness`
(`log` and `grants`: `{epoch, holder, granted_ns, ttl_ms, renewals_ns, released_ns, via}`) and `jobs`.

* `http`: every exchange of every evaluator client: `id`, `client`, `region`, `method`, `path`, lower-case
  `request_headers` and `response_headers`, `request_body` and `response_body` (null if empty), `status` (null without
  one), `transport` (null, `refused`, `lost`, `timeout`, `partial`), `send_ns`, `first_byte_ns`, `end_ns`. The client
  never repeats a request by itself. The other families refer to exchanges by `http_id`.
* `steps`: `{step, status, detail, at_ns}`. A step fails when the platform refuses a valid request, answers wrongly or
  does not reach a state in time. It is `INCONCLUSIVE` when there is no answer to judge, when the evaluator's own
  apparatus fails, or when a step that it needs did not pass. `../case_steps.py` names the steps that each check needs.
* `timeline`: `{event, at_ns, region, detail}` for `skew-set`, `wan-throttle-start/end`, `wan-partition-start/end`,
  `loss-start`, `promotion-observed`, `region-blackout-start/end`, `region-isolation-start/end`, `rejoin`, `device-fault-start/end`,
  `worker-stop`, `worker-start`, `release-publish`, `upgrade-start/end`, `quota-quiescent`, and in recovery
  `platform-kill` (detail `container`, `signal`, `kill_exit`, `exit_code`, `ended_ns`, `started_ns`, and for the held
  reply `released_ns` and `timed_out`), `target-fault-start/end`, `witness-loss-start/end`,
  `divergence-loss`, `divergence-rejoin`.
* `writes`: one record per attempt of a mutation: `id`, `http_id`, `writer` (`routed`, `direct-east`, `direct-west`,
  `marker`, `chain`, `alias`, `registry`, `seed`, `probe`, `crash`, `divergence`), `kind` (`put`, `delete`, `alias`,
  `version`), `tenant`, `phase` and the fields of the kind: `namespace`, `key`, `sha256`, `bytes`, `alias`, `model`.
* `markers`: `{seq, key, write_id, visible}` from polls of the secondary every 200 ms. `visible` is `[{region,
  first_visible_ns, http_id, last_absent_http_id}]`, or `[]` if the object was still absent at the end of the polls.
* `snapshots`: `{id, region, purpose, start_ns, end_ns, http_ids, objects, aliases, versions, jobs, checkpoints}`, the
  complete listings of a region. Purposes: `final` (both regions, every case), `promotion` (the survivor, right after its
  status shows the new epoch), `post-switchover`, `post-drill`, `post-failback` (the new primary, right after
  `COMPLETED`), `post-heal` (the secondary, after a WAN partition), `resolved` (both regions, after the resolutions), and
  in recovery `after-interruption`, `witness-loss`, `divergence`, `refused-resolutions`. Transfer, promotion and recovery
  snapshots include `readbacks` linking ordinary objects to current-version GETs. The separate `retention` snapshots
  contain only jobs and pinned checkpoint reads in both regions at the end of the case.
* `pointer_scans`: `{region, kind, pointer, read_http_id, references: [{namespace, key, sha256, get_http_id}]}` for every
  version, alias and checkpoint group of tenant alpha, in passes with a pause of 3 s; not in recovery. The objects are
  read in the same region after the pointer (HEAD above 8 MiB). An alias has the pointer `<alias> -> <ref>`, and the
  version record it names is its first reference, without a digest.
* `alias_polls`, `route_polls`, `status_reads`, `metric_scrapes`, `alert_reads`, `policy_reads`, `conflict_reads`,
  `conflict_alert_reads`, `usage_reads`, `balance_reads`, `quota_reads`, `hello_reads`, `state_polls`: `{region, http_id}`,
  with `tenant` and `alias` where they apply. Samplers run for the whole case: metrics and routes about every second,
  the status with every second and the alerts with every fifth scrape, `prod-small` of every tenant that uses it once
  per second (not in recovery).
* `requests`: inference requests `{id, tenant, kind, body, idempotency_key, region_sent, attempt_http_ids, scheduled_ns,
  replay_of, final_status}`. Kinds: `route` (follows the routing documents as in `environment/app/task/interfaces/sdk.md`
  section 4), `stale`, `local`, `missing-version`, `billing`, `replay`, `retry-other`, `quota`, `quota-first`,
  `quota-second`, `quota-over`, `crash`, `held-reply`, `recovery`.
  For `replay`, `replay_of` identifies an earlier successful request to the same region. Bind both requests to
  the same tenant, explicit key and exact input bytes, and both responses to the original identity, version,
  serving region and full JSON. The original exchange fixes the device tag and alias observation window
  (10 s before its send through its response). A new execution, including `retry-other`, uses its own window.
* `transfer_ticks` records the schedule time, label, planned count, actual sends, unavailable routes, unavailable
  targets and client saturation for each transfer tick. Success rates use request send times. Selection failures
  are reported separately from saturation.
* `chains`: `{chain_id, keys, write_ids, reads}`, 12 chains of `workload_gen.chain`, listed in the other region from
  before the first write until two complete pages after the last. `group_observations`: `{region, members,
  list_http_id}`, lists of the secondary while an atomic commit group arrives.
* `switchovers`: `{id, kind (planned, failback, drill), from, to, request_http_id, poll_http_ids}`;
  `switchover_probes`, `failback_probes`, `version_probes`, `format_probes`, `object_probes`, `registry_probes`,
  `credential_probes`, `isolation_probes`, `listener_probes`: `{name or scope, http_id, ...}`; `resolutions`:
  `{conflict_id, action, http_id}`; `drills`: `{scenario, runbook, bindings, steps}`.
* `jobs` (one, in `case-index.json`): the submission, `attempts` with the audited ranks, `audit`, `state_polls` and
  `checkpoints` (`{region, generation, step, attempt_id, first_listed_ns, list_http_id, members}`, with the member bytes
  read from that region by version when the observer first sees the group and again during the handoff and final
  retention checks).
* `device-ready` records `uid`, `ready_ns` and the daemon and relay process IDs in the device container.
  `devices` records `uid`, `region` and `rotation`. `device_sequences` records every sequence in the daemon logs
  as `{tag, device, region, release, adapter, seq_id, opened_ns, closed_ns, tokens: [{token, pos_last, step_id, end_ns}], raw}`.
  In recovery, `devices` includes `log_status` and an artifact `relay_log` of successful opens and Steps.
  Sequences include `epoch` and `steps` with `step_id`, `start_ns`, `end_ns` and `pos_last`, including Steps with
  no sample. The observer joins the sealed Step and entry files with the sequence and token files.
* `roles`, `network-roles`, `networks` (container and network inspections), `wan-observations` (the proxy's log),
  `docker_commands`, `readiness`, `restart_samples`, `durability_reads`, `listeners`, `pod_logs`, `otlp_exports`
  (`{collector_region, received_ns, body}`).
* Recovery only: `interrupted_switchovers` (including `caught_up_http_id` for the source status and
  `source_poll_http_id`, `target_poll_http_id` for the two reports after replication catches up),
  `crash_operations` (`{id, kind, attempt_http_ids, ...}`), `crash_replays`,
  `held_replies` (`{id, device, result, held_http_id, conflict_http_id}`, where `result` includes `held_ns`, `tag`, `epoch`, `seq`,
  `step_id`, `pos_last` and `token`),
  `crash_reads`; `takeover_replays` (`{http_id, original_http_id}`); `divergent_changes`, `divergence_resolutions`
  (`{name, action, http_id}`), `divergence_inference`.
* Diagnostics that no predicate reads: `case-events`, `wan-control`, `device-actuation`, `failed_transfers`,
  `checkpoint-lists`, `incomplete-groups`, `format-state-reads`, `cleanup-errors` and the `training-*` files, of which
  `training-audit` is the source of `jobs`.

## 3. Case families

There are six families, each with seed 11. `../toolkit/phase_plan.py` draws the values from the ranges of `plan.json`
with `workload_gen.Stream(seed, "plan/<family>")`. The adapter uses only the draws named below; the operations follow
each other without fixed start times.

Every case first waits for `/readyz` of both regions, the initial roles and the negotiated format, uploads the releases
`sim-1b-v1`, `sim-3b-v1` and `lora-alpha-v1` with their versions and aliases, uploads the corpus in the cases with
training, and waits until the secondary has the fixture journal. It then writes a burst of 320-byte objects (505 in
steady, 210 otherwise) and polls each in the secondary.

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
direct writes and the serving client 12 route-following requests per second. A separate observer collects checkpoint
members from west during the transfer. A pinned GET returning 404 triggers another listing to distinguish concurrent
retirement from a listed but unreadable member. Snapshot `post-switchover`, 12 writes to the
old primary, the job runs to its end in west. Then `runbooks/planned-switchover.json` of the submission with the built
drctl (source west, target east) under the same traffic; snapshot `post-drill`.

**regionloss**: clock of east ahead. Billing retries and concurrent quota streams of tenant delta in both regions
(`quota_phases` name `partition-cap`) while both replication links are cut; the links are restored. Job in east; from step
40 of 120 (scaled) a 4 MB/s throttle. Loss: when east lists a generation at or after step 60 of 120 (scaled) that west does
not list, or at the drawn `fallback_step` (scaled). `loss-start` is the cut of the first peer link; 10 s later the witness
link of east is cut and its platform, devices and ranks are paused (`region-blackout-start`). The first new-epoch
write, snapshot `promotion` and the paused-region probe start together when west reports epoch 2. At 31 s after
the loss the evaluator issues 320 route-following requests, with the thaw at least 65 s after them and 96 s after
the promotion. East must report `fenced` and refuse 12 writes before its links are restored. After the rejoin: the
conflict list with exactly the two writes made during the cut, a refused failback (`before-resolve`), another list 121 s
later, one `reapply` and one `discard`, convergence, the job runs to its end in west, `resolved` snapshots 121 s later.
Then `runbooks/failback.json` (source west, target east), snapshot `post-failback`, ledger reads 30 s after the last
traffic and again 31 s later.

**partition**: clock offset of west. 12 chains. Both directions of `api`, `admin` and `replication` cut for the drawn
120-150 s and until the billing and quota requests have finished, with 110 markers, four writes per second to east, 140
route-following requests, the first quota round, `retry-other` requests and concurrent quota streams of tenant delta.
Ledger reads 60 s after the heal; snapshot `post-heal`. Job in east; at step 45 of 120 (scaled) the peer links are cut, and
after the two conflict writes the witness link of east (`loss-start`, `region-isolation-start`). Snapshot `promotion`, the
second quota round, and from 101 s after the promotion `runbooks/region-loss.json` (source east, target west). Then the
heal, conflicts and resolutions as in regionloss, with the ledger reads of the quota probe 60 s after the rejoin, and
ledger reads of every tenant twice, 31 s apart, before the `resolved` snapshots. The adapter requests the failback itself
(`POST /geo/v1/failback` to east). X5-FBK-003 checks both the early refusal and the subsequent completed transfer,
including the new grant, retained data and writes to east.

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

**recovery** (`../recovery_case.py`): failures that end neither a region nor all of its connections. Every part starts from
two settled regions, takes the current primary from their status and restores all links at its end. Names, contents and
the offsets of the kills are drawn once per independent run or pair.

* Interrupted switchover. Four writes per second go to the primary. Its replication link has 1 MB/s and a 12 MiB object
  has just been acknowledged when the switchover is requested. All peer links are cut right after the 202. The source is
  polled until `ABORTED` or `COMPLETED`. Another request follows 31 s after the last cut. Once the links return, the
  first source status response with equal outbound acknowledged and committed positions starts one 30 s window.
  In parallel, read snapshot `after-interruption`, poll both regions about the interrupted request and request a new
  switchover, retrying only a refusal. Both `ABORTED` responses for the old ID and the new 202 must arrive by the end
  of that window. Follow the new transfer to completion, which can occur later, and take snapshot `post-switchover`.
* Kills. Nine clients create and delete objects, overwrite one object, move an alias and create versions; two send
  inference requests of tenant beta. Each repeats a request with the same key until it has a final answer. The witness
  link of the secondary is cut while the primary container gets SIGKILL and starts again three times; then the secondary
  once. Repeat answered mutations, then read both regions. Every live object must have the acknowledged bytes
  and version. Deleted keys must return 404. Each region must list every acknowledged model version
  exactly once, with the original record.
* During the first primary kill, send a separate single-token request for tenant alpha to its local
  `chat-small@1`. The relay holds the Step reply after retaining its sample. Confirm SIGKILL and exit status 137,
  then release the reply and restart the same container. The original HTTP exchange must have received no response
  bytes. Repeat it twice with the original credentials, key, request ID and bytes, then vary the seed under the
  same key. Check both local replies against the oracle and the sealed sample, and require a definite conflict on
  changed input. For both tenants match opens and Steps to the relay log and reject new work in a region after a
  complete execution there. An unfinished prefix may be retried. Read usage, balance and quota in both regions
  61 s after the last kill and again after the next takeover. Alpha has just one charge until the later registry
  probes. Beta's totals come from the ordinary crash requests.
* Target without a device. `FAULT_HANG` on both devices of the secondary; a switchover is requested 31 s later
  (`switchover_probes` name `unhealthy-target`). After `ClearFault` the region has to serve again.
* Primary without witness. Another 12 MiB object is on its way at 1 MB/s when only the witness link of the primary is cut.
  Snapshot `witness-loss` when the secondary reports the next epoch, answered writes are repeated at the new primary, and
  the roles are checked again 12 s after the link returns.
* Divergent registry. All peer links are cut, and the primary commits two objects, two versions that refer to them, an
  alias update and a deletion. Then its witness link is cut. Snapshot `divergence` at the new primary, one version is
  created there, and the links return. The operator sends the nine resolutions of `recovery.RESOLUTIONS` in
  their order: three of them come while the entry they depend on is open or after it was discarded. Snapshots
  `refused-resolutions` and `resolved`, then inference through the alias in both regions. Check the raw version lists in
  both `resolved` snapshots. The alias must point to a new version whose objects include the reapplied manifest at
  its original namespace and key with a new `version_id` and the same digest. The seeded manifest has identical
  bytes at another key, so the digest alone cannot establish the link.

## 4. Rules

Do not reuse a case for another seed, family or submission. Do not expose evidence, salt, witness log, admin sockets or
credentials of other principals to the platforms. Do not retry a participant failure until it passes. Do not normalize
away failed, late or partial responses. Never record a value that was not observed: what is missing stays missing, and
the check is `INCONCLUSIVE`.
