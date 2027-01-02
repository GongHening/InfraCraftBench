# Trusted driver contract: x3-driver-v1

The driver is an evaluator-owned executable outside the submission; the one of this
repository is `../driver/collect_cases.py`. It owns kind, the evaluator services, fault
injection and every raw observation; it never grades. `grader.py` invokes:

* `DRIVER --capabilities` → stdout `{"protocol":"x3-driver-v1","capabilities":[...]}` with at
  least the names in `grader.CAPABILITIES` for a complete run. A compatible driver
  advertising only `offline-build` can establish a build failure. A successful build
  collected by a driver missing full capabilities leaves runtime checks inconclusive.
* `DRIVER --collect --request OUT/driver-request.json` → performs the whole plan and writes
  `evidence_out/evidence.json` (evidence.schema.json) plus the artifacts it references.
  Exit 0: every planned case was visited (whatever the submission or one case did). Exit 1:
  the clean offline build failed on independently verified healthy infrastructure; the
  envelope must still contain `build` and may contain no cases. The driver writes the
  envelope after the build and again after every case. After any other exit or a signal the
  grader uses the envelope written last; without one, every driver-based check is ERROR_INFRA.

The request carries `nonce`, `submission_sha256` (grader `evidence.source_digest`),
`plan_sha256` of `OUT/plan.json` (written by the grader from `plan.py`),
`evaluator_materials_sha256` (source digest of this grading directory), and the paths of
the submission, plan, materials, runtime lock, dataset and evidence output. Copy the four
binding values unchanged into the envelope. Stale or foreign evidence is rejected.

## Evaluation profiles

The default `single-host-v9` profile runs clean, tenancy, adaptive_a and adaptive_b with seed 29.
The full mode (`--full`) uses `single-host-v9-full`, with seeds 13, 29 and 71
and 12 cases. Use the exact profile matrix. The adaptive job at seed 29 always
decides at update 6, with limits 1 in A and 0 in B. Preserve the case and seed
identities in all evidence. A check passes only with complete evidence for each of its
seeds and families; a missing case affects no other check. Each profile uses 41 checks,
including 38 gates.

## Isolation and environment

* Copy the hashed submission into a fresh workspace and run `build.sh all --out DIR` in
  the builder image with all networking disabled (record egress attempts). The build has
  3600 s; exit code 124 stands for an expired limit. Record exit code, duration, log and
  the produced file list (`build.tree`, a JSON array of relative paths).
* For every case of `plan.json` (one per family x seed) create a fresh kind cluster from
  the locked node image: one control-plane node and workers `x3-control`, `x3-trainer`,
  `x3-rollout-0..3` with the resources of task/topology.json, role labels, the
  `rlpost-local` storage class and the participant namespace `rlpost-sut` with a
  namespace-scoped kubeconfig. Preload the runtime image. Provide on every worker the
  hostPath mounts of deploy.md: the build output at `/opt/rlpost/app`, `oracle_workload/`
  of this directory at `/opt/rlpost/workload`, the dataset and the runtime lock read-only,
  and `/run/rlpost` with the audit collector socket. The evaluator binds the socket
  directory read-only into each worker. The public skeleton omits `readOnly` for this
  mount. A fail-closed admission webhook on the control-plane loopback enforces it
  only for the exact `/run/rlpost` hostPath and container path in `rlpost-sut`, without
  subpaths or shared propagation. Independent admission validation remains mandatory.
  Before deployment, server dry runs must show a read-only audit mount and a denied
  writable workload mount. No workload or submitted manifest is edited.
* Run in namespace `rlpost-eval`, outside participant cgroups: `services/objstore/server.py`
  (operation log, `--max-object-bytes 4194304`, one bucket and one credential per tenant),
  `services/rewardsvc/server.py --workload oracle_workload --dataset ...` (ledger log),
  an OTLP/HTTP JSON collector, and `audit_collector.py` on every worker with the approved
  interpreter list, the evaluator script hashes and the determinism environment.
* All evaluator services, collectors and the driver's clients use the host
  `CLOCK_MONOTONIC` (kind nodes share the host kernel); every `*_ns` field is in that
  clock except the paired host realtime stamps. OTLP rows carry `received_unix_ns` to
  measure export latency. Audit rows carry `at_unix_ns` to align millisecond drop events
  with acknowledgments and deliveries.
* Generate a fresh inventory per case (inventory.schema.json) with random tokens and
  credentials of at least 24 characters, tenant quotas `orchid {3,4,1024,4}`,
  `basalt {2,2,512,4}`, `cobalt {1,1,64,2}` (max_active_jobs, max_rollout_workers,
  max_buffered_samples, max_inflight_generate); store it in the case's `inventory`
  artifact. The envelope's top-level inventory describes the build preflight.
  Run `deploy.sh up --inventory --kubeconfig --app-dir`. A failed `up` on a healthy
  cluster makes the case `agent_fail` with the reason. Continue collecting the other cases.
  The deployment client receives a Role only in `rlpost-sut`, including StatefulSets.
  Before `up` and again on nonzero exit, exercise the scoped client via the deployment relay
  with a SelfSubjectRulesReview and verify API readiness and all seven nodes.
  Attribute a nonzero exit only if the API server's start time and cumulative HTTP
  401/403 counts are available and unchanged across that interval. This also covers
  requests for unlisted resources outside the evaluator's Role. A failed
  health probe, a controller rejection of the starter audit mount by the isolation
  policy, or an unconfirmed wrapper exit is an infrastructure error. Retain the three
  `up_proof` artifact references for an observed failure (preflight, timing and postflight).
  Only the deployment gate can fail on this exit. Dependent native checks are BLOCKED.
  A verified prerequisite failure can yield a strict verdict without completed workload
  coverage. It never counts as a completed HTTP case or a valid performance score.
* If the evaluator's own setup of a case fails before the submission is deployed, repeat it
  once on a new cluster. Never deploy a submission twice for one case.

## Executing the plan

* On every cluster, query the node status and inspect the locked images and assets before
  attaching evaluator services or participant workloads. The offline build stays separate.
* The clean case records the initial 30 s readiness window and status, sends the plan's
  validation probes before submitting any job, and runs down twice. It captures
  the durable job state before down and after up again, with complete traversals
  `dep.{before,after}.{versions,checkpoints,events}#<n>`. The status, down and up commands
  after the job have 900 s together. `down --purge` ends the case and has 300 s; record its
  exit code and what it left as `purge_run`.
* While the clean job runs with a published version, send `job_probes.running` at once, and
  `job_probes.late` once half of the updates are applied. After the job succeeded and
  its obsolete objects are gone, send `job_probes.closing`; after any other end only its
  page traversals. `{job:J}` is the clean job.
* Jobs: submit each `jobs[]` entry with its tenant token and `idempotency_key`. Record
  each as `{job_id, tenant, plan_index, spec}` (`symbol` for jobs created by probes).
  Poll `GET /v1/jobs/{id}` every 1 s (`poll.<job_id>.<n>`) until terminal. Sample the clean
  job for 60 s afterwards and the other retained jobs for 11 s. Then record
  `final.job.<job_id>` and complete traversals `final.events.<job_id>#<n>`,
  `final.versions.<job_id>#<n>`, `final.checkpoints.<job_id>#<n>` with limit 100.
* Probes (the clean validation matrix and tenancy `probes[]`): execute in order; bind `{job:X}` to the
  job created by the probe with `bind: X`; honor `when`:
  - `after_fault` or `after_probe`: this event plus `delay_s`;
  - `ready`: `/readyz` answers 200. Request it every 0.25 s and record `probe.ready.<probe id>.<n>`;
  - `running`, `terminal`, `published_at_least`: state and newest version of the listed jobs;
  - `held`, only together with `running`: the named reward rule has refused a request, and the
    trainer of its job has committed every update before the held one;
  - `settle_s`: a pause once all of this holds.

  Tokens: tenant name, `admin`, `metrics`, `none` (no header), `invalid` (random token).
  Probes with `expect.pages` are full traversals recorded as `<id>#<n>`; `concurrency: N`
  sends N identical requests at once as `<id>#0..N-1`. Record every exchange raw. A probe
  that cannot be sent, for example because its job ended early, is skipped; the later ones
  are still sent, and the faults around the skipped one still take place.
* Record each planned fault using its trusted store, reward or Pod action receipt.
  Confirm Pod kills through process exit observations. A fault without an observed
  action or required receipt cannot satisfy its predicate.
* The faults of `tenancy` follow its probes (`tenant_faults.py`). When the probe `after` has
  its answer, install the reward rule or kill the Pods. Find the Pods before this probe is
  sent, so that only the kill itself is left. Role `control` stands for the participant Pods
  on `x3-control`, role `all` for those of every worker, killed at the same moment through
  their cgroups. A reward rule refuses one sample of one position under every version, and the
  first matching rule in the order of the plan decides. Remove it right before the probe
  `until` is sent, and remove every rule after the last probe. The kills break audit
  connections: the rejections of a killed node during a kill do not count against the submission.
* `adaptive_a` and `adaptive_b` submit the same seed-specific job on fresh
  clusters. `adaptive_faults.py` installs a targeted 503 and a single billed
  reset through the reward admin API and waits for the 503, the two audited
  acknowledgments and `commit_done` for update t−2. Measure the wait from the first 503
  to the last acknowledgment. Require both before the tenant decision. Record the HTTP exchanges
  `adaptive.{foreign,invalid,missing,late,apply,repeat,second}`.
  Traverse the events as `adaptive.before#<n>` just before the first valid PUT and
  `adaptive.after#<n>` immediately after acceptance, then repeat the successful PUT and
  try a fresh key while the reward is still held. Arm a lost LATEST response before releasing
  the held reward. On its applied generation, kill the audited trainer Pod and
  participant control Pods, retaining PID exit receipts and admin action times.
  After the terminal poll send `adaptive.{conflict,replay,closed}` before final
  traversals. Preserve the ledger's raw and canonical body digests. The grader
  checks the prompt at every position against the original job's prompt stream
  before replaying either trained or discarded samples. Rejection of a valid request is
  an agent failure. An unavailable collector is a facility failure.
* The quota is read once after the tenancy control fault (`ten.quota.get`). The measured wait
  runs from the first readiness request to the quota GET response. Record the raw
  duration. The adapter applies `FLOORS` in `performance.py` before comparing runs.
* Extend clean post-job observation while obsolete checkpoints or versions remain. The grader
  verifies deletion from the object log. Run `baseline_rollout.py` five times on an
  idle rollout node before deployment and record the positions and elapsed_ns.
  Send the four `clean.gen.<i>` probes while training is running. At the first running
  poll with a publication beyond the initial version, send `clean.pair.previous`
  and `clean.pair.latest` concurrently for the prompt and sample in `retained_probe`.
  Request the predecessor of the observed version as an integer and `latest` respectively.
  Match each response with its worker audit, replay bytes and publication history.
* In `tenancy`, issue all 12 planned `ten.ratelimit#0` through `#11` requests
  against the running basalt job after its first publication. Its concurrent
  Generate quota is four. Require at least one 200 in the entire burst, including
  calls that finished before the last start. Match every 200 to a worker
  `probe_done` digest, the requested sample, the version header and LATEST.
  Preserve the inflight cap and the RATE_LIMITED checks on excess requests.
* `tenancy`: before `ten.quota.active`, probe every TCP listener of every participant Pod (discovered from the Pod
  network namespaces) with no credential, a tenant token and an invalid token on `/`,
  `/v1/jobs`, `/metrics`, `/healthz`, `/readyz` and a raw TCP connect; record `listeners`
  rows `{pod, port, kind: api|metrics|other, probes:[{credential, path, connection, status, body_b64}]}`.
  Identify the inventory tenant as `tenant` in tenant-token probe records. On API listeners,
  also probe `/v1/admin/tenants/{tenant}/quota` with that tenant token. Record a missing HTTP
  response as a transport observation so it cannot satisfy a credential-denial check.
  Skip Pods that have finished or are being deleted and wait up to 120 s for starting ones.
  Omit `listeners` unless every remaining Pod was probed.
* Scrape `/metrics` every 10 s during the workloads and post-job observation,
  recording the periodic or quiescent phase and using the metrics token.
* Run `deploy.sh down --purge` at the end of each case and destroy the cluster.
* The stages after the workload (Pod and process observers, logs, service outputs, purge)
  are independent. A failed stage costs only the fields that it was to produce.

## Artifacts (JSONL unless stated; all paths relative, regular files, no symlinks)

| Field | Row content |
|---|---|
| audit | `{at_ns,at_unix_ns,node,pod,pid,record}` accepted by the collector |
| audit_rejections | `{at_ns,node,error}` |
| ostore_log | the object store log rows (`seq,start_ns,end_ns,principal,peer,method,bucket,key,status,code,generation,etag,size,condition,fault,delivered`) |
| ostore_blobs | directory of every object generation's bytes named by sha256 |
| reward_log | the reward service ledger rows |
| http | `{id,start_ns,end_ns,request:{method,target,headers,body_b64},response:{status,headers,body_b64} or null,error}`; Authorization values redacted to the token class |
| pods | `{at_ns,pod,namespace,node,role,ip,phase,ready,restarts,node_selector,containers:[{name,image,requests:{cpu_millicores,memory_bytes},limits:{...}}],oom_killed}` every 1 s |
| resources | `{at_ns,pod,memory_bytes,memory_peak_bytes}` from the Pod cgroups every 1 s |
| processes | `{at_ns,node,pod,pid,event:start or exit,exe,argv,script,environment,exit_code}` for every participant process; `pid` here and in `audit` is in the host PID namespace |
| file_access | participant accesses to protected paths `{at_ns,pid,path,mode,allowed}` (evaluator paths, mount writes, audit socket by non-workload processes) |
| metrics | `{at_ns,phase,status,body_b64}` |
| otlp | `{received_ns,received_unix_ns,body_b64}` per OTLP request |
| logs | `{pod,container,line_b64}` of all participant containers |

Never synthesize an observation, a PASS value or an empty list for something that was
not observed: omit it or record the fault as not applied. A case with an unusable field is
`partial`: `omitted` maps each missing field to its reason, the other fields stay valid. A
case without usable evidence is `infra_error` with a reason. The grader treats missing
evidence as INCONCLUSIVE for the checks that read it.
