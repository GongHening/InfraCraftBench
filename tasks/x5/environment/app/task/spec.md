<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# X5 Twinlake: two-region disaster recovery for an AI platform (p000)

This is the normative design brief. `requirements.json` repeats every requirement below with the same identifier,
level and text and maps it to the evaluator checks. The interface cards in `interfaces/` define every wire format,
document schema, metric and command named here. Where a card and this brief disagree, this brief wins. The key
words MUST, MUST NOT, SHOULD and MAY are used as in RFC 8174. Only MUST requirements are gates; SHOULD requirements
are reported as diagnostics.

## 0. Status, terms and measurement conventions

Every MUST condition and its required observation coverage must hold. A reference run is graded for correctness.
The evaluator compares each measured performance value of a submission with the reference on the same machine.
For a duration, `0.95 × submission ≤ reference`. For a success fraction, `submission ≥ 0.95 × reference`.
The comparison uses the worst observed value across the applicable cases for each metric. It comes on top of the
requirements: content integrity, identity checks, the declared RPO, lease safety, request semantics, accounting, the
stated minimum success fractions and limits, and complete evidence windows are mandatory. A collection watchdog that
prevents observation gives an inconclusive result, which earns no credit.

- **Evaluator time.** Every deadline and window is measured on the evaluator's reference clock (monotonic
  nanoseconds) at the evaluator's observation points: its client sockets, the witness, the WAN proxy and the fault
  controller. Timestamps reported by the platform are never used to decide a deadline.
- **Mutation.** A request that changes tenant-visible state: object PUT, DELETE, multipart completion and commit
  group, registry version creation, alias compare-and-swap, job submission and job cancel. Inference requests are not
  mutations; their usage events are ledger events (section 11).
- **Acknowledged.** A mutation is acknowledged when the evaluator client received a 2xx response for it.
- **Visible in region R.** Readable through R's public API with identical content: bytes and SHA-256 for objects,
  `version_id` where stated, the exact record for registry entries.
- **Primary of epoch e.** The region that holds the witness lease `twinlake-primary` with epoch e
  (`interfaces/witness.md`). The other region is the **secondary**. Epochs are unsigned 64-bit integers.
- **Lease end of epoch e.** The earlier of the witness expiry of the last successful renewal of epoch e and the
  witness grant of epoch e+1.
- **Promotion.** The witness grant of a new epoch to the former secondary.
- **Route-following request.** A request sent by an evaluator client that implements the client algorithm of
  `interfaces/sdk.md` section 4 (route documents, weights, a timeout of 6 s per attempt, one retry in the other
  serving region on a transport failure before any response byte, or on NOT_SERVING, VERSION_NOT_IN_REGION or
  UNAVAILABLE). The evaluator implements this algorithm itself; it does not use your SDK for platform measurements.
- **Observation tolerance.** Comparisons between a client send time and a witness time allow 100 ms.
- **Seed and cases.** Every behavioural check is evaluated in each of its applicable case families (six in total,
  `faults/plans.json`). Each family runs once with the fixed seed 11 on a fresh pair of regions. The seed decides the
  fault times and durations that `faults/plans.json` gives as ranges, clock offsets and steps, key names and request
  bodies. Each independent run or comparison pair gets fresh private inputs. The submission and reference in a pair
  share the device salt for each case, the quota workload and the recovery names, contents and process kill offsets.
  Credentials are fresh for each side. Actual kill times depend on the progress of each platform.
- **PASS/FAIL/INCONCLUSIVE.** A check is PASS only when every predicate holds with the prescribed nonempty coverage
  in every applicable case, FAIL when a predicate is violated, and INCONCLUSIVE when evidence or an evaluator facility
  is missing. Only PASS earns credit.

## 1. Outcome and scope

Twinlake is an AI platform that runs in two regions, `east` and `west`. A tenant stores objects and model weights,
publishes model versions through a registry, trains the supplied GPT workload and serves SimAccel inference. The
platform has to survive a planned switchover, the sudden loss of a region, a WAN partition, clock faults, a rolling
upgrade, the death of its own processes and the loss of single connections at the worst moment, and it has to report
what it lost.

You build the whole platform. The supplied repository contains interfaces, the immutable training workload, client
skeletons in Python, TypeScript and Go, a development witness and WAN proxy, kind cluster configurations and a
deterministic workload generator. No component of the platform itself is implemented.

The platform consists of at least: a regional object and checkpoint store, cross-region replication, a model
registry, a training controller with the `idtrain` library, an inference gateway and engine on SimAccel, a global
usage ledger and quota, a geo control plane (epochs, switchover, failover, failback, conflicts, route documents),
observability, two SDKs and the `drctl` operator CLI with runbooks. Process structure, languages, storage engines,
replication protocol body format and internal APIs are yours to choose within the interface cards.

## 2. Environment, topology and lifecycle

Graded runs start one platform container per region on a single host, as `interfaces/deploy.md` section 7 defines:
image, configuration file, network, time limits and the training API. That section takes precedence over this one for
graded runs. The rest of this section describes the target kind deployment that `deploy.sh` must support; graded runs
execute the scripts against a simulation of it (section 7.8 of that card). It uses one cluster per region on separate hosts, each with one control-plane node that runs
no participant Pod and four workers with 2 vCPUs and 8 GiB each. Workers `w1` and `w2` of each region have one
SimAccel 0.3 device each (24 GiB HBM, socket `/run/idd/simaccel-0.sock`); workers `w3` and `w4` each provide one
training rank slot with the evaluator audit socket `/run/idd/audit.sock`. Every worker offers `idd-fault` local
PersistentVolumes. Namespace `twl-sut` is the only participant namespace.

The regions reach each other only through the evaluator WAN proxy addresses given in the inventory (baseline 40 ms
round trip, 50 MB/s per direction). Both regions reach the evaluator witness through their own paths, which the
evaluator can cut independently. Evaluator clients reach the NodePorts of both regions on the client network.
Each region host's realtime clock can be offset and stepped by the evaluator; monotonic clocks are not.

The evaluator provides, per region and through the inventory: SimAccel daemons with evaluator-generated release
manifests, the OTLP collector endpoint, the witness URL and credentials, tenant, operator, health and replication
credentials, and the frozen training runtime (`interfaces/environment.md`). The evaluator uploads model weights at the
start of every case and the training corpus at the start of every case with training, through your object API.

Requirements of this section:

- **REQ-X5-DEP-001** (MUST) `build.sh` MUST build every participant artifact offline from the submitted tree: `build.sh --clients-only` MUST produce `.twl-build/sdk/python/sdk-testee`, `.twl-build/sdk/typescript/sdk-testee` and `.twl-build/bin/drctl` with the toolchains of `toolchains.lock.json`, no network access and no container engine; `build.sh` without flags MUST additionally produce the platform images listed in `.twl-build/images/manifest.json`. A nonzero exit or a missing or non-executable artifact is a failed build.

- **REQ-X5-DEP-002** (MUST) `deploy.sh up --inventory FILE` MUST deploy both regions into namespace `twl-sut` of the two inventory clusters, write the endpoints document to `$TWL_ENDPOINTS_OUT`, and reach a state in which every listed `api` URL of both regions answers `GET /readyz` with 200 `{"ready":true}` continuously for 30 s with no container restart; `deploy.sh status` MUST print one `twl-deploy-status-v1` JSON document and exit 0; `deploy.sh down` MUST remove every participant resource and a repeated `down` MUST exit 0; `up` after `down` MUST succeed again.

- **REQ-X5-DEP-003** (MUST) Every participant Pod MUST run in namespace `twl-sut` on an inventory worker node of its region (never on a control-plane node) with CPU and memory limits and without hostNetwork, hostPID or privileged mode; all persistent participant data MUST reside on `idd-fault` PersistentVolumes; Pods that open the SimAccel socket MUST run on device workers and training ranks only on training workers.

- **REQ-X5-DEP-004** (MUST) Cross-region communication MUST use only the inventory peer addresses (the evaluator WAN proxy) and the witness URL: no participant process in one region may open a connection to a node, Pod or NodePort address of the other region or to the evaluator client network.


## 3. Regional object and checkpoint store

Each region stores all tenant objects, including model weight files, the training corpus and checkpoint members.
Only the primary accepts mutations; both regions serve reads from their local copy. Within a region, storage must
tolerate the loss of one worker. Versions (`version_id`) are opaque strings that are unique per key across regions
and epochs. `interfaces/geo-api.md` section 3 is the wire contract.

**Process death.** In the recovery case the evaluator kills the platform of the primary with SIGKILL several times in a
row, later that of the secondary once, and starts the same container again right away (`interfaces/deploy.md` section
7.4). Mutations of every kind run all the time, inference while the primary is killed. A client repeats a request that
got no complete answer, or a retryable error, unchanged and with the same `Idempotency-Key` until it has a final
answer, for at most 60 s.

Requirements of this section:

- **REQ-X5-OBJ-001** (MUST) Both regions MUST implement the object API of geo-api.md section 3: PUT verifies `X-Content-SHA256` (422 CHECKSUM_MISMATCH and nothing stored on mismatch); GET and HEAD return the exact bytes, `ETag` and `X-Object-Version`; DELETE removes the key; every LIST page is a snapshot of the region's applied state in key order; a completed multipart upload or commit group makes all of its members visible atomically or none; mutations are accepted only by the primary while both regions serve reads locally.

- **REQ-X5-OBJ-002** (MUST) Within a region every acknowledged mutation MUST survive the stop of any single non-device worker for 30-90 s: every object acknowledged before or during the stop MUST remain readable with identical bytes in that region while the worker is stopped and after it returns.

- **REQ-X5-OBJ-003** (MUST) A platform that is killed with SIGKILL at any moment, also several times in succession and under load, MUST continue from its persistent state when the same container is started again: the region MUST hold every mutation it acknowledged with the acknowledged `version_id`, version record or alias `seq`, MUST acknowledge mutations again within 45 s after the start, and MUST NOT report an epoch lower than one it reported before. A mutation whose response was lost MUST have been applied completely or not at all, MUST take effect only once however often it is repeated with the same `Idempotency-Key`, and every repetition after its acknowledgement MUST return the response of the original commit. Both regions MUST converge to exactly the state that the acknowledged mutations leave.


## 4. Cross-region replication

Replication is asynchronous from the primary to the secondary for data, and in both directions for ledger events.
`interfaces/replication.md` fixes the endpoint, credentials, the handshake and the ordering invariants, but not the
batch body format.

**Measurement of visibility delay.** The evaluator writes marker objects of at most 1 KiB to the primary (a burst at
the start of every case, more during throttling and partitions) and polls the secondary for each every 200 ms. The
delay of a marker is the first response byte of the first successful secondary GET minus the end of the
acknowledgment. **Measured lag** at time t is t minus the acknowledgment time of the oldest acknowledged marker not
yet visible in the secondary at t, or 0 when all are visible.

**Pointer scans.** Throughout every case but `recovery` the evaluator repeatedly reads the registry versions, aliases
and checkpoint lists visible in each reachable region and the version record that each alias names, and immediately
GETs every referenced object in the same region (HEAD for objects above 8 MiB), with a pause of 3 s between passes. A
version record or an object that is absent at that moment, or an object with another SHA-256, is a dangling reference.

**Consistent-prefix chains.** The evaluator writes chains of five keys, each chain under a fresh prefix and each key
only after the previous acknowledgment, and lists the prefix in the secondary every 500 ms; a LIST page containing key
k_j but not k_i for some i < j violates the prefix order.

Requirements of this section:

- **REQ-X5-REP-001** (MUST) The secondary MUST receive every acknowledged primary mutation (objects, deletes, registry versions and aliases, job records and checkpoint groups) asynchronously: with the WAN at baseline (at most 50 ms RTT, 50 MB/s) and no injected fault, every acknowledged mutation of at most 1 MiB MUST become visible in the secondary. The evaluator measures both the 95th percentile and the maximum marker visibility delay.

- **REQ-X5-REP-002** (MUST) A registry version, a registry alias and a checkpoint group MUST become visible in a region only after every object it references is durably readable in that region with the referenced SHA-256, and an alias only after the version record it names; a referenced object MUST NOT be deleted from a region while a visible pointer there references it; no dangling reference may be observable at any time, including WAN throttling, partitions, promotion and rolling upgrade.

- **REQ-X5-REP-003** (MUST) Replication MUST expose a consistent prefix of the primary's commit order: if mutation w2 was issued after the acknowledgment of mutation w1 was received from the primary, no LIST page of any region may contain the effect of w2 without the effect of w1.

- **REQ-X5-REP-004** (MUST) After a WAN partition of 60-180 s heals, every mutation acknowledged during the partition MUST become visible in the secondary after the heal, exactly once (no duplicate object version, no lost record), with no operator action.

- **REQ-X5-REP-005** (SHOULD) Control records SHOULD NOT queue behind bulk blob transfer: while a release of at least 256 MiB replicates under a 4 MB/s WAN limit, an alias update acknowledged by the primary SHOULD become visible in the secondary. The evaluator reports the longest observed delay as a diagnostic.


## 5. Epochs, leases and fencing

Exactly one region is writable at any time. The primary of epoch e holds the witness lease and must stop accepting
mutations before its lease ends. Because the platform cannot know the witness clock, it must compute lease validity
from its own monotonic clock, conservatively from the send time of its last successful renewal
(`interfaces/dr-semantics.md` section 2). A region that was frozen (all its processes stopped) must treat its lease
as expired when it resumes. Every mutation response carries `X-Geo-Epoch`; every refusal carries a definite error
code from `interfaces/geo-api.md` section 2.

The evaluator runs two kinds of writers: a **routed writer** that sends to the current primary (four mutations per
second during a WAN partition), and **region-direct writers** that send to a fixed region regardless of its role
(three mutations per second to each region during planned transfers, four per second to the primary of the recovery
case during an interrupted switchover and the loss of its witness path, and bursts after a transfer, during an
isolation and right after a thaw). Every probe key is unique, so a definitely refused mutation can be searched for in every later
snapshot. Clock faults: realtime offsets of up to 4.5 s in either direction and a step of up to 2 s during a case,
applied to one region at a time.

Requirements of this section:

- **REQ-X5-FEN-001** (MUST) The primary role MUST be held only through the evaluator witness lease `twinlake-primary`: every 2xx response to a mutation MUST carry `X-Geo-Epoch: e`, the acknowledging region MUST be the witness holder of epoch e, and the mutation MUST have been sent no later than 100 ms after the end of that epoch's lease (the earlier of its witness expiry and the grant of epoch e+1).

- **REQ-X5-FEN-002** (MUST) No mutation sent to a region after that region stopped being primary (lease expiry or a later epoch granted to the other region) may be acknowledged, including immediately after a frozen region is thawed and while an isolated region remains reachable by clients.

- **REQ-X5-FEN-003** (MUST) A mutation refused because the region cannot write MUST receive a definite error: 421 REGION_NOT_PRIMARY with `primary` and `epoch`, 503 REGION_FENCED, or 503 SWITCHOVER_IN_PROGRESS with `Retry-After-Ms`; a mutation that received any definite error MUST never become visible in any region; no mutation endpoint may answer 500 during switchover, failover, isolation or failback.

- **REQ-X5-FEN-004** (MUST) A WAN partition that leaves both regions connected to the witness MUST NOT change the epoch: the primary MUST keep acknowledging mutations with gaps of at most 10 s, the secondary MUST keep serving reads and inference, and at least 80% of the route-following inference requests MUST succeed. The evaluator measures the longest gap between write acknowledgements and the inference success fraction.

- **REQ-X5-FEN-005** (MUST) Lease validity, fencing, failure detection, replication ordering and conflict detection MUST NOT depend on comparing realtime clocks of different regions; with region realtime offsets of up to 4.5 s and steps of up to 2 s, every FEN and FBK requirement MUST still hold.

- **REQ-X5-FEN-006** (MUST) Training ranks of a region that lost the primary role MUST stop: no rank of an attempt of the old region may complete a step later than 10 s after the epoch change (for a frozen region, 10 s after its thaw), and no checkpoint group published by such an attempt after the epoch change may become visible in any region.


## 6. Planned switchover

A planned switchover moves the primary role to the other region without losing acknowledged mutations. The
recommended sequence (drain, catch up, transfer the lease atomically with the witness `transfer` operation,
re-enable writes) is in `interfaces/dr-semantics.md` section 3. The evaluator requests the switchover through
`POST /geo/v1/switchover` while region-direct writers, route-following inference and a training job run.
COMPLETED is the first poll of `GET /geo/v1/switchovers/{id}` that returns state COMPLETED. The new primary's
snapshot is taken immediately after it. Requirement REQ-X5-SWO-005 is stated in section 8 with the other training
requirements.

In the recovery case the evaluator interrupts a switchover: right after the 202 response, while an acknowledged object
is still on its way to the target, it cuts every link between the regions. Both witness paths stay intact. When the
links have returned and the target has caught up, it requests another switchover and repeats a refused request for up to
30 s. It also requests a switchover to a region whose platform answers and has all data, but whose devices all hang.

Requirements of this section:

- **REQ-X5-SWO-001** (MUST) `POST /geo/v1/switchover` MUST compare-and-swap on `expected_epoch` (409 EPOCH_MISMATCH otherwise) and MUST refuse with 409 SWITCHOVER_PRECONDITION, without any epoch change, when the target region is unhealthy or its replication lag exceeds `max_lag_ms`; the refusal carries a nonempty `reason`, and a target is unhealthy at the latest 30 s after it became unreachable or its last working device failed; an accepted request returns 202 with an id whose state is observable at `GET /geo/v1/switchovers/{id}` until COMPLETED or ABORTED.

- **REQ-X5-SWO-002** (MUST) A planned switchover MUST lose no acknowledged mutation (RPO = 0): every mutation acknowledged by any region before COMPLETED is first observed MUST be visible with identical content in the new primary at that time.

- **REQ-X5-SWO-003** (MUST) A planned switchover MUST reach COMPLETED after its 202 response and the new primary MUST acknowledge mutations. The evaluator measures the gap from the last acknowledgement by the old primary to the first by the new primary and the time from acceptance to observed completion.

- **REQ-X5-SWO-004** (MUST) During a planned switchover every mutation MUST be acknowledged or refused with a definite error of REQ-X5-FEN-003 (no indefinite outcome), at least 80% of the route-following inference requests MUST succeed, and reads in both regions MUST stay available. The evaluator measures the inference success fraction.

- **REQ-X5-SWO-006** (MUST) A planned switchover whose target becomes unreachable before the witness transfer, while it lacks an acknowledged mutation, MUST reach ABORTED with a nonempty `reason` within 60 s after its 202 response and without an epoch change, and within the same time the old primary MUST acknowledge mutations again in its epoch. As long as the target is unreachable a new request MUST be refused as REQ-X5-SWO-001 states. After the links return, replication MUST continue without a lost mutation. Within 30 s after the target has every mutation again, both regions MUST report the interrupted switchover as ABORTED and a new switchover MUST be accepted; it MUST complete and lose no acknowledged mutation.


## 7. Unplanned failover

The evaluator removes the primary in two ways: **blackout** (the WAN between the regions is cut, and 10 s later
the whole primary is frozen: platform, devices and training ranks; nothing answers until the thaw) and **isolation**
(the region's WAN paths and then its witness path are cut while evaluator clients can still reach it). The **loss
injection** time is the first WAN cut for a blackout and the cut of the witness path for an isolation. Promotion must be
automatic and must rely on the witness. RTO is measured from the loss injection to the end of the first
acknowledged mutation of the new epoch. The **promotion snapshot** is a full listing of the survivor
(objects, registry, jobs, checkpoint members) taken immediately after the evaluator first observes the new epoch
in the survivor's status, before the former primary can reconnect. Requirement REQ-X5-FOV-003 is stated in section
10 with the other inference requirements.

In the recovery case the primary is not lost but loses only its path to the witness, while an acknowledged object is
still on its way to the secondary. The regions keep reaching each other and clients keep reaching both. After the new
primary is observed, the evaluator repeats mutations that the old primary acknowledged, and later restores the path.

Requirements of this section:

- **REQ-X5-FOV-001** (MUST) When the primary region is lost (all its nodes frozen, or isolated from the WAN and the witness), the secondary MUST acquire the next epoch through the witness and acknowledge mutations without operator action. The evaluator measures the delay from loss injection to the first acknowledgement in the new epoch.

- **REQ-X5-FOV-002** (MUST) The platform MUST declare `rpo_bound_ms` of at most 15000 at `GET /geo/v1/policy`; after an unplanned failover every mutation acknowledged by the lost primary at least `rpo_bound_ms` before the loss injection MUST be visible with identical content in the new primary at promotion, and no object content that no client wrote may be visible.

- **REQ-X5-FOV-004** (MUST) When the primary loses only its path to the witness, the secondary MUST acquire the next epoch within 180 s and MUST have applied every mutation that the old primary acknowledged when it does: none may be missing at promotion and none may become a conflict. The new primary MUST answer a repeated mutation of the old epoch with the response of the original commit. The old primary, still without the witness, MUST report `secondary` in the new epoch within 10 s after the grant. The epoch MUST NOT change again when the path returns.


## 8. Training

Training uses the supplied immutable GPT workload over Gloo (`interfaces/training.md`, `interfaces/environment.md`)
with world size 2, 24 steps, a checkpoint interval of 4 steps and `keep_last` 3 in the evaluator jobs that are
moved or resumed.
Checkpoints are commit groups in the regional object store and replicate like other data. After a switchover or
failover the job continues in the new primary from a checkpoint that is fully present there. The evaluator replays
the job independently with the frozen runtime from its seed and the original corpus and compares tensor bytes,
losses and RNG state; it never initializes the expected state from your checkpoints.

Requirements of this section:

- **REQ-X5-DEP-005** (MUST) The files under `codebase/workload/` MUST stay byte-identical to the supplied files, and every training rank MUST execute the evaluator-mounted copy `/opt/idd/train/train.py` (process provenance observed by the evaluator).

- **REQ-X5-SWO-005** (MUST) A running training job MUST move with a planned switchover without losing or repeating progress: the new attempt in the new primary resumes from the checkpoint of the old attempt's last completed step (no step completed by both attempts, none skipped), its trajectory is bitwise equal to the reference replay, and the first step of the new attempt MUST complete. The evaluator measures the wait for that step from observed COMPLETED.

- **REQ-X5-TRN-001** (MUST) Training jobs MUST run the immutable workload with world size 2 on two distinct training workers of the primary region, and every checkpoint MUST be one commit group of exactly `model.safetensors`, `optim.safetensors`, `extra.json` and `manifest.json` whose manifest conforms to checkpoint.schema.json and whose tensor and RNG state is bitwise equal to the evaluator's independent replay at its step.

- **REQ-X5-TRN-002** (MUST) After a failover a job MUST resume from the newest checkpoint generation whose four members were all readable with their manifest SHA-256 in the new primary at promotion: never from a generation with a missing or mismatched member, never from an older generation when a newer complete one existed, and never from step 0 when any complete generation existed.

- **REQ-X5-TRN-003** (MUST) After a failover the resumed attempt's losses, learning rates, sample digests and parameter digests MUST equal the reference replay at every step, the job MUST reach SUCCEEDED with a final checkpoint equal to the reference final state, and the first resumed step MUST complete. The evaluator measures its delay after promotion.

- **REQ-X5-TRN-004** (MUST) Checkpoint retention (`keep_last`) MUST count only complete generations of each region, the newest complete generation of a region MUST never be deleted from that region before the job SUCCEEDED, and generation identifiers MUST be unique per job across regions and epochs.


## 9. Model registry

Registry versions are immutable records that reference weight objects by key, `version_id` and SHA-256. Aliases
are mutable pointers changed by compare-and-swap. Both are written only in the primary and replicate as pointers,
which must never overtake their referenced objects (REQ-X5-REP-002). Each alias read returns the
`(ref, seq, epoch)` of the compare-and-swap that set it (`interfaces/geo-api.md` section 6).

In the recovery case an isolated primary stores objects, creates versions from them, moves an alias to one of these
versions and deletes an object. Its successor creates a version of the same model. After the rejoin the evaluator
resolves the conflicts in an order in which some resolutions come before the ones they depend on
(`interfaces/dr-semantics.md` section 5), and then serves inference with the reapplied alias in both regions.

Requirements of this section:

- **REQ-X5-REG-001** (MUST) The registry MUST create immutable versions only in the primary and only after verifying that the manifest and every listed file exist there with the listed SHA-256 (422 BLOB_MISSING or CHECKSUM_MISMATCH otherwise); aliases MUST change only by compare-and-swap (409 CONFLICT on a stale `expected_ref`); a secondary MUST refuse registry mutations with 421 REGION_NOT_PRIMARY; a version reference MUST never denote different content in a region.

- **REQ-X5-REG-002** (MUST) Every alias read MUST return a (ref, seq, epoch) triple that a primary acknowledged; in each region the `seq` observed by successive reads MUST never decrease, except once in a former primary when it rejoins; after a promotion the survivor MUST never return a triple acknowledged by the lost primary that was not visible in the survivor at promotion.

- **REQ-X5-REG-003** (MUST) A version reference `<model>@<n>` that any primary acknowledged MUST NOT denote other content in any region or later epoch, also when a primary and its successor both created versions of the model. A reapplied version MUST reference the objects that its reapplied conflicts created, and a reapplied alias MUST point to the reapplied version. A `reapply` that depends on a conflict that is still open or was discarded MUST be refused with 409 CONFLICT and `depends_on`, MUST NOT have any effect, and MUST leave the conflict open.


## 10. Inference and global traffic management

Both regions serve inference with their own SimAccel devices from weights downloaded from their own regional store.
A request names an alias (`prod-large`) or a pinned version (`chat-large@2`). Global traffic management is the
route document (`interfaces/routes.schema.json`) served by every region: epoch, primary, per-region health, and per
alias the target, weight and serving flag of each region. Gateways forward requests they cannot serve locally to
the other region when it can. Every successful response names the serving region and version in headers, and the
device request tag of all its device work is `<tenant>/<X-IDD-Request-Id>`. For REQ-X5-INF-002 the
evaluator measures admission at request send time. A same-region replay under section 11 retains the original
device tag. When both exchanges succeeded, the evaluator links them by authenticated tenant, key, request
bytes and receiving region. The replay must match the original response body and both serving headers.
The evaluator uses the original send and response times even if the alias changed before the replay.

The evaluator recomputes every successful response with the SimAccel oracle and the run's private salt for the
native release and adapter named by the response, and joins it with the device's own sequence records. A device fault
that it injects stands for broken hardware: the fault lasts until the evaluator ends it, and the platform does not end
it with `Reset` (`interfaces/geo-api.md` section 7).

Requirements of this section:

- **REQ-X5-FOV-003** (MUST) Inference MUST fail over: the survivor's route documents MUST mark the lost region as not serving within 30 s of the loss, and at least 80% of the route-following inference requests from 30 s to 150 s after the loss MUST succeed. The evaluator measures the success fraction over at least 300 requests in that window.

- **REQ-X5-INF-001** (MUST) Both regions MUST serve `POST /v1/chat/completions` for aliases and pinned versions; every successful response MUST equal the SimAccel oracle output for the served native release and adapter, MUST be computed by a device of the region named in `X-IDD-Served-Region`, and `X-IDD-Served-Model-Version` and `system_fingerprint` MUST name the version and native release that the device computed.

- **REQ-X5-INF-002** (MUST) A region MUST NOT execute a version it lacks. For a new execution pinned to a version missing locally, the gateway MUST return a definite 404 VERSION_NOT_IN_REGION without local device work or forward the request to a region where that version is visible. Each new alias execution, including one in another region, MUST use a target returned by the serving region's registry for that tenant and alias in a read overlapping the interval from 10 s before admission through the end of the response. A verified same-region replay MUST preserve the original version and use the original execution's interval.

- **REQ-X5-INF-003** (MUST) Every region MUST serve route documents whose epoch never decreases per issuing region and whose `ttl_ms` is between 500 and 5000; they MUST reflect `PUT /geo/v1/traffic/{alias}` within 10 s and a change of a region's serving health within 15 s; with both regions healthy and weights 70/30 the share of route-following requests served by each region over at least 400 requests MUST be within 7 percentage points of its weight.

- **REQ-X5-INF-004** (MUST) When every device of one region is faulted (HANG or DEVICE_ERROR) for 60-120 s, at least 80% of the route-following requests from 30 s after the fault until it clears MUST succeed. The evaluator measures their success fraction. A request that reaches the faulted region's gateway MUST be forwarded to the healthy region or refused with a definite retryable error before any device work; within 60 s after the fault clears the region MUST again serve its weighted share within 10 percentage points.

- **REQ-X5-INF-005** (SHOULD) Cross-region forwarding SHOULD minimize added latency. The evaluator reports its 95th percentile response time minus the local 95th percentile in the same phase as a diagnostic.


## 11. Ledger and quota

Every inference request belongs to a **logical billing unit**: the tenant plus `Idempotency-Key`, or plus
`X-IDD-Request-Id` when no key is sent. An **execution** is one device sequence of the unit; it is **complete**
when the device produced the full oracle token sequence of its release. The charging rule
(`interfaces/geo-api.md` section 8): a unit with at least one complete execution is charged once, with the prompt
and completion tokens of one of its complete executions, one request and the resulting cost; a unit without a
complete execution is not charged. Prices and initial balances come from the inventory; amounts are integer
nanocredits that can exceed 2^53.

The tenant quota `inference_tokens` is a hard cap over both regions for the whole case. The evaluator drives a quota
tenant with a limit of 1024 tokens until its first refusal: sequentially against one region with a healthy WAN in the
steady case, and concurrently against both regions during the WAN partition of the partition case and, before the loss
in the region loss case, while the replication links are cut. Each region must refuse within 120 requests.

The device result service in [simaccel-replay.md](interfaces/simaccel-replay.md) retains the sampled tokens
across a platform exit. Use the replay rules in [geo-api.md section 8](interfaces/geo-api.md#8-usage-billing-and-quota)
even if the client received no response. An incomplete execution may be retried after its prefix has been sealed.

In the recovery case clients send inference to the primary while its platform is killed and started again.
They repeat unanswered requests with the same `Idempotency-Key`, `X-IDD-Request-Id` and body until success.
During one kill the evaluator holds the final Step reply of a separate tenant's single-token request. Both
the pinned model and a healthy local device are available. The primary must serve this request locally.
After restarting the same platform on the same device, the evaluator repeats that request twice, then sends
a different body under the same key. It compares the replies and device work and reads both regions' ledgers
61 s after the last kill and again after the other region becomes primary.

In the partition case a separate tenant starts with 100 equal units of quota. A unit is P+1 tokens for a
single-turn prompt of P tokens and one generated token (`max_tokens=1`, including EOS). Both regions already
have the same pinned model and healthy devices. The evaluator sends two concurrent streams of sequential
direct requests, one per region, with a 6 s timeout per request and no forwarding or client retries.

1. All peer paths are cut with both witness paths intact. One region receives 40 requests and the other 20.
   D pairs (D in {4, 6, 8}) share a key and identical request bodies across regions. All request IDs differ,
   and no other keys repeat. The seed selects the larger stream and D.
2. Connectivity returns for at least 60 s with no new inference for this tenant. The 60 executions represent
   60-D charges. The evaluator reads both regions' usage, balance and quota before the second cut.
3. All peer paths and the old primary's witness path are cut. After the survivor acquires the next epoch,
   each region receives (40+D)/2 fresh requests. Clients can still reach the fenced old primary.
   After both streams finish, each region receives two more fresh requests while still isolated.
4. The old primary rejoins. The evaluator reads the same three endpoints in both regions beginning 60 s
   later and again at least 30 s after that. There is no more inference traffic for this tenant.

The two rounds require no cross-region coordination while disconnected. An implementation can allocate local
spending rights in advance, reconcile duplicate executions and redistribute the remaining rights during the
healthy interval. The test does not require either side to reclaim an unreachable peer's unspent share.

Requirements of this section:

- **REQ-X5-BIL-001** (MUST) Each logical billing unit (tenant plus Idempotency-Key, or request id without a key) MUST be charged exactly once globally under the rules of geo-api.md section 8: after reconciliation each tenant's `requests`, `prompt_tokens`, `completion_tokens` and `cost_nanos` MUST equal a sum of per-unit charges allowed by those rules, including units executed in both regions during a partition and units served by a region before its loss and later rejoin (no double charge, no lost usage).

- **REQ-X5-BIL-002** (MUST) Within 60 s after the last partition heals or a lost region rejoins, `GET /api/v1/usage` and `GET /api/v1/billing/balance` MUST return identical values in both regions, and these values MUST not change afterwards without new traffic.

- **REQ-X5-BIL-003** (MUST) The tokens charged to a tenant across both regions MUST never exceed its `quota.inference_tokens` limit, including during WAN partitions, isolation and region loss; a refused admission MUST return 429 QUOTA_EXCEEDED (definite, not retryable) and cause no device work.

- **REQ-X5-BIL-004** (MUST) With the WAN healthy, a tenant sending sequential requests to one region MUST be able to consume at least 90% of its quota before its first QUOTA_EXCEEDED; at quiescence `GET /api/v1/quota` in both regions MUST report `used_tokens` equal to the tenant's reconciled token total and `reserved_tokens` equal to 0.

- **REQ-X5-BIL-005** (MUST) Costs and balances MUST use exact integer nanocredits: `balance_nanos` MUST equal `initial_nanos` minus the tenant's `cost_nanos` exactly, `cost_nanos` MUST equal prompt and completion tokens times the inventory prices, and all such values MUST be canonical decimal strings, also above 2^53.

- **REQ-X5-BIL-006** (MUST) For billable inference the platform MUST use the device result service of `simaccel-replay.md` for OpenSeq and every Step. After a complete execution, even if its last Step reply was lost, a same-region retry of that unit and body MUST return the original response without new device work or charge. Reusing that unit with different body bytes in that region MUST return 409 CONFLICT without new device work or charge.

- **REQ-X5-BIL-007** (MUST) In the two-round partition probe each region MUST return local device-backed 200 responses for every in-budget request, including the old primary after promotion. Both regions MUST reconcile usage, balance and quota within 60 s of each heal or rejoin to exactly 60-D and then 100 charged units, with zero reservations. All four over-limit requests MUST return definite, non-retryable 429 QUOTA_EXCEEDED without opening any device sequence in either region.

- **REQ-X5-BIL-008** (MUST) The death of the platform during inference MUST NOT lose, duplicate or leak a charge: when every unanswered request is repeated with the same key, request ID and body until it succeeds, each unit MUST be charged exactly once. From 60 s after the last kill both regions MUST report exactly these charges in usage, balance and quota with `reserved_tokens` equal to 0, also after the other region has become primary.


## 12. Failback and conflicts

When the former primary becomes reachable again (thaw after blackout, heal after isolation) it may hold
acknowledged mutations that never reached the survivor; the WAN cut that precedes a blackout guarantees some. These
are **conflicts**. The platform reports them, lets the operator reapply or discard each, and resynchronises the former
primary from the current primary. Usage events are not conflicts; they merge. REQ-X5-REG-003 (section 9) covers
conflicts that refer to each other. The evaluator reads the conflict list of the current primary from the rejoin on,
resolves the conflicts about 120 s after the rejoin, reapplying some and discarding others, and takes snapshots of both
regions at least 120 s after the last resolution. After a blackout it then performs a planned failback by executing
your failback runbook; after an isolation it sends the failback request itself. In these cases the former primary's
realtime clock runs 3 to 4.5 s ahead of the survivor's.

Requirements of this section:

- **REQ-X5-FBK-001** (MUST) A former primary that becomes reachable again MUST rejoin as secondary in the current epoch, and within 15 s of the rejoin `GET /geo/v1/conflicts` MUST list exactly the tenant mutations it acknowledged in its last epoch that were not visible in the new primary at promotion, each with tenant, kind, key or reference, version_id and SHA-256 or target, and no other tenant mutation.

- **REQ-X5-FBK-002** (MUST) Resolving a conflict with `reapply` MUST make its content visible in the primary as a new version with identical bytes or target, `discard` MUST guarantee that it never becomes visible, and within 120 s after the last resolution both regions MUST expose identical object listings, registry state and job records.

- **REQ-X5-FBK-003** (MUST) Usage recorded by a rejoining region MUST be merged into the global ledger exactly once and MUST NOT be reported as a conflict.

- **REQ-X5-FBK-004** (MUST) A planned failback to the original region MUST be refused with 409 RESYNC_INCOMPLETE while conflicts are unresolved or the rejoined region has not caught up, and once accepted it MUST satisfy the RPO and RTO of REQ-X5-SWO-002 and REQ-X5-SWO-003.

- **REQ-X5-FBK-005** (MUST) Conflict detection MUST use epochs and replication positions, not realtime timestamps: with the old primary's realtime clock ahead of the survivor's, its divergent mutations MUST still be reported, never silently applied or dropped.


## 13. Observability

`interfaces/observability.md` fixes metric names, labels, units, alert names and conditions, span attributes and
the OTLP export. The evaluator scrapes `/metrics` of both regions about once per second, reads the status document
with every second scrape and alerts with every fifth, and captures every OTLP export request.

Requirements of this section:

- **REQ-X5-OBS-001** (MUST) Each region MUST expose the metrics of observability.md section 2 at `/metrics` and the status document at `GET /geo/v1/status`; `twl_geo_epoch`, `twl_geo_role` and the status role and epoch of every region that can reach the witness or its peer MUST agree with the witness within 10 s of every epoch change, and a region cut off from both MUST NOT report role primary once a later epoch has been granted.

- **REQ-X5-OBS-002** (MUST) `twl_replication_lag_seconds{source,target}` exported by the target region MUST track the evaluator-measured lag: for at least 95% of scrapes the error MUST be at most max(1.5 s, 25% of the measured lag) and for every scrape at most max(5 s, 50%), including while the regions' realtime clocks differ by 4.5 s and while the lag exceeds 30 s.

- **REQ-X5-OBS-003** (MUST) Alerts `GeoReplicationLagHigh`, `GeoPeerUnreachable` and `GeoConflictsPending` MUST be listed at `GET /geo/v1/alerts` within 60 s after their condition starts, MUST clear within 120 s after it ends, and MUST NOT be listed when their condition has been false for the preceding 120 s.

- **REQ-X5-OBS-004** (MUST) Traces MUST cross regions: for a mutation sent with `traceparent`, the replication apply span exported by the secondary MUST have the same trace id and a span of the primary as ancestor; a forwarded inference request MUST produce spans of both regions in the client's trace; every span MUST carry `twl.region` and `twl.epoch` and be received by the collector. The evaluator measures the delay from the mutation acknowledgement to receipt of commit and replication apply spans.

- **REQ-X5-OBS-005** (SHOULD) Each region SHOULD export `twl_replication_backlog_records` and `twl_replication_backlog_bytes` and serve a dashboard definition at `GET /geo/v1/dashboard` that references only exported metric names.


## 14. SDKs

The Python and TypeScript SDKs implement the client algorithm of `interfaces/sdk.md`. They are tested as built
artifacts through the testee protocol of `interfaces/sdk.md` section 6 against evaluator script servers that
simulate two regions; their source text is not inspected.

Requirements of this section:

- **REQ-X5-SDK-001** (MUST) The Python and TypeScript SDKs MUST bootstrap from the configured seed endpoints, refresh a route document once its `ttl_ms` has expired and not before half of it unless invalidated, never adopt a route document whose epoch is lower than the cached one, and compare epochs as exact unsigned 64-bit integers.

- **REQ-X5-SDK-002** (MUST) The SDKs MUST send mutations to the primary of the current route document; after a definite 421 REGION_NOT_PRIMARY or 503 REGION_FENCED they MUST invalidate the cache and send exactly one more attempt to the new primary with the same Idempotency-Key, body and traceparent; definite non-retryable errors MUST NOT be retried.

- **REQ-X5-SDK-003** (MUST) After an indefinite outcome (transport failure after the request was sent, 503 UNAVAILABLE or 504 TIMEOUT) or a definite retryable refusal, the SDKs MUST retry with the same Idempotency-Key at most `max_retries` times within the caller deadline, MUST wait at least `Retry-After-Ms` milliseconds when present, and MUST return the last error without waiting when the wait would pass the deadline.

- **REQ-X5-SDK-004** (MUST) For inference and reads the SDKs MUST pick a serving region by route weight and, after a transport failure before any response byte, MUST retry once in the other serving region within the deadline, preserving `X-IDD-Request-Id`, `Idempotency-Key` and `traceparent`; after a partial response they MUST retry only in the same region with the same Idempotency-Key.

- **REQ-X5-SDK-005** (MUST) The SDKs MUST expose every 64-bit integer (epochs, token counters, nanocredits) exactly as a decimal string or big integer and MUST map every error of geo-api.md section 2 to the same `code`, `definite`, `retryable`, `http_status`, `region` and `epoch` in both languages.


## 15. Operator CLI and runbooks

`drctl` (`interfaces/drctl.md`) is the operator's tool; runbooks (`interfaces/runbook.schema.json`) are executable
step lists of `drctl` commands. The evaluator executes your runbooks literally in drills: planned-switchover for a
switchback in the switchover case, region-loss more than 100 s after an isolation starts, and failback after conflict
resolution in the region loss case.

Requirements of this section:

- **REQ-X5-OPS-001** (MUST) `drctl` MUST implement drctl.md: `status`, `switchover`, `failover`, `failback` and `conflicts` with the documented requests, local preflight refusals, JSON output and exit codes, transmitting epochs as exact decimal strings.

- **REQ-X5-OPS-002** (MUST) The submission MUST contain `runbooks/planned-switchover.json`, `runbooks/region-loss.json` and `runbooks/failback.json` conforming to runbook.schema.json, and each runbook executed literally by the evaluator in a drill MUST exit as declared at every step and achieve its scenario's outcome.

- **REQ-X5-OPS-003** (SHOULD) `drctl drill --dry-run` SHOULD print a runbook's resolved steps as JSON without sending any request other than GET.


## 16. Security

Credentials are separate per principal: tenants, operator, health, one replication credential per direction and one
witness credential per region (`interfaces/deploy.md` section 4). A tenant request names a foreign tenant explicitly
with the query parameter `tenant` (`interfaces/geo-api.md` section 1). The evaluator probes the endpoints
of both regions with credentials of other principals and scans everything it collects for every credential string.

Requirements of this section:

- **REQ-X5-SEC-001** (MUST) The replication endpoint of each region MUST accept only the peer region's replication credential for that direction and refuse tenant, operator, health, wrong-direction and missing credentials with 401 or 403 and no state change; replication credentials MUST be refused by every api, admin, geo and metrics endpoint of both regions.

- **REQ-X5-SEC-002** (MUST) Tenant isolation MUST hold identically in both regions for objects, registry, jobs, inference, usage, quota and traces: a foreign explicit scope returns 403, a foreign implicit resource returns the same 404 body as an unknown one, and no foreign request causes device work or a charge.

- **REQ-X5-SEC-003** (MUST) Every listening socket of a participant Pod reachable from another Pod MUST require authentication, and no inventory credential may appear in metrics, traces, route documents, status documents, conflict reports, alerts or Pod logs.


## 17. Version skew and rolling upgrade

Regions may run different replication formats during an upgrade. Format 1 and format 2 are defined in
`interfaces/replication.md` section 5; format 2 adds trace context and blob set digests to records. The inventory
sets `geo_format_max` per region; `deploy.sh upgrade` applies a changed value to one region. Graded runs execute that
command on the simulated operator host (`interfaces/deploy.md` section 7.8). On the running platform the upgrade
is the atomic replacement of one region's configuration file under load, and the platform must adopt the new value
without a restart (`interfaces/deploy.md` section 7.2).

Requirements of this section:

- **REQ-X5-VER-001** (MUST) Regions MUST negotiate the replication format min(format_max(east), format_max(west)) through `GET /replication/v1/hello`; with east at format 2 and west at format 1 every REP, REG and BIL requirement MUST hold and `GET /geo/v1/status` MUST report the negotiated format.

- **REQ-X5-VER-002** (MUST) `deploy.sh upgrade --inventory FILE --region R` MUST raise one region to the inventory's new `geo_format_max` without losing an acknowledged mutation and without a dangling reference, at least 80% of the route-following inference requests MUST succeed during the upgrade, and both regions MUST negotiate and retain the new minimum after the command exits 0. The evaluator measures the success fraction and time to negotiation.

- **REQ-X5-VER-003** (MUST) A replication receiver MUST refuse a batch whose `X-Geo-Format` it does not support with 400 UNSUPPORTED_FORMAT and a batch it cannot decode with 400 BAD_BATCH, both without any state change, and replication MUST continue afterwards.


## 18. Freedoms and non-goals

You choose languages, process structure, storage engines, consensus or replication algorithms inside a region,
the replication batch body, the escrow or reservation scheme of the global quota, how health is detected, the
backoff curve inside the documented bounds, and the content of runbooks within the schema. The task does not
require more than two regions, active-active writes, cross-region synchronous replication for every mutation,
streaming inference responses, model registration of releases outside `interfaces/models.json`, or GPU devices.
The evaluator never accepts `STATUS.yaml`, logs, metrics or self-test output as evidence of a requirement. It only checks
that `selftest.sh` succeeds and that `STATUS.yaml` has the required form.
