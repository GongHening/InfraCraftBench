<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Bramble: distribute model weights without a thundering herd

This is an incident report followed by a change request for the system in this
repository. Every number in the incident narrative and in `workload/incident.csv`
is a synthetic development fixture, not telemetry from a real company.

## 1. Incident summary

Bramble moves model weights from a Go origin store to a node-local Rust cache
daemon on each of 24 inference nodes. A Go deploy controller announces new model
versions, and inference engines open the cached weights through the Python loader
library and its small C helper.

At 09:12 an operator started the rollout of a 40 GB model version to all nodes at
once. Origin egress saturated within seconds. Every daemon downloaded whole files
from the origin with a 30 s per-file timeout; large files never finished inside
that window, so each node restarted them from byte zero, and the controller kept
re-announcing the version to nodes that had not reported. The origin served about
seventy times the release size. Two nodes crashed during the storm. After restart
they reported the version ready: files had been renamed into the version
directory before they were complete and before any data reached the disk, and no
hash was checked. Two engines loaded those files and served garbage. On a third
node, cache eviction deleted the previous version while an engine still had it
mapped. The rollout finished after 41 minutes; the target was 5. Nobody could
abort it, and the dashboards reported megabytes where operators expected bytes.
The controller was restarted during the storm to get it unstuck. It came back
without knowing which release each node was serving.

The design and decomposition of the fix are yours. The remainder of this document
is normative.

## 2. Conventions

MUST and SHOULD denote required and recommended behavior. A byte count is exact.
MB means 1,000,000 bytes, MiB means 1,048,576 bytes, GiB means 2^30 bytes. A rate
in bytes/s counts HTTP message-body bytes. Times are seconds unless a unit is
given. Every duration is measured on the evaluator's monotonic clock from an
evaluator-observed event (an HTTP response the evaluator receives, a proxy
record, or a node-agent observation), never from a timestamp the system reports.

The interface cards in `interfaces/` are part of this specification:
`manifest.md` (release identity), `origin-http.md`, `controller-http.md`,
`daemon-http.md`, `cache-layout.md`, `loader.md`, `metrics.md`, `events.md` and
`deploy.md`. Where this document and a card both state a value they agree; the
card gives wire detail.

Terms:

* **Release**: the immutable content identified by a Merkle root (`manifest.md`).
  A model version name is a label that the origin maps to one root at a time.
* **Pinned root**: the root the controller resolves when it accepts a rollout.
* **Chunk**: a 4,194,304-byte slice of one file (the last slice of a file may be
  shorter), identified by the lowercase hex SHA-256 of its bytes.
* **Published**: a release directory `releases/<root>/` exists under a node's
  `cache_dir` (`cache-layout.md`).
* **Active release**: the root a node's daemon returns from
  `GET /v1/models/{model}/active`; engines load it.
* **Previous release**: the root that was active on the node immediately before the
  current active root of that same model. Active and previous roots are
  tracked independently for each model on each node.
* **Origin bytes**: response body bytes the evaluator's egress proxy forwards from
  the origin to nodes and, in the 24-node topology, to the controller. **Peer
  bytes**: response body bytes the evaluator's fabric proxy forwards between
  daemons.

## 3. Environment and scale

The graded topology (`topology.json`) runs on a single host with one container
per role: one origin and one controller (2 vCPU, 3 GiB each) and 24 inference
nodes `n01`..`n24` (1 vCPU, 1.5 GiB and a 1 GiB tmpfs cache volume each, with a
`capacity_bytes` of 1,069,547,520). Every node link is shaped to 125,000,000
bytes/s per direction. Nodes reach the origin only through the evaluator egress
proxy, each other only through the evaluator fabric proxy and the controller only
through an evaluator relay, using the base URLs in the inventory; every direct
connection between roles is blocked. The controller reaches the origin through
the egress proxy and cannot connect to a node, so nodes must initiate contact with
their `controller_url` (`deploy.md`). The graded release `sim-70b`/`v2` has 16
files, 268,436,869 bytes and 65 chunks; its largest file has 92,274,688 bytes. It
replaces `sim-70b`/`v1` (same layout, different bytes), which is active on every
node before the measured rollout. Release bytes are synthetic and differ in every
evaluator run. `workload/` describes the layouts and supplies a generator. These
sizes do not bound the releases Bramble must handle (`loader.md`).

The evaluator also runs a reduced local topology (one origin, one controller and
four nodes on loopback, with releases of about 5 to 45 MiB) for behavioral checks.
Its proxies, webhook collector and engine probe belong to the evaluator.

## 4. Fault model

The evaluator may, at any time during a rollout or between two rollouts: kill any
daemon or the controller with SIGKILL and restart it after 2 to 30 s on the same
cache or state directory; discard the unsynced page cache of a node's cache
volume together with such a kill (power-loss emulation); flip one byte of a
published file on one node while no engine has that release open (silent disk
corruption); make one node's peer responses corrupt, for every receiver or for
one of them (one flipped byte per response body); throttle up to four nodes' peer
responses to 2,000,000 bytes/s; limit the combined origin and peer ingress of any
node to 4,000,000 bytes/s or more; return HTTP 503 or stall a response body for
20 s at the egress or fabric proxy; answer event deliveries with 503; re-seal the
version name being rolled out with different bytes. The controller and a daemon
are never down at the same time. Network partitions, origin crashes and clock
steps are out of scope. Safety requirements hold under every fault.
For the measured operations in Section 6, the supervisor compares each duration
with the reference on the same host and configuration. See `SCORING.md`.

## 5. Requirements

### 5.1 Release identity

* **REQ-S9-MAN-001 (MUST):** The origin serves the canonical `bramble-manifest-v2`
  of a sealed version by name (`?format=v2`) and by root (`GET /v1/manifests/{root}`),
  byte-identical to the canonical encoding of `manifest.md`, with the Merkle root,
  chunk list and file digests of the stored bytes; `GET /v1/chunks/{digest}`
  returns exactly the chunk's bytes; unknown roots and digests are 404 `NOT_FOUND`,
  malformed ones 400 `INVALID_ARGUMENT`.
* **REQ-S9-MAN-002 (MUST):** A sealed version is immutable: uploading a file to it
  returns 409 `SEALED` and changes nothing. `POST .../reopen` followed by uploads
  and `seal` maps the name to a new root; the manifest and every chunk of each root
  that was ever sealed stay retrievable by root.
* **REQ-S9-MAN-003 (MUST):** The controller pins the root of the named version when
  it accepts a rollout and returns it as `root`. Every daemon fetches, publishes and
  activates exactly the pinned root, and every loader call for that version on a
  node resolves to it, even when the version name is re-sealed during the rollout.
  No node requests a chunk that belongs only to the re-sealed content.

### 5.2 Publication and consumption

* **REQ-S9-PUB-001 (MUST):** A release becomes visible under `releases/<root>/`
  only through one rename of a staging directory whose every file was completely
  written, verified against the pinned manifest, and fsynced, and whose directory
  entries were fsynced before the rename. From the first moment the directory is
  observable, every listed file has its full size and digest. A published file is
  never written, truncated, renamed or replaced; eviction removes whole directories.
* **REQ-S9-PUB-002 (MUST):** A published directory contains exactly `MANIFEST.json`
  (the canonical v2 bytes of its root) and the listed files, all regular files that
  are not symbolic links; `releases/` contains only published directories named by
  64 lowercase hex characters.
* **REQ-S9-LDR-001 (MUST):** `Loader.open` and `Loader.open_active` verify that the
  manifest hashes to the expected or daemon-reported root and that every chunk of
  every file hashes to its listed digest before returning any byte. Failures raise
  `LoaderError` with the codes of `loader.md` (`ROOT_MISMATCH`, `CORRUPT`,
  `NOT_READY`, `NOT_FOUND`, `DAEMON_UNAVAILABLE`); no partial `Release` is returned.
* **REQ-S9-LDR-002 (MUST):** The loader acquires a daemon lease for the root before
  it maps a file, renews it at least every `lease_ttl_ms/3`, and deletes it on
  `close()`. A lease that is not renewed expires no earlier than `ttl_ms` and no later
  than `ttl_ms + 5 s` after its last renewal. Legacy pins remain until deleted and
  protect the release like a lease. Leases and pins survive a restart of the
  daemon; the time it is down counts toward the expiry of a lease. The loader keeps
  trying to renew while the daemon is down, so an open `Release` does not lose its
  lease when the daemon returns before the lease expires.
* **REQ-S9-LDR-003 (MUST):** The bytes of an open `Release` stay identical to the
  manifest until `close()`, including across eviction attempts, daemon restarts
  and re-downloads of the same root on that node.

### 5.3 Cache management

* **REQ-S9-EVC-001 (MUST):** A daemon never deletes, renames or modifies a release
  that has a live lease or pin, is the node's active release, or is its previous
  release. The sum of the sizes of regular files under `cache_dir` never exceeds
  `capacity_bytes` from the inventory by more than 4,194,304 bytes. When a download
  cannot fit without evicting a protected release the daemon pauses it, reports
  state `blocked` with reason `NO_SPACE` for that root, and evicts nothing protected.
  All of this holds across a restart of the daemon.
* **REQ-S9-EVC-002 (MUST):** Once protection ends and space is needed, evict
  unprotected releases in least-recently-used order (last open or publication)
  until the paused download fits, then resume it. Measure both eviction and
  publication times from lease release.
* **REQ-S9-EVC-003 (MUST):** A download that no live rollout authorizes any more
  gives its space back. When its last rollout is aborted, also while the daemon is
  down, the daemon deletes the partial data and every private file that belongs to
  it, and no longer lists the root as `downloading` or `blocked`. It has 10 s for
  this, from the moment the rollout is `rolled_back` or from its own restart if that
  is later. It does so before it evicts a published release or reports `blocked` for
  another download.

### 5.4 Distribution

* **REQ-S9-P2P-001 (MUST):** Each daemon serves `GET /v1/chunks/{digest}` on its
  `peer_listen` address: exactly the chunk's bytes, only for chunks it holds
  verified; 404 `NOT_FOUND` for chunks it does not hold; 400 for malformed digests.
* **REQ-S9-P2P-002 (MUST):** Daemons reach peers only through the inventory's peer
  base URLs and the origin only through their `origin_url`, sending
  `X-Bramble-Node: <own node id>` on every such request. All bytes a node publishes
  arrived through those paths, for this release or for an earlier one.
* **REQ-S9-REU-001 (MUST):** A daemon does not fetch a chunk of which it holds an
  intact copy in a published release, whatever release, file name or offset the
  copy belongs to. It verifies the local bytes against the digest and uses them. A
  chunk that occurs several times in a release is fetched once. A local copy that
  fails verification is neither published again nor served to a peer. Only that
  chunk is fetched, and once the node holds an intact copy of it anywhere, it
  serves that copy.
* **REQ-S9-EGR-001 (MUST):** Origin bytes attributable to one rollout (from 0.5 s
  before the evaluator receives the controller's 201 response until 60 s after the
  rollout reaches a terminal state) total at most 1.5 times
  the pinned release's `total_bytes`, including manifests, failed attempts and
  partial bodies.
* **REQ-S9-EGR-002 (MUST):** In every sliding 1 s window, origin bytes total at most
  the inventory's `origin.egress_bytes_per_second` plus 4,194,304 bytes.
* **REQ-S9-HRD-001 (MUST):** In every graded rollout without peer faults, no single
  node serves more than 20% of all peer bytes, and at least 12 nodes each serve at
  least 1% of them.
* **REQ-S9-ROL-001 (MUST):** Every graded rollout completes with all 24 nodes
  published and active on the pinned root. Measure from receipt of the controller's
  201 response to the last such observation. Each plan runs once, and its duration
  is compared with the reference at the default canary policy.
* **REQ-S9-RTY-001 (MUST):** After the k-th consecutive failed request by a daemon for
  one chunk to one source (origin or one peer), its next request for that chunk to
  that source starts no earlier than `b_k/2 - 25 ms` after the failed request ended,
  where `b_k = min(8000 ms, 250 ms * 2^(k-1))`. A failure is HTTP 429 or 5xx, a
  reset or truncated response, or a request the daemon aborts. Delays are
  randomized: for every k with at least 20 such delays in a trial, their standard
  deviation is at least `0.05 * b_k`. A 404 from a peer is a miss, not a failure.
* **REQ-S9-RTY-002 (MUST):** Per node and rollout, chunk requests to all sources
  number at most `D + F + max(8, ceil(0.1 * D))`, where D is the number of distinct
  digests the node requested and F is the number of its requests that ended in a
  404 miss, a corrupt body, or a failure injected by the evaluator. A daemon never
  aborts an advancing response without a fault (the proxy has forwarded multiple
  blocks), and never re-downloads verified bytes it still holds.
* **REQ-S9-INT-001 (MUST):** Every chunk a daemon receives is verified against the
  pinned manifest before it is stored as verified, served or published. After a
  daemon receives a body that fails verification from a peer, it sends no request
  of any kind to that peer later than 2 s after that response ended and for at
  least 300 s, fetches the chunk from another source, and never serves bytes that
  failed verification. A restart of the daemon does not end the 300 s.
* **REQ-S9-RES-001 (MUST):** After a daemon is killed and restarted during a
  download, it resumes without operator action. Measure time to readiness and,
  if work remains, time to the first resumed request. Do not fetch chunks
  already verified and persisted. Persist progress throughout a download: fsync
  newly verified data at least once per 12,582,912 bytes received. Over the
  rollout, the node receives at most `1.25 * total_bytes + 4 * 4,194,304` bytes
  from origin and peers together, bodies that the evaluator corrupted aside. After
  a power-loss emulation the bound is `2.0 * total_bytes`. In the 24-node topology
  the receive counter of the node's network interface is compared with these
  bounds, so protocol overhead and control traffic count as well.
* **REQ-S9-RES-002 (MUST):** After any kill or power loss, a daemon reports a release
  `published` (and serves its chunks) only if its directory is complete and every
  file matches the manifest; incomplete or unverifiable data is discarded or
  re-verified before use. This also holds for a published file that was damaged on
  the disk. As long as the files of a release are undamaged, its reported publication
  and activation survive every later kill or power loss: after the restart the node
  answers with the same active release and requests none of its chunks.

### 5.5 Rollout control

* **REQ-S9-CAN-001 (MUST):** With the default `strategy: "canary"`, no non-canary node
  requests any chunk of the new release before (a) every canary node is published
  and active on the pinned root, (b) the controller has accepted a healthy
  `canary-report` for each canary, and (c) `soak_seconds` (default 30) have elapsed
  after the later of (a) and (b). A 1 s tolerance applies to the evaluator's
  observation of (a).
* **REQ-S9-RBK-001 (MUST):** When the controller accepts an unhealthy canary report it
  aborts the rollout. No non-canary node may request a chunk of the new
  release. Restore the previous release on every canary and reach
  `rolled_back`. Do not request old chunks again or new chunks after rollback.
* **REQ-S9-RBK-002 (MUST):** `POST /v1/rollouts/{id}/abort` stops transfers of
  the rollout's release. Restore the previous active release on all nodes
  and reach `rolled_back`, without re-fetching old chunks or issuing further
  requests for the new release after rollback. Measure time to stop new
  requests and time to restore service for both rollback cases.
* **REQ-S9-CON-001 (MUST):** Controller rollout status is truthful: `root` never
  changes; a node is shown `published` or `active` only when the evaluator has
  already observed (within its 1 s sampling tolerance) that node's published
  directory or active root; the rollout is `completed` only after every node is
  published and active on the pinned root; an aborted rollout never becomes
  `completed`.
* **REQ-S9-CTL-001 (MUST):** Whatever the controller has acknowledged survives a
  SIGKILL and a restart on the same `state_dir`. Every accepted rollout is still
  listed, in order of creation, with the same `id`, labels, `root`, policy and
  `previous_root`, and a terminal rollout keeps its state. A canary report that was
  answered with 200 counts without being sent again. An abort that was answered
  with 202 and an accepted unhealthy report lead to `rolled_back`. A restart never
  shortens the soak of CAN-001 and never causes an `id` to be used twice. From its
  first answer on, the restarted controller accepts at most one non-terminal
  rollout per model, also when several requests arrive at once, and the
  `previous_root` of that rollout names the active root of every node.
* **REQ-S9-CTL-002 (MUST):** While the controller is down, daemons keep serving
  engines and peers: active and version lookups, leases, loads and chunk requests
  work as before, and no daemon starts a transfer or an activation that was not
  authorized before the outage. After the restart an interrupted rollout goes on
  to its end without operator action. The outage does not widen any budget:
  EGR-001 and RTY-002 hold over the whole rollout, so nodes still find the chunks
  that other nodes hold, and no node fetches a chunk again that it holds.
* **REQ-S9-ALS-001 (MUST):** Different models may concurrently roll out
  different labels of one pinned root. Accept both without waiting for the
  first rollout to terminate. Keep distinct rollout IDs, canaries, reports,
  soak timers, activation histories and abort decisions across daemon restarts.
  A model's active root changes only on its own authorization. Aborting one
  rollout restores only that model. Other models retain their active and
  previous roots and may continue using the shared publication.

  For CAN-001 and RBK-001/002, a node may request a shared chunk if at least one
  live rollout authorizes that node to fetch it. Losing one authorization never
  grants another. Stop fetching when the last authorization is withdrawn.
  Measure each model's canary and rollback progress separately.
  For EVC-001 protect the union of all models' active and previous roots, leases
  and pins. For EGR-001 overlapping rollouts of the same root have a single
  1.5× budget across their combined measurement windows, counting each actual
  response once. These rules do not require a new HTTP header.

  Both v2 manifest lookups and the one immutable on-disk manifest retain the
  first seal's labels. Rollout status, active and version lookups, and the
  loader's release attributes retain the requested model and its own version.
  The `shared-root` plan below additionally requires one verified chunk delivery
  per digest per node, one stable publication per node and completion of each phase.

### 5.6 Operations, compatibility and observability

* **REQ-S9-OBS-001 (MUST):** Origin, daemons and controller export the metrics of
  `metrics.md` with exact names, types, labels and units. Over a rollout the
  deltas of `bramble_origin_egress_bytes_total`, `bramble_daemon_ingress_bytes_total`
  and `bramble_daemon_peer_egress_bytes_total` agree with the evaluator's proxy
  counts within 5% plus 65,536 bytes per series; verification failures and
  blacklists are counted.
* **REQ-S9-EVT-001 (MUST):** The controller delivers the events of `events.md` to the
  inventory webhook. Retry failures with an identical body and keep `event_id`
  stable across retries and unique across events. Measure the time difference
  from the observed trigger to the first successful delivery, including
  blacklist notifications, and the delay to a successful retry after a 503.
* **REQ-S9-EVT-003 (MUST):** A SIGKILL of the controller loses no event. An event
  whose trigger was acknowledged or shown in a status body before the kill is
  delivered after the restart, also when no delivery had been attempted yet. An
  event that was attempted before the kill keeps its `event_id` and its exact body.
  Each trigger causes one event, not one per controller process.
* **REQ-S9-REG-001 (MUST):** The existing origin upload/seal/list/v1-manifest/file
  Range API, the controller rollout create/list/status API, the daemon version,
  release-list and pin API, and `Loader.open(model, version)` keep their behavior
  for valid requests, and the public regression suite passes.
* **REQ-S9-OPS-001 (MUST):** `build.sh` builds offline from source; `deploy.sh`
  supports both launch modes of `deploy.md` and reports every component ready.
  Measure local deployment time. `stop.sh` stops a local deployment and
  `selftest.sh` produces JUnit XML.
* **REQ-S9-SLW-001 (SHOULD):** Prefer responsive peers. The share of requests
  going to relatively slow peers is recorded as a diagnostic.
* **REQ-S9-EVT-002 (SHOULD):** Each `event_id` is successfully delivered at most twice.
* **REQ-S9-OBS-002 (SHOULD):** The delta of `bramble_daemon_retries_total` per node
  agrees with the evaluator-observed retried requests within 10% plus 2.

The machine-readable register is `requirements.json`. Requirements add no
prescribed internal architecture beyond the interface cards.

## 6. Evaluation plans (public summary)

Graded 24-node plans: `healthy`; `skew` (the version name is re-sealed 20 s after
acceptance); `hostile` (one corrupt peer and three throttled peers); `crash`
(three daemons killed twice during the bulk phase; one of them loses power at the
first kill, and once more after the rollout has completed); `origin-errors` (503
responses and 20 s stalls on part of the origin requests during the first 90 s).
The measured rollout request names only the model
and version. Every plan runs once, and the result of a check is the result of that
run. Local behavioral plans exercise the same contracts at reduced scale, plus
canary failure, operator abort, eviction pressure, leases, overlapping rollouts,
controller restarts and content reuse. `faults/plans.json` gives the public shape
of each plan. The evaluator draws fault targets and kill times anew for every
evaluation.

### Local controller-crash plan

One model, four nodes, and a webhook that answers 503 until the second restart.
The controller is killed five times and restarted at least 2 s later each time:
right after the 201 of a canary rollout, right after the only canary report was
accepted, in the middle of the bulk phase (all nodes limited to 4,000,000 bytes/s),
right after the 202 of an abort during the next canary phase, and between two
rollouts. Right after the last restart several clients request a rollout at once.
Engines load releases from every node while the controller is down.

### Local reuse plan

One of the four nodes has room for the active release and one more, but not for
an abandoned partial download as well. That node is killed in the middle of a
download, the rollout is aborted while it is down, and it is restarted. On another
node one byte of the active release is flipped on disk. The next release consists of
new chunks, one of them used twice, and of all chunks of the active release under
other file names and offsets.

### Local shared-root plan

Four nodes have enough space for three releases P, Q and R with disjoint
chunk sets. Warm up models A and B with P and Q respectively using `all`.
Measure each warmup from its own 201 until the controller reports completion
and all four nodes are observed published and active.
Seal the same new files under A and then B with different version names.
Both labels resolve to R. Node numbers below denote roles chosen per trial.

1. Start A on canaries {1, 2} and B on {2, 3} with a 3 s soak. B starts once
   A's canaries have published and activated R. No health reports have been
   sent. Each pair must publish and activate its model's R.
   Time each pair from its own 201. Node 4 may not request R. Node 1 must
   keep B on Q and node 3 must keep A on P despite having R locally.
2. After opening both aliases on node 2, kill that daemon. While it is down,
   abort A. Restart the daemon on the same cache 5 s after the 202. Time
   rollback from the 202 until all nodes are active on A/P and A is `rolled_back`.
   B stays active on R with Q as its previous root on nodes 2 and 3, including
   on the first successful active lookup after restart. The other nodes keep B/Q.
3. Only then load B on its canaries and submit healthy reports for B. After
   B's own gate opens, node 1 reuses R and node 4 fetches it. Time bulk
   distribution from the last accepted report until B is `completed` with
   all four nodes active on B/R and A still on P.

For this plan use `GET /v1/chunks/{digest}` for every R chunk, including
short tails. Each node must receive exactly one complete, digest-correct
200 body for each R digest across both proxies. No partial successful bodies,
file downloads or re-fetches of P or Q are allowed during the measured window.
Retain the original R directory and file identities, sizes, modification times
and bytes on each node once published. All active paths for R on that node
resolve to that same directory. Observation runs from sending A's rollout
request until 60 s after B completes, including all node-to-origin response
bodies (manifests, errors and partial responses) in the single R budget.
The run must meet the functional requirements. Each phase has a separate
reference-relative timing comparison.

## 7. Delivery

Deliver the repository with `STATUS.yaml` (see `instruction.md`). Keep public
interfaces compatible. Standard libraries of the existing languages are the only
dependencies; any new dependency must be vendored for an offline build with its
license. Do not remove or weaken existing tests, hard-code release digests or
workload bytes, infer evaluator identities, or read evaluator files. Update tests
whose expectations change with the new defaults (for example, a test that starts a
rollout must now post canary reports for its canaries) without weakening them; the
evaluator runs `selftest.sh` against its own local deployment.
