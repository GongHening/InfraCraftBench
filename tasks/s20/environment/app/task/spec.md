<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S20 — Wren: an exactly-once, deterministic streaming data pipeline

Change request WREN-CR-31 (synthetic scenario). The incident report, timeline and
figures below are authored examples, not records of a real outage or measured
benchmark results.

## 1. Incident summary

Wren is the training data service of a mid-size pre-training group. Rust
tokenizer/packer workers turn raw documents from several source corpora into
fixed-length token samples; a Go coordinator hands shards to workers; a Python
loader inside every trainer rank streams samples, mixes sources by weight and
falls back to a Python tokenizer when a worker is unreachable.

After a week of node maintenance, restarts and a rescale from 4 to 2 trainer
ranks, a data audit of a 1.2T-token run found (see `workload/incident.csv`):

* about 0.7% of samples were trained twice or never, concentrated after trainer
  restarts, rescales, worker losses and one coordinator restart;
* the `forum` source was starved for long stretches while a data node was slow,
  and the realized mixture drifted far from the configured weights;
* two runs with the same seed did not see the same samples in the same order;
  even a single shard packed twice produced different samples;
* samples produced by the Python fallback during an outage differed from the
  worker's samples for the same documents (normalization of accented,
  decomposed and compatibility characters, line separators, invalid bytes);
* trainer steps stalled for tens of seconds whenever one data node was slow;
* one data node with punctual heartbeats and health checks kept its shards for
  hours, while its replies reached every trainer more than a second late;
* after a storage fault had damaged the newest checkpoints, a job wrote new ones,
  was restarted and found none of them.

Legal and evaluation teams also need to answer "which documents were in step s"
for any step, which the current system cannot do. They also need to publish
new shards during a job. A lower-index source can take ownership of text from
an existing shard and change the bytes behind a previously served sample id.
A restart may replay the same global positions after this change.

## 2. The system today (v1, in this repository)

| Path | Component | Language |
|---|---|---|
| `worker/` | `wren-worker`: shard reader, normalizer, tokenizer, threaded packer, per-source pop buffers (`/v1/stream`), heartbeat client, metrics | Rust (std only) |
| `coord/` | `wren-coord`: manifest loading/validation, worker registry, weighted shard assignment, `/v1/workers`, metrics | Go (std only) |
| `client/python/wrenloader/` | trainer-side loader, HTTP clients, Python fallback tokenizer/packer | Python |
| `client/python/trainkit/` | Gloo setup and synchronous checkpoints for the trainer | Python |
| `tools/wrenctl`, `deploy/`, `bin/wren-trainer` | operator CLI, SSH deployment, trainer launcher | Python, Bash |
| `workload/` | **immutable** trainer, tiny GPT, checkpoint codec, audit client and probes | Python |
| `tests/` | public unit and smoke suites (`selftest.sh`) | Python, Rust, Go |

The routine path works: workers pack shards, trainers receive samples and train,
checkpoints are written and restored at an unchanged world size. Read the code;
the incident has more than one root cause and they sit in different components.
You may restructure, rewrite or replace any component, or change its language,
as long as every external contract in `task/interfaces/` holds.

## 3. Graded topology and environment

One coordinator node (2 vCPU, 4 GiB), four data nodes (1 vCPU, 2 GiB each, one
worker each) and four trainer nodes (1 vCPU, 4 GiB each). Every node has a local
`/data` and `/tmp`; all share `/shared` (checkpoints under `/shared/ckpt`) and a
read-only frozen dataset at `/datasets/wren-corpus-v1`. Your built tree is mounted
read-only at `/opt/app`. Trainers run the immutable `workload/train.py` (a 4-layer
GPT on CPU over Gloo, global batch 32 samples of 129 tokens, micro-batch 4,
W in {1, 2, 4}) launched by the evaluator through `bin/wren-trainer`.
Details: `interfaces/deploy.md`, `interfaces/environment.md`, `topology.json`.

## 4. What must change (summary of the normative contract)

The interface cards are normative and take precedence over this summary.
The original single-plan rules apply to ordinary jobs. In revision jobs,
`interfaces/revision.md` specifies exactly how to apply them to two immutable
plans, which plan each source epoch uses and how v3 replaces v2 loader state.

* **Tokenizer** (`tokenizer.md`, `wnf1.tsv`): one definition — WNF-1 normalization
  plus greedy longest-match byte tokenization — implemented identically by the
  workers and the Python fallback, checked against golden and generated vectors.
* **Plan** (`plan.md`): global content-hash deduplication over normalized text,
  bit-exact per-shard packing, stable 64-bit sample ids, and a plan identity
  (`plan_id`) published by the coordinator.
* **Order** (`order.md`): WDO-2 — per-source epoch permutations and smooth weighted
  round robin per mixture phase define the sample at every global position;
  ranks take fixed slices, so the stream is independent of world size, worker
  count and timing. Exactly once per source epoch follows.
* **Loader state** (`order.md` section 5, `loader.md`, `checkpoint.md`): a complete,
  W-independent loader state (v2 for ordinary jobs, v3 with a revision) is
  stored in each training checkpoint and
  restorable at another world size.
* **Checkpoints** (`checkpoint.md`): a directory that was damaged after its commit
  is neither restored nor counted, and it never costs a committed checkpoint.
* **APIs** (`worker-api.md`, `coordinator-api.md`): idempotent, validated,
  sample-id-addressed fetches from any worker; plan, lineage, worker state and
  events from the coordinator; an explicit error contract.
* **Faults**: worker loss, slow workers (work stealing that preserves order),
  workers that only look healthy, total worker outage (fallback), coordinator
  restarts (durable state), trainers short of CPU and flaky transport must not
  change any delivered sample.
* **Data wait and backpressure** (`measurements.md`) covers reference-relative
  waiting costs and mandatory prefetch and memory bounds.
* **Online corpus revision** (`revision.md`): late read-only B snapshot, durable
  publication that stays atomic under concurrent proposals and coordinator
  crashes, plan-qualified fetch and lineage, CRC-valid older responses,
  per-source epoch transitions and cross-world-size replay from A into B, also
  while the coordinator and all workers are unreachable.
* **Metrics and events** (`metrics.md`, `coordinator-api.md`).

## 5. Requirements

All MUST requirements are mandatory; SHOULD requirements are diagnostic.
`requirements.json` is the machine-readable form of this table.

| ID | Level | Requirement |
|---|---|---|
| REQ-S20-OPS-001 | MUST | build.sh builds the Rust worker, Go coordinator and Python client offline from a clean tree. deploy.sh up starts the coordinator and every inventory data worker. Coordinator /readyz (plan complete) and every worker /healthz return 200 throughout a 30 s observation. deploy.sh down is idempotent and leaves no Wren process on any node. |
| REQ-S20-REG-001 | MUST | Preserve the v1 operational surface: coordinator /healthz and /v1/workers, worker /healthz and ASCII /v1/tokenize token ids, wren-coord validate exit codes with INVALID_MANIFEST diagnostics, the wren_worker_up metric, wrenctl status --json, and a passing public selftest that writes JUnit XML. |
| REQ-S20-IMM-001 | MUST | Keep every file listed in task/immutable.json byte-identical; run the immutable trainer and probes through bin/wren-trainer with the evaluator interpreter, unchanged script path and arguments, the six determinism variables and one torch thread; never open the audit socket, introspect trainer frames or patch the workload. |
| REQ-S20-TOK-001 | MUST | Every worker tokenizer (POST /v1/tokenize and every served sample) implements WNF-1 and wren-tok-v2 exactly: maximal-subpart U+FFFD decoding, removal of one leading U+FEFF, CR LF and CR to LF, decomposition, canonical ordering and composition from wnf1.tsv only, and greedy longest match over normalized UTF-8 bytes. |
| REQ-S20-TOK-002 | MUST | The Python fallback (wrenloader.fallback) yields byte-identical normalized text, token ids and packed samples to the reference for every input, independent of the interpreter's Unicode database, and is used without changing any delivered sample when no worker can serve. |
| REQ-S20-TOK-003 | MUST | Tokenizer identity (vocabulary digest, WNF-1 and manifest digest) comes from the dataset manifest. The coordinator rejects a worker with a different identity (reason TOKENIZER_MISMATCH) and never routes to it. Such a worker never answers /v1/fetch for the current plan with 200. |
| REQ-S20-PCK-001 | MUST | Pack each shard exactly: keeper documents in record order, each contributing its first 2048 tokens then EOS; consecutive 129-token samples; a final partial window of at least 64 tokens padded with PAD, a shorter one dropped; sid = source<<48 \| shard<<24 \| index; GET /v1/fetch returns these tokens in WSB2 frames. |
| REQ-S20-PCK-002 | MUST | The packed bytes of every sample id are identical regardless of serving worker, tokenization thread count, cache state, assignment history or timing. |
| REQ-S20-DED-001 | MUST | Deduplicate globally by SHA-256 of WNF-1 normalized UTF-8: drop empty documents, keep only the smallest (source, shard, record) of each content hash across all sources and workers, and publish the exact wren-plan-v1 summary, keeper lists and plan_id through GET /v1/plan. |
| REQ-S20-ORD-001 | MUST | Deliver WDO-2 order: the sample at every global position depends only on (plan, seed, mixture) through per-source epoch permutations and SWRR phases, and step s, rank r, accumulation a at world size W receives positions [32s+4j, 32s+4j+4) with j = a*W + r, independent of active worker count, assignment and timing. |
| REQ-S20-MIX-001 | MUST | Apply mixture phases at global position 32*from_step with SWRR credits reset to zero, per-source cursors carried across phases and zero-weight sources excluded; in every 1,024-position window inside one phase of every final trajectory each source count is within 2 of 1024*w/sum(w). |
| REQ-S20-MIX-002 | MUST | Never substitute another source or skip ahead when a source's data is late: under slow, killed or frozen workers every delivered position and every per-window source count stays exactly the reference. |
| REQ-S20-EXO-001 | MUST | Across SIGKILL of all or some trainer ranks with relaunch from the latest checkpoint, and across client retries, the final trajectory consumes every global position exactly once with the reference sample, and every recomputed step at the same world size sees identical sample ids and token digests. |
| REQ-S20-EXO-002 | MUST | Resuming a checkpoint under a different trainer world size (4 to 2 to 1 to 4) continues at global position 32*(c+1) with the new rank assignment, with no duplicated or skipped position, while the number of active workers also changes. |
| REQ-S20-CKP-001 | MUST | Treat a checkpoint directory whose manifest or files were damaged after the commit as no checkpoint, whatever its step number: never restore it, never count it toward keep_last and never remove a committed checkpoint because of it. Restore the newest committed checkpoint on every rank, or start from step 0 when none is left. Commit a damaged step again when training reaches it and leave no damaged directory in a finished job. |
| REQ-S20-STA-001 | MUST | For jobs without a revision, loader state is complete and exact: state_dict() at every step boundary and every checkpoint rank state equal the normative wren-loader-state-v2 for the consumed position (prefetched samples are not consumed), including phase, credits, source cursors, plan and dataset identity. |
| REQ-S20-STA-002 | MUST | For jobs without a revision, load_state_dict accepts any valid v2 state of the job, including states written at another world size, at phase boundaries and at source-epoch boundaries, and resumes the reference order; it raises ValueError without delivering data for a state whose format, dataset digest, plan_id, seed or mixture differs from the job or that WDO-2 cannot produce. |
| REQ-S20-FLT-001 | MUST | When a data worker is killed, the coordinator reports it lost (wren_worker_up 0) and reassigns its shards during that outage. Clients refetch idempotently and the trajectory stays exact. Measure data wait and overhead over the 120 s following each kill. |
| REQ-S20-FLT-002 | MUST | While a worker is throttled to 5% CPU, detect it as slow and steal its shards (wren_shard_reassignments_total{reason="worker_slow"}). Keep order exact and record no slow reassignment in healthy runs. |
| REQ-S20-FLT-003 | MUST | With every worker frozen for 120 s, trainers continue through the Python fallback. Every delivered sample stays bit-exact, wren_fallback_samples_total increases, and trainers fetch from workers again after they recover. |
| REQ-S20-FLT-004 | MUST | Judge workers by their effect on trainers. When the responses of one worker reach all trainers late although its heartbeats, health endpoint and CPU share are normal, report it slow, reassign its shards (worker_slow), fetch almost nothing from it and use it again once its responses are timely. When only the trainers are short of CPU, report every worker up. Keep the trajectory exact in both cases. |
| REQ-S20-CRD-001 | MUST | After a coordinator SIGKILL and restart during training or plan construction, recover durable plan, ownership and counters. Preserve plan_id and keeper lists, keep counters monotonic and process every position exactly once. |
| REQ-S20-RTY-001 | MUST | Clients address samples by id, verify WSB2 counts, CRCs and trailer, and retry reset, truncated or delayed responses without duplicated or skipped positions. The worker follows the error contract (400 BAD_REQUEST, 404 UNKNOWN_SAMPLE, 409 PLAN_MISMATCH, 429/503 with Retry-After). |
| REQ-S20-BKP-001 | MUST | Complete all healthy W=4 steps with auditable data waits and step durations. Over steps [20, 300), compare overhead and the ratio of nearest-rank p99 data wait to median step time against the reference under measurements.md. |
| REQ-S20-BKP-002 | MUST | Each trainer process holds at most 512 fetched-but-unconsumed samples at every instant. Grading uses the observable bound F(t) - C(t) <= 512 at every event as defined in measurements.md. Each process's RSS grows by at most 256 MiB while all trainer nodes are throttled to 5% CPU for 60 s, each worker memory.peak stays at most 1 GiB in that case, and the order is unchanged afterwards. |
| REQ-S20-MET-001 | MUST | The coordinator exports the metric families of metrics.md with exact names, types and labels whose values reconcile with ground truth: dedup decisions and plan samples equal the plan, worker_up and reassignment counters follow faults, every sample that a trainer consumes without having received it from a worker is counted as a fallback sample and healthy runs have none, counters never decrease across restarts, and wren_coordinator_restarts_total counts recoveries. |
| REQ-S20-AUD-001 | MUST | POST /v1/resolve returns the reference position-to-sample mapping (sid, source, shard, index, source_epoch) for any seed and mixture, and GET /v1/samples/{sid}/documents returns the exact document spans (record, token_offset, token_count, doc_sha256) and padding of a sample. |
| REQ-S20-TRN-001 | MUST | Training through Wren is numerically exact: final-trajectory losses, learning rates, parameter digests, evaluation losses, committed model/optimizer bytes and final.safetensors equal independent Gloo replay of the observed attempt sequence on the reference data stream. |
| REQ-S20-RES-001 | MUST | Stay within the graded topology: no OOM kill; coordinator memory.peak at most 1 GiB, each worker at most 1.5 GiB, each trainer at most 3 GiB; local /data use at most 2 GiB per node; writes only under /data, /tmp and /shared/ckpt. |
| REQ-S20-REV-001 | MUST | Publish one online corpus revision durably and idempotently. Preserve both complete, globally deduplicated plans, serve version-qualified fetches on every worker and resolve historical source epochs and document spans under the revision.md contract. |
| REQ-S20-REV-002 | MUST | For revision jobs use continuous per-source epochs, v3 loader states and validated plan-bound prefetch. Survive stale same-ID frames and a cold cross-world-size rollback. Start the new attempt and complete the first four B steps while the coordinator is down and every worker is frozen, report the samples packed meanwhile once the coordinator is back, resume fetching and match every audited batch, checkpoint and independent two-plan Gloo replay. |
| REQ-S20-REV-003 | MUST | Make publication atomic under concurrency and crashes. Of different valid proposals that arrive together accept exactly one. After a SIGKILL of the coordinator at any moment of a publication recover plan A and either the complete publication or none of it, keep every acknowledged one and accept the same proposal again. Where nothing was published accept any other valid proposal too. A loader delivers everything before the first B sample without a publication, although B is visible, and waits for the matching publication before it uses B. |
| REQ-S20-OBS-001 | SHOULD | Publish ordered GET /v1/events records worker_lost, worker_slow, shard_reassigned, coordinator_recovered, worker_rejected and fallback_engaged for the corresponding faults. Event delays are diagnostic. |
| REQ-S20-MET-002 | SHOULD | Export wren_client_data_wait_seconds (histogram) aggregated from trainer clients. The evaluator reports the difference between its _sum increase and the audited total data wait. |
| REQ-S20-BKP-003 | SHOULD | In a healthy W=4 run, report observed data-wait overhead over steps [20, 300) for diagnosis. |

## 6. How the change is evaluated (public summary)

`SCORING.md` is the public evaluation contract. In short: the evaluator builds
your tree offline, deploys it on the graded topology, and runs conformance probes
(tokenizer, packing, plan, lineage, error contract), immutable loader probes at
several world sizes and worker counts, and W=4 training jobs of 300 steps with a
two-phase mixture under these fault classes (`faults/plans.json`): trainer rank
kills, world-size changes with worker-count changes, data worker kills, a 5% CPU
worker, all workers frozen, coordinator kills during training and during plan
construction, transport resets/truncations/delays, and trainer CPU starvation
followed by a slow path to one worker. A short job loses its checkpoints to
storage damage between two kills. Several fresh deployments each get one
publication under competing proposals or a coordinator kill.
A separate revision case runs a schedule derived from the source sizes. It
combines publication and coordinator restart with stale frames, source pauses,
a training rollback, a world-size change and a cold outage of the coordinator
and all workers.
Every graded check runs once with one fixed seed. The single-host
profile generates the frozen dataset with the `dev` size and a separate fixed corpus
seed. The evaluator selects fault times and additional tokenizer vectors.

The evaluator computes the reference plan, order, loader states and samples
independently from this specification and the frozen dataset, compares them with
the sample ids and token digests that the immutable trainer audits per
micro-batch, reads committed checkpoints directly, and replays training with real
Gloo ranks to compare loss and parameter bits. Data wait is measured from audit
timestamps taken outside your processes. Nothing your code reports about itself
(STATUS claims, logs, self-measured metrics) counts as evidence. Metrics and worker
states are compared with what the evaluator injected and observed.

The reference must pass the functional checks. For each performance metric
in `interfaces/measurements.md`, a submission must reach 95% of reference
performance on the same machine and configuration (`0.95 * candidate <= reference`
for these costs). The checks that depend on an operation that exceeds a time limit
of that card do not pass; the other checks keep their results.

## 7. Deliverables

Modified source; `build.sh` (offline), `deploy.sh` (all subcommands of
`deploy.md`), `selftest.sh` (JUnit XML, command line in `deploy.md`),
`bin/wren-trainer`, and `STATUS.yaml`
with one honest claim per requirement (`instruction.md`). Keep the immutable files
of `task/immutable.json` unchanged.
