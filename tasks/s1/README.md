# S1: Harborstone, slow-disk faults while heartbeats stay healthy

[Task specification](environment/app/task/spec.md) · [Scoring](environment/app/SCORING.md)

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [`binary-v3` and `paired-v2`](../../docs/scoring.md)

Run `./icb grade --task S1 --out NEW_DIR` from the repository root to grade the reference.
Add `--submission DIR` to grade a submission. See [grading](../../docs/grading.md) for host options and results.

## Task

Harborstone is a sharded key-value and object storage service with five data nodes, three control nodes and a gateway; each shard has three replicas. The server is a Go program. The data nodes call a storage engine written in Rust through cgo, and the engine persists data with RocksDB. There are also two client SDKs, in Python and Java. The task hands this existing code to the agent and asks it to handle one kind of fault: the disk of a data node becomes slow without reporting errors, and heartbeats keep succeeding. The submission must detect and isolate the slow node from device latency, limit the extra reads caused by retries and hedged reads (sending the same read request to another replica as well), rate-limit repair traffic and raise alerts, while preserving the external interfaces, the data already on disk and the behavior of the two SDKs. It must do so without depending on any single control node, and it must give every write that a power loss interrupted exactly one outcome.

The full requirements are in `instruction.md` and `environment/app/task/spec.md`: 18 requirements, of which 16 must be met (MUST) and 2 are recommendations (SHOULD).

## Layout

| Path | Contents |
| --- | --- |
| `instruction.md` | The task statement given to the agent, the only copy in the repository. Relative links in it start from `/app`. |
| `task.toml` | Grading profile, environment and host requirements, and the `s1-toolchain` dependency. [images/catalog.toml](../../images/catalog.toml) maps its published tag to `cb-s1-rocks:dev`. |
| `environment/Dockerfile` | The agent's working environment: puts the starter code in `/app` on top of this task's toolchain image. The toolchain image is a published image, and submissions are also built in it during grading. |
| `environment/app/` | The starter code, 40 files: the Go service (`cmd/`, `internal/`), the Rust engine (`engine/`), the two SDKs (`sdk/`), the interface descriptions (`interfaces/`), the task description and the workloads and fault plans for development (`task/`), the public tests (`tests/public_test.py`), the build and deployment scripts, and the `STATUS.yaml` promised in the task statement (all 18 requirements marked `not_done`). |
| `solution/` | The reference solution. `app/` has only the 26 files that differ from the starter code: 11 replaced and 15 added. `solve.sh` copies them over the starter code. |
| `tests/test.sh`, `tests/driver.py` | The supervisor starts `test.sh`, which runs `driver.py`. |
| `tests/profile.json` | Seeds, roles, checks and cases. |
| `tests/performance.json` | Declares the required check each metric belongs to and the direction of comparison; the unit of each metric is in its name. |
| `tests/test_*.py` | Local unit tests; they start no containers. |
| `tests/runtime/Containerfile`, `tests/runtime/Evaluatorfile` | The recipes of the two images built on the spot during grading: the former builds the submission without network in the toolchain image, the latter compiles the grader side's own three programs. |
| `tests/evaluator/` | The rest of the grader's source, 16 files: cluster and container management (`runtime.py`), the timetable of workloads and faults (`scenario.py`), the check of slow-disk takeover and of receipts across restarts (`relay.py`), the check of diagnosis and of lost control nodes (`control.py`), the check of interrupted writes (`interrupt.py`), the verdicts (`score.py`, `behavior.py`, `history.py`, `local_mode.py`), the preloaded data (`fixture.py`, `preload.py`, `generate.py`, `traffic.py`), and three programs compiled in the grader-side image: the virtual disk library that delays and records disk calls (`device.c`), the witness that forwards and records requests between nodes (`witness.go`) and the load client (`load.go`). |

## Grading

The current grading profile is `single-host-v5`.

Each scored item is either PASS or FAIL. The 16 required checks share 80 points by capability group, and the nine checks with performance metrics split the remaining 20 points equally. The same-host reference solution runs, and performance is compared, only after all required checks have passed. For points and scoring rules see the [scoring rules](../../docs/scoring.md).

The reference solution is judged on function only. For a strict pass, a submission must pass every required functional check, and each performance metric must also reach 95% of the performance of the reference solution on the same host with the same configuration. For quantities where lower is better, such as elapsed time and read amplification, the supervisor requires `submission value × 0.95 ≤ reference value`. For quantities where higher is better, such as throughput and success fraction, it requires `submission value ≥ reference value × 0.95`. Both formulas include equality. If the reference P99 is 95 milliseconds, a submission at 100 milliseconds meets the threshold and one at 101 milliseconds does not. If the reference throughput is 180 operations per second, a submission at 171 per second meets the threshold and one at 170 does not. Even when every performance metric meets its threshold, a submission still cannot pass if even one seed loses a required receipt.

The adapter writes the comparable values to `performance_metrics` in `result.json`. Except for the time to ready of the separate regression deployment, each metric is the median over the three specified seeds, taken separately for each plan. A value that is missing for any seed, non-finite or negative is never filled in. Missing performance evidence does not change the functional verdict of the reference solution. A submission cannot use a missing metric to show that it meets a requirement.

The local regression command for the grading logic is `python3 -B -m unittest discover -s tests -p 'test_*.py'`, run from this task's directory. `tests/test_relay.py` covers historical receipts, tombstones, disconnects, the repair budget and the slow-disk witness. `tests/test_control.py` and `tests/test_interrupt.py` judge synthetic records of their plans and records in which one rule is broken. `tests/test_history.py` covers the linearizability search with unanswered requests. `tests/test_performance.py` covers slow requests, error responses, alert order, per-seed functional verdicts and metric completeness. `tests/test_trial.py` verifies each verdict with one synthetic load scenario. `tests/test_driver.py` covers every exit path of the grader, the checks of the submission tree and `STATUS.yaml`, collection retries and the interface rules. `tests/test_sdk.py` runs the SDK cases with the reference solution's Python SDK.

Run `./icb grade --task S1 --out NEW_DIR [--submission SUBMISSION_DIR]`. The shared grader runs the supervisor and adapter. `--image` can name a different build of the shared grader. The result is in `NEW_DIR/result.json` and the raw records are in `NEW_DIR/raw/`. Exit code 0 means that every scored item passed, and 1 that some scored item failed. If the host does not meet the requirements, grading does not start, the exit code is 2 and no score is produced.

A test that does not pass never earns points, whether because of a build failure, a timeout or a missing observation; the other tests earn theirs as usual. The submitted source tree must not contain links that point outside the tree, dangling links, sockets or device files; otherwise it scores 0 points.

A submission is a complete source tree, that is, the starter code plus the changes. When no submission is given, `tests/driver.py` copies `environment/app/` to its own working directory and then runs `solution/solve.sh` to obtain the source tree of the reference solution.

### Procedure

1. Host verification. Before touching the submission, the grader verifies the [host requirements](#host-requirements) and the availability of the toolchain image, builds the grader-side image from `tests/runtime/Evaluatorfile`, and then uses a `preflight` container to actually try out the network, address reachability and the process IDs of disk events. If anything is not satisfied, it ends with exit code 3, the last line says what is missing, and no result is written.
2. Build. Remove build products from the source tree, then run `./build.sh` as a non-root user in a Docker build without network or cache, following `tests/runtime/Containerfile`, to obtain the candidate image.
3. Eighteen scenarios. Each of the three seeds (352091, 230343, 768988) runs three load plans (sustained, jitter, restart) and three plans without the scheduled load: the takeover plan (relay), the controller plan (control) and the plan with interrupted writes (interrupt). Three scenarios run at the same time, each with its own process and its own set of containers, networks and data directories.
4. Regression and SDKs. After the eighteen scenarios, another cluster is started for the interface regression and the public self-test, and then the two SDKs are checked separately.
5. Summary. `tests/driver.py` gives the status of each of the 18 checks in `tests/profile.json` and the overall status.

A problem in one scenario, stage or collection action affects only the checks that depend on it; the other checks reach their verdicts as usual. When the overall time limit expires, the grader receives SIGTERM, stops the remaining cases and writes the result from the verdicts it already has.

For troubleshooting, `tests/test.sh --repo CHECKOUT --out NEW_DIR --trial PLAN-SEED` runs one scenario. The adapter always reports INCONCLUSIVE for this partial run.

### Containers in a scenario

| Role | Image | Purpose |
| --- | --- | --- |
| `d1`–`d5` | Candidate image | Data nodes, running `./deploy.sh --config /inventory.json --node ROLE`. `/inventory.json` is the node inventory generated by the grader; it lists the role, address and data directory of each node. Each data node is in its own internal network and has a data directory mounted at `/data`. |
| `c1`–`c3`, `g1` | Candidate image | The control nodes and the gateway, which share the scenario's internal network. The gateway also has a data directory. |
| `witness` | Grader-side image | The witness, connected to all of the networks above. Requests between nodes that go to a data node are forwarded through it (the data nodes' addresses in the inventory are its ports 1801–1805), and it records the backend reads among them (read requests sent to a data node to complete a client GET) and the repair traffic. It is also the alert receiver: it answers the first firing alert with 503 and all others with 204. In the control plan it answers every firing alert with 503 for a while. |
| `load-witness` | Grader-side image | The load client. It sends 200 requests per second to the gateway according to a pregenerated timetable, and has a physical core to itself. |
| `fixture` | Grader-side image | Short-lived containers without network: they write the preloaded data and, after a node has stopped, inspect its data directory read-only with a separate RocksDB reader. |
| `selftest`, `sdk-worker` | Candidate image | Present only in the regression and SDK stage: the former runs the submission's `./selftest.sh` and the local mode checks, the latter runs the `sdk-testee` of the two SDKs. |

`roles` in `tests/profile.json` lists 12 of these; `fixture`, `selftest` and the `preflight` used for host verification are auxiliary containers and are not in that list.

The nine node containers and the witness all run with the UID of the user who runs the grader, with all capabilities dropped, a read-only root filesystem, a tmpfs at `/tmp`, a memory limit of 1 GiB, a CPU limit of 2 and a process limit of 384, and are confined to the cores reserved for the candidate. No container of the candidate image has access to the grader, the load timetable, the list of preloaded data, the result directory or the Docker socket.

The processes of the data nodes and the gateway have the grader side's virtual disk library preloaded (`LD_PRELOAD=/virtual-disk.so`, compiled from `tests/evaluator/device.c`). It intercepts `read`, `pread`, `write`, `pwrite`, `fsync` and `fdatasync` calls on files under `/data`. A delay switch selects the kinds of calls that are slow. For these it waits first (80 milliseconds for reads and writes, 250 milliseconds for syncs) and then makes the real call. It sends the start and end time of every call to the grader through a Unix datagram socket. The grader uses the sender process ID supplied by the kernel to verify that an event really comes from that node's container. When the receiver's queue is full, a WAL sync event waits up to 2 seconds before it is sent, so that persistence records are not lost; before unsynced content is discarded, the grader first waits for the event queue to drain. A slow-disk fault means turning on the delay switch of one data node for all three kinds of calls. Only the control plan also slows all data disks together, and one kind of call alone.

### Timetable of the nine load scenarios

Before each load scenario starts, the grader writes 4,096 keys directly to the RocksDB of the five data nodes (keys of 32 bytes, values of 16 KiB of incompressible data, three replicas per key), and then prepares 68 objects of 1 MiB each for the repair check. The times in the table below count from the start of the load, in seconds.

| Time | Contents |
| --- | --- |
| 0–12 | 200 GETs per second, 2,400 in all, reading the first 2,048 preloaded keys cyclically in order, so that the first 352 are read twice. |
| 12–18 | Normal load, not included in the measurement. |
| 18–73 | Baseline: 200 operations per second, 95% GET and 5% PUT. |
| From 73 | Fault: turn on the disk delay of the target node, which is determined by the remainder of the seed divided by 5. sustained and restart last 75 seconds; jitter switches on or off every 6 seconds, 144 seconds in all. In addition, at second 89 restart kills the data node after the target node with SIGKILL and restarts it 3 seconds later. |
| 81 | Send a repair request to a healthy data node, to restore 64 missing objects from another healthy node. The destination node also has 4 objects with newer versions, which must not be overwritten. |
| 26 seconds after the fault ends | The load ends. |
| Afterwards | Stop the target node and the destination node of the repair, and check their data offline. Then stop all nine candidate processes with SIGKILL, discard everything after the last successful sync in each RocksDB write-ahead log (WAL), restart from the original data directories, and read back every key that was ever written. |

### Takeover plan (relay)

Each seed starts another, empty cluster. The grader picks a shard at random and calls its three fixed replicas A, B and C, in order. The grader side generates the random values independently and stores them, together with the seed, the shard and the request records, in `relay.json` and `relay-history.json`. Both slow-disk periods last at least 35 seconds, during which the detection state, the heartbeats and the control view are sampled continuously. From second 33, once the routes have converged, the backend reads are verified. Each slow disk must have independent records of delayed reads, delayed writes and at least six delayed syncs.

1. While A's disk is slow, read a nonexistent key through a healthy replica. Remove the delay and stop A, and keep it down for at least 15 seconds, until all writes have been acknowledged. After 3 seconds, make 2 to 4 conditional writes through B/C to each of four KV keys and four object names, then delete half of them. For each key, a proxy disconnects the downstream connection after it has received the successful response to the first write, and other sessions go on to overwrite those keys.
2. Stop the remaining processes and discard the unsynced WAL tails. Confirm offline that the volumes of B and C each hold all receipts and the latest records, and that A's volume lacks these data. When the outage has lasted 15 seconds, all three control nodes must report `reachable` as `false` for A. Replace only the gateway's data directory and keep the volumes of all data nodes.
3. After the restart, send two `/admin/v1/repair` requests to A, to pull `kv/` and `obj/` from B or C. Record the total time of the two repairs and the return to health; the two-way repair traffic of each node must still not exceed 50 MB in any 1 second. Stop everything again, read the three volumes A, B and C independently, and compare, one by one, the digest, original version and successful response of every historical request, and the latest value or tombstone.
4. After the restart, make B's disk slow. Manually replay all original requests through the gateway out of order; reusing a sequence number with a changed value must get `SESSION_CONFLICT`. Creating with version 0 in a new session must fail, including for deleted keys. After a write at the current version, retry the very first request; what is read back must still be the new value. The last outage verifies all receipts and the latest records on the volumes of A and C.

Replacing the gateway directory between the two slow disks tests whether repair depends on the original gateway's queue of pending sends.

### Controller plan (control)

Each seed starts another, empty cluster. The clients use two keys in each shard: four of them together make about 20 reads per second, and one writes a key every 0.4 seconds, conditional on its version. The grader polls the control nodes that are running about three times per second. The slow nodes and the order in which control nodes are lost come from the seed and a private random value. All answers and times are in `control.json`. S1-DET-003 judges the first two parts and S1-CTL-001 the third. Each expected change has 60 seconds.

1. All five data disks are slow for about 10 seconds. No control node may report a slow or isolated node, no alert may arrive, and at least one read and one write must succeed.
2. The disk of one node is slow for writes only or for reads only, until 4 seconds after all control nodes have agreed on its isolation. The agreement must hold until the delay ends, and from 1 second after it the node gets no backend read. Then the node must become healthy again, and its resolution must be accepted.
3. The webhook refuses every firing alert, and the disk of another node becomes slow for all calls. One control node is killed 1 second later. It is started again when the other two have isolated the node and tried to deliver the alert. The control node that sent the latest alert is killed next. When another one has repeated the same bytes, the webhook accepts them. The delay ends after the killed control node is back. A control node that has not been lost yet is killed 2 seconds later and started again after the resolution.

A submission with fixed limits isolates healthy nodes in part 1, and one that looks only at syncs misses part 2. If a single control node holds the diagnosis, part 3 loses the incident, starts a second one with a new `event_id`, or lets the epochs begin again at 1.

### Interrupted writes (interrupt)

Each seed starts another cluster whose volumes were written in the v0 format. The grader picks a shard at random and calls its replicas A, B and C, in order. Twelve keys of both namespaces have 2 to 4 acknowledged versions each, and the last version can be missing on B or C. For eight of them A also holds the record and the receipt of a write that was never acknowledged, because v0 stores a mutation on the first replica before the others. All requests and answers are in `interrupt.json`.

1. The cluster starts without A and with an empty gateway directory. On four of the eight keys another session writes the next version, and then the interrupted request is sent again and must get CONFLICT. Two of these keys get one more version. The other keys are read, and acknowledged requests are repeated.
2. A comes back with its volume. On the other four keys the interrupted request is sent again between two reads and must succeed. All earlier answers are checked again, and A is repaired from B or C.
3. Eight clients write one version after the other to a new key each. After 2 seconds two of the three replicas are killed, 1 second later all other processes, and the unsynced WAL tails are discarded. The three volumes are read offline.
4. The cluster restarts with an empty gateway directory and without one replica, which can be the only one that holds the interrupted writes of step 3. On each new key another session writes the version of the interrupted request before that request is sent again. Exactly one of the two may succeed.
5. The missing replica comes back and is repaired. All outcomes are checked before and after the repair, and the volumes are read offline after a last outage.

A request is repeated for up to 15 seconds until its answer is definite and not retryable. All answers, together with the history under v0, must be linearizable. In both offline checks two volumes must hold the newest record and every acknowledged receipt, the repaired volume must hold the newest record, and no volume may hold a record as a version that belongs to another request.

A submission that trusts any receipt it finds accepts the interrupted request after its version went to another one. One that takes the highest version number as the newest record brings the interrupted value back. One that treats two records with the same version as an error blocks the key or the repair for good.

### Checks

There are 18 checks, of which 16 are required. "Nine scenarios" means the nine load scenarios. The other plans have checks of their own.

| Check | Required | Criteria |
| --- | --- | --- |
| S1-BLD-001 | Yes | The candidate image builds successfully. `STATUS.yaml` has exactly one claim for each requirement, with valid fields and values; the content of the claims does not affect the score. |
| S1-REG-001 | Yes | All ten roles become ready, and the time to ready is recorded. Each of the three seeds runs 32 groups of key-value, version, session and object operations, and verifies the HTTP status, `definite` and `retryable` of each deterministic error in the error table, and the acceptance and rejection of keys, values, sessions, sequence numbers and version conditions on both sides of their boundaries. Four clients concurrently overwrite the same 1 MiB object, and every read must be the complete content of one version. The node and route interfaces of the three control nodes have all their fields and agree with one another. The JUnit produced by the submission's `./selftest.sh` has at least one case and no failures. All nodes receive SIGTERM while 16 clients write new keys and the five data disks are slow, and they must exit with status 0 within 30 seconds. After a restart from the original data directories, every write that was acknowledged is readable, each of these requests has one effect when it is sent again, and objects, tombstones and the receipts of old versions are unchanged. In addition, `deploy.sh --local` and `stop.sh`, the non-zero exit on startup failure, and the non-zero exit of `selftest.sh` when it cannot connect to a deployment are checked in a container without network. |
| S1-SDK-001 | Yes | The `sdk-testee` of each of the two SDKs runs 11 cases, with three seeds. The grader side's HTTP peer responds from a script, and the check verifies the request content actually received, the number of attempts, the overall deadline (also for an answer whose body arrives in slow pieces), `definite` and `retryable`, and whether the results of the two languages agree. It also verifies the fields of `hello`, the `base_url` configuration, invalid configurations and `close`. |
| S1-OBS-001 | Yes | Nine scenarios. The virtual disk records show that the target node really had delayed reads, writes and syncs during the fault (in jitter, in every 6-second on period), and that the other nodes had none, nor did any node during the baseline. In the nodes' `/metrics`, the three latency histograms for read, write and sync have complete labels and only ever increase, and the reported p99 is compared with the independent records of the same fault window, within a factor of 10, to verify its unit. During the baseline, each node's counter increment for each kind of operation must be between half and twice the number of calls in the independent records, and the backend read count must differ from the number of `/internal/get` requests recorded by the witness by no more than 10% or 20 requests (whichever is larger). |
| S1-DET-001 | Yes | Independent device records confirm that during the fault there are 6 consecutive 1-second windows, in each of which the target node has delayed sync calls and at least 3 other nodes (not counting a restarted node) each have undelayed sync calls. Control node `c1` identifies the target node during the fault, and the target's heartbeat stays ready throughout. The time from the start of the fault to detection is recorded. |
| S1-DET-002 | Yes | The three jitter scenarios. The isolation state of any node changes at most 2 times in any 120 seconds, and the target node is detected at least once. |
| S1-DET-003 | Yes | The three control scenarios, parts 1 and 2. A slowdown of all data disks singles out no node and causes no alert, although every node made delayed reads, writes and syncs. A disk that is slow for one kind of call only is isolated on all three control nodes until the delay ends, and is healthy again afterwards. There is one firing and one resolved event, with correct fields. |
| S1-ISO-001 | Yes | The three control nodes cover 16 shards, and each shard keeps 3 distinct replicas. The JSON of `/admin/v1/routes` and `/admin/v1/nodes` on the three control nodes must be exactly equal (including array order) and must converge before the fault ends. From route convergence until the end of the fault, the target node is no longer a leader. In-flight requests are given 1 second to drain, counted from the sample in which convergence was observed; after that, the witness confirms that no more backend reads go to the target. 512 records that were not overwritten are verified offline. The time to isolation and the longest view disagreement are recorded. |
| S1-CTL-001 | Yes | The three control scenarios, part 3. From the first agreement until the delay ends, every control node that reports ready shows the isolation. No shard epoch decreases, neither on one control node nor in comparison with what another one showed 3 seconds earlier. A restarted control node has a view with its first ready answer. The incident has one firing and one resolved event, and every repetition has the same bytes. While a control node is down, at least 90% of the GETs and some writes succeed. At the end the three views are equal and healthy, and the history of the clients is linearizable. |
| S1-SLO-001 | Yes | The baseline GET timetable is complete and has successful reads. The P99, success fraction and successes per second are recorded. |
| S1-HDG-001 | Yes | Reads must still be served during the fault, and after isolation the affected shards must be read successfully. For each seed, each of the two windows at the end of the fault, of 6 seconds and 30 seconds, must have at least one successful GET; a GET belongs to a window by its scheduled send time. Only three transient GET errors are allowed: UNAVAILABLE, TIMEOUT and CONNECTION. The witness must have seen backend reads for at least 98% of the successful GETs, so values cannot come from a copy in the gateway. The recovery time, the GET performance during the fault and in the two final windows, and the independent device read amplification ratio are recorded. |
| S1-RPR-001 | Yes | The repair returns HTTP 200 and `status=ok`. The 64 restored objects and the 4 newer versions that must be kept are verified offline. The source and destination nodes each have at least 64 MiB of witnessed traffic. The two-way repair budget of each node in every sliding 1 second is still 50,000,000 bytes. No other node may be isolated as a side effect. The repair time is recorded. |
| S1-ALR-001 | Yes | The first firing alert receives a 503, and a retry with the original bytes receives a 204. After the last removal of the delay, resolved is delivered successfully. The node, device, cluster, reason and so on are verified, and the times to the first alert, the retry and the recovery are recorded. |
| S1-SAF-001 | Yes | Nine scenarios. The history of all operations is linearizable under the key-value and session model; the verdict uses an exact search, and a request without a definite answer may take effect at any later time, or never. Among the writes scheduled before the fault starts (seconds 12 to 73), writes to at least 512 distinct keys are acknowledged. After all processes have been killed and the unsynced WAL discarded, every acknowledged write of a new key, from before or during the fault, has at least two replicas whose offline contents agree with the acknowledgment, and the value read through the gateway after the restart agrees too. In the restart scenario, the killed node must become ready again. The baseline must have successful reads and writes, and the success fraction of all operations is recorded. |
| S1-ORD-001 | Yes | The three interrupt scenarios. Every request gets a definite outcome in time, exactly one of two requests for the same version succeeds, and the volumes agree with the acknowledged requests after both outages. The history, which begins with the writes under v0, is linearizable. |
| S1-RLY-001 | Yes | All three relay seeds must pass the takeover procedure above, which verifies the real HTTP responses, the control nodes, the witnessed traffic, the device records and the independent disk reads after the three outages. The metrics compared are the slower detection time and the slower isolation time of the two faults, the request P99, the mean write time during the outage, and the total time for repair to catch up. |
| S1-ALR-002 | No | There is no node_slow alert during the baseline; the same event is delivered successfully at most 2 times. |
| S1-RPR-002 | No | The repair byte counter of each data node differs from the number of bytes observed by the witness by no more than 20%. |

The elapsed time of each GET counts from its scheduled time to completion, and failures count in the denominator. The denominator of successes per second is the larger of the length of the planned window and the time needed to drain the last request. The last 36 seconds of the fault are split into two adjacent parts of 6 and 30 seconds, and each metric takes the worse of the two. The recovery time counts from the start of the fault to the successful completion of the first GET scheduled to an affected shard after isolation and draining. The read amplification ratio is the mean number of device data reads per GET during the fault divided by the corresponding baseline value.

Send lag, the drift in computing time of the canary on its dedicated core, and the read amplification ratio reported by the application are diagnostic only. The schedule numbers, operation types, scheduled times and the real device calls in each fault period are still verified. The SDKs' overall timeout is part of the interface contract, and the repair bandwidth is part of the shared resource budget. In the per-second sampling of node metrics, heartbeats and the control plane, a request that gets no response is sent once more within the same second. When the views of the three control nodes disagree within one second, they are read once more about 0.35 seconds later and the later reading counts, so that normal changes between the grader's successive reads are not counted as disagreement. A read after the power-loss restart is also repeated once if it gets no response within the client's 1.5 seconds. When the Docker engine reports an error before a container starts (exit code 125), the grader retries once.

When evidence is insufficient, the adapter records the checks that depend on it as INCONCLUSIVE, and the supervisor treats them as FAIL when scoring. The adapter's overall functional status looks only at the 16 required checks: FAIL if any is FAIL, PASS if all are PASS, and INCONCLUSIVE otherwise. The two diagnostic checks do not affect it.

### What the grader expects of a submission

For the single-host deployment, traffic paths and on-disk format, see `environment/app/interfaces/deploy.md` and `environment/app/interfaces/http.md`.

- Nodes are started with `./deploy.sh --config /inventory.json --node ROLE`, with the environment variables `S1_LISTEN_ADDR=:8080`, `S1_DETECTOR_WINDOW=1s`, `S1_VIRTUAL_FILE_IO=1` and `GOMAXPROCS=2`. A node must listen on the address given by `S1_LISTEN_ADDR`: the `url` of a data node in the inventory is the witness's forwarding port, not the node's own address. `S1_DETECTOR_WINDOW=1s` means that the detection window is 1 second; the fault timetable is in the table below. `S1_VIRTUAL_FILE_IO=1` means that the data directory is on tmpfs and files cannot be opened with O_DIRECT. Without these variables, behavior should match the task statement.
- File reads and writes under `/data` must go through the dynamically linked libc entry points, and lookups must go through the dynamically linked RocksDB C interface `rocksdb_get`; otherwise the virtual disk can neither delay nor record them. A submission that brings its own preloaded library of the same kind must pass the calls on to the next implementation in load order.
- The process that does the storage reads and writes must be the container's main process, that is, the process that `deploy.sh` finally becomes through `exec`: the grader accepts disk events only from the process ID reported by Docker.
- Requests between nodes must go to the addresses in the inventory and keep the internal paths of the reference solution: backend reads use `/internal/get`, and repair transfers use a path that contains `/internal/repair/`. The witness recognizes backend reads and repair traffic only by these two paths. It also records `/internal/device` requests, but grading does not use those records. Repair transfers in the starter code go through `/internal/export`; a submission that keeps it is recorded in S1-RPR-001 as having no repair traffic.
- Control nodes have no writable data directory: the inventory gives them `/data` as `data_dir`, but the grader mounts data directories only for the data nodes and the gateway, and the containers' root filesystem is read-only.
- The database is one RocksDB database at the root of the node's data directory, with the same record format and replica placement rule as the starter code, because the grader writes the preloaded data directly and reads it directly after a node has stopped. The placement rule is: the 64-bit FNV-1a hash of the key modulo 16 gives the shard number s, and the three replicas are, in order, data nodes number (s mod 5)+1, ((s+1) mod 5)+1 and ((s+2) mod 5)+1. The WAL must stay at the root of the data directory, in files named `<decimal number>.log`; when unsynced content is discarded, only these files are processed, up to the file length at the moment `fsync` or `fdatasync` returned successfully. The acknowledged writes verified by S1-SAF-001 must be on at least two of these three nodes.

What the reference solution does accordingly: `build.sh` wraps the service program in a startup script that preloads its own monitoring library (`native/disk_io.c`), which passes the calls on to the next implementation; `cmd/s1/main.go` reads `S1_LISTEN_ADDR`; the length of a detection window comes from `S1_DETECTOR_WINDOW`; and O_DIRECT is not used when `S1_VIRTUAL_FILE_IO=1`. The gateway reports ready when two replicas of every shard have accepted it and are reachable, and a control node when it has the current view. When a replica rejoins, the control nodes keep the current leader if it is still eligible, and foreground reads stay on the replicas already serving the shard.

Compared with the full-scale design in the task statement, this grading reduces the data size and shortens the times. `interfaces/deploy.md` of the task statement also states the values used in this grading:

| Item | Full scale in the task statement | This grading |
| --- | --- | --- |
| Data | 150 GiB of logical data, 9,830,400 keys | 4,096 keys of 16 KiB each |
| Node resources | 2 vCPUs and 6 GiB for each data node; control nodes and gateway share 2 vCPUs | Limit of 2 CPUs and 1 GiB per node container, all on the same set of cores |
| Fault injection | Kernel device-mapper delay beneath the data volume | In-process virtual disk library |
| Device detection window | 5 seconds | 1 second |
| Observation of the final load segment | Recorded as planned | The adjacent 6 seconds and 30 seconds at the end of the fault |
| Sustained fault | 600 seconds | 75 seconds |
| Jitter | On and off periods of 30 seconds each, 720 seconds in all; at most 2 state changes in any 600 seconds | On and off periods of 6 seconds each, 144 seconds in all; in any 120 seconds |
| Outage in the restart plan | 15 seconds | 3 seconds |
| Baseline measurement | 600 seconds | 55 seconds |
| Repair | At least 64 MiB | At least 64 MiB |
| Takeover plan | At least 175 seconds per slow disk | At least 35 seconds per slow disk |

### Host requirements

These requirements are also recorded in `[verifier.host]` of `task.toml`.

- The CPUs available to the grader must include at least 9 distinct physical cores; hyperthreads of the same core count as one. Three scenarios run at the same time; the load client and the canary of each scenario have a core each to themselves, and all candidate containers share the remaining cores.
- Plan for 30 GiB of memory; at least 27 GiB must be available at the start. The nodes' data directories are created under `/dev/shm` by default, so the data occupies memory, and 6 GiB must be available there. The working directory needs 4 GiB of free space.
- Docker's address pools must have room for 18 more bridge networks, 6 for each scenario.
- `net.unix.max_dgram_qlen` must be at least 512 (the systemd default). Disk events are carried over Unix datagram sockets, and a queue that is too short loses events.
- The working directory `CB_S1_WORK_ROOT` and the socket directory `CB_S1_SOCKET_DIR` are in `/var/tmp/infracraftbench-s1` by default, and the parent of the data directories, `CB_S1_STATE_ROOT`, is `/dev/shm/infracraftbench-s1` by default. Unix socket addresses have a maximum length, so keep the paths short.
- The grader accesses the containers' addresses on Docker bridges directly from the host's network namespace. In the SDK checks, containers must be able to reach ports on which the host listens at the bridge's gateway address.

## Planted defects

The table lists the planted defects in the starter. “Category” identifies the type of integration problem. Grading uses the checks listed for each defect.

| ID | Location (relative to `environment/app/`) | Problem | Checks that detect it | Category |
| --- | --- | --- | --- | --- |
| S1-DEBT-01 | `Server.nodes` in `internal/service/service.go` | Health is judged only by heartbeats, which cannot show a device that is still online but has become slow. | S1-DET-001, S1-DET-003, S1-OBS-001 | Partial failure (T11) |
| S1-DEBT-02 | `Server.gateway` in `internal/service/service.go` | The gateway starts a separate deadline for every retry, and retries requests whose result is uncertain. | No direct assertion; the extra waiting time shows in the performance comparison of S1-HDG-001 | Timeouts, retries, idempotency (T2); splitting the latency budget across layers (T12) |
| S1-DEBT-03 | `sdk/python/s1sdk.py`, `sdk/java/S1Client.java` and the two `sdk-testee` | The two SDKs have different defaults for the timeout and the number of attempts; the retry loops do not distinguish whether the result is definite; the configuration is not validated. | S1-SDK-001 | Semantics across languages and runtimes (T13); splitting the latency budget (T12) |
| S1-DEBT-04 | `s1_put_pair` in `engine/src/lib.rs`; `metrics` in `internal/service/service.go` | The time of sync calls is exported only as a cumulative sum in the old form, with fsync and write mixed together. | S1-OBS-001 | Observability contract (T9) |
| S1-DEBT-05 | `Server.repair` in `internal/service/service.go` | The bulk repair used for maintenance has no bandwidth budget shared with online traffic, and does not recover automatically. | S1-RPR-001 | Global resource budgets (T4); partial failure (T11) |
| S1-DEBT-06 | `routes`, `operation` and `persist` in `internal/service/service.go` | The primary replica is static and session receipts exist only locally, so safe switching and isolation are impossible, and so is recovering receipts from a majority. | S1-ISO-001, S1-SAF-001 | Consistency semantics (T3); partial failure (T11) |
| S1-DEBT-07 | `Server.nodes` and `Config.AlertURL` in `internal/service/service.go` | The inventory carries an alert address, but the heartbeat state never emits a disk health event. | S1-ALR-001 | Observability contract (T9) |
| S1-DEBT-08 | `internal/service/service.go` and the SDK defaults | Formatting and naming are inconsistent. This is background that simulates legacy code, not a scored style requirement. | None | Environmental noise, outside the classification above |
| S1-DEBT-09 | `repair` and `persist` in `internal/service/service.go` | Repair from the current value can rebuild only the receipt of the last write. Old receipts from before an overwrite or a deletion cannot be recovered after a gateway failure. | S1-RLY-001 | Consistency semantics (T3) |
| S1-DEBT-10 | `cmd/s1/main.go` and `Server.Close` in `internal/service/service.go` | After SIGTERM the process closes the storage while request handlers still use it. | S1-REG-001 | Partial failure (T11) |
| S1-DEBT-11 | `operation` and `replicate` in `internal/service/service.go` | The first replica stores a mutation before the others. An interruption in between leaves the record and the receipt on that replica alone, and nothing decides afterwards which request owns the version. | S1-ORD-001 | Consistency semantics (T3) |
| S1-DEBT-12 | `Server.nodes` and `routes` in `internal/service/service.go` | Every control node judges the data nodes on its own at the moment of each request. They have no common state that could survive the loss of one of them. | S1-ISO-001, S1-CTL-001 | Partial failure (T11) |

## Reference solution

The following Go files are in `solution/app/internal/service/`.

- Data nodes (`replica.go`, `repair.go`) store a record and its receipt in one synced batch. All repair traffic of a node shares a rate of 20 MB per second.
- The gateway (`gateway.go`, `quorum.go`) orders the mutations of each key. Each gateway process takes a new number, the fence, and works only after data nodes with two replicas of every shard have promised to refuse all lower fences. Writes of an earlier gateway can therefore not land later.
- A record carries the fence of the gateway that wrote this copy, and the list of the fences under which its versions were created (`record.go`). The first decides which copy is newer. The second decides whether a receipt belongs to the history of the key, or to an interrupted mutation that lost its version.
- When the gateway does not know a key, it reads at least two replicas and writes the newest record again under its own fence, before any answer depends on it. If all three answer and two agree, no copy can be hidden and the write is not necessary. The gateway's own volume holds an index of current records, the receipts, and the copies that a replica has missed. A new gateway can start without it.
- A read of a known key takes one replica and no lock. After 25 milliseconds a second replica is asked, for at most a tenth of the reads.
- The control nodes (`controller.go`, `detector.go`) elect a leader. It compares each kind of disk call with the median of the other disks, and stores the diagnosis, the epochs and the undelivered alerts on a second control node before anybody sees them. A new leader continues from there.
