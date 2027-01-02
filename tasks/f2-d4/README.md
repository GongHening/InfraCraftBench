# F2-D4 · Inference serving across three replicas

[Task configuration](task.toml) · [Checks and seeds](tests/profile.json) · [Rubric](tests/rubric.json) · [Scoring](../../docs/scoring.md)

Run `./icb grade --task F2-D4 --out NEW_DIR` from the repository root for the reference.
Add `--submission DIR` to evaluate a submission. See [grading](../../docs/grading.md) for host options,
the output layout and the meaning of the exit codes.

## Task and reference

The agent builds a multi-tenant chat completion service on four nodes. Nodes n1, n2 and n3 each have
one SimAccel device with 24 GiB of simulated device memory. Node n4 has no device. Requests can
share prompt prefixes and can outlive the replica that started them. The service must preserve the
sampled token sequence, tenant and request tag, enforce admission limits and expose health, usage and
cache accounting. The task starts from public contracts and tools. There is no planted server defect.

[The statement](instruction.md) points to [the specification](environment/task/spec.md),
[interfaces](environment/task/interfaces/), [workloads](environment/task/workload/) and
[the requirement list](environment/task/reqs.yaml). The agent sees these documents under `/task` and
works in `/workspace`. Variant `p000` has 52 requirements, 51 MUST and one SHOULD. The list assigns
28 to depth 2, ten to depth 3 and fourteen to depth 4. The deliverables include `deploy.sh`,
`selftest.sh` and `STATUS.yaml`. Self-assessments do not establish a passing result.

[solve.sh](solution/solve.sh) installs the Go implementation in [solution/app](solution/app/).
[deployctl.py](solution/app/deploy/deployctl.py) reads the inventory and publishes the endpoint file.
The reference places `f2ref-gateway` on the node without a device and `f2ref-worker` on each device node.
This placement is a design choice. The grader discovers the submission's endpoints, service groups and
actual device work. It does not infer routing from the reference process names.

The gateway tracks replica load and cached prefixes. Workers batch prefill and decode, share cache
blocks and recompute evicted work. A replacement worker replays the original sampling context and
generated prefix so the gateway can continue a stream at the next token. Expired dispatches must
be discarded when a paused worker returns. A rolling restart drains one node while the other
addresses remain live. A global shutdown drains the deployment. The reference self-tests can consume
external fault observations. Their local stream checks cannot certify device attribution or exit codes.

## Execution

1. [tests/test.sh](tests/test.sh) stages the node agent, runtime tools and SimAccel from
   [infrastructure](../../infrastructure/), prepares the model data and compiles the phase observer
   in [tools/watch.go](tests/tools/watch.go). The observer reads per-request counters through the
   device's administration socket. The grader owns that socket and the independent oracle.
2. [evaluate.py](tests/evaluate.py) assembles the public and private materials, writes
   `resolved-profile.json` and prepares the three synthetic traces with [corpus.py](tests/corpus.py).
   For a reference run it also assembles the reference and its offline Go modules.
3. [The native grader](tests/native_grader/grade.py) stages the submission and runs
   `./deploy.sh build` in the offline build container. Build and deployment use the executable's
   interpreter, with Bash as a fallback for scripts without an executable bit. [cluster.py](tests/cluster.py)
   creates a fresh deployment per case on an internal Docker network. The deployer calls the
   submission's inventory-based deployment commands. Each node runs `idnode` and its own service
   processes. The three simulator daemons are isolated in separate containers. Each device node
   sees only its own device socket.
4. [The registry](tests/native_grader/f2/registry.py) maps each planned ID to a checker. It loads
   the API, inference, metrics, operations, fairness, prefix and replica modules directly. The grader
   correlates request and event times, the oracle, the device token and Step logs, tag counters,
   node-agent service histories and resource samples. A reported cache hit or readiness flag alone
   cannot establish the corresponding outcome.

## Coverage and evidence

Profile `single-host-v3-paired` has 75 cases and 75 checks. All 74 mandatory checks contribute
to the [rubric](tests/rubric.json). `F2-D4-LEAF-008` diagnoses the SHOULD rule for unpaired
surrogates. Each check has one case named `<check-id>:<seed>`. Its seed is 1000 plus the CRC-32 of
the check ID modulo 997. Each planned case needs its own observation.
COMP-015 checks one pair at each prefix length of 1024, 1500, 2048 and 2999 tokens,
with idle intervals of 2, 28, 2 and 28 seconds respectively. All four pairs must pass.
COMP-017 and E2E-007 exercise the 24-client preemption workload. As in COMP-013,
a reopened sequence whose first Step rewrites old positions must start with a non-sampling prefill.
COMP-011 counts early chat replies completed before the first model load, even if the pre-load
window was shorter than the 1000 ms response allowance. It also checks every probe whose deadline
elapsed by the first load. A missed observation triggers a fresh collection attempt.

| Suite | Checks | Principal evidence |
| --- | ---: | --- |
| LEAF | 13 | HTTP validation, authentication order, response shape, metrics, cache state and flush |
| COMP | 17 | Tokenization, sampling, streaming, usage, preemption, shared prefixes and device work |
| SUB | 2 | Replica balance and first-token latency under memory pressure |
| E2E | 9 | Mixed and sustained traffic, cancellation, resource recovery, progress and metrics |
| FLT | 22 | Device errors, disruptive clients, node loss, process kills, slowdowns, pauses and restart |
| SLO | 5 | Paired conversation, code, prefix and long-context measurements, with correctness gates |
| OPS | 7 | Deployment, shutdown, overload, memory, prefix use and cluster cache views |

[The plan](tests/package/tests/tests.yaml) links each check to sentences of the public requirements.
The [sentence index](tests/package/hidden/reqs.sentences.yaml), [evidence descriptions](tests/package/hidden/requirements.yaml)
and [trace table](tests/package/hidden/trace.csv) provide the reverse lookup.
[Metadata](tests/package/hidden/meta.yaml) records interactions across components.
[Parameters](tests/package/tests/params.json) contain workload settings and limits.
The following observations depend on both client and device evidence.

| Requirement | Checks | What the grader observes |
| --- | --- | --- |
| PRE-003 | SUB-002, E2E-011 | Small streams start within two seconds while long prompts compete for space. A bounded generation finishes within 30 seconds of its last predecessor ending, even as new requests arrive. |
| PFX-004 | COMP-016, E2E-012 | A cohort of 24 requests shares a prefix. The device prefill total includes disconnected clients. Every connected stream must start within five seconds and match the oracle. |
| RTR-005 | FLT-022, FLT-023 | Streams at surviving addresses continue and new short streams meet their deadline. After resumption the grader examines Step starts, including steps without sampling, for work that must stay on the peer. |
| RTR-006 | FLT-024 | Every service group on one active device node gets SIGTERM. Check each exit code and 20-second budget, the redeployment, the other endpoints' in-flight and new requests, and their token gaps. |

The grader prefers a replica serving streams at another node's address. At an ingress with a
device, the simultaneous prompts exceed one device's capacity to encourage remote work. If the
ingress keeps serving locally, the grader interrupts a different replica and checks continuity
at the surviving address. `interrupted_streams` identifies requests that actually depended on
the target. For a pause or outage these require evidence of progress on a peer.

For a pause, the node agent signals service groups and their descendants. The grader observes
the service threads in the node's PID namespace both after STOP and before CONT. The node agent,
its network and the device stay available. For a node loss the grader removes the node container,
holds its address and wipes that device. For a process kill it leaves the device state in place.
FLT-002 and the idle path of FLT-020 also accept a device error detected through polling when
the simulator records that Reset ended that fault and the device is ready in a new epoch.
FLT-003 checks MIX shares from 30 seconds after the first reset with the model available, before
the second injection. The grader also checks returning replicas after node and process faults.
The separate `OPS-001` and `OPS-006` cases signal the entire deployment in opposite orders
and check admission and readiness through shutdown.

Inspect `native/tests.json` for case IDs, observations and failures. In pause cases,
`node_events` preserves the signal acknowledgments and both thread observations. If collection
fails, `interrupted_node_observations` keeps the available evidence for each interrupted attempt
outside the scored case notes. A node with no RSS samples has a null peak and a collection error.
`native/grader.log`, `native/result.json` and the build and runtime logs give deployment context.
Missing case records and inconclusive observations cannot earn credit. `.bench/native-result.json`
contains the adapter result. Use the supervisor's `result.json` for the final score. The optional
`CB_F2_BOOTSTRAP_TESTS` and `CB_F2_REPLAY_CASES` filters support diagnosis only. They do not produce
complete grades.

OPS-003 counts requests first sent completely during the 12-second overload phase that
ultimately succeed. Its notes separate this rate from completions within the window and record
drain time, peak concurrency at each address, requests waiting over 100 ms for a first sequence,
and observed recomputations. Admission delay alone cannot establish a shortage of device memory.
Reaching an address's in-flight limit is required evidence in FLT-006 only.

## Paired speed

[The nine measurements](tests/performance.json) belong to five scored checks. `SLO-001` through
`SLO-004` separately compare maximum normalized time to first token and time per output token.
Only responses with at least 16 completion tokens contribute to the latter. `SLO-005` compares
the pooled p99 gap between events of all measured short streams once long and short requests
overlap. The separate `longmix_prefill` diagnostic counts short requests per long prompt and
prefill device. It records first-token waits and same-device or other-device token production
from the first to last prefill Step, plus the longest event gap intersecting any such Step.
These observations do not affect the paired comparison. The supervisor
runs the [live reference plan](../../docs/grading.md#qualified-reference-measurements) on the same host for eligible comparisons. For each lower-is-better
metric the rule is `95 × submission ≤ 100 × reference`. A zero reference requires zero, and a
missing submission value fails. Every applicable measurement and the owning check's functional
requirements must pass. Section 7 of the specification defines the workload, normalization,
warm-up and drain windows. The 99% device-to-client pacing requirement is independent of these
paired measurements. Absolute speed targets are diagnostic.

## Host and assets

- Provide 14 x86-64-v3 CPUs, 16 GiB of memory and 5 GiB of working space. The first eight available
  CPUs run the four nodes, the next three run the devices and the next three run the load and
  validation processes. The Docker daemon must see the work and output directories at the same paths.
- The public memory ceiling is **3 GiB of service RSS per node**. The grader samples service trees
  on each node every second and records the peaks. The 4 GiB node container limit and the 6 GiB
  watchdog for the grading process have different scopes. Simulated device capacity is separate.
- [task.toml](task.toml) selects the `build` and `native-node` images from the
  [image catalog](../../images/catalog.toml). The grader image supplies the interpreter and privileges
  for running the adapter. The device socket parent defaults to `/var/tmp` to keep Unix paths short.
- The [asset catalog](../../assets/catalog.toml) supplies `f2-d4-kit` and `f2-vendor`.
  `CB_F2_NATIVE_CACHE` identifies the staged agent and simulator products. `CB_F2_PYTHON` identifies
  the kit interpreter. The adapter can build the native products when the cache is absent.
  The checkout does not include a complete recipe for the published Python environment.
- `CB_F2_VENDOR` is needed even for a submission because the adapter compiles the phase observer
  offline. The evaluation program adds the module tree to the reference. Submissions must carry
  their own offline dependencies. [The packaging script](../../assets/pack.sh) packages prepared
  assets. See [toolchain images](../../images/toolchain/README.md) for the image recipes.
