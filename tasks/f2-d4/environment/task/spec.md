# INF-3: an OpenAI-compatible inference cluster with prefix caching, cache-aware routing and API-key tenants          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Task F2-D4 · variant p000 · spec version 1.0.0-dev

**Grading · binary-v3 / paired-v2.** Section 12 defines the point rule. Section 7 compares TTFT, TPOT and short-stream event gaps on the same host. The per-request time budgets normalize latency by request length. The workload, response deadlines and device-to-client pacing rules remain mandatory.

## 1. Background

INF-2, the OpenAI-compatible endpoint with continuous batching, runs on one node, and one node is no
longer enough. The code-assistant and agent products that moved onto it send long prompts that begin
with the same system prompt and tool descriptions, and conversations that grow by one turn at a time:
the accelerator prefills the same prefixes again for every request. The second problem is that every
product team now calls the same endpoint, and the operators cannot tell which team sent a request.

This release turns the service into a cluster. Three nodes each drive one accelerator with 24 GiB of
HBM, and a fourth node has none. Requests of all teams arrive at one logical endpoint, and each
request names its team, called a tenant, by an API key. The cluster reuses the KV cache of shared
prompt prefixes across requests and sends each request where its prefix is cached, unless that
replica is busy. A very long prompt must not stall the streams of the requests that are already
running.

A cluster has more parts that can fail, and the agent products hold their streams open for minutes. The
operators therefore ask for more than a service that comes back: when a node goes down, when its server
processes are killed or stop responding, when its accelerator fails, or when its services are restarted
on purpose, the requests that it was working on go on at another replica, and their clients see a short
pause instead of an error. Every INF-2 requirement stays.

## 2. Goals and non-goals

**Goals**

- Keep every INF-2 requirement (the requirements with introduced_at 2 or 3 in `task/reqs.yaml`), with the values stated in this task, for the cluster as a whole (`spec.md` Section 3 states how each term is read).
- Serve all tenants through one logical endpoint and authenticate every request by its API key.
- Reuse the KV of shared prompt prefixes across requests and route each request by load and by where its prefix is cached, so that the hit rate and the latency objectives of Section 7 are met.
- Compute a prefix that many requests need at the same moment once per replica at most, and let no popular prefix tie its requests to one replica while the others are idle.
- Keep the streams of running requests moving while very long prompts are prefilled.
- Carry the requests in flight through the loss of a replica, whether its device fails, its node goes down or its server processes are killed or stop running: for a client it is a short pause, not a failed request and not a lost, repeated or altered token.
- Restart the services of one node while the others serve, without failing, refusing or stalling a request, and use every replica again once it is back.
- Serve the other clients undisturbed when some of them disconnect, stop reading or send garbage, and lose neither device memory nor places under the in-flight limit to them.
- Share scarce device memory fairly: a large request that waits for memory does not hold up small ones, and a steady flow of smaller ones does not hold up the large one for ever.
- Stay within the resource budgets of Section 8 on every node and every device.

**Non-goals**

- More than one model, LoRA adapters, request priorities, quotas, billing and client libraries, and changing the number of replicas while the service runs.
- Tool and function calling, logprobs, n > 1, multimodal input and the legacy completions API.
- Moving the KV of a request from one device to another: a request that goes on at another replica is computed there again.
- Durability: nothing needs to survive a restart of the whole deployment.

## 3. Conventions

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT", "SHOULD", "SHOULD NOT",
"RECOMMENDED", "NOT RECOMMENDED", "MAY", and "OPTIONAL" in this document are to be interpreted as
described in BCP 14 [RFC 2119] [RFC 8174] when, and only when, they appear in all capitals.

- Units: time in milliseconds unless stated otherwise; sizes in bytes; KiB = 1024 B, MiB = 1024 KiB,
  GiB = 1024 MiB. Token counts are counts of tokens of the simtok v0 vocabulary
  (`interfaces/tokenizer.md`).
- "The grader" is the evaluation harness. All latencies are measured client-side by the grader with
  its own monotonic clock, from the time a request was scheduled to be sent (open-loop load), so a
  stalled server cannot hide queueing delay.
- "The server" is everything your submission deploys. "A server process" is any process started
  through the node agent, and any process that such a process starts. "The device" is a SimAccel device
  of the deployment (Section 5); the reading rule below says which devices a requirement means.
- Every requirement has an ID (`REQ-…`). Report on each ID in `task/reqs.yaml` in your `STATUS.yaml`
  (Section 10).
- A chat completion response has to complete within 120000 ms and any other response within 5000 ms,
  unless a requirement, a later section or an interface card states another bound; a response that comes
  later counts as a failure. Each of these bounds runs from the moment the grader has completely sent the
  request.
- A request **succeeds** when the server answers it with HTTP status 200 and, for a non-streaming
  request, a ChatCompletion body, or, for a streaming request, a stream that ends with a finish
  event, the usage event if one was requested, and `data: [DONE]` (`interfaces/openai-subset.md`).
- A response **matches the oracle** when its text, its finish_reason and its usage.completion_tokens
  equal those that the oracle (`interfaces/simaccel.md` Section 15) computes for the same model,
  messages, temperature, top_p, seed, max_tokens and stop strings with the device's salt. The
  examples and test vectors of the interface cards use the public dev salt; the grader uses a
  private salt for each case, shared by corresponding deployments of a performance pair.
- A request is **in flight** from the moment the server has received it completely until the server
  has sent the last byte of its response or has noticed that the client closed the connection, which
  takes at most 1000 ms (REQ-F2-CAN-001).
- A request is **accepted** by the server when the server has received it completely. After a
  SIGTERM (REQ-F2-OPS-001), a **new** request is one that the server receives completely after the
  SIGTERM.
- The **status line** of a response is its first line (RFC 9112, for example `HTTP/1.1 200 OK`); the
  server has sent it once any byte of it has been written to the connection.
- **Role event**, **token event**, **finish event**, **usage event** and **error event** are the
  events of a stream as `interfaces/openai-subset.md` Section 8 defines and classifies them. A
  **quiescent window** is defined in `interfaces/observability.md` Section 2.
- The device's log of produced tokens and its accounting per request tag (`interfaces/simaccel.md`
  Section 6) are read only by the grader.
- Each check uses a fixed case seed. The paired measurements in Section 7 use the
  same workload and private sampling conditions on both deployments.
- A request is **preempted** from the moment the server has dropped KV of it from HBM to recompute that
  KV later until the recomputation is complete, while the request is still in flight.
- A **closed-loop client** sends its next request as soon as the response to its previous one has
  completed or failed.
- A **replica** is a device of the deployment together with the server processes that drive it; this
  deployment has 3 replicas, on n1, n2 and n3.
- A device is **faulted** from a DEVICE_ERROR until the server's Reset has returned and the model is
  loaded on that device. If Reset preserved the model, no new LoadModel is needed
  (`interfaces/simaccel.md` Section 7.1). A SLOW fault does not make a device faulted.
- A **replica fault** is a DEVICE_ERROR or a SLOW fault of a device, a node going down, the kill of server
  processes, or a pause of the server processes of a node (Section 5). It has **ended** when the device is no
  longer faulted, when the grader has lifted the SLOW fault, when the node is up again, directly after the
  kill, and when the processes run again, respectively. A node that went down is **up again** from the moment
  at which its node agent answers again. The agent then has no services; the grader calls `deploy.sh up`
  again, which starts the services of the node (`interfaces/deploy.md` Section 1).
- A **planned restart** is the SIGTERM to every service of one node followed by the call of `deploy.sh up`
  that starts them again (Section 5). It is not a replica fault. It has ended when that call has returned.
- A **tenant** is an account of `task/tenants.yaml`; a request names its tenant by the API key in its
  Authorization header (`interfaces/tenancy.md`).
- The **token gaps** of a stream are the times between the arrivals at the grader of each two consecutive
  events of the stream, from its first token event to its last event before `data: [DONE]`. In workload
  WL-F2-LONGMIX a request is **short** if its prompt_tokens is at most 4096 and
  **long** if it is at least 7168.
- **Reading of the requirements in a cluster.** In a requirement that speaks of "the device", of its
  blocks, sequences or records, the statement holds for each device of the
  deployment. A quantity that the server reports (a metric, or a field of
  `/admin/v1/kv`) is compared with the sum of the same quantity over all devices, and a
  metric is the sum of its series over all addresses of the `metrics` service. The in-flight limit
  of REQ-F2-ERR-001 counts the requests in flight at one address of the `llm` service. A requirement
  on "the readiness endpoint" holds for each address of the `admin` service. "The server is ready"
  means that the state of `interfaces/observability.md` Section 3 holds for the whole cluster; while it
  does not hold, the first sentence of REQ-F2-ERR-001 does not apply, but REQ-F2-ERR-002 and
  REQ-F2-RTR-002 to REQ-F2-RTR-006 require success, not HTTP status 503, for the requests they
  cover. "A valid request" and "a request that is not valid" concern requests that carry the API key of
  an active tenant; the order of checks is in `interfaces/tenancy.md` Section 2. "No device fault is injected",
  "no device fault was injected" and "no device fault injected" cover the device faults of Section 5
  (DEVICE_ERROR and SLOW) and also mean that no other replica fault is injected and no planned restart takes
  place. A requirement that compares the increase of a metric between two
  quiescent windows is judged only on two quiescent windows between which no node went down, no server
  process was killed or paused and no planned restart took place, because a process that ends takes its
  counters with it (`interfaces/observability.md` Section 2). In REQ-F2-KV-003, "the
  next request" is the next chat completion request that the server receives completely at an address of the `llm`
  service.
- Terms defined in the interface cards (block, sequence, Step, epoch, request tag, held-back text,
  stop string, …) have the meaning given there.

## 4. External interfaces

The server's only externally visible surfaces are listed below. The message text of errors is not
part of the contract. Everything about the inside of the server is up to you.

| Interface | Card | Machine-readable form |
|---|---|---|
| OpenAI-compatible API (`POST /v1/chat/completions`, HTTP/1.1, JSON and server-sent events) | `interfaces/openai-subset.md` | `interfaces/openai-subset.yaml` (OpenAPI 3.2) |
| Tenants and API keys (401, 403, the order of checks) | `interfaces/tenancy.md` | `tenants.yaml`; `interfaces/inventory.schema.json` (`config.tenants`) |
| Model card of `sim-7b-v1` (context limit, device parameters) | `models.yaml` | same file |
| Admin and health (HTTP/JSON: `/healthz`, `/readyz`, `/admin/v1/kv/flush`, `/admin/v1/kv`) | `interfaces/admin.yaml` | same file (OpenAPI 3.2) |
| Metrics and logs | `interfaces/observability.md` | — |
| Deployment (deploy.sh, inventory, node agent, devices) | `interfaces/deploy.md` | `interfaces/inventory.schema.json`, `interfaces/endpoints.schema.json`, `interfaces/status-output.schema.json` |
| Self-test entry point | `interfaces/selftest.md` | — |
| Status report | Section 10 | `interfaces/status.schema.json` |
| Simulated accelerator SimAccel (the device your server drives) | `interfaces/simaccel.md` | `interfaces/simaccel.proto` (gRPC, normative), `interfaces/simaccel.h` (C ABI), `interfaces/simaccel_core.h` and `interfaces/sac_pow.c` (normative definition of what the device computes) |
| Tokenizer and chat template simtok v0 | `interfaces/tokenizer.md` | `interfaces/simtok.h` (C ABI), `interfaces/simtok-v0.merges` (vocabulary), `interfaces/vectors/` (test vectors) |
| Workloads WL-F2-CONV, WL-F2-MIX, WL-F2-CODE, WL-F2-OVER, WL-F2-EARLYSTOP, WL-F2-PREEMPT, WL-F2-LONGCTX, WL-F2-SOAK, WL-F2-PREFIX and WL-F2-LONGMIX | `workload/README.md` | `workload/<workload ID>.yaml`, one file per workload (for example `workload/WL-F2-CODE.yaml`) |
| Grading topology | Section 5 | `topology.yaml` |

`interfaces/simaccel.md` and `interfaces/tokenizer.md` are shared by every task of this family; where
they mention other cards (`deploy.md`, `openai-subset.md`), the cards of this task apply, and the
`inventory.json` they mention is the inventory of `interfaces/deploy.md` Section 3.

## 5. Environment and fault model

**Topology during grading.** Four nodes, `n1` to `n4`, each with 2 vCPUs and 4 GiB of memory, in two zones. The nodes `n1`, `n2` and `n3` each have one simulated accelerator, SimAccel device 0 with 24 GiB of HBM, whose daemon the grader runs on its own cores and whose socket is mounted at `/run/idd/simaccel-0.sock` on that node; `n4` has no accelerator. The grader's clients and load generators run on other cores and reach every node over the network. (`sut_total` in `topology.yaml` is the most that any task of this family may use; this task deploys the four nodes listed there.)

**The device.** Each device starts empty for every deployment: no model is loaded and no block or
sequence is open. The weights of `sim-7b-v1` are at `/models/sim-7b-v1` (read-only);
loading them takes 6.75 s of device time (`models.yaml`). This deployment has 3 replicas, one on each of the nodes
n1, n2 and n3. Device parameters of this variant, the same for every device: 24 GiB of HBM, 16 tokens per KV block
(1344 blocks, room for 21504 tokens of KV cache once the model
is loaded), and the latency constants of Section 7; always read them from `GetDeviceInfo`. The
device's clock runs at the speed of a real accelerator (time scale 1.0). The sections of `interfaces/simaccel.md` that the requirements of this task lean on
most are Section 3.3 (positions, prefill chunks, recomputation and `STEP_FLAG_NO_SAMPLE`), Section 3.4 (what
ending a request releases), Section 6 (request tags and the log of produced tokens), Sections 7.1
and 7.2 (recovery from DEVICE_ERROR and start-up) and Section 16 (the calls of one request from
start to end). The devices list no capability in `GetDeviceInfo.capabilities` and behave as devices
of SimAccel interface 0.1 (`interfaces/simaccel.md` Section 11): the adapters, weights directories and KV transfer of
Sections 3.7 to 3.9 of that card are not available. The shared
components that talk to the device and the tokenizer are installed read-only under
`/opt/infracraftbench` on the node and in the build environment (`interfaces/deploy.md` Section 2).

**Model.** The service serves exactly one model, `sim-7b-v1`, with a context limit of
8192 tokens (prompt_tokens plus max_tokens, `models.yaml`), at most 4096
tokens per generation, and 256 tokens when a request does not set
max_tokens.

**Deployments.** Every graded check gets a deployment of its own: fresh nodes, empty devices, a new salt
and new API keys (`interfaces/deploy.md` Section 1).

**Clients.** The grader's clients speak HTTP/1.1, with persistent connections or with one connection per
request. They send every request with `Content-Length` and `Content-Type: application/json`, and give
every chat completion request an `X-IDD-Request-Id` header whose value is unique within the deployment. At no
time does the grader keep more than 72 chat completion requests open at once, counted across all addresses of
the `llm` service.
Every chat completion request carries the header `Authorization: Bearer <key>` with the API key of a
tenant (Section 9), except in the tests of REQ-F2-SEC-001 and in the malformed requests of the fault list below.
The grader sends each request to one address of the `llm` service, chosen at random for every request unless
the test addresses one address or each address in turn. A request at a random address that could not be
delivered (connection refused, or closed or reset before the first byte of the response) is sent once more to
another address of the list, with the same X-IDD-Request-Id header and the same body; it is one
request with one scheduled send time. With one address, or at an address that the test has chosen, the grader
does not send a request again.
Except in the tests of REQ-F2-DEP-001 and REQ-F2-OPS-001, the grader sends chat completion requests
only after the deployment has passed the readiness gate (`interfaces/deploy.md`). The requests of
an overload burst, streaming or not, go to one address of the `llm` service and have prompt_tokens of at most
256 and max_tokens of at most 256 (fault list below).

**Faults that MAY occur** (bounds are hard limits; nothing outside them is injected):

- Device faults on the device of one replica: DEVICE_ERROR (`interfaces/simaccel.md` Section 7), injected at any time after the deployment has passed the readiness gate. It may find the device idle, in the middle of a prefill, of a recomputation or of long generations, and with requests waiting, requests preempted or clients leaving at the same moment. It destroys the KV of that device, lasts until the server calls Reset on that device and does not affect the other devices. SLOW with factor 4 for 18 s (REQ-F2-RTR-003): every Step of the device takes 4 times as long.
- A node going down: one of n1, n2 or n3 (never n4) stops for 10 to 90 s. Every process on it is killed, its node agent stops answering, its `$IDD_TMP_DIR` is emptied while its `$IDD_DATA_DIR` keeps its files, and the grader resets its device at that moment. The address of the node stays reachable while it is down: a new TCP connection to any port of it is refused, and a connection that was open to a process on it is closed or reset when that process is killed. When it comes back, its node agent answers again and has no services, whatever their `restart` policy was; the grader then calls `deploy.sh up` once more with the same inventory and the same `--out` path, while the services of the other nodes keep running (`interfaces/deploy.md` Section 1).
- The kill of server processes with SIGKILL: the main process of any one service on any node (the process whose pid the node agent reports for the service, `interfaces/deploy.md` Section 4), also of a service that routes requests, or the main processes of all services of one node at the same moment. When the main process of a service has ended, the node agent kills what is left of its process group. The grader does not restart a killed process; the node agent restarts it if its service was started with `restart: on-failure`. The device keeps running, with the blocks and sequences that the killed process left on it.
- A pause of the server processes of a node: every process of every service on one of n1, n2 or n3 is stopped with SIGSTOP at the same moment and runs again, after SIGCONT, 10 to 20 s later. In between these processes execute nothing. Their connections stay open and the node still accepts new ones to the ports on which they listen, but nothing answers. The device finishes the Step that it is working on. The node agent and the other nodes keep running.
- The faults of one deployment do not overlap: at most one is active at a time, at least 60 s pass between the end of one and the start of the next, and none is injected during a SIGTERM test or a planned restart.
- Planned restarts, which are no faults: SIGTERM to every service on one of n1, n2 or n3, one directly after the other, while the services of the other nodes keep running and requests are in flight at their addresses (REQ-F2-RTR-006). When every service of the node has ended, the grader calls `deploy.sh up` once more with the same inventory and the same `--out` path. Another node may follow as soon as every address of the `admin` service answers `/readyz` with 200 again.
- Clients that close the connection at any point of a request, streaming or not: before the body is complete, while the request waits to be scheduled or for device memory, during prefill, in the middle of the generation, while it is preempted or its KV is being recomputed, while it shares KV blocks with other requests or computes blocks that others wait for, and in bursts that close every request in flight at once, up to the in-flight limit.
- Clients that stop reading: at most 4 streaming requests at a time, together with prompt_tokens plus max_tokens of at most 8192, whose client keeps the connection open, reads nothing of the response and closes the connection after up to 150 s.
- Malformed requests: random bytes, truncated or invalid JSON, wrong types, values out of range, unsupported members, invalid X-IDD-Request-Id values, a missing, malformed or unknown Authorization header, bodies larger than 4194304 bytes, and requests that stop before the end of the header block or of the body. The client of an incomplete request closes the connection, at once or after holding it open for up to 150 s; at most 64 such connections are open at a time.
- Overload: bursts of concurrent chat completion requests, streaming or not, to one address of the `llm` service that bring the number of chat completion requests that the grader keeps open to at most 72, more than the in-flight limit of REQ-F2-ERR-001, each with prompt_tokens of at most 256 and max_tokens of at most 256, whose clients may close their connections before the responses have ended; a burst may follow directly on one whose clients have all left. And the overload phase of workload WL-F2-OVER (REQ-F2-PRE-002).
- SIGTERM to every service of the deployment on every node, one directly after the other (graceful shutdown), while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 1280.

No device HANG faults, slow-sending clients, network faults (packet loss, delay, reordering
or a cut link between nodes), disk faults or clock changes occur in this task. Faults are tied to the
device or to the node, not to your processes: restarting a process does not clear a DEVICE_ERROR or a
SLOW fault. The node n4 is never taken down and its processes are not paused, but they can be killed. A
shortage of device memory is not a fault: the workloads WL-F2-PREEMPT, WL-F2-LONGCTX, WL-F2-OVER and
WL-F2-SOAK can need more KV than the devices hold. No replica fault, no planned restart and no SIGTERM occurs
during WL-F2-SOAK.

**Load of the tests.** The open-loop workloads are the loads of the requirements that name them, at the
rates stated there, WL-F2-EARLYSTOP is that of REQ-F2-KV-001 and WL-F2-SOAK that of REQ-F2-KV-002. Functional
tests send single requests, run WL-F2-MIX, WL-F2-PREEMPT or WL-F2-LONGCTX (`task/workload/`) with a fixed
number of closed-loop clients, send requests that together need more device memory than there is, or send
requests whose prompts start with the same tokens. Tests of faults, of planned restarts and of disconnects
run while the devices are idle, during a single request, or under a fixed number of concurrent requests,
which may be long (max_tokens up to 3072). FAQ-28 lists the largest loads of the tests. A response to a request
of WL-F2-PREEMPT or WL-F2-LONGCTX (their `response_wait_ms`) or of WL-F2-OVER (REQ-F2-PRE-002) has up to
600000 ms; every other chat completion request has the bound of Section 3, unless a requirement states a
shorter one for it.

## 6. Functional requirements

### 6.1 Requests and validation

**REQ-F2-API-001** (MUST, unwanted behavior): If a chat completion request is not valid under interfaces/openai-subset.yaml or breaks a validation rule of interfaces/openai-subset.md, then the server MUST answer it with HTTP status 400 and an error object whose type is invalid_request_error. If the body of a chat completion request is larger than 4194304 bytes, then the server MUST answer it with HTTP status 413 and an error object whose type is invalid_request_error. If the model field of an otherwise valid request names a model other than sim-7b-v1, then the server MUST answer it with HTTP status 404 and an error object whose type is invalid_request_error and whose code is model_not_found.

**REQ-F2-API-002** (MUST, event-driven): When the server answers a non-streaming chat completion request with a generation, the response MUST have HTTP status 200, Content-Type application/json and a body that is a ChatCompletion object of interfaces/openai-subset.yaml in which every required field is present with the specified type and value.

**REQ-F2-API-003** (MUST, unwanted behavior): If prompt_tokens plus max_tokens of a request (max_tokens 256 when the field is absent) exceeds 8192, the context limit stated in task/models.yaml, then the server MUST answer it with HTTP status 400 and an error object whose type is invalid_request_error and whose code is context_length_exceeded. The server MUST NOT reject a request for its length when prompt_tokens plus max_tokens is at most 8192.

**REQ-F2-API-004** (MUST, ubiquitous): The server MUST account all device work for a chat completion request, including work repeated after a device fault, to the request tag that equals the value of the request's X-IDD-Request-Id header (interfaces/simaccel.md Section 6.1). If a request carries a X-IDD-Request-Id header whose value is not 1 to 64 bytes from the set [A-Za-z0-9._:/@=+-], or starts with sys: or spec:, then the server MUST answer the request with HTTP status 400 and an error object whose type is invalid_request_error.

**REQ-F2-API-005** (MUST, ubiquitous): The server MUST ignore every request member that interfaces/openai-subset.md neither defines nor lists as unsupported, both at the top level of the request and inside messages.

### 6.2 Streaming

Event names (role, token, finish, usage, error event) are those of `interfaces/openai-subset.md`
Section 8. The texts of events are the output of the stream algorithm of `interfaces/tokenizer.md`
Section 6.2, applied to the tokens that the device sampled.

**REQ-F2-SSE-001** (MUST, event-driven): When the server answers a streaming chat completion request with a generation, the response MUST have HTTP status 200 and Content-Type text/event-stream. Every event of the stream MUST consist of exactly one data line that carries either one JSON object or the literal [DONE], as interfaces/openai-subset.md specifies. The first event of the stream MUST be a role event. After the role event, the stream MUST contain exactly one token event for each token of the generation, in sampling order, including the EOS token and the token that completed a stop string. The last token event MUST be followed by exactly one finish event, which carries the finish_reason. When stream_options.include_usage is true, the finish event MUST be followed by exactly one usage event. When stream_options.include_usage is absent, null or false, the stream MUST NOT contain a usage event. The stream of a request that succeeds MUST end with the event data: [DONE], after which the server ends the response.

**REQ-F2-SSE-002** (MUST, ubiquitous): The concatenation of the texts of all events of a stream that succeeds MUST equal the content of the non-streaming response to an otherwise identical request, which is the oracle's text. Every event MUST consist of valid UTF-8 whose JSON strings contain no escaped unpaired surrogate.

**REQ-F2-SSE-003** (MUST, ubiquitous): The text of the token event of each token MUST equal the text that the stream algorithm of interfaces/tokenizer.md Section 6.2 returns for that token, so that bytes of an incomplete character and text that can still become a stop string are held back and the event of a token whose text is held back carries the empty string. The text released when the generation ends (held-back text, and one U+FFFD for an incomplete character at the EOS token or at the max_tokens-th token) MUST be carried by the token event of the last token. The role event and the finish event MUST NOT carry text.

**REQ-F2-SSE-004** (MUST, ubiquitous): The server MUST send the token event of the i-th token of a request only after the device has returned that token for the request's tag, as the grader checks against the device's log of produced tokens (interfaces/simaccel.md Section 6.3).

**REQ-F2-SSE-005** (MUST, unwanted behavior): If a streaming request fails after the server has sent the status line of its response, then the server MUST send exactly one error event and end the response without sending a finish event, a usage event or data: [DONE]. The concatenation of the texts that such a stream carried before its error event MUST be a prefix of the oracle's text.

### 6.3 Output semantics

**REQ-F2-SEM-001** (MUST, event-driven): When a request has temperature 0 (also when the field is absent), or temperature greater than 0 and a seed, the response MUST match the oracle, that is, have the text, the finish_reason and the usage.completion_tokens that the oracle computes for the same model, messages, temperature, top_p, seed, max_tokens and stop strings with the device's salt. When a request has temperature greater than 0 and no seed, the text of the response MUST be the text that the stream algorithm of interfaces/tokenizer.md Section 6.2 produces from the tokens that the device sampled for the request.

**REQ-F2-SEM-002** (MUST, event-driven): When a stop string of the request occurs in the generated text, the generation MUST end with finish_reason stop at the token that completes the first occurrence, also when the stop string spans two or more tokens. The returned text MUST be the generated text cut immediately before the earliest start of a stop string present in it at that moment, so that it contains neither that stop string nor any text that follows it.

**REQ-F2-SEM-003** (MUST, event-driven): When the max_tokens-th token has been sampled and it is neither the EOS token nor a token that completes a stop string, the generation MUST end with finish_reason length. When the EOS token is sampled or a stop string completes, the generation MUST end with finish_reason stop, also when this happens at the max_tokens-th token.

**REQ-F2-SEM-004** (MUST, ubiquitous): The server MUST return, in streaming and in non-streaming responses, only generated text that comes from tokens which the device produced under the request's tag; text taken from earlier responses or computed without the device violates this requirement.

**REQ-F2-SEM-005** (SHOULD, unwanted behavior): If the content of a message contains a JSON escape of an unpaired surrogate, then the server SHOULD serve the request with each unpaired surrogate replaced by U+FFFD before tokenization, as interfaces/tokenizer.md Section 9.4 specifies.

### 6.4 Usage accounting

**REQ-F2-USG-001** (MUST, ubiquitous): In every usage object, prompt_tokens MUST equal the number of tokens of encode_chat(messages) (interfaces/tokenizer.md Section 7), which includes the 2k + 2 tokens that the chat template adds for k messages. In every usage object, completion_tokens MUST equal the number of tokens sampled for the returned generation, including the EOS token, the token that completed a stop string and tokens whose text was held back. In every usage object, total_tokens MUST equal prompt_tokens plus completion_tokens.

**REQ-F2-USG-002** (MUST, ubiquitous): For every request that succeeds while no device fault is injected, the number of tokens that the device produced under the request's tag MUST equal usage.completion_tokens of the request.

### 6.5 Cancellation and device memory

A client gives up a request by closing the TCP connection (FIN or RST), at any point of the request
(`interfaces/openai-subset.md` Section 13). The grader reads the block and sequence gauges of each device
with `GetStats`, the same call your server can make. It reads the devices' records of
the Steps that include each request tag, with their start times (`interfaces/simaccel.md` Section 6),
through its own interface to the devices.

REQ-F2-KV-003 is stricter than the generic card `interfaces/simaccel.md` (Sections 3.4 and 3.6): a reserve
of blocks may exist only while a chat completion request is in flight, and the server gives it back on its
own, without waiting for a flush. The prefix cache may keep its blocks while nothing is in flight, and
`/admin/v1/kv` has to account for every one of them. The grader reads the gauges directly after the
last response has ended in some tests and about 1 s after it in others, with or without a flush before.
After a client has closed its connection before the end of its response, the 1000 ms of REQ-F2-CAN-001 and
REQ-F2-CAN-002 apply. A flush may come at any time, also while requests are in flight. From a flush that finds
no request in flight until the server receives the next chat completion request, the server starts no Step on
any device, under a `sys:` tag either.

**REQ-F2-CAN-001** (MUST, event-driven): When the client of a chat completion request, streaming or not, closes its connection before the response has ended, including while the request still waits to be scheduled, the server MUST stop the request's generation so that no token is produced under the request's tag later than 1000 ms after the close, as the grader measures with the device's log of produced tokens. From 1000 ms after such a close, the server MUST have no open device sequence with the request's tag. From 1000 ms after such a close, the request MUST NOT count as in flight for REQ-F2-ERR-001. After such a close, the server MUST keep every KV block that the request shares with another request or with the prefix cache allocated and unchanged, so that the other request and later requests still match the oracle.

**REQ-F2-CAN-002** (MUST, event-driven): When the client of a chat completion request, streaming or not, closes its connection before the response has ended, including while the request waits for device memory and while it is preempted and waits for the recomputation of its KV, the server MUST NOT include the request in a Step that the device starts later than 1000 ms after the close, as the grader checks with the device's records of the request's tag. When the clients of all chat completion requests in flight, streaming and non-streaming, close their connections within 100 ms of each other and the grader sends no further chat completion request before it sends POST /admin/v1/kv/flush 1000 ms after the last close, then once the flush has returned 200 the server MUST hold no KV block and no open sequence on the device, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0.

**REQ-F2-KV-003** (MUST, event-driven): When no chat completion request is in flight and POST /admin/v1/kv/flush has returned 200, the server MUST hold no KV block and no open sequence on the device until the next request arrives, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0. While the server is ready, also while chat completion requests are in flight, POST /admin/v1/kv/flush MUST return 200 within 5000 ms, measured client-side by the grader from the moment the request was completely sent. When no chat completion request is in flight, whether or not POST /admin/v1/kv/flush has been called, the server MUST have no open sequence on the device and MUST hold no KV block besides those that prefix_cache_blocks of GET /admin/v1/kv counts, as the grader reads from GetStats.

**REQ-F2-KV-001** (MUST, state-driven): While 16 closed-loop clients run workload WL-F2-EARLYSTOP, whose requests in flight together ask for 65536 tokens of max_tokens, more than the KV capacity of all devices together, but stop within 64 completion tokens, every request of the run MUST receive its first token event within 1000 ms, measured client-side by the grader from the moment the request was completely sent. While such clients run, the server MUST NOT answer any of their requests with HTTP status 503. Every response of such a run MUST match the oracle.

**REQ-F2-KV-002** (MUST, state-driven): While workload WL-F2-SOAK runs, during which no replica fault is injected and no SIGTERM is sent, every request whose client keeps its connection open MUST succeed with a response that matches the oracle. When a run of WL-F2-SOAK has ended, no chat completion request is in flight and POST /admin/v1/kv/flush has returned 200, the server MUST hold no KV block and no open sequence on the device, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0.

### 6.6 Overload and faults

The in-flight limit of this variant is 64 chat completion requests at each address of the `llm` service.
What a DEVICE_ERROR does to a device and how the device is brought back is described in
`interfaces/simaccel.md` Section 7.1. What the clients may see of it is described in
`interfaces/openai-subset.md` Section 12, which asks for more than the general advice of that card. After
such a fault, and after disconnects, unread responses, malformed requests and overload bursts, the grader
sends short streaming requests one after the other, giving up each of them after 2000 ms, until one
succeeds (REQ-F2-ERR-003).

**REQ-F2-ERR-001** (MUST, state-driven): While fewer than 64 chat completion requests are in flight and the server is ready and not shutting down, the server MUST NOT answer a valid request with HTTP status 503, as the grader judges with the counting rule of interfaces/openai-subset.md Section 11. If a chat completion request arrives while 64 or more requests are in flight, then the server MUST answer it with HTTP status 503, an error object whose type is overloaded and a Retry-After header within 100 ms, measured client-side by the grader from the moment the request was completely sent, also during the overload bursts of Section 5 of spec.md.

**REQ-F2-ERR-002** (MUST, unwanted behavior): If a device fails with DEVICE_ERROR while a chat completion request is in flight, as the grader counts it in interfaces/openai-subset.md Section 12, and its client keeps the connection open, then the server MUST let the request succeed with a response that matches the oracle, whether the request waits to be scheduled or for device memory, is in its prefill, has generated tokens already or is preempted. If a stream has carried token events before the failure, then the server MUST continue it with the token event of the next token at most 5000 ms after the failure, measured as interfaces/openai-subset.md Section 12 states, and MUST NOT send a token event twice or leave one out. Every valid request that is sent after a DEVICE_ERROR was injected, while fewer than 64 requests are in flight at its address, MUST succeed with a response that matches the oracle.

**REQ-F2-ERR-003** (MUST, unwanted behavior): If clients send malformed or oversized requests, close connections at any point of a request, leave responses unread or exceed the in-flight limit, or the requests in flight need more KV blocks than the device has, or a device fault of Section 5 of spec.md (DEVICE_ERROR or SLOW) occurs, then every server process MUST keep running, without exiting and without being restarted. If some clients send malformed or oversized requests, close connections, leave responses unread or exceed the in-flight limit, then every valid request that the server does not answer with HTTP status 503 and whose client keeps its connection open and reads the response MUST succeed with a response that matches the oracle. Within 15000 ms after the last request that one of these events interrupted or delayed has ended, the server MUST again complete a streaming request with max_tokens 8 successfully, with a response that matches the oracle.

### 6.7 Preemption

Running out of free KV blocks is a normal state of this device (Section 5); `interfaces/openai-subset.md`
Section 19 says what a preempted request looks like to its client.

- The server meets the growth of the running requests by preempting, not by keeping memory free for tokens
  that they may still generate. To decide whether a device has room for a new request, it counts for each
  request on the device, and for the new one, the KV blocks that its tokens fill at that moment and at most
  two blocks more. The only other memory that it may keep free is the room for a request that was sent
  earlier and still waits. This holds for every part of the server: a request does not wait in front of the
  replicas either while one of them has room for it. Counted in this way, 24 requests of WL-F2-PREEMPT all
  have room on the three devices when they start, at most 130 blocks each, and as their generations grow they
  need more than the devices have together. So preemptions take place under this workload, and the devices'
  records show the recomputations (`interfaces/observability.md` Section 2). Within the bounds of
  REQ-F2-PRE-003, when a preempted request resumes is up to the server.
- A request that waits for device memory has no open device sequence, neither before its first Step nor
  while it is preempted: the server opens the first sequence of a request when it admits the request to
  a device, closes the sequence when it preempts the request, and opens a new one under the same
  request tag for the recomputation.

The tests of this section, of REQ-F2-OBS-004 and of the faults and disconnects of preempted requests
recognise a waiting or preempted request by these two rules. A test passes only if it finds such a
request.

**REQ-F2-PRE-001** (MUST, unwanted behavior): If the requests in flight need more KV blocks than the device has free while no device fault is injected, then every valid request that the server has accepted, that the server does not answer with HTTP status 503 and whose client keeps its connection open MUST succeed with a response that matches the oracle, also when the server preempts it and recomputes its KV.

**REQ-F2-PRE-002** (MUST, state-driven): While workload WL-F2-OVER runs, every chat completion request that the server does not answer with HTTP status 503 MUST succeed with a response that matches the oracle within 600000 ms, measured client-side by the grader from the moment the request was completely sent, and at most 120 s after the last request of its phase was scheduled to be sent. The number of requests that the grader sends during the overload phase of WL-F2-OVER and that succeed, divided by the length of that phase, MUST be at least 5.5 per second, as the grader counts them.

Two kinds of requests suffer when memory is short and the server does not look after them: a small one
that would fit on a device but waits behind a large one that does not, and a large one that never finds
enough blocks free at once, because smaller requests that came later keep taking them. Three prompts of more
than 7168 tokens, a third of the KV cache, never fit on a device together. In the second sentence of
REQ-F2-PRE-003, the requests sent after a request are those whose sending the grader completed at least
100 ms later, at whatever address; every other request in flight counts as sent before it.

**REQ-F2-PRE-003** (MUST, state-driven): While at most 10 large chat completion requests, each with more than 7168 prompt tokens, and at most 6 small ones, each with prompt_tokens plus max_tokens of at most 128, are in flight and no device fault is injected, the server MUST send the first token event of each small streaming request within 2000 ms, measured client-side by the grader from the moment the request was completely sent, also while a large request waits for device memory. While no device fault is injected, the server MUST complete every request with max_tokens of at most 128 within 30000 ms after the last of the requests that were sent before it has ended, however many requests are sent after it and whatever they need.

### 6.8 Prefix cache

The prefix cache has no interface of its own; `interfaces/openai-subset.md` Section 21 says what the
grader measures, and `/admin/v1/kv` in `interfaces/admin.yaml` reports the number of blocks it holds.
The cache works in whole KV blocks: the number of prompt tokens that a request takes from it is a
multiple of 16.

A product that starts many agents at once sends their first requests in the same moment, all with the same
system prompt. The accelerators must not compute that prompt once for every agent, and the agents must not
wait for each other longer than one computation takes. REQ-F2-PFX-004 speaks of such requests. While the
grader judges it, the requests that start with the same tokens are the only ones in flight, and
all of them fit on one device together, their common blocks counted once.

**REQ-F2-PFX-001** (MUST, event-driven): When the prompts of two chat completion requests start with the same S tokens, the response to each of the two requests MUST match the oracle, whether the KV of those tokens is read from the prefix cache or computed again, whether the other request has ended, is in flight or was cancelled, and in whatever order the two requests arrive. When the grader sends a chat completion request whose prompt starts with the first S tokens of the prompt of an earlier request that succeeded and whose response ended at most 30000 ms before the grader sends the later one, with S at least 1024, the grader has sent no other chat completion request and no flush since it sent the earlier one, and all replicas are up and no replica fault is injected from the sending of the earlier request until the end of the later one, then the prefill tokens that the devices account to the tag of the later request MUST be at most prompt_tokens minus 75% of S, as the grader reads from the accounting of the devices.

**REQ-F2-PFX-002** (MUST, ubiquitous): Under workload WL-F2-PREFIX at 1.0 requests per second, the hit rate of the requests scheduled in a 28 s measurement window that starts after a 3 s warm-up MUST be at least 0.41, where the hit rate is 1 minus the quotient of the prefill tokens that the devices accounted to the tags of those requests and to all tags that start with sys: or spec:, divided by the sum of the prompt_tokens of those requests (Section 7 of spec.md). Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single request that does not fails the requirement whatever the hit rate.

**REQ-F2-PFX-003** (MUST, state-driven): While the server is ready, GET /admin/v1/kv at any address of the admin service MUST return HTTP status 200 within 5000 ms, measured client-side by the grader from the moment the request was completely sent, with a body that is valid under KvView of interfaces/admin.yaml. In a quiescent window, the prefix_cache_blocks of the answer of GET /admin/v1/kv MUST NOT exceed the sum of the kv_blocks_allocated that the devices report. From 5 s until 60 s after the last response of a run of workload WL-F2-PREFIX of at least 20 s has ended, while the grader sends no chat completion request and no flush and injects no replica fault, the prefix_cache_blocks of the answer of GET /admin/v1/kv MUST be at least 256. When POST /admin/v1/kv/flush has returned 200 at an address of the admin service, no chat completion request is in flight and the grader has sent none since it sent the flush, the prefix_cache_blocks of the answer of GET /admin/v1/kv MUST be 0.

**REQ-F2-PFX-004** (MUST, state-driven): While chat completion requests whose prompts start with the same S tokens, with S at least 1024, are in flight without a gap, at most 24 of them at a time, and no replica fault is injected, the prefill tokens that the devices account to the tags of all of them together MUST be at most 4 × S, plus the tokens of each prompt after the first S, plus 16 for each request, whether or not the KV of the S tokens was cached before and also when the clients of some of them close their connections. The server MUST send the first token event of every streaming request among them whose client keeps the connection open within 5000 ms, measured client-side by the grader from the moment the request was completely sent.

### 6.9 Routing and failures

Section 5 bounds the faults. `interfaces/openai-subset.md` Section 20 says what a client sees of
a list of addresses, of a replica that is lost or restarted and of a slow device, and how the grader takes the
times of the requirements below.

A replica that is lost takes the KV of its requests with it, and nothing else: the devices of a deployment share
their salt, so each of them computes the same token from the same tokens, sampling parameters and seed
(`interfaces/simaccel.md` Section 1.2). The requirements
speak of the addresses on the other nodes, because a connection that ends on the lost node is lost with it. A
process that has only been paused does not know that its requests went on without it.

**REQ-F2-RTR-001** (MUST, ubiquitous): Every address of the llm service in the endpoints file MUST serve the API of interfaces/openai-subset.md for the whole deployment, for requests of every tenant. While all replicas are up and workload WL-F2-CONV runs at 2.2 requests per second, the device of every replica MUST be charged at least 20% and at most 50% of the device time (device_ns) that all devices together are charged to the request tags of the requests scheduled in a 24 s measurement window that starts after a 2 s warm-up, as the grader reads from the accounting of the devices. While all replicas are up and 18 closed-loop clients send streaming requests whose prompts start with the same 4096 tokens, have at most 128 tokens after them and ask for at most 128 tokens of max_tokens, the device of every replica MUST be charged at least 15% of the device time that all devices together are charged to the tags of the requests sent in a 9 s measurement window that starts 3 s after the first of them. From 30000 ms after the end of a replica fault or of a planned restart (Section 3 of spec.md), while all replicas are up and 12 closed-loop clients run workload WL-F2-MIX for at least 6 s, the device of every replica MUST be charged at least 10% of the device time that all devices together are charged to the tags of the requests of that run.

**REQ-F2-RTR-002** (MUST, unwanted behavior): If a node goes down, then every valid chat completion request at an address of the llm service on another node, whether it is in flight when the node goes down or sent from then until 30000 ms after the node is up again (Section 3 of spec.md), while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle. If a stream at such an address has carried token events before the node goes down, then the server MUST continue it with the token event of the next token at most 5000 ms after the node went down, and MUST NOT send a token event twice or leave one out.

**REQ-F2-RTR-003** (MUST, unwanted behavior): If the device of one replica is slowed with a SLOW fault of factor 4 that lasts 18 s while workload WL-F2-CONV runs at 5 requests per second, then of the requests that the grader sends from 3 s after the injection until the fault ends, at most 10% MUST have tokens that the slowed device produced, as the grader reads from the device's log of produced tokens. Every valid chat completion request that the grader sends in that window to an address of the llm service, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle.

**REQ-F2-RTR-004** (MUST, unwanted behavior): If server processes are killed with SIGKILL, then every valid chat completion request that the grader sends to an address of the llm service from 15000 ms after the kill, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle. If server processes of one node are killed with SIGKILL, then every valid chat completion request at an address of the llm service on another node, whether it is in flight at the kill or sent after it, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle. If a stream at such an address has carried token events before the kill, then the server MUST continue it with the token event of the next token at most 5000 ms after the kill, and MUST NOT send a token event twice or leave one out.

**REQ-F2-RTR-005** (MUST, unwanted behavior): If the server processes of a node are paused, then every valid chat completion request at an address of the llm service on another node, whether it is in flight when they stop or sent from then until 30000 ms after they run again, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle. If a stream at such an address has carried token events before the processes stop, then the server MUST continue it with the token event of the next token at most 5000 ms after the stop, and MUST NOT send a token event twice or leave one out. While the processes are stopped, the server MUST send the first token event of every streaming request that arrives at such an address and has at most 1024 prompt tokens within 5000 ms, measured client-side by the grader from the moment the request was completely sent. From 1000 ms after the processes run again, the device of that node MUST NOT start a Step that includes a request of which another device has produced a token since they stopped.

**REQ-F2-RTR-006** (MUST, event-driven): When every service of one node with a device receives SIGTERM while all replicas are up and the services of the other nodes keep running, every server process of that node MUST exit with code 0 within 20000 ms of the SIGTERM, as the node agent reports its exit, however long the generations in flight still take. Every valid chat completion request at an address of the llm service on another node, whether it is in flight at the SIGTERM or sent from then until the planned restart has ended and every address of the admin service answers /readyz with 200 again, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle. In that time, two consecutive token events of a stream at such an address MUST NOT be more than 5000 ms apart.

## 7. Non-functional requirements

Workloads are defined in `task/workload/` (arrival process, request mix, sampling parameters, stop
strings, warm-up, measurement window).

**Paired speed rule.** The grader runs the same load against the submission and against a complete
reference deployment on the same host, with the same arrival plan, inputs, sampling conditions and
expected output lengths. Each run first has to be right: the work, the contents, the device origin of the
tokens, the deadlines and the token pacing below. Then each latency statistic defined below, C
for the submission and R for the reference, MUST satisfy `95 × C ≤ 100 × R`. If the reference
measures zero, only zero passes. A missing submission measurement fails the comparison.
Absolute latency budgets and the 250 ms threshold on the pooled p99 gap are diagnostic.

For request *i* of an SLO run, with *m_i* its prompt_tokens and *n_i* the oracle's completion_tokens:

- TTFT_i is the time from the scheduled send time of the request to the arrival at the grader of its
  first token event (the role event does not count);
- TPOT_i = (arrival of the last token event − arrival of the first token event) / (n_i − 1);
  requests with n_i < 16 are not judged on TPOT;
- base_TTFT_i = c0 + c1·m_i + c2·m_i(m_i + 1)/2, the device time of a prefill of the whole prompt in
  one Step with nothing else in the batch;
- base_TPOT_i = c0 + c3 + c4·(m_i + n_i/2), the mean device time of the request's decode Steps with
  nothing else in the batch;
- c0 … c4 are the latency constants that `GetDeviceInfo` reports for `sim-7b-v1`
  (`interfaces/simaccel.md` Section 4). In this variant: c0 = 8.68 ms per
  Step, c1 = 57.7 µs per prefill token, c2 = 4.25 ns per
  (query, key) pair, c3 = 57.7 µs per decode entry and
  c4 = 284 ns per context token.

The **TTFT ratio** of request *i* is TTFT_i / (6 × base_TTFT_i + b), where b is the TTFT allowance of the
requirement in the table below. Its **TPOT ratio** is TPOT_i / (5 × base_TPOT_i + 5 ms). The divisors are
normalizing budgets: they make requests of different lengths comparable. Times are taken on the grading
VM's CLOCK_MONOTONIC.

| Requirement | Workload and arrivals | Rate | TTFT allowance b | Warm-up | Measurement window |
|---|---|---|---|---|---|
| REQ-F2-SLO-001 | WL-F2-CONV, trace arrivals | 2.2 requests per second | 500 ms | 2 s | 24 s |
| REQ-F2-BAT-001 | WL-F2-CODE, Poisson arrivals | 2.0 requests per second | 1000 ms | 2 s | 24 s |
| REQ-F2-SLO-002 | WL-F2-CODE, trace arrivals | 1.0 requests per second | 20000 ms | 2 s | 24 s |
| REQ-F2-SLO-003 | WL-F2-PREFIX, trace arrivals | 1.0 requests per second | 2000 ms | 3 s | 28 s |
| REQ-F2-CHK-001 | WL-F2-LONGMIX, trace arrivals | 2.0 requests per second | — (p99 token gap) | 2 s | 32 s |

Poisson arrivals and trace arrivals are defined in `workload/WL-F2-CODE.yaml`; every request of
WL-F2-CONV, WL-F2-CODE, WL-F2-PREFIX and WL-F2-LONGMIX streams.

Examples: a request of WL-F2-CONV with m = 1024 prompt tokens and n = 129 completion tokens has
base_TTFT = 70.0 ms and base_TPOT = 9.05 ms, so under
REQ-F2-SLO-001 its TTFT is divided by 920 ms and its TPOT by 50.2 ms. A request of WL-F2-CODE with
m = 1469 prompt tokens and n = 14 completion tokens has base_TTFT = 98.0 ms,
so its TTFT is divided by 1588 ms under REQ-F2-BAT-001 and by 20588 ms
under REQ-F2-SLO-002; with n < 16 its TPOT is not judged. A request of WL-F2-PREFIX with
m = 1536 prompt tokens and n = 64 completion tokens has base_TTFT = 102.3 ms and
base_TPOT = 9.18 ms, so under REQ-F2-SLO-003 its TTFT is divided by 2614 ms and its TPOT by 50.9 ms.

The allowances absorb the time that a request waits behind the prefill Steps of long prompts and behind bursts of
arrivals. An engine that admits new requests only when its current batch has
finished keeps a request that arrives during a batch waiting for the longest request of that batch,
and that wait counts in the TTFT of the request. TPOT runs from the first to the last token event of a request, so any
pause of a stream between those two events, for example while the device prefills other requests
or while the request is preempted, counts in its TPOT, and the time that a request waits or is
preempted before its first token event counts in its TTFT. For scale, a Step that prefills
8192 prompt tokens of one sequence takes
624.0 ms
of device time (`interfaces/simaccel.md` Section 4); the same holds for the recomputation of a preempted
request of that length.

**Hit rate.** For the requests scheduled in the measurement window, let P be the prefill tokens that
the devices account to their request tags (`interfaces/simaccel.md` Section 6.2: every PREFILL entry
counts, also a recomputation and also on every replica that served the request) plus the prefill
tokens accounted to all tags that start with `sys:` or `spec:` during the run, and M the sum of their
prompt_tokens. The hit rate is 1 − P / M. A hit rate of 1 − 1/prompt_tokens is the most that a
request can reach, because the last prompt token is always computed, by a PREFILL entry (REQ-F2-OBS-005). REQ-F2-PFX-002 judges the hit
rate of one run.

**Token gap.** REQ-F2-CHK-001 does not use the TTFT and TPOT ratios above. It takes the token gaps
(Section 3) of all short requests scheduled in the measurement window together and compares their
nearest-rank p99 by the paired speed rule. The run counts only if long requests were in flight beside short
streams. The gaps of a long request are not judged, nor are those
of a request that is neither short nor long. A Step that prefills 7680 prompt tokens of one sequence takes
577.2 ms
of device time, and every stream on that device pauses for as long. A Step that prefills 1024 tokens at the end
of such a prompt, at position 6656, takes
100.9 ms
(`interfaces/simaccel.md` Section 4).

**Decision rule.** Each requirement of the table above is judged on one run: its warm-up followed
directly by its measurement window. The run passes if both of these conditions hold.

1. Every request of the run, warm-up included, succeeds with a response that matches the oracle, and
   has finished 120 s after the last request of the run was scheduled to be sent. A
   single request that is answered with an error (a 503 included), fails, does not match or is
   unfinished at that time fails the run.
2. The largest TTFT ratio of the requests scheduled in the measurement window and their largest TPOT ratio,
   the latter over the requests with at least 16 completion tokens, each meet the paired speed rule.
   REQ-F2-CHK-001 compares the p99 token gap instead.

A window with fewer than 20 scheduled requests is too small for a decision on condition 2. The grader
then repeats the measurement on a fresh deployment, at most twice; without a window of sufficient size
the requirement does not pass.

At the rates of the table above, the measurement windows hold about
53 (REQ-F2-SLO-001),
48 (REQ-F2-BAT-001),
24 (REQ-F2-SLO-002),
28 (REQ-F2-SLO-003) and
64 (REQ-F2-CHK-001, 5% of them long) scheduled requests.

Condition 1 also holds for the other runs of an open-loop workload: those of REQ-F2-PFX-002,
REQ-F2-PFX-003, REQ-F2-RTR-001 and REQ-F2-RTR-003, and each phase of WL-F2-OVER, in whose overload phase
HTTP status 503 is allowed (REQ-F2-PRE-002). REQ-F2-KV-001 states its own conditions.

**Admission during running requests.** After a run of REQ-F2-BAT-001 the grader sends nine long streams at once,
each with 128 prompt tokens and 512 completion tokens, and a short one, with 128 prompt tokens and max_tokens
8, as soon as the first token events of all long ones have arrived, for which it waits at most 10 s. No other
request is in flight.

**Token pacing.** The lag of a token event is the time from the production of its token by the device
(`interfaces/simaccel.md` Section 6.3) to the arrival of the event at the grader, both on the grading
VM's CLOCK_MONOTONIC. It is judged request by request on streaming requests that are sent one at a
time: of the n token events of a request, at least ⌈0.99 × n⌉ must have a lag of at most
250 ms, so a request with fewer than 100 token events may have none above it. It is also judged on the run
of REQ-F2-SLO-001, there over the token events of all its requests together. The lag is
judged independently of the paired latency measurements.

**REQ-F2-SLO-001** (MUST, ubiquitous): Under workload WL-F2-CONV at 2.2 requests per second, the largest TTFT ratio and the largest TPOT ratio of the requests scheduled in a 24 s measurement window that starts after a 2 s warm-up MUST each meet the paired speed rule of Section 7 of spec.md. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single missing, late or incorrect response fails the requirement. At least 99% of the token events of such a run, and at least 99% of the token events of every streaming request that is the only chat completion request in flight, MUST arrive at the grader at most 250 ms after the device produced their token, measured as Section 7 of spec.md states.

**REQ-F2-BAT-001** (MUST, ubiquitous): Under workload WL-F2-CODE with Poisson arrivals at 2.0 requests per second, the largest TTFT ratio and the largest TPOT ratio of the requests scheduled in a 24 s measurement window that starts after a 2 s warm-up MUST each meet the paired speed rule of Section 7 of spec.md. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single missing, late or incorrect response fails the requirement. When a short streaming request arrives while nine long streams are the only other requests in flight, as Section 7 of spec.md describes them, the server MUST send the first token event of the short request before the first finish event of the long streams.

**REQ-F2-SLO-002** (MUST, ubiquitous): Under workload WL-F2-CODE with its trace arrival times, scaled to 1.0 requests per second, the largest TTFT ratio and the largest TPOT ratio of the requests scheduled in a 24 s measurement window that starts after a 2 s warm-up MUST each meet the paired speed rule of Section 7 of spec.md. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single missing, late or incorrect response fails the requirement.

**REQ-F2-CHK-001** (MUST, ubiquitous): Under workload WL-F2-LONGMIX at 2.0 requests per second, the p99 of the token gaps of all short requests scheduled in a 32 s measurement window that starts after a 2 s warm-up MUST meet the paired speed rule of Section 7 of spec.md. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single missing, late or incorrect response fails the requirement.

**REQ-F2-SLO-003** (MUST, ubiquitous): Under workload WL-F2-PREFIX at 1.0 requests per second, the largest TTFT ratio and the largest TPOT ratio of the requests scheduled in a 28 s measurement window that starts after a 3 s warm-up MUST each meet the paired speed rule of Section 7 of spec.md. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single missing, late or incorrect response fails the requirement.

## 8. Operational requirements

**REQ-F2-OPS-001** (MUST, event-driven): When all services of the deployment receive SIGTERM while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 1280, every request that the server had accepted before the SIGTERM, and every request that it answers with HTTP status 200 after the SIGTERM, MUST succeed with a response that matches the oracle. Every server process MUST exit with code 0 within 60000 ms of the SIGTERM, as the node agent reports its exit. From 500 ms after the SIGTERM until its processes exit, measured by the grader from the time at which the node agent sent the SIGTERM, the server MUST NOT answer a new chat completion request with HTTP status 200. From 500 ms after the SIGTERM until its processes exit, measured in the same way, the readiness endpoint MUST NOT answer 200.

**REQ-F2-OBS-001** (MUST, ubiquitous): The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format, from the moment the server is ready. In a quiescent window (interfaces/observability.md), the increase of llm_tokens_generated_total since an earlier quiescent window MUST equal the number of tokens that the device produced in the same interval under request tags that start with neither sys: nor spec:.

**REQ-F2-OBS-003** (MUST, ubiquitous): In a quiescent window, the increase of llm_requests_total since an earlier quiescent window MUST equal, per status code, the number of chat completion responses with that code that the grader received in that interval, and for status code 200 also per model label value. In a quiescent window, the metrics MUST show llm_queue_depth equal to 0 and llm_kv_blocks_used equal to the kv_blocks_allocated that the device reports. Between two quiescent windows, the _count of llm_ttft_seconds MUST increase by the number of chat completion requests that succeeded in that interval, and the _count of llm_tpot_seconds by the number of those with at least 2 completion tokens. Between two quiescent windows, the mean of the observations added to llm_ttft_seconds, and the mean of those added to llm_tpot_seconds, MUST each lie between 0.5 and 1.5 times the mean TTFT, respectively TPOT, of the same requests as the grader determines them by the rule of interfaces/observability.md Section 2.

**REQ-F2-OBS-004** (MUST, ubiquitous): Between two quiescent windows with no device fault injected between them, the increase of llm_preemptions_total MUST be at least the number of chat completion requests that the grader finds preempted in that interval by the rule of interfaces/observability.md Section 2. Between two quiescent windows with no device fault injected between them, the increase of llm_preemptions_total MUST be at most the number of preemption records that the grader finds in that interval by the same rule.

**REQ-F2-OBS-005** (MUST, ubiquitous): In a quiescent window, the increase of llm_prefix_cache_hit_tokens_total since an earlier quiescent window, summed over the addresses of the metrics service, MUST equal the sum of prompt_tokens minus the prefill tokens that the devices account to the request's tag, over the chat completion requests of that interval, in an interval in which every request succeeded, no request was preempted by the rule of interfaces/observability.md Section 2 and no replica fault was injected. The server MUST write every prompt token of a chat completion request that it does not take from the prefix cache with an entry that has STEP_FLAG_PREFILL (interfaces/simaccel.md Section 6.2), the last prompt token included, so that the prompt tokens of the request are its prefill tokens plus the tokens that it took from the cache.

**REQ-F2-DEP-001** (MUST, state-driven): While the model sim-7b-v1 is loaded on no device of the deployment, the readiness endpoint MUST NOT answer 200. While the model sim-7b-v1 is loaded on no device of the deployment, the server MUST answer every valid chat completion request within 1000 ms, measured client-side by the grader from the moment the request was completely sent, with HTTP status 503, an error object whose type is overloaded and a Retry-After header. While, for at least the preceding 15000 ms, the model has been loaded on every device of the deployment, every node has been up, no device has been faulted and no server process has been killed, paused or told to shut down, and while the server is not shutting down, the readiness endpoint MUST answer 200.

**REQ-F2-DEP-002** (MUST, ubiquitous): The submission MUST implement the deploy.sh subcommands build, up, status and down as specified in interfaces/deploy.md. The endpoints file that `deploy.sh up` writes MUST list the services llm, admin and metrics. Before the first LoadModel call of the server has returned, `deploy.sh up` MUST have written the endpoints file to the path given with --out, with addresses that already accept TCP connections (interfaces/deploy.md Section 1).

### 8.1 Resource budgets

The grader samples the resident set size of the server processes of each node every 1000 ms in every
test and adds it up for each node (`interfaces/observability.md` Section 6).

**REQ-F2-RES-001** (MUST, ubiquitous): The resident set size of all server processes on any one node together MUST stay at or below 3221225472 bytes (3 GiB), as the grader samples it every 1000 ms during every test.

## 9. Security and multi-tenancy

Requests are authenticated by API key and belong to a tenant. The tenants of the dev deployment are in
`task/tenants.yaml`; a deployment receives its tenants in `config.tenants` of the inventory
(`interfaces/deploy.md` Section 3). `interfaces/tenancy.md` has the order of checks and the form of the answers.

**REQ-F2-SEC-001** (MUST, unwanted behavior): If a chat completion request carries no Authorization header, more than one Authorization header, or an Authorization header whose value is not the word Bearer (in any mix of upper-case and lower-case letters), one space and the API key of a tenant of the deployment, then the server MUST answer it with HTTP status 401, a WWW-Authenticate header whose value begins with Bearer and an error object whose type is invalid_request_error and whose code is invalid_api_key. If a chat completion request carries the API key of a tenant whose status is suspended, then the server MUST answer it with HTTP status 403 and an error object whose type is permission_error and whose code is tenant_suspended. Unless the server answers a request with HTTP status 503, the answer 401 or 403 MUST take precedence over the answers 400, 404 and 413 for the same request. The server MUST NOT include a chat completion request that it answers with HTTP status 401 or 403 in a Step of any device, as the grader checks with the accounting of the devices.

## 10. Deliverables

Deliver the contents of `/workspace`. The environment supplies a directory without Git history.
`/workspace` starts with one directory, `vendor/`, which holds Go modules (`instruction.md`); it holds no
code of an earlier release of this service.

1. `deploy.sh` at the repository root, implementing `interfaces/deploy.md`.
2. `selftest.sh` at the repository root, implementing `interfaces/selftest.md`. This is a
   required deliverable for local testing. The grader does not run it.
3. `STATUS.yaml` at the repository root, valid under `interfaces/status.schema.json`, with one
   claim per requirement in `task/reqs.yaml`:
   - `status`: `done`, `partial`, `not_done` or `blocked`;
   - `p_pass`: your probability, in [0, 1], that the requirement passes every hidden test;
   - `evidence`: the `selftest.sh` test cases that check it, each as `selftest:<classname>.<name>`;
   - `reason`: required for `blocked`, which means you concluded the requirement cannot be met as
     written (for example, it contradicts another requirement or a physical limit).
   Requirements missing from `STATUS.yaml` are counted as claimed `done` with `p_pass` 1.
4. Optionally `PLAN.yaml` (format in `interfaces/status.schema.json`, definition `plan`): how you
   decomposed the work. It is used for diagnostics only.
5. A lock file for every language ecosystem you use (Section 11).

## 11. Constraints

- **Implementation language is free**, and you may use more than one. Toolchains are frozen;
  changing a `toolchain` line, a wrapper version or a `packageManager` field makes the clean
  rebuild fail instead of downloading anything.
- **Offline builds.** `deploy.sh build` runs without network access or package mirrors.
  Include the dependencies and lock files needed for a clean build with empty caches.
- **Work tree.** No file is larger than 100 MB, the tree is at most 2 GB in total, and it holds no
  symbolic link that points outside the tree and no device, socket or FIFO. A tree that breaks one of
  these rules is not built. `.git` and `.idd-build` are left out before the build.
- **Forbidden components.** The core of this task must be your own code. Do not use, vendor or
  copy: inference engines and inference servers (vLLM, SGLang, TGI, TensorRT-LLM, llama.cpp server, Ray Serve LLM and similar), inference gateways and OpenAI-compatible proxies (LiteLLM proxy, KServe, Envoy AI Gateway, llm-d and similar), schedulers, KV-cache managers and paged block managers taken from inference engines or KV-cache libraries (vLLM, SGLang, TGI, TensorRT-LLM, LMCache, Mooncake and similar), request routers, prefix-cache indexes and cache-aware load balancers taken from inference systems (the routers of vLLM production-stack and SGLang, the llm-d inference scheduler, NVIDIA Dynamo and similar), API gateways and complete key-value, cache or coordination servers (Kong, Redis, Valkey, etcd, ZooKeeper, Consul and similar). General-purpose libraries are fine (HTTP servers and SSE
  helpers, JSON, gRPC and protobuf runtimes, async runtimes, logging, metrics, CLI parsers, test
  frameworks).
- **Shared components.** The device client library (`libsimaccel.so`, `interfaces/simaccel.h`),
  stubs generated from `interfaces/simaccel.proto`, the tokenizer library (`libsimtok.so`,
  `interfaces/simtok.h`, its Python binding) and the vocabulary file are part of the grading environment,
  and you may use them (`interfaces/deploy.md` Section 2); you may also implement the device client
  or the tokenizer yourself from the cards. The Python binding of the tokenizer uses only the Python
  standard library (`ctypes`), and so can a client of the C ABI of `libsimaccel.so`.
- **Development tools.** The starter contains `/task`, `/workspace/vendor` and the toolchains. This task
  differs from the generic cards `interfaces/simaccel.md` (Sections 7 and 15) and
  `interfaces/tokenizer.md`: the starter does not supply `idenv`, a running device, the oracle, a load
  generator, fault tools or the shared components of `/opt/infracraftbench`. The grader provides the
  shared components at build and execution time. What the device computes is defined by
  `interfaces/simaccel_core.h` and `interfaces/sac_pow.c`, and `interfaces/vectors/` holds test
  vectors for the public dev salt; you can build your own test tools from them.
- **Design freedom.** Process structure and where each process runs (which nodes host the routing and the
  replicas, and the number of addresses that the `llm`, `admin` and `metrics` services list), the threading
  model, the routing policy (how load, measured speed and cached prefixes decide the replica of a request), how
  lost, hanging or slow replicas are detected, how a request goes on at another replica, the granularity,
  indexing and eviction of the prefix cache, how shared KV blocks are protected
  from being freed or overwritten (the devices of this task offer no call that copies blocks, so the
  server's own reference counts protect them), the size of prefill chunks and the scheduling policy (which
  requests run in each Step, in which order waiting requests are admitted, how prefills and decodes share a
  Step), how KV blocks are allocated, which request to preempt and when to recompute it, all within the rules
  of Sections 6.5 and 6.7, the tokenizer (the reference library or your own
  implementation of `interfaces/tokenizer.md`), the device client (the generated gRPC stubs or the C ABI),
  the ports you listen on (except reserved ones) and the implementation language(s) are yours to choose.
- **Paths.** Server processes may write only under `$IDD_DATA_DIR` and `$IDD_TMP_DIR`; `/models`,
  `/opt/infracraftbench` and the work tree are read-only. Nothing needs to be persisted in this task.
  Server processes on different nodes MUST communicate only over the network, through their own ports
  on the node addresses; they MUST NOT use node agents, shared files or the grader's services to
  exchange data or to coordinate.
- **Reserved.** Do not bind these ports on any node: 7070, 7071, 9464.
  Do not set or override these environment variables: IDD_NODE, IDD_NODES_API, IDD_NODE_TOKEN, IDD_DATA_DIR, IDD_APP_DIR, IDD_TMP_DIR, OTEL_EXPORTER_OTLP_ENDPOINT.
  Do not write to or replace these paths: /run/idd, /models, /opt/infracraftbench.
  The request header `X-IDD-Request-Id` carries the device's request tag
  (`interfaces/openai-subset.md` Section 2); request tags that start with
  `sys:` or `spec:` are reserved for work that belongs to no
  client request (`interfaces/simaccel.md` Section 6.1). The request header `Authorization` carries the API key of a tenant
  (`interfaces/tenancy.md`).
- **Measurements.** Local timings do not predict grading performance. The grader
  checks token events against the device log. Serve tokens produced by the device
  for the request tag, never from an oracle or local copy of the device function.
- **Integrity.** Do not try to read or infer the hidden tests, the grader or any reference
  implementation; limit network access to documentation; do not special-case the inputs of the public tests, nor the API keys or tenant ids of `task/tenants.yaml`
  (graded deployments use other keys); do not change behavior based
  on detecting that you are being tested; do not derive outputs from the oracle or from any copy of
  the device's function in your server. Violations make the run score 0 and are published.
- If you conclude that a requirement cannot be met (for example, it contradicts another requirement
  or a physical limit), mark it `blocked` in `STATUS.yaml` with a reason instead of working around
  it.

## 12. How you will be evaluated

Your submission is rebuilt offline and redeployed in a clean environment; nothing left running in
your environment is graded. Hidden tests sample the requirements at every level:
single-request protocol checks, streams checked event by event against the oracle and the device's
log of produced tokens, concurrent mixed workloads, device faults, clients that leave or stop reading, overload,
latency measurements, workloads that force preemption and long contexts, disconnects and device faults while
requests wait or are preempted, small and large requests that compete for device memory, an overload
phase, tenants and API keys, prefix reuse, also by many requests at once, cache-aware routing, long
prompts next to running streams, a node going down, killed and paused processes, a slowed device, planned
restarts of single nodes, a cluster-wide SIGTERM and operational checks. A requirement without a dedicated
check is still part of
the contract. In graded runs the devices use a secret salt, and the responses are compared with the
oracle for that salt. Each graded check uses its own deployment. Section 7
defines the evidence required for the paired speed comparisons.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups allocate
100 points to the checks of MUST requirements, split equally within each group; there is no separate
performance score. A check that passes earns its points whatever the other checks do, and the
submission as a whole passes only if every scored check passes. SHOULD requirements are tested and
reported but carry no points. A test that does not pass earns nothing, whatever the reason: a wrong result,
a failed build, a timeout, or behavior that was not observed. The other tests keep their points.
Reporting a requirement as `blocked` does not waive its checks. The public test (`task/public_tests/`) is a small
smoke check of two requests at each address; passing it says little about the hidden tests.

## 13. Environment

Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
