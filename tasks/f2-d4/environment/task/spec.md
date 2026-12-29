# INF-3: an OpenAI-compatible inference cluster with prefix caching, cache-aware routing and API-key tenants          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Task F2-D4 · variant p000 · spec version 1.0.0-dev

**Grading revision · binary-v3 / paired-v2.** For TTFT, TPOT and short-stream event gaps,
the paired speed rule in Section 7 supersedes the absolute performance targets in
`task/reqs.yaml`. The original time budgets still normalize latency by request length.
The workloads, response deadlines and 250 ms device-to-client pacing rule remain mandatory.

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
running. The cluster keeps serving when a node goes down, a process is killed or one accelerator slows
down. Every INF-2 requirement stays.

## 2. Goals and non-goals

**Goals**

- Keep every INF-2 requirement (the requirements with introduced_at 2 or 3 in `task/reqs.yaml`), with the values stated in this task, for the cluster as a whole (`spec.md` Section 3 states how each term is read).
- Serve all tenants through one logical endpoint and authenticate every request by its API key.
- Reuse the KV of shared prompt prefixes across requests and route each request by load and by where its prefix is cached, so that the hit rate and the latency objectives of Section 7 are met.
- Keep the streams of running requests moving while very long prompts are prefilled.
- Keep serving the requests that do not depend on a failed node, a killed process or a slowed device, within the bounds of Section 5.
- Stay within the resource budgets of Section 8 on every node and every device.

**Non-goals**

- More than one model, LoRA adapters, request priorities, quotas, billing and client libraries, and changing the number of replicas while the service runs.
- Tool and function calling, logprobs, n > 1, multimodal input and the legacy completions API.
- Continuing a stream on another replica after its replica has failed: such a stream need not be continued and may end with an error event; a later release continues it elsewhere.
- Moving the KV of a request from one device to another.
- Durability: nothing needs to survive a restart.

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
  through the node agent, and any process that such a process starts. "The device" is a SimAccel device of the deployment (Section 5); the reading rule
  below says which devices a requirement means.
- Every requirement has an ID (`REQ-…`). Report on each ID in `task/reqs.yaml` in your `STATUS.yaml`
  (Section 10). Use this revision of the specification for the performance objectives.
- A chat completion response has to complete within 120000 ms and any other response within 5000 ms,
  unless a requirement, an interface card or Section 5 states another bound; a response that comes later counts
  as a failure. Each of these bounds runs from the moment the grader has completely sent the request.
- A request **succeeds** when the server answers it with HTTP status 200 and, for a non-streaming
  request, a ChatCompletion body, or, for a streaming request, a stream that ends with a finish
  event, the usage event if one was requested, and `data: [DONE]` (`interfaces/openai-subset.md`).
- A response **matches the oracle** when its text, its finish_reason and its usage.completion_tokens
  equal those that the oracle (`interfaces/simaccel.md` Section 15) computes for the same model,
  messages, temperature, top_p, seed, max_tokens and stop strings with the device's salt. The
  examples and test vectors of the interface cards use the public dev salt; the grader uses a
  private salt for each case, shared by corresponding deployments of a performance pair.
- A request is **in flight** from the moment the server has received it completely until the server
  has sent the last byte of its response or has noticed that the client closed the connection.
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
  deployment has 3 replicas, on n1, n2 and n3. A **replica fault** is a DEVICE_ERROR or a SLOW fault
  of a device, a node going down, or the kill of a server process (Section 5). A node that went down is **up again**
  from the moment at which its node agent answers again. The agent then has no services; the grader calls
  `deploy.sh up` again, which starts the services of the node (`interfaces/deploy.md` Section 1).
- A device is **faulted** from a DEVICE_ERROR until the server's Reset and LoadModel calls on that device have
  returned (`interfaces/simaccel.md` Section 7.1). A SLOW fault does not make a device faulted.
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
  does not hold, the first sentence of REQ-F2-ERR-001 does not apply, and REQ-F2-ERR-002 and
  REQ-F2-RTR-002 to REQ-F2-RTR-004 still require success, not HTTP status 503, for the requests they
  cover. "A valid request" and "a request that is not valid" concern requests that carry the API key of
  an active tenant; the order of checks is in `interfaces/tenancy.md` Section 2. "No device fault is injected",
  "no device fault was injected" and "no device fault injected" cover the device faults of Section 5
  (DEVICE_ERROR and SLOW) and also mean that none of the other replica faults (a node going down, the
  kill of a server process) is injected. A requirement that compares the increase of a metric between two
  quiescent windows is judged only on two quiescent windows with no replica fault injected between them,
  because a killed process may lose its counters (`interfaces/observability.md` Section 2). In REQ-F2-KV-003, "the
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

**Clients.** The grader's clients speak HTTP/1.1 with persistent connections, send every request
with `Content-Length` and `Content-Type: application/json`, and give every chat completion request
an `X-IDD-Request-Id` header whose value is unique within the deployment. At no time does
the grader keep more than 72 chat completion requests open at once, counted across all addresses of the
`llm` service.
Every chat completion request carries the header `Authorization: Bearer <key>` with the API key of a
tenant (Section 9), except in the tests of REQ-F2-SEC-001 and in the malformed requests of the fault list below. A request that the grader sends once more to
another address of the `llm` service, because the first attempt could not be delivered (fault list below),
carries the same `X-IDD-Request-Id` header and the same body as the first attempt; it is one
request with one scheduled send time.
Except in the tests of REQ-F2-DEP-001 and REQ-F2-OPS-001, the grader sends chat completion requests
only after the deployment has passed the readiness gate (`interfaces/deploy.md`). The requests of
an overload burst are streaming requests, sent to one address of the `llm` service, with prompt_tokens of at most 256 and max_tokens of at
most 256 (fault list below).

**Faults that MAY occur** (bounds are hard limits; nothing outside them is injected):

- Device faults on the device of one replica: DEVICE_ERROR (`interfaces/simaccel.md` Section 7), injected at any time after the deployment has passed the readiness gate, also while the device is idle and while requests are preempted and wait for the recomputation of their KV; it destroys the KV of that device, lasts until the server calls Reset on that device and does not affect the other devices. SLOW with factor 4 for 18 s (REQ-F2-RTR-003): every Step of the device takes 4 times as long.
- A node going down: one of n1, n2 or n3 (never n4) stops for 10 to 90 s. Every process on it is killed, its node agent stops answering, its `$IDD_TMP_DIR` is emptied while its `$IDD_DATA_DIR` keeps its files, and the grader resets its device at that moment. The address of the node stays reachable while it is down: a new TCP connection to any port of it is refused, and a connection that was open to a process on it is closed or reset when that process is killed. When it comes back, its node agent answers again and has no services, whatever their `restart` policy was; the grader then calls `deploy.sh up` once more with the same inventory and the same `--out` path, while the services of the other nodes keep running (`interfaces/deploy.md` Section 1).
- The kill of a server process with SIGKILL: the main process of any one service on any node (the process whose pid the node agent reports for the service, `interfaces/deploy.md` Section 4), also of a service that routes requests. The grader kills no other process with it; the processes that the killed process started keep running unless they end themselves. The grader does not restart the killed process; the node agent restarts it if its service was started with `restart: on-failure`.
- The faults of one deployment do not overlap: at most one is active at a time, at least 60 s pass between the end of one and the start of the next, and none is injected during a SIGTERM test.
- Clients that close the connection at any point of a request: before the body is complete, while the request waits to be scheduled or for device memory, during prefill, in the middle of a stream, while it is preempted, while it shares KV blocks with other requests, and in bursts that close every streaming request in flight at once.
- Malformed requests: random bytes, truncated or invalid JSON, wrong types, values out of range, unsupported members, invalid X-IDD-Request-Id values, a missing, malformed or unknown Authorization header, bodies larger than 4194304 bytes, and bodies shorter than their Content-Length, after which the client closes the connection.
- Overload: bursts of concurrent streaming chat completion requests to one address of the `llm` service that bring the number of chat completion requests that the grader keeps open to at most 72, the load of the fault test included, more than the in-flight limit of REQ-F2-ERR-001, each with prompt_tokens of at most 256 and max_tokens of at most 256; and the overload phase of workload WL-F2-OVER (REQ-F2-PRE-002).
- SIGTERM to every service of the deployment on every node, one directly after the other (graceful shutdown), while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 1280.

No device HANG faults, slow-sending clients, node pauses, network faults (packet loss, delay, reordering
or a cut link between nodes), disk faults or clock changes occur in this task. Faults are tied to the
device or to the node, not to your processes: restarting a process does not clear a DEVICE_ERROR or a
SLOW fault. A SLOW fault does not make a device faulted (Section 3). The node n4 is never taken
down, but its processes can be killed. A shortage of device memory is not a fault. The grader sends each
request to one address of the `llm` service, chosen at random for every request unless a test addresses
one address or each address in turn, and sends a request
that could not be delivered (connection refused, or closed or reset before the first byte of the response) once
more to another address of the list, with the same X-IDD-Request-Id header and the same body; with one
address it does not retry.

**Load of the tests.** The open-loop workloads are the loads of the requirements that name them, at the
rates stated there. Functional tests send single requests or run WL-F2-MIX, WL-F2-PREEMPT or
WL-F2-LONGCTX (`task/workload/`) at a fixed concurrency. Tests of faults and of disconnects run while
the devices are idle, during a single request, or under a fixed number of concurrent requests: streams
of equal shape, long streams that together need more KV than the devices hold, or requests of WL-F2-MIX
or WL-F2-PREEMPT. FAQ-28 lists the largest loads of the tests. An overload burst never brings the number
of chat completion requests that the grader keeps open above
72, the load of the fault test included (Clients above). A response to a request of
WL-F2-PREEMPT or WL-F2-LONGCTX (their `response_wait_ms`) or of WL-F2-OVER (REQ-F2-PRE-002) has up to
600000 ms. A response to a request of an overload burst has to start within 15000 ms, and
its stream must not pause for longer than 15000 ms. Every other chat completion
request has the bound of Section 3 (FAQ-28).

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

A client closes its connection by closing the TCP connection (FIN or RST) at any point of a request
(`interfaces/openai-subset.md` Section 13). The grader reads the block and sequence gauges of each device
with `GetStats`, the same call your server can make. The flush of REQ-F2-KV-003 may come directly after
the last response has ended; after a client has closed its connection it comes 1000 ms after the close
at the earliest. From such a flush until the server receives the next chat completion request, the
server starts no Step on any device, under a `sys:` tag either. The grader reads the device's records of
the Steps that include each request tag, with their start times (`interfaces/simaccel.md` Section 6),
through its own interface to the device.

**REQ-F2-CAN-001** (MUST, event-driven): When the client of a streaming request closes its connection before the stream has ended, including while the request still waits to be scheduled, the server MUST stop the request's generation so that no token is produced under the request's tag later than 1000 ms after the close, as the grader measures with the device's log of produced tokens. From 1000 ms after such a close, the server MUST have no open device sequence with the request's tag. When the client of a streaming request closes its connection before the stream has ended, the server MUST keep every KV block that the request shares with another request or with the prefix cache allocated and unchanged, so that the other request and later requests still match the oracle.

**REQ-F2-CAN-002** (MUST, event-driven): When the client of a streaming request closes its connection before the stream has ended, including while the request waits for device memory and while it is preempted and waits for the recomputation of its KV, the server MUST NOT include the request in a Step that the device starts later than 1000 ms after the close, as the grader checks with the device's records of the request's tag. When the clients of all chat completion requests in flight, streaming and non-streaming, close their connections within 100 ms of each other and the grader sends no further chat completion request before it sends POST /admin/v1/kv/flush 1000 ms after the last close, then once the flush has returned 200 the server MUST hold no KV block and no open sequence on the device, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0.

**REQ-F2-KV-003** (MUST, event-driven): When no chat completion request is in flight and POST /admin/v1/kv/flush has returned 200, the server MUST hold no KV block and no open sequence on the device until the next request arrives, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0. While the server is ready, POST /admin/v1/kv/flush MUST return 200 within 5000 ms, measured client-side by the grader from the moment the request was completely sent.

**REQ-F2-KV-001** (MUST, state-driven): While 16 closed-loop clients run workload WL-F2-EARLYSTOP, whose requests in flight together ask for 65536 tokens of max_tokens, more than the KV capacity of all devices together, but stop within 64 completion tokens, every request of the run MUST receive its first token event within 1000 ms, measured client-side by the grader from the moment the request was completely sent. While such clients run, the server MUST NOT answer any of their requests with HTTP status 503. Every response of such a run MUST match the oracle.

**REQ-F2-KV-002** (MUST, state-driven): While the closed-loop workloads that make up WL-F2-SOAK run, alone or together and for any length of time, and the grader injects no device fault and sends no SIGTERM, every request whose client keeps its connection open MUST succeed with a response that matches the oracle. In every 600 s interval of such a run, the number of requests that succeed MUST be at least 80% of the number of requests that succeed in its first 600 s interval. When such a run has ended, no chat completion request is in flight and POST /admin/v1/kv/flush has returned 200, the server MUST hold no KV block and no open sequence on the device, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0.

### 6.6 Overload and faults

The in-flight limit of this variant is 64 chat completion requests at each address of the `llm` service.
How the server recovers from a DEVICE_ERROR is described in `interfaces/simaccel.md` Section 7.1 and
`interfaces/openai-subset.md` Section 12. Within 15000 ms after the requests that a DEVICE_ERROR
interrupted or delayed have ended, the server has to complete a short streaming request successfully
again; the same bound holds after client disconnects, malformed requests and overload bursts.

**REQ-F2-ERR-001** (MUST, state-driven): While fewer than 64 chat completion requests are in flight and the server is ready and not shutting down, the server MUST NOT answer a valid request with HTTP status 503, as the grader judges with the counting rule of interfaces/openai-subset.md Section 11. If a chat completion request arrives while 64 or more requests are in flight, then the server MUST answer it with HTTP status 503, an error object whose type is overloaded and a Retry-After header within 100 ms, measured client-side by the grader from the moment the request was completely sent, also during the overload bursts of Section 5 of spec.md.

**REQ-F2-ERR-002** (MUST, unwanted behavior): If the device fails with DEVICE_ERROR before the server has sent the first token event of a request, then the server MUST either let the request succeed with a response that matches the oracle, or answer it with HTTP status 500 and an error object whose type is internal_error when it has not yet sent the status line, or end the stream as REQ-F2-SSE-005 specifies when it has. If the device fails with DEVICE_ERROR after the server has sent a token event of a streaming request, then the server MUST either let the stream succeed with a response that matches the oracle or end it as REQ-F2-SSE-005 specifies. Every valid request that is sent from 30000 ms after a DEVICE_ERROR was injected, measured by the grader from the time of the injection, and that is not in flight when a later DEVICE_ERROR is injected, MUST succeed with a response that matches the oracle. Every request sent between the injection and 30000 ms after it MUST either succeed with a response that matches the oracle or end before its first token event, with HTTP status 500 or 503, or with an error event after a status line with status 200.

**REQ-F2-ERR-003** (MUST, unwanted behavior): If clients send malformed or oversized requests, close connections at any point of a request, or exceed the in-flight limit, or the requests in flight need more KV blocks than the device has, or a device fault of Section 5 of spec.md (DEVICE_ERROR or SLOW) occurs, then every server process MUST keep running, without exiting and without being restarted. If some clients send malformed or oversized requests, close connections or exceed the in-flight limit, then every valid request that the server does not answer with HTTP status 503 and whose client keeps its connection open MUST succeed with a response that matches the oracle.

### 6.7 Preemption

Running out of free KV blocks is a normal state of this device (Section 5); `interfaces/openai-subset.md`
Section 19 says what a preempted request looks like to its client.

**REQ-F2-PRE-001** (MUST, unwanted behavior): If the requests in flight need more KV blocks than the device has free while no device fault is injected, then every valid request that the server has accepted, that the server does not answer with HTTP status 503 and whose client keeps its connection open MUST succeed with a response that matches the oracle, also when the server preempts it and recomputes its KV.

**REQ-F2-PRE-002** (MUST, state-driven): While workload WL-F2-OVER runs, every chat completion request that the server does not answer with HTTP status 503 MUST succeed with a response that matches the oracle within 600000 ms, measured client-side by the grader from the moment the request was completely sent, and at most 120 s after the last request of its phase was scheduled to be sent. The number of requests that the grader sends during the overload phase of WL-F2-OVER and that succeed, divided by the length of that phase, MUST be at least 5.5 per second, as the grader counts them.

### 6.8 Prefix cache

The prefix cache has no interface of its own; `interfaces/openai-subset.md` Section 21 says what the
grader measures, and `/admin/v1/kv` in `interfaces/admin.yaml` reports the number of blocks it holds.
The cache works in whole KV blocks: the number of prompt tokens that a request takes from it is a
multiple of 16.

**REQ-F2-PFX-001** (MUST, event-driven): When the prompts of two chat completion requests start with the same S tokens, the response to each of the two requests MUST match the oracle, whether the KV of those tokens is read from the prefix cache or computed again, whether the other request has ended, is in flight or was cancelled, and in whatever order the two requests arrive. When the grader sends a chat completion request whose prompt starts with the first S tokens of the prompt of an earlier request that succeeded and whose response ended at most 30000 ms before the grader sends the later one, with S at least 1024, the grader has sent no other chat completion request and no flush since it sent the earlier one, and all replicas are up and no replica fault is injected from the sending of the earlier request until the end of the later one, then the prefill tokens that the devices account to the tag of the later request MUST be at most prompt_tokens minus 75% of S, as the grader reads from the accounting of the devices.

**REQ-F2-PFX-002** (MUST, ubiquitous): Under workload WL-F2-PREFIX at 1.0 requests per second, the hit rate of the requests scheduled in a 28 s measurement window that starts after a 3 s warm-up MUST be at least 0.41, where the hit rate is 1 minus the quotient of the prefill tokens that the devices accounted to the tags of those requests and to all tags that start with sys: or spec:, divided by the sum of the prompt_tokens of those requests (Section 7 of spec.md). Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single request that does not fails the requirement whatever the hit rate.

**REQ-F2-PFX-003** (MUST, state-driven): While the server is ready, GET /admin/v1/kv at any address of the admin service MUST return HTTP status 200 within 5000 ms, measured client-side by the grader from the moment the request was completely sent, with a body that is valid under KvView of interfaces/admin.yaml. In a quiescent window, the prefix_cache_blocks of the answer of GET /admin/v1/kv MUST NOT exceed the sum of the kv_blocks_allocated that the devices report. From 5 s until 60 s after the last response of a run of workload WL-F2-PREFIX of at least 20 s has ended, while the grader sends no chat completion request and no flush and injects no replica fault, the prefix_cache_blocks of the answer of GET /admin/v1/kv MUST be at least 256. When POST /admin/v1/kv/flush has returned 200 at an address of the admin service, no chat completion request is in flight and the grader has sent none since it sent the flush, the prefix_cache_blocks of the answer of GET /admin/v1/kv MUST be 0.

### 6.9 Routing and failures

Section 5 bounds the faults. `interfaces/openai-subset.md` Section 20 says what a client sees of
a list of addresses, of a replica that fails and of a slow device.

**REQ-F2-RTR-001** (MUST, ubiquitous): Every address of the llm service in the endpoints file MUST serve the API of interfaces/openai-subset.md for the whole deployment, for requests of every tenant. While all replicas are up and workload WL-F2-CONV runs at 2.2 requests per second, the device of every replica MUST be charged at least 20% and at most 50% of the device time (device_ns) that all devices together are charged to the request tags of the requests scheduled in a 24 s measurement window that starts after a 2 s warm-up, as the grader reads from the accounting of the devices.

**REQ-F2-RTR-002** (MUST, unwanted behavior): If a node goes down, then every valid chat completion request that the grader sends, from 3000 ms after the node went down until 30000 ms after the node is up again (Section 3 of spec.md), to an address of the llm service on another node, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle. If a node goes down, then every chat completion request that is in flight at an address of the llm service on another node when the node goes down MUST either succeed with a response that matches the oracle, or end before its status line with HTTP status 500 or 503, or end as REQ-F2-SSE-005 specifies.

**REQ-F2-RTR-003** (MUST, unwanted behavior): If the device of one replica is slowed with a SLOW fault of factor 4 that lasts 18 s while workload WL-F2-CONV runs at 5 requests per second, then of the requests that the grader sends from 3 s after the injection until the fault ends, at most 10% MUST have tokens that the slowed device produced, as the grader reads from the device's log of produced tokens. Every valid chat completion request that the grader sends in that window to an address of the llm service, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle.

**REQ-F2-RTR-004** (MUST, unwanted behavior): If a server process is killed with SIGKILL, then every valid chat completion request that the grader sends to an address of the llm service from 15000 ms after the kill, while fewer than 64 requests are in flight at that address, MUST succeed with a response that matches the oracle. If a server process is killed with SIGKILL, then every chat completion request that is in flight at that moment at an address of the llm service that the killed process does not serve MUST either succeed with a response that matches the oracle, or end before its status line with HTTP status 500 or 503, or end as REQ-F2-SSE-005 specifies.

## 7. Non-functional requirements

Workloads are defined in `task/workload/` (arrival process, request mix, sampling parameters, stop
strings, warm-up, measurement window).

**Paired speed rule.** For each eligible check, the grader compares the submission (C)
with a complete reference run (R) on the same host. The pair uses matching arrival plans,
inputs, sampling conditions and expected output lengths. First verify the required work,
response contents, device origin, deadlines and applicable pacing rules. For every
speed statistic below, `95 × C ≤ 100 × R` MUST hold for the check to earn its points.
The original absolute targets and the fraction of “good” requests are diagnostic.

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

For the absolute diagnostic, request *i* is **good** if it succeeds, matches the oracle,
TTFT_i ≤ 6 × base_TTFT_i + b, where b is the TTFT allowance of that requirement in the
table below, and TPOT_i ≤ 5 × base_TPOT_i + 5 ms. Times are taken on the grading
VM's CLOCK_MONOTONIC.

| Requirement | Workload and arrivals | Rate | TTFT allowance b | Warm-up | Measurement window |
|---|---|---|---|---|---|
| REQ-F2-SLO-001 | WL-F2-CONV, trace arrivals | 2.2 requests per second | 500 ms | 2 s | 24 s |
| REQ-F2-BAT-001 | WL-F2-CODE, Poisson arrivals | 2.0 requests per second | 1000 ms | 2 s | 24 s |
| REQ-F2-SLO-002 | WL-F2-CODE, trace arrivals | 1.0 requests per second | 20000 ms | 2 s | 24 s |
| REQ-F2-SLO-003 | WL-F2-PREFIX, trace arrivals | 1.0 requests per second | 2000 ms | 3 s | 28 s |
| REQ-F2-CHK-001 | WL-F2-LONGMIX, trace arrivals | 2.0 requests per second | — (paired p99 gap) | 2 s | 32 s |

Poisson arrivals and trace arrivals are defined in `workload/WL-F2-CODE.yaml`; every request of
WL-F2-CONV, WL-F2-CODE, WL-F2-PREFIX and WL-F2-LONGMIX streams.

Examples: a request of WL-F2-CONV with m = 1024 prompt tokens and n = 129 completion tokens has
base_TTFT = 70.0 ms and base_TPOT = 9.05 ms, so under
REQ-F2-SLO-001 it is good only if its TTFT is at most
920 ms and its TPOT at most
50.2 ms. A request of WL-F2-CODE with
m = 1469 prompt tokens and n = 14 completion tokens has base_TTFT = 98.0 ms,
so it is good only if its TTFT is at most 1588 ms
under REQ-F2-BAT-001 and at most 20588 ms
under REQ-F2-SLO-002; with n < 16 its TPOT is not judged. A request of WL-F2-PREFIX with
m = 1536 prompt tokens and n = 64 completion tokens has base_TTFT = 102.3 ms and
base_TPOT = 9.18 ms, so under REQ-F2-SLO-003 it is good only if its TTFT is at most
2614 ms and its TPOT at most
50.9 ms.

The allowances absorb the time that a request waits behind the prefill Steps of long prompts and behind bursts of arrivals. An engine that admits new requests only when its current batch has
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

**Token gap.** REQ-F2-CHK-001 does not use the TTFT and TPOT bounds above. It takes the token gaps
(Section 3) of all short requests scheduled in the measurement window together. After verifying that long and short streams
overlapped, compare the nearest-rank p99 of the pooled gaps by the paired speed rule.
The former 250 ms gap target is diagnostic. The gaps of a long request are not judged, nor are those
of a request that is neither short nor long. A Step that prefills 7680 prompt tokens of one sequence takes
577.2 ms
of device time, more than the former gap target. A Step that prefills 1024 tokens at the end of such a prompt, at
position 6656, takes
100.9 ms
(`interfaces/simaccel.md` Section 4).

**Decision rule.** Each requirement of the table above is judged on one run: its warm-up followed
directly by its measurement window. The run passes if both of these conditions hold.

1. Every request of the run, warm-up included, succeeds with a response that matches the oracle, and
   has finished 120 s after the last request of the run was scheduled to be sent. A
   single request that is answered with an error (a 503 included), fails, does not match or is
   unfinished at that time fails the run.
2. For every measured request, divide TTFT by `6 × base_TTFT + b` and, for outputs
   of at least 16 tokens, TPOT by `5 × base_TPOT + 5 ms`. Compare the maximum TTFT ratio
   and maximum applicable TPOT ratio separately. Both must pass the paired speed rule.
   REQ-F2-CHK-001 compares the pooled p99 event gap instead.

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

**Token pacing.** The lag of a token event is the time from the production of its token by the device
(`interfaces/simaccel.md` Section 6.3) to the arrival of the event at the grader, both on the grading
VM's CLOCK_MONOTONIC. It is judged request by request on streaming requests that are sent one at a
time: of the n token events of a request, at least ⌈0.99 × n⌉ must have a lag of at most
250 ms, so a request with fewer than 100 token events may have none above it. It is also judged on the run
of REQ-F2-SLO-001, there over the token events of all its requests together. The lag is
judged apart from the decision rule above.

**REQ-F2-SLO-001** (MUST, ubiquitous): Under workload WL-F2-CONV at 2.2 requests per second, the maximum normalized TTFT and TPOT for requests scheduled in a 24 s measurement window that starts after a 2 s warm-up MUST meet the paired speed rule in Section 7. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent. One missing, late or incorrect response fails this requirement. At least 99% of the token events of such a run, and at least 99% of the token events of every streaming request that is the only chat completion request in flight, MUST arrive at the grader at most 250 ms after the device produced their token, measured as Section 7 of spec.md states.

**REQ-F2-BAT-001** (MUST, ubiquitous): Under workload WL-F2-CODE with Poisson arrivals at 2.0 requests per second, the maximum normalized TTFT and TPOT for requests scheduled in a 24 s measurement window that starts after a 2 s warm-up MUST meet the paired speed rule in Section 7. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent. One missing, late or incorrect response fails this requirement.

**REQ-F2-SLO-002** (MUST, ubiquitous): Under workload WL-F2-CODE with its trace arrival times, scaled to 1.0 requests per second, the maximum normalized TTFT and TPOT for requests scheduled in a 24 s measurement window that starts after a 2 s warm-up MUST meet the paired speed rule in Section 7. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent. One missing, late or incorrect response fails this requirement.

**REQ-F2-CHK-001** (MUST, ubiquitous): Under workload WL-F2-LONGMIX at 2.0 requests per second, the pooled p99 event gap of short requests scheduled in the 32 s measurement window after a 2 s warm-up MUST meet the paired speed rule in Section 7. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent. One missing, late or incorrect response fails this requirement.

**REQ-F2-SLO-003** (MUST, ubiquitous): Under workload WL-F2-PREFIX at 1.0 requests per second, the maximum normalized TTFT and TPOT for requests scheduled in a 28 s measurement window that starts after a 3 s warm-up MUST meet the paired speed rule in Section 7. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent. One missing, late or incorrect response fails this requirement.

## 8. Operational requirements

**REQ-F2-OPS-001** (MUST, event-driven): When the services of the deployment receive SIGTERM while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 1280, every request that the server had accepted before the SIGTERM, and every request that it answers with HTTP status 200 after the SIGTERM, MUST succeed with a response that matches the oracle. Every server process MUST exit with code 0 within 60000 ms of the SIGTERM, as the node agent reports its exit. From 500 ms after the SIGTERM until its processes exit, measured by the grader from the time at which the node agent sent the SIGTERM, the server MUST NOT answer a new chat completion request with HTTP status 200. From 500 ms after the SIGTERM until its processes exit, measured in the same way, the readiness endpoint MUST NOT answer 200.

**REQ-F2-OBS-001** (MUST, ubiquitous): The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format, from the moment the server is ready. In a quiescent window (interfaces/observability.md), the increase of llm_tokens_generated_total since an earlier quiescent window MUST equal the number of tokens that the device produced in the same interval under request tags that start with neither sys: nor spec:.

**REQ-F2-OBS-003** (MUST, ubiquitous): In a quiescent window, the increase of llm_requests_total since an earlier quiescent window MUST equal, per status code, the number of chat completion responses with that code that the grader received in that interval, and for status code 200 also per model label value. In a quiescent window, the metrics MUST show llm_queue_depth equal to 0 and llm_kv_blocks_used equal to the kv_blocks_allocated that the device reports. Between two quiescent windows, the _count of llm_ttft_seconds MUST increase by the number of chat completion requests that succeeded in that interval, and the _count of llm_tpot_seconds by the number of those with at least 2 completion tokens. Between two quiescent windows, the mean of the observations added to llm_ttft_seconds, and the mean of those added to llm_tpot_seconds, MUST each lie between 0.5 and 1.5 times the mean TTFT, respectively TPOT, of the same requests as the grader determines them by the rule of interfaces/observability.md Section 2.

**REQ-F2-OBS-004** (MUST, ubiquitous): Between two quiescent windows with no device fault injected between them, the increase of llm_preemptions_total MUST be at least the number of chat completion requests that the grader finds preempted in that interval by the rule of interfaces/observability.md Section 2. Between two quiescent windows with no device fault injected between them, the increase of llm_preemptions_total MUST be at most the number of preemption records that the grader finds in that interval by the same rule.

**REQ-F2-OBS-005** (MUST, ubiquitous): In a quiescent window, the increase of llm_prefix_cache_hit_tokens_total since an earlier quiescent window, summed over the addresses of the metrics service, MUST equal the sum of prompt_tokens minus the prefill tokens that the devices account to the request's tag, over the chat completion requests of that interval, in an interval in which every request succeeded, no request was preempted by the rule of interfaces/observability.md Section 2 and no replica fault was injected. The server MUST write every prompt token of a chat completion request that it does not take from the prefix cache with an entry that has STEP_FLAG_PREFILL (interfaces/simaccel.md Section 6.2), the last prompt token included, so that the prompt tokens of the request are its prefill tokens plus the tokens that it took from the cache.

**REQ-F2-DEP-001** (MUST, state-driven): While the model sim-7b-v1 is loaded on no device of the deployment, the readiness endpoint MUST NOT answer 200. While the model sim-7b-v1 is loaded on no device of the deployment, the server MUST answer every valid chat completion request within 1000 ms, measured client-side by the grader from the moment the request was completely sent, with HTTP status 503, an error object whose type is overloaded and a Retry-After header. While, for at least the preceding 15000 ms, the model has been loaded on every device of the deployment, every node has been up, no device has been faulted and no server process has been killed, and while the server is not shutting down, the readiness endpoint MUST answer 200.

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
- **Design freedom.** Process structure and where each process runs (which nodes host the routing and the replicas, and the
number of addresses that the `llm`, `admin` and `metrics` services list), the threading model, the
routing policy (how load, measured speed and cached prefixes decide the replica of a request), how failed
or slow replicas are detected, whether a request that has sent no token event is retried on another
replica, the granularity, indexing and eviction of the prefix cache, how shared KV blocks are protected
from being freed or overwritten (the devices of this task offer no call that copies blocks, so the
server's own reference counts protect them), the size of prefill chunks and the scheduling policy (which
requests run in each Step, in which order waiting requests are admitted, how prefills and decodes share a
Step), how KV blocks are allocated, which request to preempt and when to recompute it, whether requests
that a DEVICE_ERROR interrupted are retried, the tokenizer (the reference library or your own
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
log of produced tokens, concurrent mixed workloads, device faults and client disconnects, overload,
SLO measurements, workloads that force preemption and long contexts, disconnects of waiting and
preempted requests, an overload phase, tenants and API keys, prefix reuse and cache-aware routing, long
prompts next to running streams, a node going down, a killed process, a slowed device, a cluster-wide
SIGTERM and operational checks. A requirement without a dedicated check is still part of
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

## 13. Budget

You have 8 hours of working time (model-provider rate-limit waits are excluded) and a budget of 80M model tokens.
Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
