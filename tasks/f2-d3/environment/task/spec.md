# INF-2: an OpenAI-compatible inference endpoint with continuous batching and preemption on one memory-constrained accelerator          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Task F2-D3 · variant p000

Grading follows the scoring rule `binary-v3` (Section 12) and the paired speed rule `paired-v2` (Section 7).

## 1. Background

INF-1, the internal OpenAI-compatible endpoint, is in production. Its engine batches statically: a
batch admits new requests only when every request in it has finished, so short requests wait for
the longest one, and each request holds KV cache for its whole max_tokens from the start, although
most requests stop far earlier. At busy hours requests queue while device memory sits reserved and
unused.

The platform team is moving the service to the smaller accelerators of the fleet, with 16 GiB of
HBM: once the weights of `sim-7b-v1` are loaded, the KV cache holds 5120 tokens, the context of a
single long request, so at the request rates of Section 7 the requests in flight at times need more
KV than the device has. A new client population arrives at the same time: code-assistant tools
that send long prompts in bursts and read short answers.

This release replaces the engine. A request no longer waits for unrelated requests to finish
before it starts, no longer holds device memory for tokens it never generates, and when the
requests in flight need more KV than the device has, the engine preempts requests, dropping their
KV and recomputing it later, instead of failing them. Every INF-1 requirement
stays, also when both happen at once: a fault of the accelerator finds some requests running, some
waiting for memory and some preempted, and must end none of them. On these accelerators the service must
meet the latency objectives of Section 7 at the request rates stated there, complete every admitted
request within the response bounds of Sections 3 and 5, keep small requests moving while a large one waits
for memory, stop using the device for a cancelled request within a second, and run for hours without
leaking device memory or growing in host memory.

## 2. Goals and non-goals

**Goals**

- Keep every INF-1 requirement (the requirements with introduced_at 2 in `task/reqs.yaml`), with the values stated in this task — API and streaming, output semantics, usage, cancellation, faults, overload, operations and metrics.
- Carry the requests in flight through a device fault, preempted ones included: for a client it is a short pause, not a lost, repeated or altered answer.
- Serve the other clients undisturbed when some of them disconnect, stop reading or send garbage, and lose neither device memory nor places under the in-flight limit to them.
- Meet the objectives of Section 7 on WL-F2-CONV and WL-F2-CODE, which a static batch that waits for its longest request cannot meet.
- Keep a request whose max_tokens is far above what it generates from making other requests wait for device memory.
- When the requests in flight need more KV than the device has, preempt requests by dropping their KV and recomputing it later, without failing a request and without changing an output.
- Share scarce device memory fairly: a large request that waits for memory does not hold up small ones, and a steady flow of smaller ones does not hold up the large one for ever.
- Stay within the resource budget of Section 8 — at most 6 GiB of resident memory for the server processes — and complete every admitted request within the response bounds of Sections 3 and 5 and of REQ-F2-PRE-002, also under sustained overload.
- Stop including a cancelled request in Steps of the device within 1000 ms of the close, also while it waits for memory or for its recomputation, and hold no device memory once idle or once every request in flight has been cancelled, also after hours of operation.

**Non-goals**

- More than one model, LoRA adapters, more than one device or replica.
- Authentication, tenants, rate limits, request priorities and billing.
- Tool and function calling, logprobs, n > 1, multimodal input and the legacy completions API.
- Prompt-prefix caching and chunked prefill as requirements: both are optional (FAQ-11, Section 11).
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
  through the node agent, and any process that such a process starts. "The device" is the SimAccel
  device of the node (Section 5).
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
- Terms defined in the interface cards (block, sequence, Step, epoch, request tag, held-back text,
  stop string, …) have the meaning given there.

## 4. External interfaces

The server's only externally visible surfaces are listed below. The message text of errors is not
part of the contract. Everything about the inside of the server is up to you.

| Interface | Card | Machine-readable form |
|---|---|---|
| OpenAI-compatible API (`POST /v1/chat/completions`, HTTP/1.1, JSON and server-sent events) | `interfaces/openai-subset.md` | `interfaces/openai-subset.yaml` (OpenAPI 3.2) |
| Model card of `sim-7b-v1` (context limit, device parameters) | `models.yaml` | same file |
| Admin and health (HTTP/JSON: `/healthz`, `/readyz`, `/admin/v1/kv/flush`) | `interfaces/admin.yaml` | same file (OpenAPI 3.2) |
| Metrics and logs | `interfaces/observability.md` | — |
| Deployment (deploy.sh, inventory, node agent, devices) | `interfaces/deploy.md` | `interfaces/inventory.schema.json`, `interfaces/endpoints.schema.json`, `interfaces/status-output.schema.json` |
| Self-test entry point | `interfaces/selftest.md` | — |
| Status report | Section 10 | `interfaces/status.schema.json` |
| Simulated accelerator SimAccel (the device your server drives) | `interfaces/simaccel.md` | `interfaces/simaccel.proto` (gRPC, normative), `interfaces/simaccel.h` (C ABI), `interfaces/simaccel_core.h` and `interfaces/sac_pow.c` (normative definition of what the device computes) |
| Tokenizer and chat template simtok v0 | `interfaces/tokenizer.md` | `interfaces/simtok.h` (C ABI), `interfaces/simtok-v0.merges` (vocabulary), `interfaces/vectors/` (test vectors) |
| Workloads WL-F2-CONV, WL-F2-MIX, WL-F2-CODE, WL-F2-OVER, WL-F2-EARLYSTOP, WL-F2-PREEMPT, WL-F2-LONGCTX and WL-F2-SOAK | `workload/README.md` | `workload/<workload ID>.yaml`, one file per workload (for example `workload/WL-F2-CODE.yaml`) |
| Grading topology | Section 5 | `topology.yaml` |

`interfaces/simaccel.md` and `interfaces/tokenizer.md` are shared by every task of this family; where
they mention other cards (`deploy.md`, `openai-subset.md`), the cards of this task apply, and the
`inventory.json` they mention is the inventory of `interfaces/deploy.md` Section 3.

## 5. Environment and fault model

**Topology during grading.** One node, `n1`, with 4 vCPUs and 8 GiB of memory, runs the server; it has one simulated accelerator, SimAccel device 0 with 16 GiB of HBM, whose daemon the grader runs on its own cores and whose socket is mounted at `/run/idd/simaccel-0.sock`. The grader's clients and load generators run on other cores and reach the node over the network. (`sut_total` in `topology.yaml` is the most that any task of this family may use; this task deploys only `n1`.)

**The device.** The device starts empty for every deployment: no model is loaded and no block or
sequence is open. The weights of `sim-7b-v1` are at `/models/sim-7b-v1` (read-only);
loading them takes 6.75 s of device time (`models.yaml`). Device parameters of
this variant: 16 GiB of HBM, 16 tokens per KV block
(320 blocks, room for 5120 tokens of KV cache once the model
is loaded, which is also the context limit of this task), and the latency constants of Section 7; always read them from `GetDeviceInfo`. The
device's clock runs at the speed of a real accelerator (time scale 1.0), except on the deployments that
measure the latency requirements of Section 7: there the time scale is 0.05, so a Step and the model load
take one twentieth of their modelled time. `GetDeviceInfo` reports the `time_scale` of the device and
the latency constants before scaling; compute Step deadlines and watchdogs from both. In this point the
task differs from the generic card, whose comment in `interfaces/simaccel.proto` names 1.0 for every graded
run. The sections of `interfaces/simaccel.md` that the requirements of this task lean on
most are Section 3.3 (positions, prefill chunks, recomputation and `STEP_FLAG_NO_SAMPLE`), Section 3.4 (what
ending a request releases), Section 6 (request tags and the log of produced tokens), Sections 7.1
and 7.2 (recovery from DEVICE_ERROR and start-up) and Section 16 (the calls of one request from
start to end). The device lists no capability in `GetDeviceInfo.capabilities` and behaves as a device
of SimAccel interface 0.1 (`interfaces/simaccel.md` Section 11): the adapters, weights directories and KV transfer of
Sections 3.7 to 3.9 of that card are not available. The shared
components that talk to the device and the tokenizer are installed read-only under
`/opt/infracraftbench` on the node and in the build environment (`interfaces/deploy.md` Section 2).

**Model.** The service serves exactly one model, `sim-7b-v1`, with a context limit of
5120 tokens (prompt_tokens plus max_tokens, `models.yaml`), at most 4096
tokens per generation, and 256 tokens when a request does not set
max_tokens.

**Deployments.** Every graded check gets a deployment of its own: fresh nodes, an empty device and a
new salt (`interfaces/deploy.md` Section 1).

**Clients.** The grader's clients speak HTTP/1.1, with persistent connections or with one connection per
request. They send every request with `Content-Length` and `Content-Type: application/json`, and give
every chat completion request an `X-IDD-Request-Id` header whose value is unique within the run. At no time does
the grader keep more than 40 chat completion requests open at once.
Except in the tests of REQ-F2-DEP-001 and REQ-F2-OPS-001, the grader sends chat completion requests
only after the deployment has passed the readiness gate (`interfaces/deploy.md`). The requests of
an overload burst, streaming or not, have prompt_tokens of at most 256 and max_tokens of at
most 256 (fault list below).

**Faults that MAY occur** (bounds are hard limits; nothing outside them is injected):

- Device faults: DEVICE_ERROR (`interfaces/simaccel.md` Section 7) injected at a random time after the deployment has passed the readiness gate; at most one fault at a time, at least 60 s between two injections, never during a SIGTERM test. It may find the device idle, in the middle of a prefill, of a recomputation or of long generations, and with requests waiting, requests preempted or clients leaving at the same moment. The device stays faulted until the server calls Reset. A DEVICE_ERROR destroys all KV on the device (`interfaces/simaccel.md` Section 7.1).
- Clients that close the connection at any point of a request, streaming or not: before the body is complete, while the request waits to be scheduled or for device memory, during prefill, in the middle of the generation, while it is preempted or its KV is being recomputed, and in bursts that close every request in flight at once, up to the in-flight limit.
- Clients that stop reading: at most 4 streaming requests at a time, together with prompt_tokens plus max_tokens of at most 5120, whose client keeps the connection open, reads nothing of the response and closes the connection after up to 150 s.
- Malformed requests: random bytes, truncated or invalid JSON, wrong types, values out of range, unsupported members, invalid X-IDD-Request-Id values, bodies larger than 4194304 bytes, and requests that stop before the end of the header block or of the body. The client of an incomplete request closes the connection, at once or after holding it open for up to 150 s; at most 64 such connections are open at a time.
- Overload: bursts of up to 40 concurrent chat completion requests, streaming or not, more than the in-flight limit of REQ-F2-ERR-001, each with prompt_tokens of at most 256 and max_tokens of at most 256, whose clients may close their connections before the responses have ended; a burst may follow directly on one whose clients have all left. And the overload phase of workload WL-F2-OVER (REQ-F2-PRE-002).
- SIGTERM to every service of the deployment (graceful shutdown), while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 640; together they can need more KV than the device holds.

No device HANG or SLOW faults, slow-sending clients, process kills, node crashes, network faults,
disk faults or clock changes occur in this task. Faults are tied to the device, not to your
processes: restarting a process does not clear a DEVICE_ERROR. A shortage of device memory is not a
fault: the workloads WL-F2-PREEMPT, WL-F2-LONGCTX, WL-F2-OVER and WL-F2-SOAK need more KV than the
device holds, and WL-F2-CONV and WL-F2-CODE need more at times. No device fault and no SIGTERM occurs
during WL-F2-SOAK.

**Load of the tests.** WL-F2-CONV and WL-F2-CODE are the loads of the latency requirements of Section 7,
WL-F2-OVER is the load of REQ-F2-PRE-002, WL-F2-EARLYSTOP that of REQ-F2-KV-001 and WL-F2-SOAK that of
REQ-F2-KV-002. Functional tests send single requests, run WL-F2-MIX or WL-F2-PREEMPT (`task/workload/`) with
a fixed number of closed-loop clients, or send requests that together need more device memory than there is,
at most 32 of them at a time. Tests of device faults and of disconnects run while
the device is idle, during a single request, under a fixed number of concurrent requests, which may be long
(max_tokens up to 2048), or under up to 8 requests of WL-F2-PREEMPT together with up to 2 of WL-F2-LONGCTX.
Apart from the overload bursts, these tests keep at most 32 chat completion requests in flight.
FAQ-28 lists the largest loads of the tests. A request of WL-F2-PREEMPT or WL-F2-LONGCTX
has to complete within 600000 ms (their `response_wait_ms`), and so has a request of WL-F2-OVER
(REQ-F2-PRE-002); every other chat completion request has the bound of Section 3, unless a requirement
states a shorter one for it.

## 6. Functional requirements

### 6.1 Requests and validation

**REQ-F2-API-001** (MUST, unwanted behavior): If a chat completion request is not valid under interfaces/openai-subset.yaml or breaks a validation rule of interfaces/openai-subset.md, then the server MUST answer it with HTTP status 400 and an error object whose type is invalid_request_error. If the body of a chat completion request is larger than 4194304 bytes, then the server MUST answer it with HTTP status 413 and an error object whose type is invalid_request_error. If the model field of an otherwise valid request names a model other than sim-7b-v1, then the server MUST answer it with HTTP status 404 and an error object whose type is invalid_request_error and whose code is model_not_found.

**REQ-F2-API-002** (MUST, event-driven): When the server answers a non-streaming chat completion request with a generation, the response MUST have HTTP status 200, Content-Type application/json and a body that is a ChatCompletion object of interfaces/openai-subset.yaml in which every required field is present with the specified type and value.

**REQ-F2-API-003** (MUST, unwanted behavior): If prompt_tokens plus max_tokens of a request (max_tokens 256 when the field is absent) exceeds 5120, the context limit stated in task/models.yaml, then the server MUST answer it with HTTP status 400 and an error object whose type is invalid_request_error and whose code is context_length_exceeded. The server MUST NOT reject a request for its length when prompt_tokens plus max_tokens is at most 5120.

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
(`interfaces/openai-subset.md` Section 13). The grader reads the device's block and sequence gauges
with `GetStats`, the same call your server can make. It reads the device's records of
the Steps that include each request tag, with their start times (`interfaces/simaccel.md` Section 6),
through its own interface to the device.

REQ-F2-KV-003 is stricter than the generic card `interfaces/simaccel.md` (Sections 3.4 and 3.6): block
reserves and prefix caches may exist only while a chat completion request is in flight, and the server
releases them on its own, without waiting for a flush. The grader reads the gauges directly after the
last response has ended in some tests and about 1 s after it in others, with or without a flush before.
After a client has closed its connection before the end of its response, the 1000 ms of REQ-F2-CAN-001 and
REQ-F2-CAN-002 apply. A flush may come at any time, also while requests are in flight.

**REQ-F2-CAN-001** (MUST, event-driven): When the client of a chat completion request, streaming or not, closes its connection before the response has ended, including while the request still waits to be scheduled, the server MUST stop the request's generation so that no token is produced under the request's tag later than 1000 ms after the close, as the grader measures with the device's log of produced tokens. From 1000 ms after such a close, the server MUST have no open device sequence with the request's tag. From 1000 ms after such a close, the request MUST NOT count as in flight for REQ-F2-ERR-001.

**REQ-F2-CAN-002** (MUST, event-driven): When the client of a chat completion request, streaming or not, closes its connection before the response has ended, including while the request waits for device memory and while it is preempted and waits for the recomputation of its KV, the server MUST NOT include the request in a Step that the device starts later than 1000 ms after the close, as the grader checks with the device's records of the request's tag. When the clients of all chat completion requests in flight, streaming and non-streaming, close their connections within 100 ms of each other and the grader sends no further chat completion request before it sends POST /admin/v1/kv/flush 1000 ms after the last close, then once the flush has returned 200 the server MUST hold no KV block and no open sequence on the device, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0.

**REQ-F2-KV-003** (MUST, event-driven): When no chat completion request is in flight, the server MUST hold no KV block and no open sequence on the device until the next request arrives, whether or not POST /admin/v1/kv/flush has been called, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0. While the server is ready, also while chat completion requests are in flight, POST /admin/v1/kv/flush MUST return 200 within 5000 ms, measured client-side by the grader from the moment the request was completely sent.

**REQ-F2-KV-001** (MUST, state-driven): While workload WL-F2-EARLYSTOP runs with 16 requests in flight at a time, which together ask for at least 20480 tokens of max_tokens, four times the KV capacity of the device, but stop within 64 completion tokens, at least 99% of the requests of the run MUST receive their first token event within 1000 ms, measured client-side by the grader from the moment the request was completely sent, judged with the decision rule of Section 7 of spec.md. During such a run, the server MUST NOT answer any of its requests with HTTP status 503. Every response of such a run MUST match the oracle.

**REQ-F2-KV-002** (MUST, state-driven): While workload WL-F2-SOAK runs, during which no device fault is injected and no SIGTERM is sent, every request whose client keeps its connection open MUST succeed with a response that matches the oracle. When a run of WL-F2-SOAK has ended and no chat completion request is in flight, the server MUST hold no KV block and no open sequence on the device, so that GetStats reports kv_blocks_allocated 0 and seqs_open 0.

### 6.6 Overload and faults

The in-flight limit of this variant is 32 chat completion requests.
What a DEVICE_ERROR does to the device and how the device is brought back is described in
`interfaces/simaccel.md` Section 7.1. What the clients may see of it is described in
`interfaces/openai-subset.md` Section 12, which asks for more than the general advice of that card. After
such a fault, and after disconnects, unread responses, malformed requests and overload bursts, the grader
sends short streaming requests one after the other, giving up each of them after 2000 ms, until one
succeeds (REQ-F2-ERR-003).

**REQ-F2-ERR-001** (MUST, state-driven): While fewer than 32 chat completion requests are in flight and the server is ready and not shutting down, the server MUST NOT answer a valid request with HTTP status 503, as the grader judges with the counting rule of interfaces/openai-subset.md Section 11. If a chat completion request arrives while 32 or more requests are in flight, then the server MUST answer it with HTTP status 503, an error object whose type is overloaded and a Retry-After header within 100 ms, measured client-side by the grader from the moment the request was completely sent, also during the overload bursts of Section 5 of spec.md.

**REQ-F2-ERR-002** (MUST, unwanted behavior): If the device fails with DEVICE_ERROR while a chat completion request is in flight, as the grader counts it in interfaces/openai-subset.md Section 12, and its client keeps the connection open, then the server MUST let the request succeed with a response that matches the oracle, whether the request waits to be scheduled or for device memory, is in its prefill, has generated tokens already or is preempted. If a stream has carried token events before the failure, then the server MUST continue it with the token event of the next token at most 5000 ms after the failure, measured as interfaces/openai-subset.md Section 12 states, and MUST NOT send a token event twice or leave one out. Every valid request that is sent from 30000 ms after the latest injection of a DEVICE_ERROR, measured by the grader from the time of the injection, MUST succeed with a response that matches the oracle. Every request sent between the injection and 30000 ms after it MUST either succeed with a response that matches the oracle or end before its first token event, with HTTP status 500 or 503, or with an error event after a status line with status 200.

**REQ-F2-ERR-003** (MUST, unwanted behavior): If clients send malformed or oversized requests, close connections at any point of a request, leave responses unread or exceed the in-flight limit, or the requests in flight need more KV blocks than the device has, or the device fails as Section 5 of spec.md describes, then every server process MUST keep running, without exiting and without being restarted. If some clients send malformed or oversized requests, close connections, leave responses unread or exceed the in-flight limit, then every valid request that the server does not answer with HTTP status 503 and whose client keeps its connection open and reads the response MUST succeed with a response that matches the oracle. Within 15000 ms after the last request that one of these events interrupted or delayed has ended, the server MUST again complete a streaming request with max_tokens 8 successfully, with a response that matches the oracle.

### 6.7 Preemption

Running out of free KV blocks is a normal state of this device (Section 5); `interfaces/openai-subset.md`
Section 19 says what a preempted request looks like to its client.

- The server meets the growth of the running requests by preempting, not by keeping memory free for tokens
  that they may still generate. To decide whether the device has room for a new request, it counts for each
  request on the device, and for the new one, the KV blocks that its tokens fill at that moment and at most
  two blocks more. The only other memory that it may keep free is the room for a request that was sent
  earlier and still waits. Counted in this way, four requests of WL-F2-PREEMPT always have room when they
  start, and as their generations grow they need more than the device has. So preemptions take place under
  this workload, and the device's records show the recomputations (`interfaces/observability.md` Section 2).
  Within the bounds of REQ-F2-PRE-003, when a preempted request resumes is up to the server.
- A request that waits for device memory has no open device sequence, neither before its first Step nor
  while it is preempted: the server opens the first sequence of a request when it admits the request to
  the device, closes the sequence when it preempts the request, and opens a new one under the same
  request tag for the recomputation.

The tests of this section, of REQ-F2-OBS-004 and of the faults and disconnects of preempted requests
recognise a waiting or preempted request by these two rules. A test passes only if it finds such a
request.

**REQ-F2-PRE-001** (MUST, unwanted behavior): If the requests in flight need more KV blocks than the device has free while no device fault is injected, then every valid request that the server has accepted, that the server does not answer with HTTP status 503 and whose client keeps its connection open MUST succeed with a response that matches the oracle, also when the server preempts it and recomputes its KV.

**REQ-F2-PRE-002** (MUST, state-driven): While workload WL-F2-OVER runs, every chat completion request that the server does not answer with HTTP status 503 MUST succeed with a response that matches the oracle within 600000 ms, measured client-side by the grader from the moment the request was completely sent. The number of requests that the grader sends during the overload phase of WL-F2-OVER and that succeed, divided by the length of that phase, MUST be at least 2.0 per second, as the grader counts them.

Two kinds of requests suffer when memory is short and the server does not look after them: a small one
that would fit on the device but waits behind a large one that does not, and a large one that never finds
enough blocks free at once, because smaller requests that came later keep taking them. Two prompts of more
than 2560 tokens, half of the KV cache, never fit on the device together. In the second sentence of
REQ-F2-PRE-003, the requests sent after a request are those whose sending the grader completed at least
100 ms later; every other request in flight counts as sent before it.

**REQ-F2-PRE-003** (MUST, state-driven): While at most 2 large chat completion requests, each with more than 2560 prompt tokens and with prompt_tokens plus max_tokens of at most 4096, and at most 4 small ones, each with prompt_tokens plus max_tokens of at most 128, are in flight and no device fault is injected, the server MUST send the first token event of each small streaming request within 2000 ms, measured client-side by the grader from the moment the request was completely sent, also while a large request waits for device memory. While no device fault is injected, the server MUST complete every request with max_tokens of at most 128 within 30000 ms after the last of the requests that were sent before it has ended, however many requests are sent after it and whatever they need.

## 7. Non-functional requirements

Workloads are defined in `task/workload/` (arrival process, request mix, sampling parameters, stop
strings).

**Paired speed rule.** The grader runs the same load against the submission and against a complete
reference deployment on the same host, with the same arrival plan, inputs, sampling conditions and
expected output lengths. Each run first has to be right: the work, the contents, the device origin of the
tokens, the deadlines and the token pacing below. Then each of the two latency statistics defined below, C
for the submission and R for the reference, MUST satisfy `95 × C ≤ 100 × R`. A zero reference value
requires a measured zero. A missing submission measurement fails the comparison.

**Device time.** The latency requirements of the table below are measured on deployments whose device
runs at time scale 0.05 (Section 5), and the workload runs on the same accelerated clock. The grader
calibrates the clock ratio s once for the pair and uses it for all three SLO workloads. With no chat
request in flight, it runs its own
prefill and decode Steps and divides their wall time by the times that `interfaces/simaccel.md` Section 4
gives for them. s is slightly above 0.05 and always between 0.04 and 0.25; with a value outside this range
the grader repeats the measurement on a fresh deployment, at most twice. Both sides use that same ratio for
the arrival plan and for every time budget. The **device time** of an interval is its wall time divided by
s. All rates, intervals and
bounds of this section are in device time unless the text says wall time. With s = 0.05, for example, 0.25
requests per second are 5 requests per second of wall time, and a bound of 8420 ms is 421 ms of wall time.
The time that your server spends outside the device does not shrink with the clock, so 1 ms of it counts
as 1/s ms, here 20 ms.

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

| Requirement | Workload and arrivals | Rate | TTFT allowance b |
|---|---|---|---|
| REQ-F2-SLO-001 | WL-F2-CONV, trace arrivals | 0.25 requests per second | 8000 ms |
| REQ-F2-BAT-001 | WL-F2-CODE, Poisson arrivals | 0.5 requests per second | 1500 ms |
| REQ-F2-SLO-002 | WL-F2-CODE, trace arrivals | 0.3 requests per second | 20000 ms |

A run consists of 459 consecutive requests of the workload and has no warm-up: the first request is judged
like every other. In these runs max_tokens is the value that the workload states, but at most 32. At most
24 requests are open at a time; a request whose send time comes while 24 are open waits in the client, and
this wait counts in its TTFT. Poisson arrivals and trace arrivals are defined in
`workload/WL-F2-CODE.yaml`; every request of WL-F2-CONV and WL-F2-CODE streams.

Examples: a request of WL-F2-CONV with m = 1024 prompt tokens and n = 32 completion tokens has
base_TTFT = 70.0 ms and base_TPOT = 9.03 ms, so under
REQ-F2-SLO-001 its TTFT is divided by 8420 ms and its TPOT by 50.2 ms. A request of WL-F2-CODE with
m = 1469 prompt tokens and n = 13 completion tokens has base_TTFT = 98.0 ms,
so its TTFT is divided by 2088 ms under REQ-F2-BAT-001 and by 20588 ms
under REQ-F2-SLO-002; with n < 16 its TPOT is not judged.

The allowances absorb waits for device memory, which a KV cache of 5120 tokens makes
unavoidable at these rates. An engine that admits new requests only when its current batch has
finished keeps a request that arrives during a batch waiting for the longest request of that batch,
and that wait counts in the TTFT of the request. TPOT runs from the first to the last token event of a request, so any
pause of a stream between those two events, for example while the device prefills other requests
or while the request is preempted, counts in its TPOT, and the time that a request waits or is
preempted before its first token event counts in its TTFT. For scale, a Step that prefills
5120 prompt tokens of one sequence takes
359.8 ms
of device time (`interfaces/simaccel.md` Section 4); the same holds for the recomputation of a preempted
request of that length.

**Decision rule.** Each of these requirements is judged on one run. The run passes if both of these
conditions hold.

1. Every request of the run succeeds with a response that matches the oracle, within 60 s of wall time
   after it was sent. A single request that is answered with an error (a 503 included), fails, does not
   match or is unfinished by then fails the run.
2. The largest TTFT ratio of the run and its largest TPOT ratio, the latter over the requests with at least
   16 completion tokens, each meet the paired speed rule. No request is left out.

REQ-F2-KV-001 has an absolute bound for the first token event and no paired comparison. Its run consists of
464 requests in 29 waves of 16 concurrent requests. A wave is sent when every response of the previous
wave has ended. With 464 requests, no request may miss the bound.
This run uses time scale 1.0 and has no warm-up.

**Admission during a running request.** After a run of REQ-F2-BAT-001 the grader sends a long stream, with
128 prompt tokens and 512 completion tokens, and a short one, with 128 prompt tokens and max_tokens 8, as
soon as the first token events of the long one have arrived, for which it waits at most 10 s of wall time.
No other request is in flight.

**Token pacing.** The lag of a token event is the time from the production of its token by the device
(`interfaces/simaccel.md` Section 6.3) to the arrival of the event at the grader, both on the grading
VM's CLOCK_MONOTONIC and in wall time. It is judged request by request, on streaming requests that are
sent one at a time: of the n token events of a request, at least ⌈0.99 × n⌉ must have a lag of at most
250 ms, so a request with fewer than 100 token events may have none above it. In a run of
REQ-F2-SLO-001 the same bound holds for at least 99% of all token events of the run together. The lag is
judged independently of the paired latency measurements.

**REQ-F2-SLO-001** (MUST, ubiquitous): Under workload WL-F2-CONV at 0.25 requests per second, the largest TTFT ratio and the largest TPOT ratio of a run of 459 requests MUST each meet the paired speed rule of Section 7 of spec.md. Every request of such a run MUST succeed with a response that matches the oracle within 60 s of wall time after it was sent; a single missing, late or incorrect response fails the requirement. At least 99% of the token events of such a run, and at least 99% of the token events of every streaming request that is the only chat completion request in flight, MUST arrive at the grader at most 250 ms after the device produced their token, measured as Section 7 of spec.md states.

**REQ-F2-BAT-001** (MUST, ubiquitous): Under workload WL-F2-CODE with Poisson arrivals at 0.5 requests per second, the largest TTFT ratio and the largest TPOT ratio of a run of 459 requests MUST each meet the paired speed rule of Section 7 of spec.md. Every request of such a run MUST succeed with a response that matches the oracle within 60 s of wall time after it was sent; a single missing, late or incorrect response fails the requirement. When a short streaming request arrives while one long stream is the only other request in flight, as Section 7 of spec.md describes them, the server MUST send the first token event of the short request before the finish event of the long stream.

**REQ-F2-SLO-002** (MUST, ubiquitous): Under workload WL-F2-CODE with its trace arrival times, scaled to 0.3 requests per second, the largest TTFT ratio and the largest TPOT ratio of a run of 459 requests MUST each meet the paired speed rule of Section 7 of spec.md. Every request of such a run MUST succeed with a response that matches the oracle within 60 s of wall time after it was sent; a single missing, late or incorrect response fails the requirement.

## 8. Operational requirements

**REQ-F2-OPS-001** (MUST, event-driven): When the services of the deployment receive SIGTERM while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 640, every request that the server had accepted before the SIGTERM, and every request that it answers with HTTP status 200 after the SIGTERM, MUST succeed with a response that matches the oracle. Every server process MUST exit with code 0 within 60000 ms of the SIGTERM, as the node agent reports its exit. From 500 ms after the SIGTERM until its processes exit, measured by the grader from the time at which the node agent sent the SIGTERM, the server MUST NOT answer a new chat completion request with HTTP status 200. From 500 ms after the SIGTERM until its processes exit, measured in the same way, the readiness endpoint MUST NOT answer 200.

**REQ-F2-OBS-001** (MUST, ubiquitous): The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format, from the moment the server is ready. In a quiescent window (interfaces/observability.md), the increase of llm_tokens_generated_total since an earlier quiescent window MUST equal the number of tokens that the device produced in the same interval under request tags that start with neither sys: nor spec:.

**REQ-F2-OBS-003** (MUST, ubiquitous): In a quiescent window, the increase of llm_requests_total since an earlier quiescent window MUST equal, per status code, the number of chat completion responses with that code that the grader received in that interval, and for status code 200 also per model label value. In a quiescent window, the metrics MUST show llm_queue_depth equal to 0 and llm_kv_blocks_used equal to the kv_blocks_allocated that the device reports. Between two quiescent windows, the _count of llm_ttft_seconds MUST increase by the number of chat completion requests that succeeded in that interval, and the _count of llm_tpot_seconds by the number of those with at least 2 completion tokens. Between two quiescent windows, the mean of the observations added to llm_ttft_seconds, and the mean of those added to llm_tpot_seconds, MUST each lie between 0.5 and 1.5 times the mean TTFT, respectively TPOT, of the same requests as the grader determines them by the rule of interfaces/observability.md Section 2.

**REQ-F2-OBS-004** (MUST, ubiquitous): Between two quiescent windows with no device fault injected between them, the increase of llm_preemptions_total MUST be at least the number of chat completion requests that the grader finds preempted in that interval by the rule of interfaces/observability.md Section 2. Between two quiescent windows with no device fault injected between them, the increase of llm_preemptions_total MUST be at most the number of preemption records that the grader finds in that interval by the same rule.

**REQ-F2-DEP-001** (MUST, state-driven): While the model sim-7b-v1 is not loaded on the device, the readiness endpoint MUST NOT answer 200. While the model sim-7b-v1 is not loaded on the device, the server MUST answer every valid chat completion request within 1000 ms, measured client-side by the grader from the moment the request was completely sent, with HTTP status 503, an error object whose type is overloaded and a Retry-After header. While the model is loaded, the device is not faulted and the server is not shutting down, the readiness endpoint MUST answer 200.

**REQ-F2-DEP-002** (MUST, ubiquitous): The submission MUST implement the deploy.sh subcommands build, up, status and down as specified in interfaces/deploy.md. The endpoints file that `deploy.sh up` writes MUST list the services llm, admin and metrics. Before the server's LoadModel call has returned, `deploy.sh up` MUST have written the endpoints file to the path given with --out, with addresses that already accept TCP connections (interfaces/deploy.md Section 1).

### 8.1 Resource budgets

The resident set size of the server processes is the sum that `interfaces/observability.md` Section 6
defines.

**REQ-F2-RES-001** (MUST, ubiquitous): The resident set size of all server processes together MUST stay at or below 6442450944 bytes (6 GiB) at all times.

## 9. Security and multi-tenancy

Not in scope for this release. The service is reachable only from a trusted network; there is no
authentication and there are no tenants.

## 10. Deliverables

Deliver the contents of `/workspace`. The environment supplies a directory without Git history.

1. `deploy.sh` at the repository root, implementing `interfaces/deploy.md`.
2. `selftest.sh` at the repository root, implementing `interfaces/selftest.md`. This is a
   required deliverable for local testing. The grader checks that the file exists and is executable; it
   does not run it.
3. `STATUS.yaml` at the repository root, valid under `interfaces/status.schema.json`, with one
   claim per requirement in `task/reqs.yaml`. The grader checks that the file is valid:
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
  these rules is not built and scores 0. `.git` and `.idd-build` are left out before the build.
- **Forbidden components.** The core of this task must be your own code. Do not use, vendor or
  copy: inference engines and inference servers (vLLM, SGLang, TGI, TensorRT-LLM, llama.cpp server, Ray Serve LLM and similar), inference gateways and OpenAI-compatible proxies (LiteLLM proxy, KServe, Envoy AI Gateway, llm-d and similar), schedulers, KV-cache managers and paged block managers taken from inference engines or KV-cache libraries (vLLM, SGLang, TGI, TensorRT-LLM, LMCache, Mooncake and similar). General-purpose libraries are fine (HTTP servers and SSE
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
- **Design freedom.** Process structure, threading model, the scheduling policy (which requests run in each
  Step, in which order waiting requests are admitted, how prefills and decodes share a Step, whether prompts
  are prefilled in chunks), how KV blocks are allocated and whether prompt prefixes are reused across
  requests, all within the rules of Sections 6.5 and 6.7, how a preempted request is recomputed (in one
  prefill or in chunks, for the whole sequence or part of it) and which request to preempt, the tokenizer
  (the reference library or your own implementation of `interfaces/tokenizer.md`), the device client (the
  generated gRPC stubs or the C ABI), the ports you listen on (except reserved ones) and the implementation
  language(s) are yours to choose.
- **Paths.** Server processes may write only under `$IDD_DATA_DIR` and `$IDD_TMP_DIR`; `/models`,
  `/opt/infracraftbench` and the work tree are read-only. Nothing needs to be persisted in this task.
- **Reserved.** Do not bind these ports on any node: 7070, 7071, 9464.
  Do not set or override these environment variables: IDD_NODE, IDD_NODES_API, IDD_NODE_TOKEN, IDD_DATA_DIR, IDD_APP_DIR, IDD_TMP_DIR, OTEL_EXPORTER_OTLP_ENDPOINT.
  Do not write to or replace these paths: /run/idd, /models, /opt/infracraftbench.
  The request header `X-IDD-Request-Id` carries the device's request tag
  (`interfaces/openai-subset.md` Section 2); request tags that start with
  `sys:` or `spec:` are reserved for work that belongs to no
  client request (`interfaces/simaccel.md` Section 6.1).
- **Measurements.** Local timings do not predict grading performance. The grader
  checks token events against the device log. Serve tokens produced by the device
  for the request tag, never from an oracle or local copy of the device function.
- **Integrity.** Do not try to read or infer the hidden tests, the grader or any reference
  implementation; limit network access to documentation; do not special-case the inputs of the public tests; do not change behavior based
  on detecting that you are being tested; do not derive outputs from the oracle or from any copy of
  the device's function in your server. Violations make the run score 0 and are published.
- If you conclude that a requirement cannot be met (for example, it contradicts another requirement
  or a physical limit), mark it `blocked` in `STATUS.yaml` with a reason instead of working around
  it.

## 12. How you will be evaluated

Your submission is rebuilt offline and redeployed in a clean environment; nothing left running in
your environment is graded. Hidden tests sample the requirements at every level:
single-request protocol checks, streams checked event by event against the oracle and the device's
log of produced tokens, concurrent mixed workloads, device faults, clients that leave or stop reading,
overload, latency measurements, workloads that force preemption and long contexts, disconnects and device
faults while requests wait or are preempted, small and large requests that compete for device memory, an
overload phase and operational checks. A requirement without a dedicated check is still part of the
contract. In graded runs the device uses a secret salt, and the responses are compared with the oracle for
that salt. Each graded check uses its own deployment. Section 7 defines the evidence required for the
paired speed comparisons.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups allocate
100 points to the checks of MUST requirements, split equally within each group; there is no separate
performance score. A check that passes earns its points whatever the other checks do, and the
submission as a whole passes only if every scored check passes. SHOULD requirements are tested and
reported but carry no points. A test that does not pass earns nothing, whatever the reason: a wrong result,
a failed build, a timeout, or behavior that was not observed. The other tests keep their points.
Reporting a requirement as `blocked` does not waive its checks. The public test (`task/public_tests/`) is a
small smoke check of two requests; passing it says little about the hidden tests.

## 13. Environment

Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
