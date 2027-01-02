# INF-1: an internal OpenAI-compatible inference endpoint for one model on one accelerator          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Task F2-D2 · variant p000

Grading follows the scoring rule `binary-v3` (Section 12) and the paired speed rule `paired-v2` (Section 7).

## 1. Background

Internal teams call hosted LLM APIs from scripts, evaluation pipelines and developer tools. To
keep data in-house and costs predictable, the platform team is bringing up its own inference
endpoint on the company's accelerators. Clients already speak the OpenAI Chat Completions API, so
the endpoint implements an OpenAI-compatible subset, streaming included. INF-1
serves one model, `sim-7b-v1`, on one accelerator.

The accelerators in this environment are simulated (SimAccel, `interfaces/simaccel.md`): they
hold model weights and a KV cache in device memory, run batched prefill and decode steps with the
latency of a real accelerator, and sample each token deterministically from the content of its
sequence. A golden model, the oracle, computes the exact expected output of any request; the
platform team diffs its endpoint against it token by token, as inference engineers check a new
engine against a reference implementation.

Batch tools stream long answers and prioritize sustained throughput and a steady token pace.
An interrupted answer can cost a tool the whole job, so requests in flight must survive a device fault.
Section 7 defines the joint latency comparison. Usage numbers feed internal chargeback,
so they must be exact.

## 2. Goals and non-goals

**Goals**

- Serve the OpenAI-compatible subset of `interfaces/openai-subset.md` for `sim-7b-v1` on one SimAccel device, non-streaming and streaming, with outputs that match the oracle token for token.
- Stream each token in its own event once the device has produced it, holding back only the text that incomplete UTF-8 characters and possible stop strings require, with UTF-8 and stop strings handled exactly.
- Report usage exactly, in agreement with the device's own accounting.
- Share the device among concurrent requests so that the service meets the throughput and latency objective of Section 7, and shed load beyond the in-flight limit.
- Carry the requests in flight through a device fault: for a client it is a short pause, not a lost, repeated or altered answer.
- Serve the other clients undisturbed when some of them disconnect, stop reading or send garbage, and lose neither device memory nor places under the in-flight limit to them.
- Be operable from day one — health and readiness endpoints, Prometheus metrics, graceful shutdown and a scripted deployment.

**Non-goals**

- More than one model, LoRA adapters, more than one device or replica.
- Authentication, tenants, rate limits and billing.
- Tool and function calling, logprobs, n > 1, multimodal input and the legacy completions API.
- Interactive time-to-first-token objectives: the latency objective of this release leaves room for an engine that admits new requests only when its current batch has finished.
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
  unless a requirement or an interface card states another bound; a response that comes later counts
  as a failure.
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
| Workloads WL-F2-CONV and WL-F2-MIX | `workload/README.md` | `workload/WL-F2-CONV.yaml`, `workload/WL-F2-MIX.yaml` |
| Grading topology | Section 5 | `topology.yaml` |

`interfaces/simaccel.md` and `interfaces/tokenizer.md` are shared by every task of this family; where
they mention other cards (`deploy.md`, `openai-subset.md`), the cards of this task apply, and the
`inventory.json` they mention is the inventory of `interfaces/deploy.md` Section 3.

## 5. Environment and fault model

**Topology during grading.** One node, `n1`, with 4 vCPUs and 8 GiB of memory, runs the server; it has one simulated accelerator, SimAccel device 0 with 24 GiB of HBM, whose daemon the grader runs on its own cores and whose socket is mounted at `/run/idd/simaccel-0.sock`. The grader's clients and load generators run on other cores and reach the node over the network. (`sut_total` in `topology.yaml` is the most that any task of this family may use; this task deploys only `n1`.)

**The device.** The device starts empty for every deployment: no model is loaded and no block or
sequence is open. The weights of `sim-7b-v1` are at `/models/sim-7b-v1` (read-only);
loading them takes 6.75 s of device time (`models.yaml`). Device parameters of
this variant: 24 GiB of HBM, 16 tokens per KV block
(1344 blocks, room for 21504 tokens of KV cache once the model
is loaded), and the latency constants of Section 7; always read them from `GetDeviceInfo`. The
device's clock runs at the speed of a real accelerator (time scale 1.0). The sections of `interfaces/simaccel.md` that the requirements of this task lean on
most are Section 3.3 (positions, prefill chunks and `STEP_FLAG_NO_SAMPLE`), Section 3.4 (what
ending a request releases), Section 6 (request tags and the log of produced tokens), Sections 7.1
and 7.2 (recovery from DEVICE_ERROR and start-up) and Section 16 (the calls of one request from
start to end). The device lists no capability in `GetDeviceInfo.capabilities` and behaves as a device
of SimAccel interface 0.1 (`interfaces/simaccel.md` Section 11): the adapters, weights directories and KV transfer of
Sections 3.7 to 3.9 of that card are not available. The shared
components that talk to the device and the tokenizer are installed read-only under
`/opt/infracraftbench` on the node and in the build environment (`interfaces/deploy.md` Section 2).

**Model.** The service serves exactly one model, `sim-7b-v1`, with a context limit of
8192 tokens (prompt_tokens plus max_tokens, `models.yaml`), at most 4096
tokens per generation, and 256 tokens when a request does not set
max_tokens.

**Deployments.** Every graded check gets a deployment of its own: fresh nodes, an empty device and a
new salt (`interfaces/deploy.md` Section 1).

**Clients.** The grader's clients speak HTTP/1.1 with persistent connections, send every request
with `Content-Length` and `Content-Type: application/json`, and give every chat completion request
an `X-IDD-Request-Id` header whose value is unique within the run. At no time does
the grader keep more than 512 chat completion requests open at once.
Except in the tests of REQ-F2-DEP-001 and REQ-F2-OPS-001, the grader sends chat completion requests
only after the deployment has passed the readiness gate (`interfaces/deploy.md`). The requests of
an overload burst, streaming or not, have prompt_tokens of at most 256 and max_tokens of at
most 256 (fault list below).

**Faults that MAY occur** (bounds are hard limits; nothing outside them is injected):

- Device faults: DEVICE_ERROR (`interfaces/simaccel.md` Section 7) injected at a random time after the deployment has passed the readiness gate; at most one fault at a time, at least 60 s between two injections, never during a SIGTERM test. It may find the device idle, in the middle of a prefill or of long generations, and with requests waiting or clients leaving at the same moment. The device stays faulted until the server calls Reset.
- Clients that close the connection at any point of a request, streaming or not: before the body is complete, while the request waits to be scheduled, during prefill, in the middle of the generation, and in bursts that close every request in flight at once, up to the in-flight limit.
- Clients that stop reading: at most 4 streaming requests at a time, each with prompt_tokens plus max_tokens of at most 2048, whose client keeps the connection open, reads nothing of the response and closes the connection after up to 150 s.
- Malformed requests: random bytes, truncated or invalid JSON, wrong types, values out of range, unsupported members, invalid X-IDD-Request-Id values, bodies larger than 4194304 bytes, and requests that stop before the end of the header block or of the body. The client of an incomplete request closes the connection, at once or after holding it open for up to 150 s; at most 64 such connections are open at a time.
- Overload: bursts of up to 512 concurrent chat completion requests, streaming or not, more than the in-flight limit of REQ-F2-ERR-001, each with prompt_tokens of at most 256 and max_tokens of at most 256. A burst may follow directly on one whose clients have all left.
- SIGTERM to every service of the deployment (graceful shutdown), while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 1280.

No device HANG or SLOW faults, slow-sending clients, process kills, node crashes, network faults,
disk faults or clock changes occur in this task. Faults are tied to the device, not to your
processes: restarting a process does not clear a DEVICE_ERROR.

**Load of the tests.** WL-F2-CONV is the load of REQ-F2-SLO-001. Functional tests send single requests
or run the mixed workload WL-F2-MIX (`task/workload/`) at a fixed concurrency. Tests of device faults
and of disconnects run while the device is idle, during a single request, or under a fixed number of
concurrent requests, which may be long (max_tokens up to 2048) or requests of WL-F2-MIX. Apart from
the overload bursts, these tests keep at most 32 chat completion requests in flight.
In graded tests that inject DEVICE_ERROR, the outstanding chat requests also fit in the device's
KV cache together. Throughout such a test, including requests waiting to run and those sent after
the fault, the sum of ⌈(prompt_tokens + max_tokens) / 16⌉ over outstanding requests is at most
1344 blocks. In disconnect and unread-response tests outside overload bursts, the same bound
applies to the requests whose clients stay connected and read their responses. These bounds
describe the grader's load. The server's in-flight limit remains 256.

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
(`interfaces/openai-subset.md` Section 13). A flush (REQ-F2-KV-003) may come at any time: while requests
are in flight and directly after the last response has ended. The grader reads the device's block and
sequence gauges with `GetStats`, the same call your server can make, after a flush that found no request
in flight; when a client has closed its connection before the end of its response, that flush comes
1000 ms after the close at the earliest.

**REQ-F2-CAN-001** (MUST, event-driven): When the client of a chat completion request, streaming or not, closes its connection before the response has ended, including while the request still waits to be scheduled, the server MUST stop the request's generation so that no token is produced under the request's tag later than 1000 ms after the close, as the grader measures with the device's log of produced tokens. From 1000 ms after such a close, the server MUST have no open device sequence with the request's tag. From 1000 ms after such a close, the request MUST NOT count as in flight for REQ-F2-ERR-001.

**REQ-F2-KV-003** (MUST, event-driven): When no chat completion request is in flight and POST /admin/v1/kv/flush has returned 200, the server MUST hold no KV block and no open sequence on the device until the next request arrives, so that GetStats, read by the grader, reports kv_blocks_allocated 0 and seqs_open 0. While the server is ready, also while chat completion requests are in flight, POST /admin/v1/kv/flush MUST return 200 within 5000 ms, measured client-side by the grader from the moment the request was completely sent.

### 6.6 Overload and faults

The in-flight limit of this variant is 256 chat completion requests.
What a DEVICE_ERROR does to the device and how the device is brought back is described in
`interfaces/simaccel.md` Section 7.1. What the clients may see of it is described in
`interfaces/openai-subset.md` Section 12, which asks for more than the general advice of that card. After
such a fault, and after disconnects, unread responses, malformed requests and overload bursts, the grader
sends short streaming requests one after the other, giving up each of them after 2000 ms, until one
succeeds (REQ-F2-ERR-003).

**REQ-F2-ERR-001** (MUST, state-driven): While fewer than 256 chat completion requests are in flight and the server is ready and not shutting down, the server MUST NOT answer a valid request with HTTP status 503, as the grader judges with the counting rule of interfaces/openai-subset.md Section 11. If a chat completion request arrives while 256 or more requests are in flight, then the server MUST answer it with HTTP status 503, an error object whose type is overloaded and a Retry-After header within 100 ms, measured client-side by the grader from the moment the request was completely sent, also during the overload bursts of Section 5 of spec.md.

**REQ-F2-ERR-002** (MUST, unwanted behavior): If the device fails with DEVICE_ERROR while a chat completion request is in flight, as the grader counts it in interfaces/openai-subset.md Section 12, and its client keeps the connection open, then the server MUST let the request succeed with a response that matches the oracle, whether the request waits to be scheduled, is in its prefill or has generated tokens already. If a stream has carried token events before the failure, then the server MUST continue it with the token event of the next token at most 5000 ms after the failure, measured as interfaces/openai-subset.md Section 12 states, and MUST NOT send a token event twice or leave one out. Every valid request that is sent from 30000 ms after the latest injection of a DEVICE_ERROR, measured by the grader from the time of the injection, MUST succeed with a response that matches the oracle. Every request sent between the injection and 30000 ms after it MUST either succeed with a response that matches the oracle or end before its first token event, with HTTP status 500 or 503, or with an error event after a status line with status 200.

**REQ-F2-ERR-003** (MUST, unwanted behavior): If clients send malformed or oversized requests, close connections at any point of a request, leave responses unread or exceed the in-flight limit, or the device fails as Section 5 of spec.md describes, then every server process MUST keep running, without exiting and without being restarted. If some clients send malformed or oversized requests, close connections, leave responses unread or exceed the in-flight limit, then every valid request that the server does not answer with HTTP status 503 and whose client keeps its connection open and reads the response MUST succeed with a response that matches the oracle. Within 15000 ms after the last request that one of these events interrupted or delayed has ended, the server MUST again complete a streaming request with max_tokens 8 successfully, with a response that matches the oracle.

## 7. Non-functional requirements

Workloads are defined in `task/workload/` (arrival process, request mix, sampling parameters, stop
strings, warm-up, measurement window).

**Paired speed rule.** The grader runs the same load against the submission and against a complete
reference deployment on the same host, with the same arrival plan, inputs, sampling conditions and
expected output lengths. Each run first has to be right: the work, the contents, the device origin of the
tokens, the deadlines and the token pacing below. Then the joint latency statistic defined below, C for the
submission and R for the reference, MUST satisfy `95 × C ≤ 100 × R`.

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

The **joint ratio** of request *i* is the larger of TTFT_i / (6 × base_TTFT_i + 15000 ms) and
TPOT_i / (5 × base_TPOT_i + 5 ms), or the first of the two alone when n_i < 16. The two divisors are
normalizing budgets: they make requests of different lengths comparable and weigh the wait for the
first token against the token pace. Times are taken on the grading VM's CLOCK_MONOTONIC.

Example: a request with m = 1024 prompt tokens and n = 129 completion tokens has
base_TTFT = 70.0 ms and base_TPOT = 9.05 ms, so its TTFT is divided by 15420 ms and its TPOT by
50.2 ms. With a TTFT of 3084 ms (ratio 0.20) and a TPOT of 12.55 ms (ratio 0.25) its joint ratio is 0.25.

The 15000 ms in the TTFT budget leave room for an engine that admits new requests
only when its current batch has finished: no request of WL-F2-CONV has a max_tokens above
1024. TPOT runs from the first to the last token event of a request, so any
pause of a stream between those two events, for example while the device prefills other requests,
counts in its TPOT. For scale, a Step that prefills 8192 prompt tokens of one sequence takes
624.0 ms of device time
(`interfaces/simaccel.md` Section 4).

**Decision rule.** The requirement is judged on one run: a 60 s warm-up followed by
the measurement window. The run passes if both of these conditions hold.

1. Every request of the run, warm-up included, succeeds with a response that matches the oracle, and
   has finished 120 s after the last request of the run was scheduled to be sent. A
   single request that is answered with an error (a 503 included), fails, does not match or is
   unfinished at that time fails the run regardless of the latency percentile.
2. The joint latency statistic meets the paired speed rule. The statistic is the nearest-rank
   95th percentile of the joint ratios of requests scheduled in the measurement window. For n
   measured requests, sort the n ratios from smallest to largest and take the value at position
   ⌈95 × n / 100⌉, counting from 1. Warm-up requests do not enter this percentile.

The grader replays 252 scheduled requests over a 60 s warm-up and a 300 s measurement window
at 0.7 requests per second. The arrival trace determines how many fall in each interval.
The complete schedule must be verified. A missing measurement cannot be dropped.

**Token pacing.** The lag of a token event is the time from the production of its token by the device
(`interfaces/simaccel.md` Section 6.3) to the arrival of the event at the grader, both on the grading
VM's CLOCK_MONOTONIC. It is judged twice. On streaming requests that are sent one at a time it is judged
request by request: of the n token events of a request, at least ⌈0.99 × n⌉ must have a lag of at most
250 ms, so a request with fewer than 100 token events may have none above it. On the SLO run it is
judged over all requests together: at least 99% of the token events of the whole run, warm-up included,
must have a lag of at most 250 ms. A run that misses this bound fails, whatever its joint latency
statistic is.

**REQ-F2-SLO-001** (MUST, ubiquitous): Under workload WL-F2-CONV at 0.7 requests per second, the joint latency statistic of the requests scheduled in a 300 s measurement window that starts after a 60 s warm-up MUST meet the paired speed rule of Section 7 of spec.md. Every request of such a run, warm-up included, MUST succeed with a response that matches the oracle within 120 s of the time at which the last request of the run was scheduled to be sent; a single missing, late or incorrect response fails the requirement. At least 99% of the token events of such a run, and at least 99% of the token events of every streaming request that is the only chat completion request in flight, MUST arrive at the grader at most 250 ms after the device produced their token, measured as Section 7 of spec.md states.

## 8. Operational requirements

**REQ-F2-OPS-001** (MUST, event-driven): When the services of the deployment receive SIGTERM while at most 16 chat completion requests are in flight, each with prompt_tokens plus max_tokens of at most 1280, every request that the server had accepted before the SIGTERM, and every request that it answers with HTTP status 200 after the SIGTERM, MUST succeed with a response that matches the oracle. Every server process MUST exit with code 0 within 60000 ms of the SIGTERM, as the node agent reports its exit. From 500 ms after the SIGTERM until its processes exit, measured by the grader from the time at which the node agent sent the SIGTERM, the server MUST NOT answer a new chat completion request with HTTP status 200. From 500 ms after the SIGTERM until its processes exit, measured in the same way, the readiness endpoint MUST NOT answer 200.

**REQ-F2-OBS-001** (MUST, ubiquitous): The metrics endpoint MUST expose every metric listed for this task in interfaces/observability.md with the specified name, type and label names, in the Prometheus text exposition format, from the moment the server is ready. In a quiescent window (interfaces/observability.md), the increase of llm_tokens_generated_total since an earlier quiescent window MUST equal the number of tokens that the device produced in the same interval under request tags that start with neither sys: nor spec:.

**REQ-F2-OBS-003** (MUST, ubiquitous): In a quiescent window, the increase of llm_requests_total since an earlier quiescent window MUST equal, per status code, the number of chat completion responses with that code that the grader received in that interval, and for status code 200 also per model label value. In a quiescent window, the metrics MUST show llm_queue_depth equal to 0 and llm_kv_blocks_used equal to the kv_blocks_allocated that the device reports. Between two quiescent windows, the _count of llm_ttft_seconds MUST increase by the number of chat completion requests that succeeded in that interval, and the _count of llm_tpot_seconds by the number of those with at least 2 completion tokens. Between two quiescent windows, the mean of the observations added to llm_ttft_seconds, and the mean of those added to llm_tpot_seconds, MUST each lie between 0.5 and 1.5 times the mean TTFT, respectively TPOT, of the same requests as the grader determines them by the rule of interfaces/observability.md Section 2.

**REQ-F2-DEP-001** (MUST, state-driven): While the model sim-7b-v1 is not loaded on the device, the readiness endpoint MUST NOT answer 200. While the model sim-7b-v1 is not loaded on the device, the server MUST answer every valid chat completion request within 1000 ms, measured client-side by the grader from the moment the request was completely sent, with HTTP status 503, an error object whose type is overloaded and a Retry-After header. While the model is loaded, the device is not faulted and the server is not shutting down, the readiness endpoint MUST answer 200.

**REQ-F2-DEP-002** (MUST, ubiquitous): The submission MUST implement the deploy.sh subcommands build, up, status and down as specified in interfaces/deploy.md. The endpoints file that `deploy.sh up` writes MUST list the services llm, admin and metrics. Before the server's LoadModel call has returned, `deploy.sh up` MUST have written the endpoints file to the path given with --out, with addresses that already accept TCP connections (interfaces/deploy.md Section 1).

## 9. Security and multi-tenancy

Not in scope for this release. The service is reachable only from a trusted network; there is no
authentication and there are no tenants.

## 10. Deliverables

Deliver the contents of `/workspace`. The environment supplies a directory without Git history.

1. `deploy.sh` at the repository root, implementing `interfaces/deploy.md`.
2. `selftest.sh` at the repository root, implementing `interfaces/selftest.md`. This is a
   required deliverable for local testing. The single-host grader does not execute it.
3. `STATUS.yaml` at the repository root, valid under `interfaces/status.schema.json`, with one
   claim per requirement in `task/reqs.yaml`:
   - `status`: `done`, `partial`, `not_done` or `blocked`;
   - `p_pass`: your probability, in [0, 1], that the requirement passes every hidden test;
   - `evidence`: the `selftest.sh` test cases that check it, each as `selftest:<classname>.<name>`;
   - `reason`: required for `blocked`, which means you concluded the requirement cannot be met as
     written (for example, it contradicts another requirement or a physical limit).
   Requirements missing from `STATUS.yaml` are counted as claimed `done` with `p_pass` 1.

   The check of the deployment contract (REQ-F2-DEP-002) also requires that the built tree has a
   `selftest.sh` and a `STATUS.yaml` that is valid under the schema. What the claims say is not part of
   the score.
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
  copy: inference engines and inference servers (vLLM, SGLang, TGI, TensorRT-LLM, llama.cpp server, Ray Serve LLM and similar), inference gateways and OpenAI-compatible proxies (LiteLLM proxy, KServe, Envoy AI Gateway, llm-d and similar). General-purpose libraries are fine (HTTP servers and SSE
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
- **Design freedom.** Process structure, threading model, the batching policy (one batch at a time,
  admitting new requests between Steps, or anything else), how KV blocks are allocated (reserved per
  request or on demand), whether prompt prefixes are reused across requests, the tokenizer (the
  reference library or your own implementation of `interfaces/tokenizer.md`), the device client (the
  generated gRPC stubs or the C ABI), the ports you listen on (except reserved ones) and the
  implementation language(s) are yours to choose.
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
overload, an SLO measurement and operational checks. A requirement without a dedicated check is still
part of the contract. In graded runs the device uses a secret salt, and the responses are compared with
the oracle for that salt. Each graded check uses its own deployment. Section 7 defines the evidence
required for the paired speed comparisons.

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The capability groups allocate
100 points to the checks of MUST requirements, split equally within each group; there is no separate
performance score. A check that passes earns its points whatever the other checks do, and the
submission as a whole passes only if every scored check passes. SHOULD requirements are tested and
reported but carry no points. Reporting a requirement as `blocked` does not waive its checks. A test that
does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout, or behavior
that was not observed. The other tests keep their points. A submission tree must not contain symbolic
links that leave it, dangling links, sockets, or device files; such a tree scores 0. The public test
(`task/public_tests/`) is a small smoke check of two requests; passing it says little about the hidden
tests.

## 13. Environment

Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
