# Observability contract: metrics, health, logs          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F2-D4, variant p000. Metric names and label names
differ between variants of this task; use the ones on this card.

## 1. Metrics
<a id="metrics"></a>

Every address of the `metrics` service from the endpoints file answers `GET /metrics` with the Prometheus text
exposition format, version 0.0.4 (`Content-Type: text/plain; version=0.0.4`). Every metric below MUST
be present from the moment the server is ready, with the given type and label names, even if its
value is 0. A metric that has labels and no observation yet is present through its `# TYPE` line.
Additional metrics are allowed.

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `llm_requests_total` | counter | `model`, `code` | Chat completion responses sent, by model and HTTP status code |
| `llm_ttft_seconds` | histogram | — | Per request that succeeds: seconds from the request fully received to its first token event written (non-streaming: to the first token returned by the device) |
| `llm_tpot_seconds` | histogram | — | Per request that succeeds with at least 2 completion tokens: seconds from its first to its last token, divided by completion_tokens minus 1 |
| `llm_tokens_generated_total` | counter | `model` | Tokens that the device returned to the server for client requests (request tags that start with neither sys: nor spec:) |
| `llm_queue_depth` | gauge | — | Chat completion requests in flight that no Step has included yet |
| `llm_kv_blocks_used` | gauge | — | KV blocks that the server holds allocated on the device, reserve included |
| `llm_preemptions_total` | counter | — | Preemptions: times the server dropped the KV of a request in flight from HBM to recompute it later |
| `llm_prefix_cache_hit_tokens_total` | counter | — | Prompt tokens whose KV the server took from the prefix cache instead of prefilling them |

Histograms are exposed as `_bucket` series with the label `le` (which the table does not list),
including the bucket `le="+Inf"`, plus `_sum` and `_count`. Durations are in seconds. Bucket
boundaries are yours to choose; the grader uses only `_sum` and `_count`.

**Aggregation.** The grader scrapes every address of the `metrics` service and adds up the series that have the
same name and the same label values. Each address MUST expose every metric of the table from the moment the
server is ready, with the value 0 where the process behind it has no observation; a request, a token or a block
MUST be counted by exactly one process, so that the sums equal the totals of the grader and of the devices.
Section 2 compares the sums.

Label values:

- `model`: the id of the served model (`sim-7b-v1`) when the
  request names it in its `model` member, and `unknown` for every other request,
  including a request whose body could not be read as a JSON object.
- `code`: the HTTP status code of the response as a decimal string, for example
  `"200"` or `"503"`.

Counting rules:

- `llm_requests_total` increases by exactly 1 for every response to a `POST /v1/chat/completions`
  request, at the time its status line is sent, labelled with the model value above and the status code.
  A stream that starts with status 200 and ends with an error event
  (`interfaces/openai-subset.md` Section 8) is counted once, with the code `"200"`. The grader
  compares the model label value only for status code 200; for every other status code it adds up
  all model label values, so a response that the server sends before it has read the `model` member
  (for example a 413, a 503, or a 400 for an invalid request header) MAY carry either model value.
  Requests to any other path (`/healthz`, `/readyz`, `/admin/v1/kv/flush`,
  `/admin/v1/kv`,
  `/metrics`) are not counted. A request whose connection closed before the status line was sent is
  counted or not, as the server decides.
- `llm_ttft_seconds` observes, once for every request that succeeds, the time from the moment the
  request was completely received to the moment the first token event of the response was written to
  the connection (the role event does not count). For a non-streaming request it is the time until the
  device returned the first token of the sequence whose tokens form the response.
- `llm_tpot_seconds` observes, once for every request that succeeds with at least 2 completion
  tokens, the time from the first to the last token (taken as for `llm_ttft_seconds`) divided by
  completion_tokens minus 1.
- `llm_tokens_generated_total` increases by 1 for every token that the device returns to the
  server under a request tag that starts with neither `sys:` nor `spec:`, labelled with the model value
  above, at the time the server receives it. It also counts the tokens of requests that fail or are
  cancelled afterwards and the tokens of an attempt that the server discards and repeats. The server
  uses a tag with the prefix `sys:` for every request to the device that does not serve a client request.
- `llm_queue_depth` is the number of chat completion requests in flight (`spec.md` Section 3) that
  no Step of the device has included yet.
- `llm_kv_blocks_used` is the number of KV blocks that the server holds allocated on the device,
  those of finished sequences that it keeps in a reserve or a cache included. The device reports
  the same quantity as `kv_blocks_allocated` in GetStats (`interfaces/simaccel.md` Section 6).
- `llm_prefix_cache_hit_tokens_total` increases, for every request, by the number of its prompt tokens that the
  server takes from the prefix cache instead of prefilling them, at the latest when the device has returned the
  first token of the request; the server writes every other prompt token,
  the last one included, with a PREFILL entry (REQ-F2-OBS-005). KV that another request in flight has
  computed counts like KV of an earlier request.
- The gauges `llm_queue_depth` and `llm_kv_blocks_used` are sums over all devices of the deployment and over
  all addresses of the `metrics` service (`spec.md` Section 3).
- `llm_preemptions_total` increases by 1 each time a preemption of a request (`spec.md`
  Section 3) takes effect on the device: when the first Step that recomputes the dropped KV has
  completed. A preemption after which no such Step completes, because the request ended first (for
  example its client closed the connection), does not count. Preempting the same request again counts
  again.

## 2. Accuracy and quiescent windows
<a id="accuracy"></a>

The grader checks the numbers above against its own records only in a **quiescent window**: it waits
until every request it sent has been answered or given up by its client and its load connections are
closed, then waits another 2000 ms. Overload, cancelled requests and a device fault (DEVICE_ERROR or SLOW) may
lie between two windows. Within such a window:

- for every model value and status code, the increase of `llm_requests_total` since an earlier
  quiescent window equals the number of chat completion responses the grader received since then (the
  grader compares increases; the response to a request whose client closed the connection without
  having read the status line may be counted or not). Do not send chat completion requests from your
  own probes, for example from `deploy.sh status`, because the grader does not count them;
- the increase of `llm_tokens_generated_total` since an earlier quiescent window, added up over
  the model values, equals the number of tokens that the device produced in the same interval under
  request tags that start with neither `sys:` nor `spec:` (REQ-F2-OBS-001);
- `llm_queue_depth` is 0, and `llm_kv_blocks_used` equals the `kv_blocks_allocated` that the
  device reports;
- the increase of the `_count` of `llm_ttft_seconds` equals the number of chat completion
  requests that succeeded since the earlier window, and the increase of the `_count` of
  `llm_tpot_seconds` equals the number of those with at least 2 completion tokens;
- the mean of the observations added to `llm_ttft_seconds` (increase of `_sum` divided by
  increase of `_count`) lies between 0.5 and 1.5 times the mean of the grader's TTFT values for the
  same requests, and the same holds for `llm_tpot_seconds` and the grader's TPOT values
  (REQ-F2-OBS-003);
- the increase of `llm_preemptions_total` lies between the number of preempted requests and
  the number of preemption records of the interval, as defined below, when no device fault was injected in
  the interval (REQ-F2-OBS-004);
- the increase of `llm_prefix_cache_hit_tokens_total`, added up over the addresses of the `metrics`
  service, equals the sum, over the chat completion requests of the interval, of prompt_tokens minus the prefill
  tokens that the devices account to the request's tag; the grader makes this comparison only for intervals in
  which every request succeeded, no request was preempted and no replica fault was injected (REQ-F2-OBS-005).

**Processes that end.** A process that is killed, that runs on a node that goes down or that exits in a planned
restart loses its counters, and so may the process that replaces it. The grader therefore compares the increase
of a counter, and the mean of the observations added to a histogram, only between two quiescent windows between which
no node went down, no server process was killed or paused and no planned restart took place (`spec.md` Section 3),
and the gauges only in a quiescent window that starts at least 15000 ms after the end of the last such event.
Across such an event it checks only that every metric of Section 1 is present at every address of the
`metrics` service.

The grader's values of a request are taken on the grading VM's clock, starting at the moment the
grader has completely sent the request. For a streaming request, its TTFT ends at the arrival of the
first token event, and its TPOT is (arrival of the last token event − arrival of the first token
event) / (completion_tokens − 1). For a non-streaming request, the grader uses the device's log of
produced tokens (`interfaces/simaccel.md` Section 6.3) in place of arrival times: its TTFT ends at the
production of the first token of the response, and its TPOT is (production of the last token −
production of the first token) / (completion_tokens − 1). The grader compares these means only
between quiescent windows without a device fault in between; the counts must agree across a device fault too.

**Preemption records.** In an interval between two quiescent windows in which no device fault was
injected, the grader finds a preemption record for each Step entry under a request tag that writes a
position that an earlier Step entry under the same tag wrote on the same device in the same epoch (a
recomputation). A request is preempted in the interval if the interval holds at
least one preemption record of its tag. Tags that start with `sys:` or `spec:` are ignored.
REQ-F2-OBS-004 compares the increase of `llm_preemptions_total` with the number of preempted
requests (lower bound) and the number of preemption records (upper bound).

## 3. Health and readiness
<a id="health"></a>

Served by the `admin` service (`admin.yaml`):

- `GET /healthz` returns 200 while the process can answer HTTP.
- `GET /readyz` returns 200 or 503 at every address of the `admin` service, as `admin.yaml` specifies. The server is
  **ready** while, for at least the preceding 15000 ms, the model sim-7b-v1 has been loaded on every
  device, every node has been up, no device has been faulted and no server process has been killed, paused or told
  to shut down, and while the server is not shutting down; then `/readyz` returns 200 (REQ-F2-DEP-001). A device is faulted from a DEVICE_ERROR
  until the server's Reset and LoadModel calls on it have returned; a SLOW fault does not make a device faulted
  (`spec.md` Section 3). `/readyz` does not return 200 while the model is loaded on no device, which includes the time
  until the first LoadModel call of `interfaces/simaccel.md` Section 7.2 has returned, even if the device sockets
  already accept connections (REQ-F2-DEP-001). In every other state, which includes a replica that is down, being
  restarted, recovering from a DEVICE_ERROR, or back for less than 15000 ms, either status is allowed.
  From 500 ms after a SIGTERM to all services until the processes exit it does not return 200 (REQ-F2-OPS-001). If the process
  that serves HTTP has exited, there is no answer.
- While the model is not loaded on any device of the deployment, chat completion requests are answered with the 503 of the error table
  in `interfaces/openai-subset.md` Section 10 (REQ-F2-DEP-001).

## 4. Logs

Server processes SHOULD write logs to stdout or stderr as JSON lines with the fields `ts` (RFC 3339,
UTC, millisecond precision), `level` (`debug`, `info`, `warn` or `error`), `service`, `node` and
`msg`. Logs are collected for diagnosis only in this task.

## 5. Tracing

No tracing is required in this task. The chat completion API carries no trace context.

## 6. Resource sampling
<a id="resources"></a>

During every test the grader measures the quantity that REQ-F2-RES-001 bounds:

- **Resident set size.** Every 1000 ms it adds up, for each node, the resident set size (`VmRSS` of
  `/proc/<pid>/status`) of every server process on that node (`spec.md` Section 3): every process of every service
  that the node agent started for the deployment, and every process that such a process starts. A
  page shared by more than one process counts once for each of them. The sum of each node MUST stay at or below
  3221225472 bytes (REQ-F2-RES-001). The device daemon is not a server process and never counts in
  this sum.
