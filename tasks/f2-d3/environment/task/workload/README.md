# Named workloads          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Each `WL-*.yaml` file defines one named workload. The rate at which a workload is offered is not
part of the workload: it is stated by the requirement that uses it (for example REQ-F2-SLO-001
for WL-F2-CONV). The grader replays these definitions with its own load generator, which the starter
does not include. This release has eight workloads.

| Workload | Use |
|---|---|
| `WL-F2-CONV.yaml` | A conversation trace replayed open-loop at a stated rate: the load of the latency objective |
| `WL-F2-MIX.yaml` | A closed-loop mix of varied small requests: the load of functional and deployment tests; no latency objective |
| `WL-F2-CODE.yaml` | A code-completion trace replayed open-loop, with long prompts and short answers, at a stated rate and in one of two arrival forms (trace or Poisson): the load of the throughput requirement REQ-F2-BAT-001 and of the burst requirement REQ-F2-SLO-002 |
| `WL-F2-OVER.yaml` | The requests of WL-F2-CODE offered open-loop in two phases, the first of which is an overload: the load of REQ-F2-PRE-002 |
| `WL-F2-EARLYSTOP.yaml` | Waves of requests that ask for far more tokens than they generate: the load of REQ-F2-KV-001 |
| `WL-F2-PREEMPT.yaml` | Closed-loop long generations eight of which together need more than twice the KV capacity of the device: the load of the tests of REQ-F2-PRE-001 and of fault, disconnect and accounting tests; no latency objective |
| `WL-F2-LONGCTX.yaml` | Closed-loop requests whose context ends at 90% to 100% of the KV capacity of the device: the load of tests of REQ-F2-PRE-001 and of fault and disconnect tests; no latency objective |
| `WL-F2-SOAK.yaml` | A 3600 s composition of WL-F2-MIX, WL-F2-PREEMPT and WL-F2-LONGCTX with client disconnects: the load of REQ-F2-KV-002 |

| Field | Meaning |
|---|---|
| `loop` | `open`: requests are sent at scheduled times regardless of responses, and latency is measured from the scheduled time; `closed`: each client sends its next request when its previous response has ended (in WL-F2-EARLYSTOP: when every response of the wave has ended) |
| `arrival` | how scheduled times arise: `trace` (the timestamps of a trace, scaled by `time_scale`), `poisson` (inter-arrival times drawn from an exponential distribution with the stated mean; the rule is in the file) or `closed-loop` |
| `honour_trace_timestamps` | `true`: a request is sent at its scheduled time even when earlier requests are still outstanding (excess requests are never dropped) |
| `time_scale` | how trace timestamps become scheduled times for the rate R of the requirement |
| `phases` | a workload with more than one phase: the rate and the length of each phase, in order, without a gap between them |
| `window` | where in the trace a run starts, who picks it, and a window for local runs |
| `filter` | trace entries that are skipped before the run |
| `clients` | closed loop only: number of concurrent clients, stated by the requirement or by the test; at most 32 |
| `connections` | how HTTP connections are used; a request that has to wait for a connection is waiting in the client and its waiting time counts as latency |
| `request` | the members of every request: model, messages (roles, number, content), `prompt_tokens`, `max_tokens`, `stream`, `stream_options.include_usage`; a number between 0 and 1 is the fraction of requests that have the property |
| `sampling` | `temperature`, `top_p` and `seed` of the requests; `share` is the fraction of requests; a seed is drawn uniformly over the int64 range |
| `stop` | the fraction of requests with `stop` and the strings used |
| `ignored_members` | the fraction of requests that carry members of the API subset that are ignored or accepted at a neutral value |
| `warmup_s` | seconds of offered load before the judged part of a run starts; no workload of this release has a warm-up |
| `window_s`, `requests` | length of a run in seconds or in requests, unless the requirement or the test states another |
| `response_wait_ms` | the time within which a response has to end, from the moment its request was completely sent; a response that has not ended by then is a failed request |
| `components`, `cancellation`, `interval_s` | a composed workload (WL-F2-SOAK): the workloads that run together and the number of clients of each, the rule by which clients close connections, and the length of the intervals in which the numbers of successful requests are compared |
| `statuses` | which HTTP statuses the workload allows and how the requirement counts them |
| `seed` | `per-run`: the fixed seed of the check that runs the workload; every check runs once |

How the numbers of a trace become a request: the text of a prompt is synthetic. It is built from the
run's seed so that it encodes to the number of tokens that the trace states, with the tokenizer of
`interfaces/tokenizer.md`; the content never repeats text of the trace. Output lengths are not
prescribed: a request states `max_tokens`, and the device ends a generation earlier when it samples
the end token or when a stop string completes. The expected output of every request is the
oracle's (`interfaces/openai-subset.md`, Section 14).

Statuses: while no device fault is injected, the server may reject no request of these workloads except
in WL-F2-OVER. A 503, or any other response that is not a success matching the oracle, then fails the run
in which it occurs. In WL-F2-OVER a 503 is allowed and does not count as a success (REQ-F2-PRE-002). The
answers that are allowed after a device fault are those of REQ-F2-ERR-002.

Source and licence: WL-F2-CONV is derived from the conversation trace, and WL-F2-CODE and WL-F2-OVER from the code trace, of the Azure LLM inference
dataset 2023 (Microsoft Azure Public Dataset, published with the Splitwise paper, ISCA 2024), which
is licensed under CC BY 4.0. Only the arrival times and the token counts of the trace are used. The
statistics in `WL-F2-CONV.yaml`, `WL-F2-CODE.yaml` and `WL-F2-OVER.yaml` are those of the whole trace. The
trace files are not part of the starter, and the windows that the grader uses are not published.
