# Named workloads          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Each `WL-*.yaml` file defines one named workload. The rate at which a workload is offered is not
part of the workload: it is stated by the requirement that uses it (for example REQ-F2-SLO-001
for WL-F2-CONV). The grader replays these definitions with its own load generator, which the starter
does not include. This release has ten workloads.

| Workload | Use |
|---|---|
| `WL-F2-CONV.yaml` | A conversation trace replayed open-loop at a stated rate: the load of the latency objective REQ-F2-SLO-001, of REQ-F2-RTR-001 and of the slowed-device test (REQ-F2-RTR-003) |
| `WL-F2-MIX.yaml` | A closed-loop mix of varied small requests: the load of functional, fault and deployment tests; no latency objective |
| `WL-F2-CODE.yaml` | A code-completion trace replayed open-loop at a stated rate and in one of two arrival forms (trace or Poisson): the load of REQ-F2-BAT-001 (Poisson) and of REQ-F2-SLO-002 (trace) |
| `WL-F2-OVER.yaml` | The requests of WL-F2-CODE offered open-loop in two phases, the first of which is an overload: the load of REQ-F2-PRE-002 |
| `WL-F2-EARLYSTOP.yaml` | Closed-loop requests that ask for far more tokens than they generate: the load of REQ-F2-KV-001 |
| `WL-F2-PREEMPT.yaml` | Closed-loop long generations that together need more than 1.3 times the KV capacity of the devices together: the load of the tests of REQ-F2-PRE-001 and of fault and accounting tests; no latency objective |
| `WL-F2-LONGCTX.yaml` | Closed-loop requests whose context ends at 75% to 100% of the context limit: the load of tests of REQ-F2-PRE-001 and REQ-F2-RES-001; no latency objective |
| `WL-F2-SOAK.yaml` | A long composition of WL-F2-MIX, WL-F2-PREEMPT and WL-F2-LONGCTX with client disconnects; REQ-F2-KV-002 covers it and its components |
| `WL-F2-PREFIX.yaml` | A tool-and-agent trace replayed open-loop at a stated rate, whose requests share long leading segments of their prompts and belong to three tenants: the load of REQ-F2-PFX-002, REQ-F2-PFX-003 and REQ-F2-SLO-003 and a background load of the memory test |
| `WL-F2-LONGMIX.yaml` | The conversation trace of WL-F2-CONV replayed open-loop at a stated rate, in which 5% of the requests have a prompt of 7680 tokens: the load of REQ-F2-CHK-001 |

| Field | Meaning |
|---|---|
| `loop` | `open`: requests are sent at scheduled times regardless of responses, and latency is measured from the scheduled time; `closed`: each client sends its next request when its previous response has ended |
| `arrival` | how scheduled times arise: `trace` (the timestamps of a trace, scaled by `time_scale`), `poisson` (inter-arrival times drawn from an exponential distribution with the stated mean; the rule is in the file) or `closed-loop` |
| `honour_trace_timestamps` | `true`: a request is sent at its scheduled time even when earlier requests are still outstanding, up to the number of outstanding requests that `connections` states; excess requests wait in the client and are never dropped |
| `time_scale` | how trace timestamps become scheduled times for the rate R of the requirement |
| `phases` | a workload with more than one phase: the rate, the length and the arrival form of each phase, in order; a phase starts when every request of the previous one has ended |
| `window` | where in the trace a run starts, who picks it, and what to use for local runs |
| `filter` | trace entries that are skipped before the run |
| `clients` | closed loop only: number of concurrent clients, stated by the requirement or by the test; at most 128 |
| `connections` | how HTTP connections are used; a request that has to wait for a connection is waiting in the client and its waiting time counts as latency; when the `llm` service lists more than one address, the grader chooses the address of every request at random (`interfaces/openai-subset.md`, Section 20) |
| `request` | the members of every request: model, messages (roles, number, content), `prompt_tokens`, `max_tokens`, `stream`, `stream_options.include_usage`; a number between 0 and 1 is the fraction of requests that have the property |
| `sampling` | `temperature`, `top_p` and `seed` of the requests; `share` is the fraction of requests; a seed is drawn uniformly over the int64 range |
| `stop` | the fraction of requests with `stop` and the strings used |
| `ignored_members` | the fraction of requests that carry members of the API subset that are ignored or accepted at a neutral value |
| `warmup_s` | seconds of offered load before the measurement window starts; the load is the same as in the window. The latency of its requests is not judged; whether they succeed and match the oracle is |
| `window_s` | default length of the measurement window, unless the requirement or the test states another |
| `tenant`, `tenants` | the tenant whose API key every request of the workload carries as `Authorization: Bearer <key>` (`tenants.yaml`, `interfaces/tenancy.md`), or the probabilities with which the tenants of a workload are drawn and the rule that assigns a request to one of them |
| `prompt_blocks` | WL-F2-PREFIX only: how the block identifiers of a trace entry become the tokens of a prompt: the truncation of the prompt, the segments, which requests share tokens, and the position of the shared tokens in the prompt |
| `long_requests`, `classes` | WL-F2-LONGMIX only: which requests are replaced by requests with a long prompt, and the classes of requests by their prompt_tokens that REQ-F2-CHK-001 judges |
| `hit_rate` | WL-F2-PREFIX only: where the hit rate of a run is defined |
| `arrival_spread` | WL-F2-PREFIX only: how the entries of one 3 s bin of the trace are spread over the bin before the time scale applies |
| `response_wait_ms` | how long the grader waits for the end of a response, from the moment its request was completely sent; a response that has not ended by then is a failed request |
| `components`, `cancellation`, `interval_s` | a composed workload (WL-F2-SOAK): the workloads that run together and the number of clients of each, the rule by which the grader closes connections, and the length of the intervals in which the numbers of successful requests are compared |
| `graded_run` | WL-F2-SOAK only: how the grader judges the composition in a run shorter than `duration_s` |
| `statuses` | which HTTP statuses the workload allows and how the requirement counts them |
| `seed` | `per-run`: the fixed seed of the check that runs the workload; every check runs once |

How the numbers of a trace become a request: the text of a prompt is synthetic. It is built from the
run's seed so that it encodes to the number of tokens that the trace states, with the tokenizer of
`interfaces/tokenizer.md`; the content never repeats text of the trace. The prompts of WL-F2-PREFIX are built from the block identifiers of the trace instead, as `prompt_blocks` in the file states. Output lengths are not
prescribed: a request states `max_tokens`, and the device ends a generation earlier when it samples
the end token or when a stop string completes. The expected output of every request is the
oracle's (`interfaces/openai-subset.md`, Section 14).

Statuses: a response with 503 is a failed request in WL-F2-CONV, WL-F2-LONGMIX, WL-F2-PREFIX and WL-F2-CODE, whatever the load, and a request that fails or does not match the oracle fails the run in which it occurs, warm-up included (`task/spec.md` Section 7). In the overload phase of WL-F2-OVER a 503 is allowed and does not count as a success (REQ-F2-PRE-002); in WL-F2-EARLYSTOP a 503 fails REQ-F2-KV-001. A response with status 401 or 403 is a failed request in every workload, except where the requirement that uses it states otherwise.

Source and licence: the traces that the grader replays are synthetic. The trace of WL-F2-CONV and WL-F2-LONGMIX and the trace of WL-F2-CODE and WL-F2-OVER have the file format of the Azure LLM inference
dataset 2023 (Microsoft Azure Public Dataset, published with the Splitwise paper, ISCA 2024, CC BY 4.0), and the trace of WL-F2-PREFIX has that of the tool-and-agent trace of the Mooncake project (Mooncake (kvcache-ai), FAST'25 release, Apache-2.0). They contain no data of these datasets. The trace files are not part of the starter. The
statistics in the `WL-*.yaml` files are those of the whole synthetic traces; the windows that the grader uses are
not published.
