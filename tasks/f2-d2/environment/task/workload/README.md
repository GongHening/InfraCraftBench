# Named workloads          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Each `WL-*.yaml` file defines one named workload. The rate at which a workload is offered is not
part of the workload: it is stated by the requirement that uses it (for example REQ-F2-SLO-001
for WL-F2-CONV). The grader replays these definitions with its own load generator, which the starter
does not include. This release has two workloads.

| Workload | Use |
|---|---|
| `WL-F2-CONV.yaml` | A conversation trace replayed open-loop at a stated rate: the load of the latency objective |
| `WL-F2-MIX.yaml` | A closed-loop mix of varied small requests: the load of functional, disconnect and deployment tests; no latency objective |

| Field | Meaning |
|---|---|
| `loop` | `open`: requests are sent at scheduled times regardless of responses, and latency is measured from the scheduled time; `closed`: each client sends its next request when its previous response has ended |
| `arrival` | how scheduled times arise: `trace` (the timestamps of a trace, scaled by `time_scale`) or `closed-loop` |
| `honour_trace_timestamps` | `true`: a request is sent at its scheduled time even when earlier requests are still outstanding (excess requests are never dropped) |
| `time_scale` | how trace timestamps become scheduled times for the rate R of the requirement |
| `window` | where in the trace a run starts, who picks it, and a window for local runs |
| `filter` | trace entries that are skipped before the run |
| `clients` | closed loop only: number of concurrent clients, stated by the test; at most 32 |
| `connections` | how HTTP connections are used; a request that has to wait for a connection is waiting in the client and its waiting time counts as latency |
| `request` | the members of every request: model, messages (roles, number, content), `prompt_tokens`, `max_tokens`, `stream`, `stream_options.include_usage`; a number between 0 and 1 is the fraction of requests that have the property |
| `sampling` | `temperature`, `top_p` and `seed` of the requests; `share` is the fraction of requests; a seed is drawn uniformly over the int64 range |
| `stop` | the fraction of requests with `stop` and the strings used |
| `ignored_members` | the fraction of requests that carry members of the API subset that are ignored or accepted at a neutral value |
| `warmup_s` | seconds of offered load before the measurement window starts; the load is the same as in the window. The latency of its requests is not judged; whether they succeed and match the oracle is |
| `window_s` | default length of the measurement window, unless the requirement or the test states another |
| `seed` | `per-run`: the fixed seed of the check that runs the workload; every check runs once |

How the numbers of a trace become a request: the text of a prompt is synthetic. It is built from the
run's seed so that it encodes to the number of tokens that the trace states, with the tokenizer of
`interfaces/tokenizer.md`; the content never repeats text of the trace. Output lengths are not
prescribed: a request states `max_tokens`, and the device ends a generation earlier when it samples
the end token or when a stop string completes. The expected output of every request is the
oracle's (`interfaces/openai-subset.md`, Section 14).

Statuses: while no device fault is injected, the server may reject no request of these workloads. A 503,
or any other response that is not a success matching the oracle, then fails the run in which it occurs;
for WL-F2-CONV this includes the warm-up (`task/spec.md` Section 7). The answers that are allowed after a
device fault are those of REQ-F2-ERR-002.

Source and licence: WL-F2-CONV is derived from the conversation trace of the Azure LLM inference
dataset 2023 (Microsoft Azure Public Dataset, published with the Splitwise paper, ISCA 2024), which
is licensed under CC BY 4.0. Only the arrival times and the token counts of the trace are used. The
trace file is not part of the starter. The statistics in `WL-F2-CONV.yaml` are those of the whole
trace; the window that the grader uses is not published.
