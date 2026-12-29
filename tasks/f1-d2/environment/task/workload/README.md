# Named workloads          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Each `WL-*.yaml` file defines one named workload. The rate at which a workload is offered is not
part of the workload: it is stated by the requirement that uses it (for example REQ-F1-SLO-001).
The grader's load generator is `idload` (also available to you, see `interfaces/selftest.md`);
`idload run --workload FILE --rate R ...` replays exactly these definitions.

| Field | Meaning |
|---|---|
| `loop` | `open`: requests are sent at scheduled times regardless of responses (latency is measured from the scheduled time); `closed`: each connection keeps `max_in_flight_per_connection` requests outstanding and sends the next request when one of them is answered |
| `arrival` | inter-arrival process of an open loop: `poisson` (exponential gaps) or `constant` |
| `connections` | number of KVP connections; scheduled requests are assigned to connections round-robin, and a connection holds at most `max_in_flight_per_connection` requests in flight (excess requests wait in the client and their waiting time counts as latency) |
| `keyspace` | `count` keys, each `key_bytes` long, formatted with `key_format` from its index (0-based) |
| `distribution` | how a request picks a key index: `uniform`, or `zipfian` with exponent `zipf_theta`; with `scramble: true` the popular indices are spread over the key space by hashing (as in YCSB's scrambled zipfian) |
| `values` | value length in bytes and content (`random`: incompressible bytes drawn from the run's seed) |
| `mix` | probability of each operation; SCAN uses `scan_limit` and an empty End, starting at the chosen key |
| `load_phase` | if enabled, before the warm-up every key is written once with PUT over the same connections, closed loop, not measured |
| `warmup_s` | seconds of offered load before the measurement window starts; periodic background work of the server must happen at least once before the window |
| `window_s` | default length of the measurement window, unless the requirement states another |
| `seed` | `per-run` selects the seed for that case and repetition from the fixed grading plan. Samples use seed 1. |

Statuses: in the measurement window every response is classified per requirement; NOT_FOUND is a
normal answer to GET, not an error.
