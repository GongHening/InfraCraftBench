<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metrics, card version 3

Every address listed under `metrics` in the endpoints file answers `GET /metrics` with the Prometheus
text exposition format 0.0.4. **Summation rule:** for a counter or gauge named in this card, the
evaluator adds the values of every series of that name over every address of the `metrics` service,
optionally filtered by the labels named below. A process that re-exports series of another process
therefore counts them twice.

## 1. Existing metrics (informative, unchanged)

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `fennel_http_requests_total` | counter | `route`, `code` | gateway requests by route and status |
| `fennel_inflight_requests` | gauge | | chat completions in flight at the gateway |
| `fennel_engine_running` | gauge | `node` | sequences in the running batch |
| `fennel_engine_waiting` | gauge | `node` | requests waiting for admission |
| `fennel_engine_kv_free_blocks` | gauge | `node` | free blocks known to the engine |
| `fennel_engine_steps_total` | counter | `node` | completed Steps |
| `fennel_engine_generated_tokens_total` | counter | `node` | sampled tokens streamed |

## 2. Transfer metrics (new; normative)

| Name | Type | Labels | Value |
|---|---|---|---|
| `fennel_kv_transfer_bytes_total` | counter | none required | increases, for every `ImportKV` call that returns OK, by the `bytes` of its reply; nothing for a failed or aborted import |
| `fennel_kv_transfers_total` | counter | `outcome` | one per `ImportKV` call that passed the device's argument checks, by its result: `applied` (OK), `link_down` (`LINK_ERROR`), `unknown_export` (`NOT_FOUND`/`UNKNOWN_EXPORT`), `aborted` (`DEVICE_ERROR` or `ABORTED`), `cancelled` (the call's deadline or cancellation ended it while it waited for the links) |
| `fennel_kv_exports_open` | gauge | `node` | the exports of that node's device that the server has made and not yet seen released |
| `fennel_kv_transfer_seconds` | histogram | none required | SHOULD: one observation per applied import, the transfer time `t_xfer_ns / 1e9` **in seconds** |
| `fennel_pd_fallbacks_total` | counter | `reason` | SHOULD: requests served without their planned transfer, by `reason` (`link_down`, `export_lost`, `prefill_unavailable`, `decode_failed`, `limit`) |

The outcome of an import is the outcome the device logs for it (`simaccel.md` Section 3.9). The
evaluator compares the increments of these counters between two scrapes taken while no request is in
flight with the device transfer logs of the same interval (`task/spec.md`, OBS).

For the leading stream of Section 4.12 of `task/spec.md`, include all four import outcomes. The
interrupted attempt contributes one `link_down` and no applied bytes. Both the successful prefix
and the tail count as separate applied transfers. The copy that the client of the second stream
abandons counts as well, with the outcome that the device logs for it.

## 3. Format rules

- Counter samples are cumulative from process start; a restarted process starts again at 0 (the
  evaluator does not compare intervals that contain a restart of the exporting process).
- Durations in metrics are in seconds (`_seconds`), sizes in bytes (`_bytes`).
- Label values are plain ASCII; every series of a family has the same label names.
