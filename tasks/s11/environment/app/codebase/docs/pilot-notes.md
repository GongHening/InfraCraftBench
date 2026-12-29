<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Disaggregation pilot (2.3), abandoned

The pilot tried to move the decode of long prompts off the engine that prefilled them. It was
rolled back after two staging days. What is still in the tree:

- `proto/fennel/handoff.proto` and two hand-written codecs: `engine/src/handoff.rs` (snake_case,
  proto3-style omission of default values) and `gateway/internal/pd/handoff.go` (proto3 JSON names);
- `POST /v1/engine/prefill` behind `FENNEL_PD_PILOT=1`, which prefills, exports the prompt KV, returns
  a handoff record and ends its stream; the decode side ("adopt") was never merged;
- `fx_export`, `fx_import` and `fx_release` in `engine/native/bridge.c`;
- the pool fields of the serving config (`prefill_replicas`, `decode_replicas`) and their gateway
  mirror (`prefill_devices`, `decode_devices`).

## What staging reported (symptoms only; no root cause analysis was finished)

- Under load some long prompts produced text that differed from the colocated answer after a few
  tokens; short prompts and idle periods looked fine.
- Some requests that went through the handoff differed from the colocated answer from their second
  token on, also without load.
- `exports_open` on the prefill device climbed during a cancellation test and did not return to 0.
- A few customers were charged twice for one request during the trial.
- During a link maintenance window, streams stalled for many seconds and some clients retried them.
- After a pool resize some requests failed with errors that the gateway had never returned before.

The pilot was measured on 16-token blocks in staging; production devices may be configured with
another block size (read `block_tokens` from the device).
