<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Serving config, roles and KV transfer, card version 2 (new in this change request)

This card defines the admin API that switches Fennel between serving modes and the observable
meaning of the roles. `task/spec.md` states the requirements that refer to it. All admin endpoints
are served at every address of the `admin` service and require `Authorization: Bearer
<config.admin_token>` (`401 authentication_error` / `invalid_api_key` otherwise).

## 1. Terms

- **Engine device**: the SimAccel device of one of the nodes `n1` to `n4`. All four hold `sim-7b-v1`.
- **Serving config**: `{"mode":"colocated"}`, or `{"mode":"disaggregated","prefill":P,"decode":D}`
  with integers `P >= 1`, `D >= 1` and `P + D` equal to the number of engine devices of the inventory
  (4 in the graded topology).
- **Role** of an engine device under a serving config: `colocated` (prefills and decodes the requests
  it serves), `prefill` or `decode`. Under `disaggregated`, exactly `P` devices have the role
  `prefill` and `D` the role `decode`; which devices is the server's choice.
- **Version**: a positive integer that the server increments by one for every accepted change.
- **Applied**: the server has finished switching to a version. **Applied time** of a version: the time
  of the first `GET` answer that reports that version with `state: "applied"`.
- **Long request**: a valid chat completion request whose `prompt_tokens` is at least 1024.

## 2. GET /admin/v1/serving-config

When the deployment is ready, return `200` with the serving configuration.

```json
{"version":3,"mode":"disaggregated","prefill":1,"decode":3,"state":"applied",
 "devices":[{"node":"n1","role":"prefill"},{"node":"n2","role":"decode"},
            {"node":"n3","role":"decode"},{"node":"n4","role":"decode"}]}
```

- `prefill` and `decode` are `null` in the mode `colocated`.
- `state` is `applying` from the answer of an accepted `PUT` until the server has applied it, then
  `applied`.
- `devices` lists every engine device that holds `sim-7b-v1` and serves, with its role in the
  version that the answer reports. When `state` is `applied` and no device fault is active, it lists
  all engine devices and the number of devices of each role equals the serving config.
- After the deployment passes the readiness gate the serving config is `{"mode":"colocated"}`, with
  version 1 and state `applied`.

## 3. PUT /admin/v1/serving-config

The body is a serving config (Section 1). The server decides in this order:

1. **Validation.** A body that is not a JSON object, lacks `mode`, has another `mode`, has members
   other than those of its mode (`mode` only for `colocated`; `mode`, `prefill`, `decode` for
   `disaggregated`), or has `prefill`/`decode` values that are not integers satisfying Section 1 is
   answered `400 invalid_request_error` / `invalid_serving_config`. Nothing changes.
2. **Change in progress.** While the state is `applying`, a valid PUT is answered `409 conflict_error`
   / `config_change_in_progress` with an integer `Retry-After` of at least 1 and
   `X-Fennel-Definite: true`. Nothing changes.
3. **No-op.** A valid PUT equal to the applied serving config is answered `200` with the current
   document (same version, `state: "applied"`).
4. **Change.** Answer any other valid PUT with `200`, the version incremented by one and
   `state: "applying"`. The server must apply the change. The evaluator measures GET, PUT and
   application latencies under `task/spec.md` Section 4.9.

## 4. Meaning of the roles

- **Placement.** For a long request for `sim-7b-v1` (or `sim-7b`) that is sent at least 10000 ms
  after the applied time of a disaggregated version, and that no fault affects: every PREFILL entry
  of its request tag at a prompt position below `m - 1` (`m` = prompt_tokens) runs on one device whose
  role is `prefill`; every DECODE entry of its tag runs on one device whose role is `decode`; the
  decode-role device runs PREFILL entries for the tag covering at most `block_tokens` positions before
  the second generated token is produced; and the KV moves from the prefill device to the decode
  device by exactly one `ImportKV` that is applied (`simaccel.md` Section 3.9). The prefill device
  regularly samples the first generated token (`task/spec.md`, REQ-S11-EQ-002). If that token ends
  generation on the prefill device (EOS, stop string or token limit), there is no decode Step
  and the transfer is optional, including during bursts. Sampling that token on a decode
  device still requires the transfer.
- **Short requests.** Requests that are not long may be served on any device, with or without a
  transfer.
- **Colocated.** For a long request sent at least 10000 ms after the applied time of a colocated
  version, all of its device work runs on one device, and no export or import is made for its tag.
- **Transitions.** Requests that are in flight when a PUT is accepted, or that are sent before the
  new version is applied plus 10000 ms, may run under the roles of either version. No request is
  dropped, failed, truncated or delayed into an error because the serving config changes.
- **Fallback.** While a fault affects the KV path of a request (a link that is down, a device that
  failed, a device that is being reset or reloaded), the server MAY serve it without disaggregation,
  for example by prefilling it again on a decode-role device. Fallback is temporary: once the fault
  is over, placement resumes (`task/spec.md`, requirements of domain FLT).
- **Live decode migration.** Only for the two migration streams of `task/spec.md` Section 4.12.
  The leading stream keeps the original P→D1 pairing. Then D1 and D3 may decode it
  sequentially, and the interrupted D1→D2 and two applied D1→D3 imports are required. This
  overrides the single-decoder, single-import and fallback clauses for that stream. D2 is the
  first migration target selected by the service. It does no Step for this tag. The second
  stream follows the same rules until its client leaves. No serving version or device role
  changes during migration. All other placements and fault plans keep their original rules.

## 5. KV movement rules restated from simaccel.md

- `ExportKV` copies and pins nothing. An import reads the blocks of the exporting device when its
  transfer **ends**. The exporting side keeps the exported blocks allocated and unwritten until the
  import has replied.
- Each device has one link. Each direction carries one transfer at a time, in the order in which the
  imports arrived. A transfer of `n` blocks of `sim-7b-v1` with 32-token blocks (16 MiB per block)
  takes `30 µs + n x 1.342 ms` (300.7 ms for 7168 tokens).
- Graded devices run with these task limits (read them from `GetDeviceInfo`, never from this table):
  `max_exports` 32, `max_imports` 8, `max_export_blocks` 1024, `max_import_blocks` 768.
- `ImportKV` requires equal `block_tokens` and KV bytes per token on both devices (`KV_MISMATCH`).
- `LINK_ERROR` leaves the export open; `UNKNOWN_EXPORT` means its KV is gone; `ReleaseExport` counts
  undelivered handles in `not_reached` (send them again).

## 6. POST /admin/v1/flush

Drops every KV block that the server keeps for reuse (prefix caches) on all engine devices and answers
`200 {"flushed":true}`. The evaluator measures the response time and calls it only when no chat completion request
has been in flight for at least 30000 ms. Afterwards every engine device reports
`kv_blocks_allocated = 0`, `seqs_open = 0`, `exports_open = 0` and `imports_in_flight = 0` in
`GetStats` (`task/spec.md`, LEAK).

## 7. GET /admin/v1/replicas

Informative listing of the engines known to the control plane (`node`, `address`, `ready`, `role`,
`config_version`, `epoch`). Its format is not graded.

## 8. Reserved names

The path `/admin/v1/serving-config`; the modes `colocated`, `disaggregated`; the roles `colocated`,
`prefill`, `decode`; the states `applying`, `applied`; the codes `invalid_serving_config` and
`config_change_in_progress`.
