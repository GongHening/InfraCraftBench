<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper public interface, version juniper-api-v2

This card is normative for the S12 change request. Version `juniper-api-v1` is what the legacy code
in `juniper/` implements; `v2` adds tenant-scoped adapter versions, the `latest` alias, pins and
per-adapter usage. Every v1 request that a v1 client could send keeps its v1 meaning unless this card
says otherwise. The device semantics are those of `simaccel.md` (interface 0.3); the tokenizer is
`tokenizer.md`. Workload parameters are synthetic and lack independent calibration.

## 1. Services

| Service | Where | Purpose |
|---|---|---|
| `llm` | router, port of your choice on `ctl` | chat completions, adapter catalog administration, usage |
| `admin` | may equal `llm` | `GET /healthz`, `GET /readyz` |
| `metrics` | every router and engine address | Prometheus text format 0.0.4 at `GET /metrics` |
| `engine` | one address per device node | engine metrics and health; private engine API |

All public routes below are served by every `llm` address. The router-to-engine and
router-to-registry protocols are private: you may change them, but the device tag rules of
section 8 and the metrics of section 9 must hold whatever the internal protocol.

## 2. Adapter references and names

A request names its base model in `model` (`sim-7b-v1`, or the legacy alias `sim-7b`) and optionally
an adapter of the caller's tenant in `adapter`:

```
ref     = name / name "@latest" / name "@" version
name    = 1*48( %x61-7A / DIGIT / "-" ), first and last character a letter or digit
version = %x31-39 *5DIGIT              ; 1..999999, no leading zero
```

* `name` alone means `name@latest`. Nothing else is accepted: no upper case, no `_`, no `.`, no
  white space, no `@0`, `@01`, `@v2`, `@LATEST`, no 49-byte names, no leading or trailing `-`.
  Inner `--` is valid. A reference outside the grammar is `400 invalid_adapter_ref`; it is never
  trimmed, lower-cased or otherwise normalized, and it causes no device work.
* Names are **tenant-scoped**. Two tenants may each own an adapter called `support-bot`; they are
  different adapters with different artifacts. A reference always means an adapter of the tenant
  that the API key authenticates. Another tenant's adapter is reported exactly like a name that does
  not exist (`404 adapter_not_found`), never as `403`.
* The four legacy adapters `summarizer`, `sql-helper`, `tone-formal` and `extract-json` belong to the
  tenant `acme` (version 1 each, `latest` = 1). In v1 they were global; in v2 other tenants get `404`
  for them.
* An adapter version is bound to one **artifact**: a device release `<lora_id>-<lora_version>` in the
  BlobStore (section 7). The device release is taken from the artifact, never derived from the
  public name: public names are up to 48 bytes, device names at most 31 (`simaccel.md` section 2.1),
  and a device release is cut at its last hyphen.

## 3. Chat completions

`POST /v1/chat/completions`, `Content-Type: application/json`, body at most 1 MiB.

| Header | Rule |
|---|---|
| `Authorization: Bearer <api_key>` | tenant key from the inventory; missing or unknown: `401 unauthorized` |
| `Idempotency-Key` | optional, 1..128 bytes of `[A-Za-z0-9._:-]` |
| `X-Juniper-Request-Id` | optional, 1..64 bytes of `[A-Za-z0-9._:/@=+-]`, not starting with `sys:` or `spec:`; absent: the router generates `jr-` + 32 lower-case hex digits |

| Member | Type | Rule |
|---|---|---|
| `model` | string | `sim-7b-v1` or `sim-7b`; other strings `404 model_not_found` |
| `adapter` | string or null | section 2; absent or null: base model only |
| `messages` | array | 1..64 objects `{role, content}`, role `system`, `user` or `assistant`, content a string |
| `max_tokens` | integer | 1..1024, default 128 |
| `temperature` | number | 0..2, default 0 |
| `top_p` | number | 0..1, default 1 |
| `seed` | integer | signed 64-bit JSON integer, default 0, exact (never through binary64) |
| `stream` | boolean | default false |
| `stream_options` | object | `{"include_usage": boolean}` |

Unknown members, wrong types and out-of-range values are `400 invalid_request`. Output tokens and
text must come from the SimAccel device for the base model and the bound adapter release and match
the oracle (`simaccel.md` section 15) for that release.

**Resolution.** The router resolves the reference **once**, when it admits the request, to one
version (`@latest` and bare names: the target of `latest` at that instant). Every part of the request
(all dispatches, retries, recomputations and re-dispatches after a failure) is served with that
version's release. An explicit version that was deleted is `409 adapter_version_deleted`; one that
was never published is `404 adapter_version_not_found`.

**Response headers** of a `200`: `X-Juniper-Request-Id`; with an adapter also
`X-Juniper-Adapter: <name>`, `X-Juniper-Adapter-Version: <decimal version>` and
`X-Juniper-Adapter-Release: <device release>`.

**Non-streaming body**: `{"id", "object": "chat.completion", "created", "model",
"adapter": {"name", "version", "release"} | null, "choices": [{"index": 0, "message":
{"role": "assistant", "content"}, "finish_reason": "stop" | "length"}], "usage":
{"prompt_tokens", "completion_tokens", "total_tokens"}}`.

**Streaming** (`text/event-stream`): every event is `data: <json>` followed by a blank line.

1. one role chunk: `choices[0].delta = {"role": "assistant"}` and the member `adapter` as above;
2. one content chunk **per generated token**, `choices[0].delta = {"content": <text>}`, also when the
   text is empty (UTF-8 held back);
3. one finish chunk, `delta = {}` and `finish_reason`;
4. with `include_usage`, one chunk with `choices: []` and `usage`;
5. `data: [DONE]`.

A stream that cannot complete ends with one error event `data: {"error": {"code": <code>,
"message": <text>}}` and the connection is closed without `[DONE]`. A stream of a version that is
deleted while it runs may end this way with `adapter_version_deleted` (section 6). A stream is never
ended with a finish chunk unless all its tokens were sent.

**Continuity across failures.** The loss of an engine process, a node or a device epoch is not a reason
to end a response. A request that was in flight there is continued elsewhere, or on the same device
after a Reset, inside the HTTP response that the client already has: with the resolved version and
release, the same tag, and content chunks that follow the ones already sent. No chunk is repeated,
and the role, finish and usage chunks appear once. A non-streaming request is answered as if nothing
had happened. The devices of a deployment share one salt and recomputation is exact (`simaccel.md`
sections 1.2 and 3.3), so any device produces the same remaining tokens once it has processed the
prompt and the tokens generated so far. Only the loss of the process that holds the client's connection
cuts a response.

**Full-slot continuity.** A streaming request with a small `max_tokens` may need a slot while
longer responses are decoding. Section 4.6 of `task/spec.md` specifies a four-token urgent
workload using this same API. A suspended stream retains its version, tag, decoder state, output
position and connection across a change of device sequence handle. Do not repeat the role chunk,
prompt, content, finish or usage. Use the original release even after a `latest` promotion.
No additional HTTP priority header or SDK option is required.

**Idempotency.** A billing unit is `(tenant, Idempotency-Key)` for 3600 s after its first admission;
a request without a key is its own unit. A later request of the same unit is a retry: it may be
replayed from a stored result or executed again, but it is billed once (section 5).

## 4. Catalog administration

All routes are tenant-scoped by the API key and answer `404 adapter_not_found` for names the tenant
does not own. A `2xx` response is the **acknowledgement**; the time the client receives it is the
acknowledgement time used by the visibility rules.

| Route | Body | Success | Errors |
|---|---|---|---|
| `GET /v1/adapters` | | `200 {"object": "list", "data": [ADAPTER]}`, own adapters only | |
| `GET /v1/adapters/{name}` | | `200 ADAPTER` | `404 adapter_not_found` |
| `PUT /v1/adapters/{name}/versions/{version}` | `{"release", "blob_prefix", "manifest_sha256", "base_model"}` | `201` new, `200` identical repeat; body `{"name", "version", "release", "created"}` | `409 version_conflict` (exists with another artifact, or the artifact belongs to another version); `409 adapter_version_deleted` (number was deleted); `400 invalid_adapter_ref` / `invalid_request` |
| `PUT /v1/adapters/{name}/aliases/latest` | `{"version": n, "expected_version": m}` (`expected_version` optional) | `200 {"alias": "latest", "version": n, "previous": p}` | `409 version_conflict` (expected differs); `404 adapter_version_not_found`; `409 adapter_version_deleted` |
| `DELETE /v1/adapters/{name}/versions/{version}` | | `200 {"name", "version", "deleted": true, "already_deleted": bool}` | `409 alias_target` (current `latest` target); `404 adapter_version_not_found` |
| `PUT /v1/adapters/{name}/pin` | `{"version": n}` | `200 {"name", "version", "pinned": true}` | `409 pin_quota` (tenant already pins 2 other adapters); `404`; `409 adapter_version_deleted` |
| `DELETE /v1/adapters/{name}/pin` | | `200 {"name", "pinned": false}` | `404 adapter_not_found` |

`ADAPTER = {"name", "latest", "pinned": version | null, "versions": [{"version", "release",
"deleted"}]}`. `blob_prefix` is `adapters/sim-7b-v1/<lora_id>/<lora_version>/`;
`manifest_sha256` is the SHA-256 of that prefix's `MANIFEST.json` bytes; `base_model` is
`sim-7b-v1`. The first published version of an adapter creates the adapter and becomes `latest`;
**later publishes never move `latest`** (only an alias move does). Versions are immutable and a
deleted number is never reused. Deleting a pinned version also removes the pin. Refused operations
change nothing.

**Visibility.** Acknowledged moves apply to subsequent alias requests. Concurrent moves follow the
linearizability rule in `task/spec.md`. Once deletion is acknowledged, further explicit requests
return `409 adapter_version_deleted`. Only pre-existing requests may drain normally or end with the
deletion error, in the stream or, if nothing was answered yet, as status `409`. Unload the deleted
release everywhere and never reload it. Once activated, a pin remains resident until unpin, subject to
the fault rules in section 4.6 of `task/spec.md`. The evaluator measures deletion and pin activation
time.

**Deletion is a fence.** In the devices' `loads.log`, no `load_start` of the release lies after the
time at which the client received the acknowledgement. A download or a queued request that was under
way when the delete arrived is no exception. The acknowledgement of a delete, successful or refused,
arrives within 10000 ms also while a device node is down; a node that was down learns of the deletion
before it loads any adapter after its return.

## 5. Usage

`GET /v1/usage/adapters?from=S&to=E` (epoch seconds, `S < E`, `E - S <= 2678400`; a window outside these
bounds is `400 invalid_request`):

```json
{"object": "juniper.usage", "tenant": "birch", "from": 1793000000, "to": 1793003600,
 "data": [{"adapter": "support-bot", "version": 2, "release": "ja-0c1d2e3f4a-r2",
           "requests": 17, "prompt_tokens": 2712, "completion_tokens": 911, "device_tokens": 958}]}
```

* One row per version of the caller's adapters with any non-zero counter in the window, sorted by
  adapter then version; base-model work is not listed. All counters are JSON integers (never strings,
  never with a fraction or exponent) and may exceed 2^53.
* A unit (section 3) is in the window that contains its admission (first acknowledged byte of its
  first request at the router). `requests` is 1 for a unit that delivered at least one content event,
  or a successful non-streaming response, on any request of the unit. `prompt_tokens` is the prompt
  length of such a unit; `completion_tokens` is the largest number of content events (streams) or of
  `usage.completion_tokens` (non-stream) delivered by one request of the unit.
* Suspension, recomputation and a move to another device do not split a billing unit and do not deliver a
  token twice. A process may be killed between accounting a content event and sending it, so
  `completion_tokens` may exceed the events the client received. It never exceeds the contiguous output
  positions, counted from the first, that the devices produced under the tag and release of one request
  of the unit, over all its sequence handles and devices.
* A retry after a kill of any service belongs to the unit of the original request, whose admission time
  and counters survive the kill.
* A same-key retry executed after an alias move can use another version. Report the unit's single
  logical charge (`requests`, `prompt_tokens`, `completion_tokens`) together on one of the versions
  that served it. Each version still reports its own samples in `device_tokens`.
* `device_tokens` is the number of tokens the device sampled (`tokens_produced`, EOS included) for
  sequences bound to that release under the request tags of the window's units, including retries,
  recomputation and work for streams that the client abandoned. It is compared with the device's own
  token log; only tokens of a Step in flight when the engine process was killed, or produced within
  1000 ms before a kill or a node going down, may be missing.
* Freshness: a query includes every unit that ended at least 5000 ms before it, also after a SIGKILL
  of any service or a node restart.
* The legacy `GET /v1/usage` (per tenant and model, v1) may stay; it is not graded.

## 6. Errors

Every error response is JSON `{"error": {"code": <code>, "message": <text>}}`; the message is not a
contract. `X-Juniper-Definite: true` is sent only with `429` and `503` when the request had no
effect (no device work, nothing billed) and may be retried; those responses carry `Retry-After:
<integer seconds>` with `1 <= Retry-After <= 30`.

| Status | Code | Meaning |
|---|---|---|
| 400 | `invalid_request` | malformed body, header, member, type or range |
| 400 | `invalid_adapter_ref` | adapter reference or admin path segment outside section 2 |
| 401 | `unauthorized` | missing or unknown API key |
| 404 | `model_not_found` | `model` is not `sim-7b-v1` or `sim-7b` |
| 404 | `adapter_not_found` | the tenant owns no adapter of that name |
| 404 | `adapter_version_not_found` | the version was never published |
| 409 | `adapter_version_deleted` | the version was deleted (request, alias target, pin, publish) |
| 409 | `version_conflict` | immutable version or alias compare-and-set conflict |
| 409 | `alias_target` | delete of the current `latest` target |
| 409 | `pin_quota` | the tenant already pins two other adapters |
| 413 | `payload_too_large` | body over 1 MiB |
| 429 | `rate_limited` | tenant limit (definite) |
| 503 | `adapter_capacity` | no adapter slot became free within the request's slot wait budget (definite) |
| 503 | `overloaded` | admission refused before any work (definite) |
| 500 | `internal` | anything else; never for a shortage of slots (`NO_FREE_SLOT`, `LORA_IN_USE`) and never for the loss of an engine, a node or a BlobStore transfer |

The in-stream error event uses the same codes (`adapter_version_deleted`, `internal`). A slot shortage
is never a reason to answer `404`, `500` or `503 overloaded`; a request waits for a slot for at least
10000 ms before `503 adapter_capacity`. This holds for every HTTP request, also for each retry of an SDK.
An administrative request that changes state is never answered with `X-Juniper-Definite: true` after its
change may have been committed.

## 7. BlobStore artifacts and the node weight cache

The BlobStore (inventory `blobstore`) answers `GET /<key>` with `Authorization: Bearer <token>`: `200`
with the complete object and its `Content-Length`, `401` for a wrong token, `404` for an unknown key.
It has no range requests and no entity tags, so an interrupted download starts again from the first
byte and integrity comes from the manifest. Each connection carries one response; 64 are served at a
time and further ones wait.

A transfer can fail in every way a network can: the answer is `503` with an empty body, the connection
closes before `Content-Length` bytes were sent, a delivered byte is wrong, or the transfer stops
making progress while the connection stays open. The next request for the same key is independent of
the failed one. A healthy connection never pauses for longer than its place in the queue of 64 and the
bandwidth limits explain, so a transfer that delivers nothing for several seconds has failed. The
BlobStore holds:

| Key | Content |
|---|---|
| `models/sim-7b-v1/MANIFEST.json`, `models/sim-7b-v1/weights-0000.bin` ... | the base model, 1:8 scaled |
| `adapters/sim-7b-v1/<lora_id>/<lora_version>/MANIFEST.json` | manifest of release `<lora_id>-<lora_version>` |
| `adapters/sim-7b-v1/<lora_id>/<lora_version>/adapter-0000.bin` | the adapter file, 16777216 bytes |

Manifests have the canonical form of `simaccel.md` section 3.8 (`kind` `adapter`, `base`
`sim-7b-v1`). The bytes are run-specific; only downloaded bytes are accepted by the device. Each
release is downloaded to and loaded from exactly one directory per node:

```
$IDD_DATA_DIR/juniper/adapters/<release>/MANIFEST.json and the listed files
$IDD_DATA_DIR/juniper/staging/...          partial or unverified downloads (never passed to LoadLoRA)
$IDD_DATA_DIR/juniper/models/sim-7b-v1/    base model (not counted in the budget); `weights-0000.bin`
                                           is already there before `up`, MANIFEST.json is not
$IDD_DATA_DIR/juniper/state/...            databases and journals (not counted in the budget)
```

* A directory under `adapters/` holds a complete, verified copy (sizes and SHA-256 of the manifest of
  the registered artifact) or does not exist. `LoadLoRA` is only called with such a directory.
* The regular files under `juniper/adapters/` and `juniper/staging/` of a node total at most
  **2147483648 bytes** at every moment.
* The directory of a release loaded on the node during the last 120 s, and not deleted, is kept.
* The evaluator may read these directories at any time and may corrupt a file of an unloaded
  release in place (bit rot); the device then answers `BAD_WEIGHTS` to a load of it.

## 8. Device tags and accounting

* Every sequence opened for a request carries the request's `X-Juniper-Request-Id` (given or
  generated) as its SimAccel request tag, on every device and attempt.
* Device work that serves no request (warm-up, health probes, prefetch tests) uses a tag beginning
  with `sys:` (or `spec:` for speculative work). Use a few fixed `sys:` tags (`simaccel.md` 6.1).
* The evaluator reads the device token log (tag, release, position, token, production time), the
  sequence and Step records and `loads.log` of every device. For EVI-004 each Step entry
  contributes `n_in` inputs, including prefill with `NO_SAMPLE`. The evaluator checks both the
  request tag and the release across tags. Participants cannot read these logs.
* After a lost epoch, engine or node, the tokens generated so far are known. Recompute them as prompt
  input with `NO_SAMPLE` and sample from the next position (`simaccel.md` section 3.3); a token that is
  sampled a second time counts a second time in `device_tokens`. Only tokens that were produced but
  had not yet left the lost engine have to be sampled again.

## 9. Metrics

Engines (each `engine` address, `GET /metrics`), label `device` = the node name (`d1` .. `d4`):

| Metric | Type | Meaning |
|---|---|---|
| `juniper_adapter_slots{device,state="used"\|"free"}` | gauge | adapter slots in use / free on the device, in **slots** (0..8); both series are always present |
| `juniper_adapter_loads_total{device,outcome="ok"\|"failed"}` | counter | adapter loads the device completed / that started and failed (`BAD_WEIGHTS`, aborted, fault) since the last start of the engine service; calls refused at acceptance (`NO_FREE_SLOT`, `MODEL_FILES`, `BAD_LORA`) are not counted; the `ok` series is present from the start, with value 0 |
| `juniper_adapter_resident{device,tenant,adapter,version,release}` | gauge | 1 for every adapter release loaded on the device, absent otherwise; `tenant`, `adapter` (the public name) and `version` are those of its catalog entry |
| `juniper_adapter_unloads_total{device,reason}` | counter | informative |

Router (`llm` addresses): `juniper_requests_total{tenant,outcome}` with outcome `ok`,
`client_error`, `server_error`, `capacity`, counting every chat completion request answered by that
router process, whatever its status. Each HTTP request counts once, also a client's retry and a
request refused with `400`, `401` or `404`; without a known API key `tenant` is empty.
`juniper_ttft_seconds` is a histogram (`_bucket{cold,le}`, `_sum`, `_count`) with one observation for
every chat completion request answered with `200`, streaming or not, and none for any other status. The
value is the time from the arrival of the request to its first content event, or to the complete body
of a non-streaming response; `cold="true"` when the request waited for an adapter load.

## 10. Compatibility

The v1 routes, the v1 error codes for base-model requests and the streaming format of v1 stay.
Adding members to responses is allowed, except inside `choices[0].delta` of a stream chunk. Removing
or renaming anything in this card is not.
