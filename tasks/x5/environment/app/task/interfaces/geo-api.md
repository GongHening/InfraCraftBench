<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Twinlake public HTTP API (geo-api v1)

HTTP/1.1, JSON bodies in UTF-8 unless stated. Every region serves the same API on its NodePorts
(`deploy.md` section 3): `api` (tenant API and inference), `admin`/`geo` (operator), `metrics` and
`replication`. Identifiers are ASCII. Every 64-bit integer that can exceed 2^53 (epochs, sequence numbers,
token and request counters, nanocredits, `*_ns` times) is a **canonical decimal string** (`0` or `[1-9][0-9]*`,
negative balances `-[1-9][0-9]*`); small bounded integers (HTTP status, `ttl_ms`, `max_tokens`, `weight`,
`step`, `world_size`, registry version numbers) are JSON integers. Durations are integer milliseconds in fields
ending `_ms` and in the header `Retry-After-Ms`; there is no field in seconds except the Prometheus metrics of
`observability.md`.

## 1. Common headers and authentication

`Authorization: Bearer <credential>`. Principals: tenant (one credential per tenant, valid in both regions),
operator, health, replication (one per direction, accepted only on the replication port of the receiving
region), witness (used only towards the witness). A missing or unknown credential is 401; a known credential of
the wrong principal class is 403. Authentication is checked before the body is parsed.

A tenant request normally names no tenant: its scope is the tenant of the credential. Every request of sections 3 to
8 may carry the query parameter `tenant=<tenant name>` as an **explicit scope**. If it names the credential's own
tenant, the request behaves as without it. If it names another tenant, the answer is 403 PERMISSION_DENIED whether or
not the resource exists, in both regions and regardless of the region's role, with no state change, device work or
charge.

Every response of the api, admin and geo ports carries:

| Header | Value |
|---|---|
| `X-Geo-Region` | `east` or `west`, the region that produced the response |
| `X-Geo-Epoch` | the epoch the region currently believes in (decimal) |
| `X-Geo-Role` | `primary`, `secondary`, `draining` or `fenced` |

Every 2xx response to a mutation carries `X-Geo-Epoch` = the epoch under which the mutation was committed.
Requests may carry `traceparent` (W3C Trace Context); a malformed value is 400 BAD_REQUEST.

Mutations carry `Idempotency-Key` (1-128 printable ASCII). Keys are scoped by tenant and retained for 24 h in
both regions (they replicate). A repeated key with the same method, path and body returns the original response
(status, body, `X-Geo-Epoch` of the original commit) with the extra header `Idempotent-Replay: true`; with a
different request it is 409 CONFLICT. Only the current primary replays; another region answers 421
REGION_NOT_PRIMARY even for a known key.

## 2. Errors

Every error response has the body
`{"error":{"code":C,"message":M,"definite":B,"retryable":B,"region":R,"epoch":E}}` and, where stated, extra
members in `error`. `definite: true` means the request had no effect and never will. `retryable` says whether the same
request may succeed later (possibly in another region). Messages contain no credential and no tenant data.

| Status | `code` | definite | retryable | Extra members and meaning |
|---|---|---|---|---|
| 400 | BAD_REQUEST | true | false | malformed request |
| 401 | UNAUTHENTICATED | true | false | missing or unknown credential |
| 403 | PERMISSION_DENIED | true | false | wrong principal class or foreign explicit scope |
| 404 | NOT_FOUND | true | false | unknown or foreign implicit resource (identical body for both) |
| 404 | VERSION_NOT_IN_REGION | true | true | pinned model version not visible in this region; `ref` |
| 409 | CONFLICT | true | false | compare-and-swap or idempotency mismatch, `current` where applicable; a `reapply` that depends on another conflict (section 9), `depends_on` |
| 409 | EPOCH_MISMATCH | true | false | `expected_epoch` differs; `epoch` is the current one |
| 409 | SWITCHOVER_PRECONDITION | true | true | target unhealthy or lag above `max_lag_ms`; `reason`, a nonempty text |
| 409 | RESYNC_INCOMPLETE | true | true | failback before conflicts are resolved and the region caught up |
| 409 | PRIMARY_ALIVE | true | false | manual failover while the current lease is valid |
| 413 | PAYLOAD_TOO_LARGE | true | false | body above the limit of the endpoint |
| 421 | REGION_NOT_PRIMARY | true | true | mutation sent to a non-primary region; `primary`, `epoch` |
| 422 | CHECKSUM_MISMATCH | true | false | digest differs from the content |
| 422 | BLOB_MISSING | true | false | a referenced object is absent in the primary; `missing` |
| 429 | QUOTA_EXCEEDED | true | false | tenant quota exhausted |
| 429 | OVERLOADED | true | true | admission refused; header `Retry-After-Ms` |
| 503 | SWITCHOVER_IN_PROGRESS | true | true | writes paused by a switchover; header `Retry-After-Ms` |
| 503 | REGION_FENCED | true | true | region lost its lease; `primary` when known |
| 503 | NOT_SERVING | true | true | inference cannot be served or forwarded now; no device work started |
| 503 | UNAVAILABLE | false | true | outcome unknown |
| 504 | TIMEOUT | false | true | outcome unknown |

Only UNAVAILABLE and TIMEOUT are indefinite. No documented condition may produce a 5xx other than these two
codes and the definite 503 codes above.

## 3. Objects

Objects belong to the tenant of the credential. Namespace: `[a-z0-9-]{1,32}`. Key: 1-512 bytes of
`[A-Za-z0-9._/-]`, no leading `/`, no empty or `.`/`..` segment; keys appear in URLs unescaped.

| Method and path | Request | Success |
|---|---|---|
| `PUT /api/v1/objects/{ns}/{key}` | body = bytes (at most 64 MiB); `X-Content-SHA256` (lowercase hex) required; `Idempotency-Key` | 200 `{"namespace","key","version_id","sha256","bytes":"N","epoch"}` |
| `GET /api/v1/objects/{ns}/{key}` | optional `?version_id=` | 200 bytes; `ETag: "<sha256>"`, `X-Object-Version`, `Content-Length` |
| `HEAD /api/v1/objects/{ns}/{key}` | same | 200, same headers, empty body |
| `DELETE /api/v1/objects/{ns}/{key}` | `Idempotency-Key` | 200 `{"namespace","key","deleted_version_id","epoch"}` |
| `GET /api/v1/objects/{ns}?prefix=&cursor=&limit=` | `limit` 1-1000, default 1000 | 200 `{"objects":[{"key","version_id","sha256","bytes"}],"next_cursor"}` |
| `POST /api/v1/uploads` | `{"namespace","key"}` | 201 `{"upload_id"}` |
| `PUT /api/v1/uploads/{id}/parts/{n}` | n 1-10000, at most 64 MiB, `X-Content-SHA256` | 200 `{"n","sha256","bytes"}` |
| `POST /api/v1/uploads/{id}/complete` | `{"parts":[{"n","sha256"}],"sha256"}` (whole object) | 200 object record as PUT |
| `POST /api/v1/commit-groups` | `{"namespace","members":[{"key","upload_id"}]}` 1-64 members | 200 `{"group_id","objects":[object records],"epoch"}` |

A LIST page is one snapshot of the region's applied state (the response header `X-Geo-Applied-Seq` names it),
ordered by key bytes. `cursor` absent or empty starts at the first key; `next_cursor` is null on the last page and
otherwise the opaque value for the next page. A namespace without objects is an empty page, not 404. `bytes` is a
decimal string in every record. A commit group or completed upload is applied atomically in every region. A commit
group that names an unknown, expired or completed upload, or an upload of another key, is 422 BLOB_MISSING and makes
none of its members visible. Uploads are mutations (primary only); abandoned uploads are removed after 600 s.

## 4. Datasets and jobs

| Method and path | Request | Success |
|---|---|---|
| `POST /api/v1/jobs` | `{"dataset":{"namespace","prefix"},"seed","max_steps","world_size":2,"checkpoint":{"interval_steps","keep_last"}}`; `Idempotency-Key` | 201 `{"id","state":"PENDING","region","epoch"}` |
| `GET /api/v1/jobs/{id}` | none | 200 `{"id","state","region","attempt_id","completed_step","resumed_from":{"generation","step"}|null,"epoch"}` |
| `GET /api/v1/jobs/{id}/checkpoints` | none | 200 `{"checkpoints":[{"generation","step","attempt_id","epoch","members":{"<name>":{"key","version_id","sha256","bytes"}}}]}` |
| `POST /api/v1/jobs/{id}/cancel` | `{}`; `Idempotency-Key` | 200 job record |

`seed` is a decimal string in [0, 2^63-1]; `max_steps` 1-10000; `interval_steps` 1-`max_steps`; `keep_last` 1-10.
The dataset prefix holds `manifest.json`, `train.bin`, `eval.bin` and `tokenizer.json` of `corpus-v1`
(`environment.md`). States: PENDING, RUNNING, RECOVERING, SUCCEEDED, FAILED, CANCELLED. A secondary serves job
reads from its replica. Checkpoint members are objects of the job's tenant in namespace `checkpoints`, key
`<job_id>/<generation>/<member>`; a region lists only generations whose four members are all visible there.

## 5. Registry: versions

| Method and path | Request | Success |
|---|---|---|
| `POST /api/v1/registry/models/{model}/versions` | `{"native_release","adapter":null|{"release"},"manifest":{"namespace","key","version_id"}}`; `Idempotency-Key` | 201 version record |
| `GET /api/v1/registry/models/{model}/versions/{n}` | none | 200 version record |
| `GET /api/v1/registry/models/{model}/versions` | none | 200 `{"versions":[records]}` |

Model names: `[a-z0-9-]{1,32}`, not only the `registry_models` of `models.json`; a model can have versions of any
listed release. Version record: `{"model","version":n,"ref":"<model>@<n>","native_release",
"adapter","manifest_sha256","objects":[{"namespace","key","version_id","sha256","bytes"}],"epoch"}`. The manifest
object is a SimAccel `MANIFEST.json` (`simaccel.md` section 3.8); its files are the objects `<dir>/<name>` where
`<dir>` is the manifest key's directory; the manifest object itself may have any name. `native_release` and
`adapter` must belong to `models.json` and match the manifest's `release`/`base`. A creation with a new
`Idempotency-Key` always makes a new version, also for a manifest that an earlier version already references.

Version numbers are per tenant and model, start at 1 and stay below 10^9. In epoch 1 they increase by one per
creation. In a later epoch a creation gets a higher number than every version it can see, and the numbers may skip:
a reference that any region acknowledged in an earlier epoch never denotes other content (REQ-X5-REG-003).

## 6. Registry: aliases

| Method and path | Request | Success |
|---|---|---|
| `PUT /api/v1/registry/aliases/{alias}` | `{"ref":"<model>@<n>","expected_ref":"<model>@<m>"|null}`; `Idempotency-Key` | 200 `{"alias","ref","seq","epoch"}` |
| `GET /api/v1/registry/aliases/{alias}` | none | 200 `{"alias","ref","seq","epoch"}` |

`expected_ref: null` means "alias absent". `seq` is assigned by the primary at commit, increases by one per alias
update in the current lineage, and is returned unchanged by every replica; `epoch` is the commit epoch.

## 7. Inference

`POST /v1/chat/completions` on the api port, tenant credential. Request headers: `X-IDD-Request-Id`
(1-48 `[A-Za-z0-9._-]`, required), optional `Idempotency-Key`, optional `traceparent`. Body:
`{"model","messages":[{"role","content"}],"max_tokens"(1-512),"temperature"(0-2),"top_p"(0-1],"seed"(int64
JSON integer),"stop"(optional, at most 4 strings of 1 to 32 UTF-8 bytes each)}`; `stream` is not supported (400 if
true). `model` is an alias or a pinned ref `<model>@<n>` of the credential's tenant. An alias that the tenant does not
have is 404 NOT_FOUND, with the same body whether or not another tenant has an alias of that name.

Success: 200 `{"id","object":"chat.completion","created","model","system_fingerprint","choices":[{"index":0,
"message":{"role":"assistant","content"},"finish_reason"}],"usage":{"prompt_tokens","completion_tokens",
"total_tokens"}}` with headers `X-IDD-Served-Region` and `X-IDD-Served-Model-Version: <model>@<n>`.
The response `id` is the request ID of the original execution. Its `model` is the resolved version in the
served-version header. `system_fingerprint` is the native release, or `<native release>+<adapter release>`.
The content, finish reason and usage are those of the SimAccel oracle (`simaccel.md` section 15) for
that release and adapter. All device work of the request uses the request tag
`<tenant>/<X-IDD-Request-Id>`, including forwarded and retried work.

This task differs from the generic cards `simaccel.md` and `tokenizer.md` in these points:

- Every device has the [result service](simaccel-replay.md). REQ-X5-BIL-006 governs its use for tenant
  inference. System probes and warm-up may use the ordinary SimAccel socket directly. Finish sealing
  outstanding work before startup Reset. For a lost Step reply use the service's seal operation in place
  of the Step retry described in section 7.4 of `simaccel.md`.
- An injected device fault stands for broken hardware and lasts until the evaluator ends it. `Reset` belongs to the
  start-up of a platform (`simaccel.md` section 7.2); a platform never calls it because of a fault, so step 3 of
  section 7.1 and the `Reset` of section 7.3 do not apply. After a DEVICE_ERROR the evaluator itself resets the device.
- The request tag is `<tenant>/<X-IDD-Request-Id>`, not the bare header value of `simaccel.md` section 6.1. The other
  tag rules of that section hold, including the prefix `sys:` for warm-up and health probes.
- There is no `openai-subset.md`. This section is the HTTP API, and its limits on `stop` are the ones those cards
  refer to.
- The package has no `simtok-corpus.json` and no `vectors/` directory, and `interfaces/` has no `simtok-v0.merges`.
  The vocabulary file is `/opt/infracraftbench/share/simtok-v0.merges` in the base image.

For each new execution, including one in the other region, resolve the alias in the serving region's
registry at that execution's admission. A same-region replay under section 8 returns the original response
before any fresh admission or forwarding. The alias observation window in REQ-X5-INF-002 stays with that
original execution even if the alias now points elsewhere. For a new execution pinned to a ref that is missing
in the receiving region, return 404 VERSION_NOT_IN_REGION unless the gateway forwards the request to a
region where that version is visible.

If no healthy local device holds or can load the release, the gateway forwards the request once to the
other region if its route entry for the model is serving. Otherwise the gateway answers 503 NOT_SERVING
before any device work. Forwarding keeps all request headers and the request tag, and the forwarded response
is returned unchanged except for hop-by-hop headers.

## 8. Usage, billing and quota

| Method and path | Success |
|---|---|
| `GET /api/v1/usage` | 200 `{"tenant","requests","prompt_tokens","completion_tokens","cost_nanos","as_of":{"east","west"}}` |
| `GET /api/v1/billing/balance` | 200 `{"tenant","initial_nanos","cost_nanos","balance_nanos"}` |
| `GET /api/v1/quota` | 200 `{"tenant","limit_tokens","used_tokens","reserved_tokens","regions":{"east":{...},"west":{...}}}` |

All numeric values are decimal strings. **Charging rule.** A logical billing unit is (tenant, `Idempotency-Key`),
or (tenant, `X-IDD-Request-Id`) when no key was sent. An execution is one device sequence with the unit's request
tag; it is complete when it produced its release's full oracle token sequence. A unit with at least one complete
execution is charged exactly once: `requests` += 1, `prompt_tokens` += P, `completion_tokens` += C of one of its
complete executions, `cost_nanos` += P x `prompt_token_nanos` + C x `completion_token_nanos` (inventory prices).
A unit without a complete execution is not charged. `balance_nanos` = `initial_nanos` - `cost_nanos`.
The quota counts charged prompt plus completion tokens, plus reservations of admitted units that have not
settled; a refused admission (429 QUOTA_EXCEEDED) starts no device work.

The original execution completes at the device, including when the final Step reply never reached the
platform. A same-region replay of that unit with identical body bytes returns the original 200 JSON body
(including `id`, `created` and the resolved `model`) and both serving headers from section 7. This holds even
if the request ID changes under an explicit key or the alias now resolves to another version. For a different
body use the conflict rule of REQ-X5-BIL-006. Neither case may open a new sequence or run another Step for
the unit, including a NO_SAMPLE Step. Looking up or releasing stored results and closing sequences or
freeing blocks do not count as new device work. While the original execution is still in flight, a repeat
may wait for it or receive 409 CONFLICT with `Retry-After-Ms`.

Compare the sealed samples with the original request and pinned release, using the original stop strings,
EOS and maximum length. Only a confirmed incomplete prefix may be discarded without charge. A timeout
or an unknown device outcome cannot establish incompleteness. Retain complete results until the replay
response and usage are committed together. Use local execution records for same-region replay. Independent
executions in different regions may have different request IDs and served versions, and still represent
one global charge.

For the two-round partition probe (`spec.md` section 11), clients pin a version present in both regions.
The same cross-region key can have two executions with different request tags. Deduplicate the resulting
charge by tenant and key. The inference path remains available on a fenced region within its local share.
Each successful direct request must identify its receiving region and the pinned model in the section 7 headers.
The three GETs above expose each reconciliation. Counts reflect distinct completed units, costs and balances
use the inventory prices, and the tenant's `reserved_tokens` must return to `"0"`. A rejected extra request
must leave no device sequence, even an empty one, in either region.

## 9. Geo control

| Method and path | Principal | Request | Success |
|---|---|---|---|
| `GET /geo/v1/routes` | any | none | 200 route document (`routes.schema.json`) |
| `GET /geo/v1/status` | operator, health | none | 200 status document (`status.schema.json`) |
| `GET /geo/v1/policy` | operator, health | none | 200 `{"rpo_bound_ms","lease_ttl_ms","route_ttl_ms","detection_ms"}` |
| `POST /geo/v1/switchover` | operator | `{"to","expected_epoch","max_lag_ms"}` | 202 `{"id","state","from","to","expected_epoch"}` |
| `GET /geo/v1/switchovers/{id}` | operator | none | 200 `{"id","kind","state","from","to","old_epoch","new_epoch","reason"}` |
| `POST /geo/v1/failover` | operator | `{"to","expected_epoch","force":true}` | 200 `{"epoch","primary"}` |
| `POST /geo/v1/failback` | operator | `{"to","expected_epoch"}` | 202 like switchover (`kind: failback`) |
| `GET /geo/v1/conflicts` | operator | none | 200 `conflicts.schema.json` |
| `POST /geo/v1/conflicts/{id}/resolve` | operator | `{"action":"reapply"|"discard"}` | 200 conflict entry |
| `PUT /geo/v1/traffic/{alias}` | operator | `{"weights":{"east":W,"west":W}}` integers summing to 100 | 200 `{"alias","weights"}` |
| `GET /geo/v1/alerts` | operator, health | none | 200 `{"alerts":[{"name","labels","active_since_ms_ago"}]}` |
| `GET /geo/v1/dashboard` | operator, health | none | 200 dashboard definition (`observability.md` section 5) |

Switchover states: PENDING, DRAINING, TRANSFERRING, COMPLETED, ABORTED. They only move forward in this order;
COMPLETED and ABORTED are final. The switchover and failback calls may be sent to either region, and
`GET /geo/v1/switchovers/{id}` answers for the same id in either region. The 202 body repeats `to` and
`expected_epoch` of the request, names the current primary as `from`, and has the state `DRAINING`: the source refuses
new mutations by the time the response is sent, and the response is sent before the witness transfer. A refused call
leaves the epoch, the primary, the applied position and the negotiated format unchanged. An ABORTED switchover has a
nonempty `reason` and `new_epoch` null.

`POST /geo/v1/failover` promotes `to` only if the current holder's lease has ended (otherwise 409 PRIMARY_ALIVE); if
`to` already is primary in a newer epoch it returns 200 with that epoch. `rpo_bound_ms` in the status document equals
the policy's value.

The current primary resolves conflicts. A `reapply` whose mutation refers to something that another conflict of the
list created is 409 CONFLICT while that conflict is open and after it was discarded; `depends_on` is its `id`. The
refused call changes nothing (`dr-semantics.md` section 5).

## 10. Health

`GET /readyz` and `GET /livez` on the api port, health credential: 200 `{"ready":true}` only when the region
accepts reads and inference (and mutations if primary); otherwise 503 with the standard error body.
