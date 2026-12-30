<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Billing: usage-event/2, usage and records APIs, ledger export

The billing service runs on the edge node (`billing` endpoint, port 8090). Billing counts what the
device did, as reported by the engine that drove the device; it never re-tokenizes text. SDK token
counts are advisory and never reach billing.

## 1. Units

A billing unit is `(tenant, unit key)`: the `Idempotency-Key` of the request, or its
`X-IDD-Request-Id` when no key was sent, within 3600 s of the unit's first admission.

| Unit outcome | Charge |
|---|---|
| some attempt `completed` | `requests=1`, `prompt_tokens` and `completion_tokens` of the attempt with the lowest `attempt` number among the completed ones |
| no completed attempt, some `interrupted` attempt with `delivered_tokens > 0` | `requests=1`, its `prompt_tokens`, `completion_tokens` = the largest `delivered_tokens` among those attempts |
| otherwise (`failed_definite`, `replayed`, interrupted before any token) | nothing |

`replayed` attempts (answers from the idempotency store) add nothing. A charge is attributed to the
release, adapter and template of the charged attempt. `total_tokens = prompt_tokens +
completion_tokens`. Token counts are int64.

## 2. Ingest: usage-event/2

`POST /internal/v1/usage-events` with `Authorization: Bearer <internal token>` (inventory
`config.internal_token`; the local billing check passes it with `--internal-token-file`):

```json
{"schema":"usage-event/2","event_id":"s13.7.42/1","tenant":"acme","unit_key":"k-42",
 "request_id":"s13.7.42","attempt":1,"outcome":"completed",
 "release":"sim-7b-v2","adapter":null,"template":"hy-chat/2",
 "prompt_tokens":812,"completion_tokens":64,"delivered_tokens":64,
 "admitted_ms":1731000000123,"finished_ms":1731000001456}
```

| Field | Rule |
|---|---|
| `event_id` | 1-160 bytes; the identity of the event |
| `attempt` | integer >= 1; the router's dispatch attempt or the SDK retry ordinal, unique per unit |
| `outcome` | `completed`, `interrupted`, `failed_definite` or `replayed` |
| `prompt_tokens`, `completion_tokens`, `delivered_tokens` | int64 >= 0; device-observed; `delivered_tokens` = token events written to the client |
| `release`, `adapter`, `template` | canonical catalog ids (`adapter` may be null) |
| `admitted_ms`, `finished_ms` | epoch ms |

Answers: 201 `{"event_id","status":"accepted"}` when stored; 200 `{"status":"duplicate"}` when an
event with the same `event_id` and an identical payload exists; 409 `{"error":{"code":"event_conflict"}}`
when the `event_id` exists with a different payload; 400 for a malformed event; 401 without the
token. A 200 or 201 is sent only after the event is durable (it survives SIGKILL of the service).
Events of a unit may arrive in any order and more than once.

## 3. Usage API

`GET /v1/billing/usage?tenant=T&from=S&to=E&group_by=release` (epoch seconds, `from < to`, range
<= 31 days), `Authorization: Bearer <tenant api key>`; another tenant's key is 403. A unit belongs
to the window of its first `admitted_ms`. Response:

```json
{"object":"billing.usage","tenant":"acme","from":1731000000,"to":1731003600,"group_by":"release",
 "data":[{"release":"sim-7b-v2","requests":10,"prompt_tokens":8120,"completion_tokens":640,"total_tokens":8760}]}
```

Rows are sums over the charged units; values are JSON integers and may exceed 2^53. Events are
visible in the usage API within 5 s of their acknowledgement. The router reports usage promptly: the
unit of a finished request is in the usage and records APIs within 5 s of the end of the request while
the billing service is up. Events the router could not deliver because the service was down are
delivered after its restart. They also survive SIGKILL of the router: once both services are ready
again, the unit of every request that had ended before the kill is in both APIs within 10 s, charged
once. The ingest, usage and records APIs answer every request within 10 s.

## 4. Records API

`GET /v1/billing/records?tenant=T&from=S&to=E&limit=N&cursor=C` (limit 1..1000, default 100):

```json
{"object":"list","data":[{"unit_id":7290382117301174273,"unit_key":"k-42","release":"sim-7b-v2",
 "adapter":null,"template":"hy-chat/2","requests":1,"prompt_tokens":812,"completion_tokens":64,
 "total_tokens":876,"admitted_ms":1731000000123}],"next_cursor":"..."}
```

`unit_id` is a unique positive int64 JSON number (typically above 2^53). `next_cursor` is null on
the last page. One record per charged unit.

## 5. Ledger export and service command

The build provides `.halyard-build/bin/halyard-ledger-export --data-dir DIR`, which reads a stopped
copy of the billing data directory and prints one JSON line per charged unit: `unit_id, tenant,
unit_key, release, adapter, template, admitted_ms, requests, prompt_tokens, completion_tokens`. It
exits with status 0 within 60 s.

The build provides `.halyard-build/bin/halyard-billing --listen HOST:PORT --data-dir DIR
--tenants FILE --internal-token-file FILE`; `--tenants` is a JSON array of
`{id, api_key, cache_group?}`. It serves until SIGTERM and answers `GET /healthz` with 200 once it
accepts events, within 20 s of its start.

In a deployment the service keeps its data directory at `$IDD_DATA_DIR/billing` on the edge node, with
regular files and directories only (no symbolic links). The evaluator exports the ledger from a copy of
that directory, taken after it has stopped the service at least 5 s after the last call ended.

## 6. Durable replay

A replay leaves the original unit_id, admitted_ms, serving tuple, requests and token counts
unchanged across the records API and ledger export. A definite conflict or context rejection
does not open a unit. After quiescence the evaluator queries the original admission window before
rollback, while the release is retired and again after rollout B's weight change. Each records
query uses limit=1000 and the probe has fewer than ten charged units.
