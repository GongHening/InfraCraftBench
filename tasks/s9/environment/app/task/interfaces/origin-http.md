<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Origin HTTP API

The origin listens on `origin.listen` from the inventory. Nodes reach it only via
their opaque `origin_url` base (an evaluator egress proxy that may add a path
prefix); clients append the paths below to the base URL without a double slash.
Error bodies are `{"code":"<CODE>","message":"<text>"}` with
`Content-Type: application/json`. Admin requests carry
`X-Bramble-Admin-Token: <contents of inventory admin_token_file without trailing newline>`;
a missing or wrong token is 401 `UNAUTHENTICATED`.

## Existing endpoints (behavior preserved)

| Request | Success | Notes |
| --- | --- | --- |
| `PUT /v1/models/{m}/versions/{v}/files/{name}` (admin) | 201 `{"bytes":B,"name":N,"sha256":H}` | Creates the version as a draft when absent; replaces the draft file. |
| `POST /v1/models/{m}/versions/{v}/seal` (admin) | 200 `{"files":n,"model":m,"root":R,"total_bytes":T,"version":v}` | Sealing a sealed version is idempotent and returns the same body. Sealing an empty draft is 409 `EMPTY`. |
| `GET /v1/models/{m}/versions` | 200 `{"model":m,"versions":[{"root":R or null,"sealed":bool,"total_bytes":T,"version":v}]}` | Versions sorted by name; unknown model is 404 `NOT_FOUND`. |
| `GET /v1/models/{m}/versions/{v}/manifest` | 200 v1 canonical bytes | 409 `NOT_SEALED` for a draft; 404 `NOT_FOUND`. |
| `GET /v1/models/{m}/versions/{v}/files/{name}` | 200 or 206 | Sealed versions only. One `Range: bytes=a-b` or `bytes=a-` range yields 206 with `Content-Range`; an unsatisfiable range is 416. An unknown version or file is 404 `NOT_FOUND`. |
| `GET /healthz` | 200 `{"ready":true}` | |
| `GET /metrics` | 200 Prometheus text | `metrics.md`. |

The legacy response of `seal` has no `root`; the new contract adds it. Names that
violate `manifest.md` are 400 `INVALID_ARGUMENT`.

## New and changed behavior

| Request | Success | Errors |
| --- | --- | --- |
| `PUT .../files/{name}` on a sealed version | none | 409 `SEALED`; nothing changes |
| `POST /v1/models/{m}/versions/{v}/reopen` (admin) | 200 `{"model":m,"version":v,"draft_of":R}` | 404 `NOT_FOUND`; 409 `NOT_SEALED`. The draft starts with the sealed file list; the name keeps serving the old root until the next `seal`. |
| `GET .../manifest?format=v2` | 200 v2 canonical bytes of the root the name currently maps to | 404, 409 `NOT_SEALED` |
| `GET /v1/manifests/{root}` | 200 v2 canonical bytes | 404 `NOT_FOUND`, 400 `INVALID_ARGUMENT` |
| `GET /v1/chunks/{digest}` | 200 exact chunk bytes, `Content-Length` = chunk length | 404 `NOT_FOUND`, 400 `INVALID_ARGUMENT` |

Both v2 lookups (by name and by root) return the exact manifest bytes of the
first seal of that root, even when the requested model or version differs.
A later seal returns the requested model and version in its seal response.
The v1 manifest and version listing continue to use the queried label. A root and its chunks stay retrievable after the name is
re-sealed. Manifest and chunk responses carry `Content-Type: application/json`
and `application/octet-stream` respectively and an exact `Content-Length`.

## Egress

The origin MUST NOT send more response-body bytes, summed over all clients, than
`origin.egress_bytes_per_second` in any sliding second plus 4,194,304 bytes. A
response that would exceed the cap is delayed (streamed slower), not failed; an
origin MAY answer 503 `BUSY` with an integer `Retry-After` when it queues too
much. A value of 0 in the inventory means unlimited (development only).

Requests from nodes carry `X-Bramble-Node: <node id>`; the origin uses it only for
metrics labels.
