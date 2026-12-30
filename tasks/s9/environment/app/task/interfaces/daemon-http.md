<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Node daemon (brambled) HTTP APIs

Each node runs one daemon with two listeners from its inventory entry: the local
API on `listen` (engines, loader, operators, evaluator node agent) and the peer
API on `peer_listen` (reached by other daemons only through the evaluator fabric
proxy). Error bodies use the origin format. HTTP/1.1 with `Content-Length` bodies;
chunked request bodies need not be supported.

## Local API

| Request | Response |
| --- | --- |
| `GET /healthz` | 200 `{"node":"n01","ready":true}` once the daemon accepts requests |
| `GET /metrics` | Prometheus text (`metrics.md`) |
| `GET /v1/versions/{model}/{version}` (legacy) | 200 `{"model","version","state","path"}`; `state` is `ready` (published), `downloading` or `failed`; unknown pair is 404 `NOT_FOUND` |
| `GET /v1/releases` | 200 `{"node":"n01","releases":[<release>...]}` |
| `GET /v1/releases/{root}` | 200 `<release>`; 404 `NOT_FOUND` |
| `GET /v1/models/{model}/active` | 200 `{"model","path","previous_root","root","version"}`; 404 when the node has no active release |
| `POST /v1/leases` `{"root":R,"holder":"engine-17","ttl_ms":30000}` | 201 `{"expires_in_ms":30000,"lease_id":"<opaque>","root":R}`; 404 `NOT_FOUND` when R is not published; 400 when `ttl_ms` is outside 5000..600000 |
| `PUT /v1/leases/{id}` | 200 renews to the original `ttl_ms`; 404 `NOT_FOUND` when unknown or expired |
| `DELETE /v1/leases/{id}` | 204; 404 when unknown |
| `GET /v1/leases` | 200 `{"leases":[{"expires_in_ms":N or null,"holder","lease_id","root"}]}` |
| `POST /v1/pins` `{"model","version","holder"}` (legacy) | 201 `{"holder","model","version"}`; 404 when the version is not published |
| `DELETE /v1/pins/{holder}` (legacy) | 204, removes every pin of that holder; 404 when none |

`<release>` is
`{"blocked_reason":null|"NO_SPACE","bytes_on_disk":N,"leases":N,"model":M,"path":P|null,"root":R,"state":S,"total_chunks":N,"verified_chunks":N,"version":V}`.
`state` is `downloading`, `blocked`, `published`, `evicting` or `failed`. `path` is
`<cache_dir>/releases/<root>` when published, else null. Legacy pins are listed by
`GET /v1/leases` with `expires_in_ms: null`, `holder` from the pin and a
`lease_id` of `pin:<holder>:<root>`.

A shared publication has one root-level release record, with the first seal's
model and version. Version and active lookups use the requested model's labels
and point to that same release directory when ready. The active lookup returns
the model's own previous root. Persist these bindings across restarts.

An abandoned download (REQ-S9-EVC-003) is dropped from `GET /v1/releases`, or
listed with state `failed`.

Everything these answers show survives a restart of the daemon: version bindings,
active and previous roots, leases and pins. `expires_in_ms` keeps counting while the
daemon is down, so a lease that ran out in the meantime is gone after the restart.

The announcement and report protocol with the controller is internal.

## Peer API

`GET /v1/chunks/{digest}` on `peer_listen`:

* 200 with exactly the chunk's bytes, `Content-Length` equal to the chunk length,
  and `Content-Type: application/octet-stream`, only when the daemon holds a
  verified copy;
* 404 `NOT_FOUND` when it does not; 400 `INVALID_ARGUMENT` for a malformed digest;
* 503 `BUSY` with an integer `Retry-After` when upload capacity is exhausted.

A file on disk can be damaged after its publication. A 200 response never carries
bytes that do not match the digest. A node that holds several copies of a chunk, in
one release or in several, answers 200 as long as one of them is intact, and 404 when
none is.

Requests carry `X-Bramble-Node: <requesting node id>` and may carry
`X-Bramble-Root: <root>`. Any other peer endpoint (availability maps, gossip) is
yours to design, lives on `peer_listen` under `/v1/peer/`, and is reached only
through the fabric base URLs. A peer base URL is opaque and may contain a path
prefix: append the request path to it.
