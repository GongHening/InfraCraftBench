<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluator object store (`ostore`)

The evaluator runs this service outside participant allocations at inventory
`ostore_url`; `codebase/services/objstore/server.py` is the same program for local
development. The evaluator keeps its operation log (every request with principal,
method, key, status, generation, ETag and timing) and the content of every object
generation. The store is restarted only by the evaluator and never loses acknowledged
writes.

## Model

Buckets are fixed by the evaluator: one per tenant, `rlpost-<tenant>`. Each tenant has its
own bearer credential (inventory `tenants[].ostore_credential`) valid only for its
bucket; there is no global credential. Objects are byte strings of at most 4194304 bytes
under UTF-8 keys of 1-1024 bytes. Every successful PUT or DELETE takes the next value of
one store-wide int64 generation counter. The ETag of an object is its lowercase sha256,
always transmitted in double quotes. Single-object writes are atomic: readers see the
complete previous or the complete new object. There are no multi-object transactions.

## API

Keys appear percent-encoded in the path after `/o/`. All requests carry
`Authorization: Bearer <credential>`.

| Method and path | Request | Success |
|---|---|---|
| PUT /v1/b/{bucket}/o/{key} | body, `Content-Length`, `X-Content-SHA256: <hex>`, optional `If-None-Match: *` or `If-Match: "<etag>"` | 200 `{"bucket","key","generation","etag","size","created"}`, headers `ETag`, `X-Generation` |
| GET /v1/b/{bucket}/o/{key} | optional `If-Match` | 200 bytes, `ETag`, `X-Generation` |
| HEAD /v1/b/{bucket}/o/{key} | - | 200 headers only |
| DELETE /v1/b/{bucket}/o/{key} | optional `If-Match` | 200 `{"generation"}` |
| GET /v1/b/{bucket}/o?prefix=&start_after=&limit= | limit 1..1000 (default 1000) | 200 `{"items":[{"key","generation","etag","size"}],"next_start_after":KEY or null}` in UTF-8 byte order of keys |
| GET /healthz | no credential | 200 |

Errors are `{"error":{"code","message","retryable"}}` (HEAD: status and `X-Error-Code`
only): 400 BAD_REQUEST (missing digest or length, malformed condition or key), 401
UNAUTHENTICATED, 403 PERMISSION_DENIED (credential not valid for the bucket), 404
NOT_FOUND or NO_SUCH_BUCKET, 412 PRECONDITION_FAILED, 413 TOO_LARGE, 422 DIGEST_MISMATCH
(body differs from `X-Content-SHA256`; nothing is written), 503 UNAVAILABLE (retryable;
the request had no effect).

## Faults the evaluator may inject

Only through its private admin interface, recorded in its log:

* `unavailable`: 503 before any effect, for a share of requests matching a method/key
  prefix for a bounded window;
* `delay`: added latency before handling;
* `reset_after_commit`: a PUT is applied and acknowledged in the log, then the
  connection is closed without a response. A client must treat a lost response as
  unknown and resolve it (for example HEAD, or a conditional retry that returns 412 and a
  matching ETag), never as a definite failure that permits writing different bytes.
