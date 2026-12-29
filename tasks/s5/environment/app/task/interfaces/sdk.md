<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: Python and Java SDKs and the `sdk-testee` driver

Both SDKs implement the same client semantics on top of `meta-api.md` and `chunk-api.md`. The
evaluator drives them only through the framed `sdk-testee` executables against its own scripted
servers and counts the requests that actually arrive; values reported by an SDK are not trusted.

## 1. Library surface (informative names, normative behavior)

* Python package `tidewater` (`sdk/python/tidewater`): `Client(meta_urls, timeout_ms=30000,
  max_layout_refreshes=2)`, `put(key, data, upload_token=None)`, `get(key)`,
  `get_range(key, offset, length)`, `delete(key, request_token=None)`, `stat(key)`; errors are
  `tidewater.TideError` with `code`, `retryable`, `definite`.
* Java package `io.tidewater.sdk` (`sdk/java`): `TideClient` with the same operations
  (`getRange(String key, long offset, long length)`), errors are `TideException`.
* Keys are Java/Python strings sent as their UTF-8 bytes without normalization and percent-encoded as
  in `meta-api.md` §1 (`a b+c/ü` becomes `a%20b%2Bc%2F%C3%BC`). Object ids, versions, sizes, offsets
  and lengths are unsigned 64-bit quantities; Java code must not truncate them to `int` and must
  treat object ids above `2^63-1` as unsigned.

## 2. Call semantics (normative, identical in both SDKs)

* **Deadline.** Each call has one total deadline, `timeout_ms` (default 30,000 ms), starting before
  the first request. Every connection, request and wait is bounded by the remaining time. Expiry
  yields `TIMEOUT` (`retryable: true`; `definite: false` for put/delete, `true` for reads).
* **Metadata requests.** At most 3 attempts per metadata step. `NOT_PRIMARY` with `x-tide-primary`
  switches to that URL; without a hint, and on connection failure or a definite `UNAVAILABLE`, the
  next configured URL is tried. Other metadata errors are returned with their code unchanged.
* **Reads.** Resolve the key once (`GET /v1/keys/{key}`); later layout refreshes use
  `GET /v1/objects/{object_id}/layout` so one call never mixes object versions. For each needed chunk:
  * Replicated chunk (non-empty `replicas`): try replicas in listed order, each once per layout.
  * EC chunk (no replicas, stripe present): read the data fragment directly (`chunk-api.md` §2.3);
    if that fails, `POST /v1/reconstruct` to up to two coordinators chosen from the stripe's other
    stored fragments in ascending `frag_index` order.
  * A reply whose `x-tide-crc32c` does not match the received bytes is a failed source; its bytes
    are discarded. A `STALE_LAYOUT` reply triggers a layout refresh (at most `max_layout_refreshes`
    = 2 per call); after a refresh the chunk's sources are retried from the new view, even when that
    view is identical to the old one. While sources keep replying `STALE_LAYOUT`, the call uses every
    allowed refresh before it gives up: a persistently stale chunk costs exactly 2 refreshes by
    default, then `DATA_UNAVAILABLE`.
  * When no source of a chunk succeeds the call fails with `DATA_UNAVAILABLE` (`retryable: true`,
    `definite: true`). `STALE_LAYOUT`, `CORRUPT` and transport errors are never returned to callers,
    and `NOT_FOUND` is returned only when metadata says the key has no live object.
  * Range checks (`meta-api.md` §3) use the object's `size` before any chunk request:
    `INVALID_RANGE` (`retryable: false`, `definite: true`).
* **PUT.** One `upload_token` per logical PUT (generated when not supplied) reused by every retry of
  `POST /v1/uploads`. Chunk uploads and the commit are retried at most 3 times each after connection
  failures, timeouts, `502` and `503`, always with the same `upload_id` and bytes. A PUT never
  produces two committed versions. An unresolved commit fails `definite: false`.
* **DELETE** sends one `x-tide-request-token` reused by its retries (at most 3 attempts).

SDK error codes: `NOT_FOUND`, `INVALID_ARGUMENT`, `INVALID_RANGE`, `TOO_LARGE`, `TOKEN_CONFLICT`,
`UPLOAD_INCOMPLETE`, `DATA_UNAVAILABLE`, `UNAVAILABLE`, `TIMEOUT`, `PROTOCOL` (malformed server
reply). `retryable`/`definite` follow the server's error body when the server supplied one.

## 3. `sdk-testee` driver protocol

Executables: `sdk/python/sdk-testee` and `sdk/java/sdk-testee`. stdin and stdout carry frames: an
unsigned 4-byte big-endian length followed by that many bytes of UTF-8 JSON (≤ 16 MiB). stdout carries
frames only. Requests are processed sequentially.

| request | reply |
|---|---|
| `{"op": "hello"}` | `{"ok": true, "lang": "python"|"java", "sdk_version": STR}` |
| `{"op": "connect", "config": {"meta_urls": [STR...], "timeout_ms": INT?, "max_layout_refreshes": INT?}}` | `{"ok": true}`; unknown keys or invalid values: `{"ok": false, "code": "INVALID_ARGUMENT"}` |
| `{"id": STR, "op": "put", "key": STR, "data": DATA, "upload_token": STR?}` | RESULT |
| `{"id": STR, "op": "get", "key": STR}` | RESULT |
| `{"id": STR, "op": "range", "key": STR, "offset": u64, "length": u64}` | RESULT |
| `{"id": STR, "op": "delete", "key": STR, "request_token": STR?}` | RESULT |
| `{"id": STR, "op": "stat", "key": STR}` | RESULT |
| `{"op": "bye"}` | `{"ok": true}`, then exit 0 |

`DATA` is `{"b64": STR}` or `{"gen": "tw-gen-v1", "seed": STR, "size": u64}`. `tw-gen-v1` bytes are
the concatenation over `i = 0, 1, 2, ...` of `SHA-256(utf8(seed) || u64_big_endian(i))`, truncated to
`size`.

`RESULT` is `{"id": STR, "result": "ok"|"error", ...}`. Errors add `code`, `retryable`, `definite`.
Successful put adds `object_id`, `version`, `size`; get/range add `object_id`, `version`, `size`,
`length` (bytes returned), `sha256` (hex of the returned bytes) and `data_b64` when `length` ≤ 65,536;
delete adds `version`; stat adds `object_id`, `version`, `size`, `state`. All `u64` values are decimal
strings. Unknown operations reply `{"id": ..., "result": "error", "code": "INVALID_ARGUMENT"}`.
