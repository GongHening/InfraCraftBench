<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluator BlobStore, API blob-v1

The evaluator runs an object store outside the SUT's resource allocation. The inventory gives its
`endpoint`, the run's read-write `bucket`, the read-only `models_bucket`, and the Secret holding
the bearer token. The store is the system of record for document bytes (`api.md` 4.1); what else
you keep there (segments, snapshots, ledgers) is up to you. The marker rules of `deletion.md` apply
to all objects of the run's bucket.

| Request | Result |
| --- | --- |
| `PUT /<bucket>/<key>` body bytes, optional `If-None-Match: *` | `200 {"etag": "<sha256 hex>", "size": n}`; durable on success; 412 if `If-None-Match` and the key exists |
| `GET /<bucket>/<key>` optional `Range: bytes=a-b` | `200`/`206` bytes, `ETag`; `404` if absent |
| `HEAD /<bucket>/<key>` | headers only |
| `DELETE /<bucket>/<key>` | `204`; the object's bytes are physically removed; `404` if absent |
| `GET /<bucket>?prefix=p&after=k&limit=n` | `200 {"objects":[{"key","size","etag"}],"next":k or null}`, keys in byte order, n <= 1000 |

Keys are 1 to 1024 bytes of `[A-Za-z0-9._/~=-]`; objects are at most 64 MiB. Reads after a
successful PUT or DELETE observe it (strong consistency). There are no versions, multipart
uploads or server-side copies. `Authorization: Bearer <token>`; errors are `401`, `403`,
`404`, `412`, `413`, `429` and `503` with `Retry-After-Ms` on the last two.

`models_bucket` holds the SimAccel model releases as directories `<release>/MANIFEST.json` and
`<release>/<file>` exactly as `simaccel.md` section 3.8 describes; download the release named by
`generation.model` into the device worker's weights directory before loading it.

A request without a reply can have been carried out: when the connection breaks or the reply does
not arrive in time, a PUT or DELETE may have taken effect. A conditional PUT that is repeated then
fails with `412` because of the first one.

The evaluator makes the store slow and unavailable during one fault plan. During another one it
carries out a write of the ingest instance and never sends the reply, or breaks the connection
instead (`../faults/plans.json`). It keeps its own access log
with timestamps and the markers found in each PUT body; acknowledgements of ingests are compared
with the completion of the corresponding writes.
