<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Witness lease service (evaluator-provided)

The witness is a linearizable lease register at a third site, operated by the evaluator. Each region reaches it at
its inventory `witness_url` through its own network path; the evaluator can cut either path. The development copy
`codebase/tools/dev_witness.py` implements this card for local work; the graded witness is a separate evaluator
implementation with the same API.

All requests: `Authorization: Bearer <witness credential of the calling region>`, JSON bodies. The authenticated
region is the only allowed `holder`. Times are measured on the witness's monotonic clock and are never exposed as
absolute values; `remaining_ms` is relative to the moment the witness processed the request.

| Method and path | Body | Success | Refusals |
|---|---|---|---|
| `GET /v1/leases/{name}` | none | 200 `{"name","epoch","holder","ttl_ms","remaining_ms","state"}` | 404 if never granted |
| `POST /v1/leases/{name}:acquire` | `{"holder","expected_epoch","ttl_ms"}` | 200 `{"epoch","holder","ttl_ms"}` (epoch = expected_epoch + 1) | 409 LEASE_HELD (lease valid), 409 EPOCH_MISMATCH |
| `POST /v1/leases/{name}:renew` | `{"holder","epoch","ttl_ms"}` | 200 `{"epoch","remaining_ms"}` | 409 LEASE_LOST (expired, released, transferred or other epoch) |
| `POST /v1/leases/{name}:transfer` | `{"holder","epoch","to","ttl_ms"}` | 200 `{"epoch","holder"}` (epoch + 1, holder `to`) | 409 LEASE_LOST |
| `POST /v1/leases/{name}:release` | `{"holder","epoch"}` | 200 `{"epoch","state":"released"}` | 409 LEASE_LOST |

`state` is `held`, `expired` or `released`. `expected_epoch` is `"0"` for a lease that was never granted. Epochs
are decimal strings. `ttl_ms` is an integer in [2000, 10000]; other values are 400. A lease is valid from the
moment the witness processed the acquire, renew or transfer until that moment plus `ttl_ms` on the witness clock.
Use one TTL per epoch: every renew of an epoch must send the `ttl_ms` of the acquire or transfer that granted it. After
a transfer the new holder therefore renews with the `ttl_ms` that the old holder sent in the transfer.
An acquire succeeds only when the lease is expired or released and `expected_epoch` equals the current epoch.
`transfer` is atomic: the old epoch ends and the new epoch's lease starts at the same witness instant.

The only lease name used by the task is `twinlake-primary`. The witness answers within 50 ms when reachable; a cut
path drops packets (requests time out) rather than refusing connections. The evaluator records every request,
response and grant with its own clock; this record is the authority for the epoch timeline of every check.
Do not use the witness for anything else (no data, no locks other than this lease, no heartbeats between
regions); requests other than this card's are refused with 404.
