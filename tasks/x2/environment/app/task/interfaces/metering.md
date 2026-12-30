<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Metering, billing and quotas

## 1. Billing units

| Unit | Charged for | Amount |
| --- | --- | --- |
| `ingest_bytes` | each acknowledged ingest version (create or overwrite) | UTF-8 byte length of the text |
| `embed_chunks` | each acknowledged ingest version | its number of chunks under the effective configuration |
| `embed_queries` | each successful retrieve and each successful answer | 1 |
| `retrieve_requests` | each successful retrieve | 1 |
| `answer_requests` | each successful answer | 1 |
| `prompt_tokens` | each successful answer | `usage.prompt_tokens` |
| `completion_tokens` | each successful answer | `usage.completion_tokens` |

A logical operation is the set of requests with the same tenant and `Idempotency-Key` (a request
without a key is its own logical operation). It is charged once if the platform successfully
completed it at least once (it wrote a 2xx response, or for a streaming answer the `done`
event), whether or not the client received that response, and never more than once. It is not
charged when every attempt was rejected with `definite=true` or never reached the platform. When
the platform wrote no success response, but an attempt ended without a response or with
`definite=false`:

- an ingest is charged exactly if its version came into existence, because the version and its
  charge are one unit (`api.md` section 7);
- a retrieve or an answer is charged once or not at all.

Never charged: deletes, reads of documents and chunks, usage queries, errors, replays (including
`REPLAY_EXPIRED`), internal retries and hedged shard requests, re-execution of an answer after a
device fault, and the re-embedding done by rebuilds and compactions. The charge time is the time
the platform completed the operation.

## 2. Usage API and ledger export

`GET /v1/usage?from=&to=` returns exact totals of the caller's charges with charge time in
`[from, to)`. A completed operation appears in usage queries issued 10 s or more after its
completion, including after restarts of any metering Pod. While no metering Pod is restarting, it
must already appear in a usage query sent after the client has received the operation's response and
completed one further request. Totals are durable.

`deploy.sh ledger-export --inventory FILE --out FILE` reads the durable ledger after quiescence
and writes JSON Lines, one row per charged logical operation. Single-host grading reads the same
rows from `GET /admin/v1/ledger` (`deploy.md` section 8) several times, once right after a restart
of the metering Pods. A charge appears there at the latest when it must appear in usage queries:

```
{"tenant": "alpha", "op": "ingest" | "retrieve" | "answer", "idempotency_key": "..." | null,
 "request_id": "...", "units": {"ingest_bytes": "3696", "embed_chunks": "6", ...}}
```
Units absent from a row are zero; values are decimal strings. The rows must match the
evaluator's model of charged operations one to one (by tenant and idempotency key, or request ID
when no key was sent), and their per-tenant sums must equal `GET /v1/usage` over the run.

## 3. Quotas

Configured per tenant under `tenants.<id>.quota` (`config.schema.json`). All quotas are global:
they hold across all gateways at every instant, not per gateway or per Pod.

- `max_documents`, `max_bytes`: limits on the number of live documents and the sum of the UTF-8
  byte lengths of their live versions. An ingest that would exceed either limit fails with
  `409 QUOTA_EXCEEDED` (definite, no effect). An overwrite counts the difference of sizes. A
  delete or overwrite releases its share when it is acknowledged; an ingest admitted after that
  may use it. No transient overshoot is allowed.
- `queries_per_second`, `burst`: one token bucket for retrieves and answers, capacity `burst`,
  initially full, refilled continuously at `queries_per_second`; each admitted query takes one
  token; an empty bucket gives `429 RATE_LIMITED` (definite) with `Retry-After-Ms` = time until
  one token, at least 1. Rejected queries take no token. The evaluator checks that the queries
  admitted entirely within any interval of length t do not exceed `burst + rate * t + 1`, and
  that an offered load of twice the rate is admitted at no less than 90% of the rate.
- `max_inflight_tokens`: answers reserve `max_tokens` from this pool at admission and release
  the reservation when they complete or fail. An answer whose reservation does not fit gets `429
  TOKEN_BUDGET_EXHAUSTED` (definite, `Retry-After-Ms`) before any device work. An answer
  occupies its reservation at least while its device sequence is open.

Quota state of one tenant never affects another tenant's admissions or latency.

## 4. Evidence views

A new view or follow-up costs exactly its normal retrieve or answer units. Opening and
maintaining a view and background embedding work cost no additional units. Every replay,
invalid view, expired receipt and rejected opening is free and opens no device sequence.
