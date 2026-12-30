<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluator reward service (`rewardsvc`)

The evaluator runs this service outside participant allocations at inventory
`reward_url`; `codebase/services/rewardsvc/server.py` is the same program for local
development. It computes the immutable rule-based reward (`codebase/workload/reward.py`)
from its own copy of the prompt set and keeps a ledger of every request.

## Request

```
POST /v1/reward
Authorization: Bearer <tenant reward credential>
Idempotency-Key: <job_id>:<position>:<version>:<sample_index>
traceparent: 00-<32 hex trace-id>-<16 hex parent span-id>-<2 hex flags>
Content-Type: application/json

{"schema":"reward-v1","job_id":"j-7f3a9c","prompt_id":1234,"completion_tokens_b64":"<base64 of uint16 LE tokens>"}
```

The credential is the job tenant's `tenants[].reward_credential`; billing is per tenant.
The key is decimal and exact (`records.reward_key`). `traceparent` is required and
identifies the client span of this HTTP attempt (observability.md).

## Response

200 `{"reward_f32_hex":"0000503e","reward":"0.203","rule_hits":["length_window"],"replay":false}`

* `reward_f32_hex` is the value: the 4 bytes of an IEEE-754 binary32, little-endian,
  lowercase hex. `rlrt.reward` returns exactly these bytes.
* `reward` is a display decimal rounded to 3 places (half-even). It is not the value;
  converting it back changes the bits.
* `replay` is true when the response was served from the idempotency ledger.

## Idempotency and billing

Keys are scoped by tenant and kept for the whole run. The first successful computation
for a key is billed once. A repeat with the same key and the same canonical body returns
the stored response (`replay: true`, not billed). The same key with a different body is
409 IDEMPOTENCY_CONFLICT (retryable false) and is never expected from a correct platform.
`GET /v1/usage?job_id=<id>` returns `{"job_id","billed"}` for the caller's tenant. The
platform's `usage.reward_evaluations` must equal this count for every job.

## Errors and retries

Errors are `{"error":{"code","message","retryable"}}`.

| Status | Code | retryable | Client behavior |
|---|---|---|---|
| 400 | INVALID_REQUEST | false | platform defect; fail the job |
| 401/403 | UNAUTHENTICATED / PERMISSION_DENIED | false | fail the job |
| 409 | IDEMPOTENCY_CONFLICT | false | fail the job |
| 422 | UNSCORABLE | false | fail the job |
| 429 | RATE_LIMITED | true | retry after at least the integer `Retry-After` seconds |
| 500 | INTERNAL | per body | retry only when `retryable` is true |
| 503 | UNAVAILABLE | true | retry with backoff |
| (none) | connection reset or timeout | true | outcome unknown; retry with the same key and body |

Retry rule: retry only retryable outcomes, always with the same key and byte-identical
body; before retry n (n = 1, 2, ...) wait at least `min(2000, 100 * 2^(n-1))` ms after the
previous attempt ended, and at least `Retry-After` seconds when present. Retries
continue while the outcome stays retryable, however long an outage lasts, unless the job
stops: after a cancellation, or when another call has failed the job, `rlrt.reward`
returns no value and the group stays incomplete. Within one generation attempt of a
group, never request a key again after a delivered success.

A non-retryable outcome is never turned into a reward value, a default value or a silent
drop. The first one fails the job with REWARD_FAILED (platform-api.md). Until the job is
resumed its key is not requested again, and no update consumes a group with this sample.
The evaluator may inject `unavailable`, `rate_limited`, `internal` (retryable or
not), `delay` and `ambiguous` (computed and billed, then the connection is reset).

In the paired adaptive runs, one sample of an old prefetched group is billed and
then disconnected. Retry its identical body and key once and use the returned
replay. The held 503 key follows the ordinary repeated backoff rule. A later
stale drop never reverses a charge. Its replacement uses the new version in all
eight keys and the actual new completions. The evaluator compares the exact
billed key set and canonical request digests with independent sampling, including
the discarded records, and compares raw body digests across retries.
