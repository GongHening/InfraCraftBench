<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lanternfish admin API

Admin routes live under `/admin/` and require `Authorization: Bearer <admin_token>` (inventory
`config.admin_token`). Requests without it, or with a tenant API key, are 401 or 403; a process that
does not serve a route answers 404. Bodies are JSON; tenant IDs are JSON integers.

## 1. Control service (`admin` endpoint, node c1)

| Method and path | Body | Success |
|---|---|---|
| `POST /admin/v1/tenants` | `{tenant_id, name, prices_nano, cache_quota_blocks, shared_opt_in}` | 201, the tenant |
| `GET /admin/v1/tenants` | | 200, `{"data": [tenant, ...]}` |
| `PATCH /admin/v1/tenants/{tenant_id}` | any of `name`, `prices_nano`, `cache_quota_blocks`, `shared_opt_in` | 200, the tenant |
| `POST /admin/v1/keys` | `{tenant_id}` | 201, `{key_id, key, tenant_id}`; the key is shown once |
| `GET /admin/v1/keys?tenant_id=T` | | 200, `{"data": [{key_id, tenant_id, status, created_ms, revoked_ms}]}` |
| `POST /admin/v1/keys/{key_id}/revoke` | | 200, `{key_id, status: "revoked", revoked_ms}` |
| `POST /admin/v1/prompts` | `{prompt_id, text}` | 201 first publish, 200 republish: `{prompt_id, version, published_ms, full_blocks}` |
| `GET /admin/v1/prompts` | | 200, `{"data": [{prompt_id, version, published_ms, full_blocks}]}` |
| `DELETE /admin/v1/prompts/{prompt_id}` | | 200, `{prompt_id, version, unpublished_ms}`; 404 if not published |

- `prices_nano` is `{input, cached, shared_cached, output}`: non-negative integers, nano-credits
  per token (`billing.md`).
- A PATCH with `shared_opt_in` and a complete `prices_nano` table updates both atomically.
  The 200 response returns the tenant with its exact integer ID and the new values while
  older chats are still held. The change is durable before the response. After
  2000 ms all gateways use it for new calls. Already admitted chats keep their earlier policy
  including the prices (spec §4.3 and §5.11).
- `cache_quota_blocks` is the per-device quota of the tenant's namespace (spec §4.5). A new value, a
  new tenant and a new key take effect on every gateway and engine for requests sent at least 5000 ms
  after the admin call returned (REQ-S14-EVC-004). No service is restarted for them.
- A revoke of an already revoked key is 200 and keeps the first `revoked_ms`.
- `prompt_id` matches `[a-z0-9][a-z0-9-]{0,39}`; `text` is 1 to 16384 bytes of UTF-8 without NUL.
  A republish of an existing id creates `version + 1`; the first version is 1. Versions are never
  reused, also after an unpublish and a new publish of the same id.
- `full_blocks` is `F(X, v) / block_tokens` (spec §3). A publish or republish that would make the
  sum of `full_blocks` over the published versions exceed `shared_capacity_blocks` is 409
  `shared_capacity_exceeded` and changes nothing.
- The effects of revoke, publish, republish and unpublish are bounded by spec §4.3 and §4.6. Every
  admin call returns after the change is durable on the control service.

## 2. Billing service (`billing` endpoint, node c2)

| Method and path | Success |
|---|---|
| `GET /admin/v1/usage?tenant_id=T&from=S&to=E` | 200, the usage object of `lanternfish-api.md` §4 for tenant `T` |
| `GET /admin/v1/audit/shared-hits?from_ms=A&to_ms=B[&tenant_id=T]` | 200, `{"object": "list", "data": [...]}` over all tenants or tenant `T`, ordered by `ts_ms` then `request_id` |

The billing service also serves internal routes for the gateways (`/internal/`), authenticated
with `config.internal_token`; their format is internal.

## 3. Engines

Engines may expose diagnostic routes under `/admin/` on their port; they follow the same
authorization rule. Cache contents, cache owners, block keys and per-tenant cache state are
operator data and must never be returned to a request that does not carry the admin token.

## 4. Audit record

```json
{"ts_ms": 1767225601234, "tenant_id": 77, "request_id": "lf-0a1b", "prompt_id": "support-faq",
 "prompt_version": 3, "hit_tokens": 240}
```

`ts_ms` is the admission time (epoch ms) of the request, `prompt_version` the version that the
gateway expanded, `hit_tokens` equals the request's `shared_cached_tokens`. A record has exactly
these six fields.
