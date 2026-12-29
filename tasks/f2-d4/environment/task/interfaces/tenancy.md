# Tenancy contract: tenants and API keys          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F2-D4, variant p000. Every name, number and literal in this card is the
same in every variant.

Contents: [1 Tenants and keys](#1-tenants-and-keys) · [2 Authentication](#2-authentication-and-the-order-of-checks) ·
[3 Versioning](#3-versioning-and-compatibility) · [4 Conformance](#4-conformance-levels) · [5 Reserved](#5-reserved)

## 1. Tenants and keys
<a id="tenants"></a>

A **tenant** is an account that owns requests. The tenants of the dev deployment are in
`task/tenants.yaml`. The tenants of a deployment reach the server in `config.tenants` of the inventory
(`deploy.md` Section 3; `inventory.schema.json` is normative), and nowhere else: there is no interface that
creates, changes or lists tenants, and the tenants do not change while a deployment runs.

| Field | Type | Meaning |
|---|---|---|
| `id` | string of 1 to 32 characters from `[a-z0-9-]` | the name of the tenant |
| `status` | `active` or `suspended` | the answer to the key of a suspended tenant is 403 (Section 2) |
| `api_key` | string: `sk-` and 32 characters from `[A-Za-z0-9]` | the secret that names the tenant in the `Authorization` header |

- The keys of the tenants of a deployment are different from each other.
- A graded deployment has the same ids and statuses as `task/tenants.yaml` and other API keys.
  The keys of `task/tenants.yaml` are dev keys that identify tenants of your environment only (FAQ-29).
- The server SHOULD NOT write a complete API key to its logs, its metrics or the message of an error. The
  grader does not test this.

## 2. Authentication and the order of checks
<a id="auth"></a>

Every `POST /v1/chat/completions` request carries one header

```
Authorization = "Bearer" SP key
key           = "sk-" 32( ALPHA / DIGIT )
```

with the word `Bearer` in any mix of upper-case and lower-case letters (the scheme is case-insensitive, RFC 9110
Section 11.1; the grader writes `Bearer`), exactly one space (SP, U+0020) and the API key of a tenant of the
deployment. The key is compared with the keys of the tenants byte for byte. The grader sends this header once with
every chat completion request, except in the tests of REQ-F2-SEC-001, which send the cases below, and in the
malformed requests of the fault list of `task/spec.md` Section 5.

- **Missing or invalid.** The header is absent, the request has two or more `Authorization` headers, its value does
  not have the form above (another scheme such as `Basic`, `Bearer` without a key, two spaces, a key of another
  length), or the key is not the key of any tenant.
  The answer is HTTP status 401 with the header `WWW-Authenticate: Bearer` and the error object of
  `openai-subset.md` Section 10 with type `invalid_request_error` and code `invalid_api_key`
  (REQ-F2-SEC-001).
- **Suspended.** The key is the key of a tenant whose status is `suspended`. The answer is HTTP status 403 with
  the error object of type `permission_error` and code `tenant_suspended` (REQ-F2-SEC-001).
- **No other effect.** The server does no device work for a request that it answers with 401 or 403
  (REQ-F2-SEC-001).
- **Not authenticated.** Requests to `/healthz`, `/readyz`, `GET /metrics` and the paths under
  `/admin/v1` of the `admin` service carry no `Authorization` header and are answered without one.

When more than one condition holds for a chat completion request, the server answers according to the first
row of this table that applies (REQ-F2-SEC-001). The conditions of steps 3 to 8 are those of
`openai-subset.md` Sections 2.2, 3 and 4.

| Step | Condition | Answer |
|---|---|---|
| 1 | the `Authorization` header is missing or invalid | 401, type `invalid_request_error`, code `invalid_api_key`, header `WWW-Authenticate: Bearer` |
| 2 | the key is the key of a suspended tenant | 403, type `permission_error`, code `tenant_suspended` |
| 3 | the body is larger than 4194304 bytes | 413, type `invalid_request_error` |
| 4 | the `X-IDD-Request-Id` header is not valid | 400, type `invalid_request_error` |
| 5 | the body is not JSON or not a JSON object | 400, type `invalid_request_error` |
| 6 | a member breaks a rule of `openai-subset.md` Section 3 | 400, type `invalid_request_error` |
| 7 | `model` is a string other than `sim-7b-v1` | 404, type `invalid_request_error`, code `model_not_found` |
| 8 | prompt_tokens plus max_tokens exceeds the context limit | 400, type `invalid_request_error`, code `context_length_exceeded` |

A request that carries the key of an active tenant and passes steps 1 to 8 is a **valid** request in the
sense of the requirements; `task/spec.md` Section 3 reads "valid" in this way.

**Design freedom.** The value of the `WWW-Authenticate` header begins with `Bearer`; the server MAY follow the word
with a space and parameters (RFC 6750 Section 3, for example a realm). Whether the server answers 503 (not ready,
shutting down, in-flight limit, model not loaded) before a step of the table is up to you
(`openai-subset.md` Section 3.4). The text of the `message` member of the error objects is not part of the contract.

## 3. Versioning and compatibility
<a id="versioning"></a>

This card is version 1. A later version only adds fields to a tenant, headers and error codes; a name never changes
its meaning and is never reused for a different one.

## 4. Conformance levels
<a id="conformance"></a>

- REQUIRED: every MUST and MUST NOT of Sections 1 and 2, that is the requirement REQ-F2-SEC-001 of `task/spec.md`.
  There are no optional categories.
- RECOMMENDED (SHOULD): no complete API key in logs, metrics or error messages (Section 1).

## 5. Reserved
<a id="reserved"></a>

- Headers `Authorization` (request) and `WWW-Authenticate` (response).
- Statuses 401 and 403 of the chat completion API.
- Error type `permission_error`; error codes `invalid_api_key` and `tenant_suspended`.
- The tenant ids and statuses of `task/tenants.yaml`; the prefix `sk-` of API keys.