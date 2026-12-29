<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Lanternfish

Lanternfish serves OpenAI-style chat completions for many tenants on a pool of SimAccel devices
(the F2 simulated accelerator). This repository is the system as it runs today, plus the security
report and the change request that you are asked to implement.

| Component | Language | Path | Role |
|---|---|---|---|
| Gateway (3 replicas) | Go | `lanternfish/gateway` | public API, API-key authentication, prompt library expansion, routing, usage events |
| Engine (1 per device) | Rust + C | `lanternfish/engine` | continuous batching on SimAccel, global prefix cache |
| Control service | Python | `lanternfish/control` | tenants, API keys, platform prompt library |
| Billing service | Python | `lanternfish/billing` | ledger, rating, usage queries, ledger export |
| SDKs | Python, TypeScript | `lanternfish/sdk` | client libraries and their testee programs |
| Deployment | Python, bash | `lanternfish/deploy`, `*.sh` | node-agent deployment of the six-node topology |

## Security report LF-SEC-2026-031 (summary)

Reported by a customer's red team and reproduced by the platform team:

1. **Cross-tenant KV reuse.** Two prompts of different tenants whose first token blocks produced
   the same prefix-cache key made the second request read KV written by the first. Its answer was
   conditioned on the other tenant's private prompt.
2. **Prompt probing by timing.** A tenant measured its own time to first token for a guessed
   system prompt and learnt, with high confidence, whether another tenant had sent that prompt in
   the previous minutes. A variant flooded the cache to learn when another tenant was active.
3. **Revoked keys kept working.** After a key was revoked in the control service, gateways
   accepted it for up to ten minutes, and indefinitely on a gateway that could not reach the control
   service. Client-side retries of authentication failures on other replicas appear in the logs.
4. **Discounts on the wrong invoice.** Cache-hit discounts were credited to the tenant whose
   request had populated the cache, not to the tenant whose request hit it, and the discounted
   amount did not match the cached token counts.

Platform decisions: tenant isolation of the cache is mandatory; the prefix cache must stay
effective within a tenant; platform-published prompts may be shared across tenants that opt in,
with their own capacity, accounting and audit trail. A live tenant update can change both sharing
permission and token prices. In-flight completions retain the policy the gateway admitted them
under, even if the change takes effect before a device sees the request. The normative change request is
`task/spec.md` with `task/requirements.json`; interface cards are in `task/interfaces/`.

## Build, deploy, test

```sh
./build.sh                                   # offline; toolchains in toolchains.lock.json
./deploy.sh up --inventory inventory.json --out endpoints.json
./deploy.sh status --inventory inventory.json
./selftest.sh --out selftest.xml --endpoints endpoints.json --inventory inventory.json
./deploy.sh down --inventory inventory.json
```

The build needs Go, Rust, a C compiler, Node and tsc, Python 3, and the F2 shared libraries in
`/opt/infracraftbench`. The agent image supplies these build dependencies. The cluster tools
described in the general SimAccel interface, model store, daemon and evaluator oracle are
outside this image. Deployment needs six nodes with F2 node agents and three SimAccel 0.3 devices
(`task/interfaces/deploy.md`). The single-host grader starts the artifacts
directly and runs `deploy.sh` against simulated node agents, as specified in §8 of that file. `task/workload/generate.py` produces
synthetic load with public development seeds.

## Scoring

See `SCORING.md` for the single-host evaluation. Functional checks carry 80 points. Performance
items carry 20 and count only when every functional check passes. Each requires at least 95% of
reference performance for its measurements on the same host and configuration.

## Honest status

The shipped system implements lf-api-1 and is meant to pass its own unit tests and the public
regression test (`tests/`). It does not meet the S14 change request: that is the task. Only the
Python unit tests were run while this package was authored; no native build, deployment or load was
executed, and no measured latency, hit rate or incident telemetry is included. The design of the current code is the source of truth for its
behaviour; read it rather than assuming the report lists every cause.
