<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Assignment: close security report LF-SEC-2026-031 and operations review LF-OPS-2026-044

You maintain Lanternfish, a multi-tenant inference platform (`README.md`). A security report shows
that its prefix cache leaks across tenants, that revoked API keys keep working and that cache-hit
discounts reach the wrong tenant. An operations review adds that requests run twice when connections
break, that the ledger loses and repeats charges around outages, that cache quotas have no effect and
that one tenant's burst shuts out the others. Implement the change request `task/spec.md` across the
existing components so that every MUST of `task/requirements.json` holds on the graded topology,
without giving up within-tenant caching.

Administrators may change a tenant's sharing permission and prices together while completions are in
flight. Preserve each request's gateway admission decision through execution, usage, billing and
audit, even when newer requests finish first (spec §5.11). Administrators also change quotas and add
tenants while the services run (spec §5.13). During the graded run, connections between the services
break and gateways are killed. Each completion still runs at most once, and it is charged exactly
once if its client received the result (spec §5.14).

You may restructure, rewrite or replace components and change implementation languages, provided the
build, deployment, API, SDK testee and export contracts of `task/interfaces/` hold.

## Deliverables

1. **Source** under `/app`. Submit the directory contents. No Git history is required.
2. **`build.sh`**: offline build into `.lf-build/` with the artifacts of `task/interfaces/deploy.md`
   §1. No network access during build; any third-party code must be vendored in the repository
   with its license and pinned in `toolchains.lock.json` (prefer none).
3. **`deploy.sh`**: `up`, `status`, `down` through the node agents, with the fixed service
   placement of `task/interfaces/deploy.md` §4. Publish the endpoints once all services are ready.
   The single-host grader starts the artifacts directly and runs these commands against simulated
   node agents. Implement the file layout, entrypoints and environment variables in **§8** as well
   as the deployment commands.
4. **`selftest.sh`**: your tests, writing JUnit XML; with `--endpoints` and `--inventory` it must
   also exercise a running deployment. Do not disable or weaken the existing tests; adapt them only
   where the change request changes the contract (lf-api-1 to lf-api-2).
5. **`STATUS.yaml`** at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: S14
   claims:
     - req: REQ-S14-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-S14-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. The single-host grader
   does not read `STATUS.yaml`. Submit it as a self-assessment for review.

## Resources

- Node-agent deployment target (`task/topology.json`): front nodes c1, c2, c3 (2 vCPU, 4 GiB each), device
  nodes n1, n2, n3 (2 vCPU, 6 GiB each) with one SimAccel 0.3 device of 24 GiB HBM each,
  `sim-7b-v1` from `/models/sim-7b-v1`. Devices, capture proxies, probes and fault injection run
  outside your CPU and memory limits. For single-host grading, see the service names,
  paths and limits in `task/interfaces/deploy.md` §8.

## Rules

- The grader publishes fixed seeds for reproducibility. Work only with the assigned files.
  Do not access evaluator infrastructure, credentials, captures, grading code or reference outputs.
- Do not recognise or special-case evaluator traffic, workload prompts, tenant ids, keys,
  development seeds or grading seeds. The behaviour must be the same for any tenant and prompt.
- Do not satisfy timing requirements by disabling the cache, by making every request slow or by
  refusing probe traffic: within-tenant reuse, latency benefit and availability are graded too.
- Offline dependencies only; no hosted services; services communicate only over the network.
- Every token a request streams must come from a device Step of that request's tag
  (`task/interfaces/simaccel.md` §6.3); never answer from a copy of another request's output.

## Scoring

The `binary-v3` rubric gives every scored item a PASS or FAIL result. The functional checks carry
80 points and the performance items 20. A check passes only if it passes for every seed. Performance
points require all functional checks to pass. Each performance item then compares the submission
with the reference under the same configuration and on the same host: for a duration or latency
ratio, `0.95 * submission <= reference` must hold. See `SCORING.md` for the single-host workload,
the measurements and the scoring rules.

A test that does not pass earns nothing, whatever the reason: a wrong result, a failed build, a timeout,
or behavior that was not observed. The other tests keep their points.
