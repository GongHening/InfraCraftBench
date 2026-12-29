<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Cinder inference platform

Cinder is an original, compact multi-language legacy baseline for S2. It has a
Go HTTP gateway, a Rust continuous batching engine using the real SimAccel C
client over the device Unix socket, a durable Python/SQLite usage service, and
Python and TypeScript SDKs. Its scheduling and retry policies contain intentional
defects. The engine never invents tokens or replaces device work with sleeps.
Live network isolation can leave an old engine generating locally. The v2
wire contract specifies the handoff and progress obligations for this case.

Start with `instruction.md`, `task/spec.md`, and `task/interfaces/s2.md`.
All editable service sources are in `task/codebase/`. The supplied C header and
protobuf are exact F2 interface copies. They describe the transport, not an F2
reference solution. See `provenance.md` for provenance and limits of this baseline.

```sh
./deploy.sh build
./deploy.sh up --inventory /run/evaluator/inventory.json --out /tmp/endpoints.json
./deploy.sh status --inventory /run/evaluator/inventory.json
./selftest.sh --endpoints /tmp/endpoints.json --out /tmp/selftest.xml --api-key TENANT_API_KEY
./deploy.sh down --inventory /run/evaluator/inventory.json
```

Build requires the offline toolchains in `toolchains.lock.json` and the F2 shared
libraries under `/opt/infracraftbench`. Deployment requires five already-running
SimAccel 0.3 daemons, a F2 BlobStore containing real run-specific weights, and
six node agents. The build does not start daemons or create substitute weights.
Node services download and hash weight files before loading them. No service,
native build, selftest, workload, grading run, or acceptance was executed during
authoring. A supplied selftest is a regression aid, not evidence of a passing task.
