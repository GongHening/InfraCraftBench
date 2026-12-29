<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# X5 Twinlake: two-region disaster recovery for an AI platform

Twinlake is an AI platform that must run in two regions, `east` and `west`, each a kind cluster, connected by a
WAN link and coordinated through a third-site witness. It stores objects and model weights, publishes model
versions through a registry, trains a small GPT, serves SimAccel inference and bills tenants, and it has to keep
doing so through planned switchovers, region loss, partitions, clock faults and rolling upgrades.

**Nothing of the platform exists yet. Building it is the task.** Start with the accompanying assignment (`instruction.md`),
[task/spec.md](task/spec.md) and [SCORING.md](SCORING.md). Budget: 48 hours and 480 million fresh tokens.

## What is in this repository

| Path | Status |
|---|---|
| `task/spec.md`, `task/requirements.json` | the normative brief and the requirement list |
| `task/interfaces/` | API, replication, witness, DR semantics, SDK, CLI, observability, deployment and training cards; JSON schemas; SimAccel 0.3 and tokenizer cards copied unchanged from the F2 family |
| `task/workload/` | synthetic workload plan and its deterministic generator |
| `task/faults/plans.json`, `task/topology.json` | the faults of the graded cases; the target kind topology |
| `codebase/workload/` | the immutable GPT/Gloo training workload (do not modify) |
| `codebase/idtrain.py` | empty skeleton of the training library the workload imports |
| `codebase/sdk/python`, `codebase/sdk/typescript` | SDK starters: errors, exact 64-bit parsing, route document parsing, one-attempt HTTP transport and the testee adapters work; route caching, redirects, retries and failover are not implemented |
| `codebase/drctl` | Go operator CLI starter: configuration, HTTP helper and `status` work; every other command is not implemented |
| `codebase/tools` | development-only witness, WAN proxy and probe writer |
| `codebase/platform` | placeholder; the platform components are listed in its README |
| `deploy/` | the kind configurations of the target deployment, namespace and a Service template |
| `runbooks/` | empty: you write the three runbooks |
| `tests/` | public contract tests of the supplied pieces (they pass) |

## Commands

```sh
./build.sh --clients-only        # builds .twl-build/sdk/*/sdk-testee and .twl-build/bin/drctl (works)
./build.sh                       # also platform images: exits 2, not implemented
./deploy.sh up --inventory inventory.json   # exits 2, not implemented
./selftest.sh --out /tmp/twl-selftest       # runs the contract tests, then exits 2 (no platform tests)
python3 task/workload/generate.py --kind chat --seed 1 --count 3
```

Prerequisites are in `toolchains.lock.json`: Python 3.11+, Node 22+ with `tsc` 5.6+, Go 1.23+, bash; for
deployment `kubectl`, `kind` and a container engine with an offline registry. The SimAccel daemons, witness, WAN
proxy, OTLP collectors, frozen training runtime and corpus are evaluator services and assets; they are not in this
repository and nothing may be downloaded to replace them. `deploy/README.md` explains how to approximate the
environment locally with the development tools.

This starter excludes the reference platform. Performance is compared with it on the same machine.
See [provenance.md](provenance.md) and [SCORING.md](SCORING.md).
