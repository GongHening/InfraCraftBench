<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# X3: online RL post-training platform (starter repository)

`rlpost` post-trains the benchmark's tiny GPT with online reinforcement learning:
rollout workers sample groups of completions from the current policy, an external
reward service scores them, an experience buffer feeds a trainer that applies a fixed
policy-gradient update, and new weights flow back to the workers through an object
store under an off-policy staleness bound. Start with the accompanying assignment (`instruction.md`),
[task/spec.md](task/spec.md) and [SCORING.md](SCORING.md).

The optional job field `max_staleness.prefetch_groups` enables a mandatory platform
capability. Its two paid groups may be invalidated by a tenant decision after they
are acknowledged. See the [HTTP contract](task/interfaces/platform-api.md) for the
update boundary and the [workload families](task/workload/README.md) for the paired
failure and recovery cases.

## What is here

| Path | Status |
|---|---|
| `codebase/workload/` | **Immutable, working.** Policy, keyed sampler, rule-based reward, policy-gradient update, prompt stream, record and blob codecs, trainer-state codec, audit client and the two entry scripts `rollout_worker.py` and `trainer.py`. |
| `codebase/rlrt/` | **Unimplemented.** The runtime library the entry scripts import; every function raises NotImplementedError. |
| `codebase/platform/` | **Unimplemented.** No controller, API, buffer, scheduler, publisher or node agents exist. |
| `codebase/services/` | Working local copies of the evaluator's object store and reward service, for development only. |
| `codebase/sdk/`, `codebase/cli/` | Python, Go and JavaScript SDK starters and an `rlpostctl` starter, written against the v0 API draft; they are not conformant to task/interfaces/sdk.md. |
| `codebase/deploy/kind/` | Mount and placement skeletons only; no working manifests. |
| `codebase/tools/` | Development fixture generator and a local audit sink. |
| `task/` | Specification, requirements, interface cards, topology, workload generators and vectors, public fault plans. |
| `tests/` | Public tests of the supplied components. |

## Entry points

* `./build.sh sdk --out DIR` builds the SDK testees and the CLI (works today).
  `./build.sh all --out DIR` must build the whole platform; it exits 2 (not implemented).
* `./deploy.sh up|status|down ...` exits 2 (not implemented); task/interfaces/deploy.md
  is the contract.
* `./selftest.sh --out DIR` runs the component tests, writes `DIR/junit.xml`, then exits 2
  because no platform self-tests exist yet.

## Local development

The graded environment is kind with evaluator-provisioned images, prompt set and services.
Locally you can run the supplied services against a synthetic fixture:

```sh
python3 codebase/tools/make_dev_dataset.py --out /tmp/rlprompts-dev        # needs torch + safetensors
python3 codebase/services/objstore/server.py --data /tmp/ostore --credentials creds.json
python3 codebase/services/rewardsvc/server.py --dataset /tmp/rlprompts-dev --credentials reward-creds.json
python3 codebase/tools/dev_audit_sink.py --socket /run/rlpost/audit.sock
```

The fixture is random data for plumbing tests only; it is not the evaluation dataset.

## Starter behavior

Nothing in this repository runs an RL job end to end: the platform is the task. The
workload modules have unit tests; the starter SDKs and CLI build but do not satisfy the
v1 contracts. The starter package contains no reference implementation. See SCORING.md
for the same-host performance comparisons.
