# Public test          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

`python3 run.py --endpoints FILE --api-key KEY` runs a smoke check against a deployed system. `FILE` is an
endpoints file as described in `interfaces/deploy.md` Section 6, and `KEY` is the API key of an active tenant
of the deployment (`interfaces/tenancy.md`; the dev keys are in `task/tenants.yaml`). The script needs only
the Python standard library and network access to the addresses in the file.

| Files | Purpose |
|---|---|
| `run.py` | the smoke check |
| `example-fault-plan.yaml` | an example of the format of a fault plan (one signal sent to the service). It is not a plan the grader uses, and `run.py` does not read it |

`run.py` stops at the first failed check with a non-zero exit code; when everything passes it prints one
line and exits 0. It checks:

- `GET /readyz` of every `admin` address answers 200;
- at every `llm` address, one non-streaming request answers 200 with the model, the assistant role and
  a `total_tokens` that is the sum of the other two counts;
- at every `llm` address, one streaming request with `include_usage` starts with the role event, has the
  usage event directly before `data: [DONE]` and ends with `data: [DONE]`.

`--model` defaults to `sim-7b-v1`.

The script does not compare the output with the oracle, and it checks no stop strings, invalid requests,
authentication errors, limits, metrics, prefix reuse, faults, disconnects or load. Write tests for those in
your `selftest.sh` (`interfaces/selftest.md`). The graded checks use other inputs, other API keys and a secret
salt for every deployment; passing this script says little about them.
