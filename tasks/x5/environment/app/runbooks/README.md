<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Runbooks

Write three executable runbooks here (`task/interfaces/drctl.md` section 4, `task/interfaces/runbook.schema.json`):
`planned-switchover.json`, `region-loss.json` and `failback.json`. None is supplied. The evaluator validates them
and executes them literally with the built `drctl` in drills; only `drctl` argv steps are executed, with the
placeholders `{config}`, `{source}` and `{target}` bound per scenario.

Shape of a runbook (illustrative, not a working procedure):

```json
{"format": "twl-runbook-v1", "scenario": "planned-switchover",
 "description": "What the operator checks and does, and why.",
 "steps": [
   {"id": "inspect", "run": ["drctl", "--config", "{config}", "status", "--json"],
    "expect_exit": [0], "timeout_s": 30, "on_failure": "abort"}
 ]}
```
