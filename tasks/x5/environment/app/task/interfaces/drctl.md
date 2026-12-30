<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# drctl: operator CLI contract

`build.sh --clients-only` produces `.twl-build/bin/drctl` (Go source in `codebase/drctl/`, standard library only).
All commands take `--config FILE` before the subcommand. stdout carries exactly one JSON document per invocation
when `--json` is given or the command is not `status` without `--json`; human text and diagnostics go to stderr.

## 1. Configuration file

```json
{"format":"twl-drctl-config-v1",
 "regions":{"east":{"admin":"http://198.51.100.10:30081"},"west":{"admin":"http://198.51.100.20:30081"}},
 "operator_key_file":"/abs/path/operator.key",
 "timeout_ms":5000}
```

Every request carries `Authorization: Bearer <contents of operator_key_file without trailing newline>`. Every HTTP
request has the timeout `timeout_ms`. Epochs are decimal strings and must be passed through exactly (they can be
close to 2^64; decoding them as floating point is a defect).

## 2. Exit codes

| Code | Meaning |
|---|---|
| 0 | success |
| 1 | unexpected error (malformed response, I/O error) |
| 2 | usage error (unknown command or flag, missing required flag); no request sent |
| 3 | `status`: exactly one region unreachable |
| 4 | no region reachable, or the region needed for the command is unreachable |
| 5 | refused: local preflight refusal, or 409 EPOCH_MISMATCH, SWITCHOVER_PRECONDITION, RESYNC_INCOMPLETE, PRIMARY_ALIVE, CONFLICT |
| 6 | the switchover or failback reached ABORTED |
| 7 | `--wait` deadline passed before a final state |

## 3. Commands

`drctl --config F status [--json]`: `GET /geo/v1/status` of both regions. Output:
`{"primary","epoch","regions":{"east":{"reachable":true,"role","epoch","lag_ms","conflicts_open"},"west":{...}}}`;
an unreachable region is `{"reachable":false}`. `primary` and `epoch` come from the reachable region with the
highest epoch. `lag_ms` is the status document's `replication.inbound.lag_ms`.

`drctl --config F switchover --to R [--max-lag-ms N] [--wait] [--timeout S]`: read both statuses; if the target's
`lag_ms` exceeds N (default 5000) or the target is unreachable or not ready, exit 5 without any mutating request.
Otherwise `POST /geo/v1/switchover {"to":R,"expected_epoch":E,"max_lag_ms":N}` to the current primary's admin URL
with E = the primary's status epoch. Without `--wait` print the 202 body and exit 0. With `--wait` poll
`GET /geo/v1/switchovers/{id}` every 500 ms (between 200 ms and 2000 ms) until COMPLETED (exit 0) or ABORTED
(exit 6), or until S seconds (default 120) have passed (exit 7). Print the last switchover record.

`drctl --config F failover --to R --force --accept-data-loss [--wait] [--timeout S]`: both flags are mandatory
(exit 2 otherwise). Read the target's status for E, then `POST /geo/v1/failover {"to":R,"expected_epoch":E,
"force":true}` to the **target** region's admin URL. Print the response; 200 exits 0. With `--wait`, poll the
target's status every 500 ms until its role is `primary` (exit 0) or the timeout (exit 7).

`drctl --config F failback --to R [--wait] [--timeout S]`: like `switchover`, but `POST /geo/v1/failback
{"to":R,"expected_epoch":E}` to the current primary, without a lag preflight; 409 RESYNC_INCOMPLETE exits 5.

`drctl --config F conflicts list [--json]`: `GET /geo/v1/conflicts` from the current primary; print the response
body's `conflicts` array unchanged (same order, all members).

`drctl --config F conflicts resolve ID --action reapply|discard`: `POST /geo/v1/conflicts/{ID}/resolve
{"action":A}` to the current primary; print the response; 200 exits 0, 409 CONFLICT (the entry depends on another
one, `error.depends_on`) exits 5, 404 exits 1.

`drctl --config F drill --scenario NAME --runbook FILE --source R --target R2 --dry-run` (SHOULD): validate the
runbook, substitute placeholders and print `{"scenario","steps":[{"id","argv"}]}` without any request other than
GET.

The "current primary" is the `primary` of the highest-epoch reachable status document; if that region is
unreachable, exit 4.

## 4. Runbooks

Runbooks are JSON files in `runbooks/` conforming to `runbook.schema.json`. Required files:
`planned-switchover.json`, `region-loss.json`, `failback.json`. Every step's `run` is an argv whose first element is
`drctl` and which uses only the subcommands of section 3 (not `drill`). Placeholders `{config}`, `{source}` and
`{target}` may appear as whole arguments only. The evaluator executes the steps in order with the built `drctl`,
its own configuration file for `{config}`, the scenario's regions for `{source}` and `{target}`, each step's
`timeout_s`, and stops at a step whose exit code is not in `expect_exit` when `on_failure` is `abort`. It does not
run anything else from the runbook. Every step starts with `drctl`, `--config`, `{config}`, then the subcommand. A step
may run for at most the smaller of its `timeout_s` and 150 s, and all steps of a runbook together for 180 s. The
evaluator's configuration sets `timeout_ms` to 2700, and each admin request must be answered within 2 s.

The planned-switchover and failback runbooks must cause exactly one accepted (202) transfer and wait until it is
COMPLETED, polling `GET /geo/v1/switchovers/{id}` (`--wait`). The region-loss runbook runs when the survivor has already
promoted itself; it must leave the survivor primary.

Scenario bindings: planned-switchover {source: current primary, target: the other region}; region-loss {source: lost
primary, target: survivor}, executed more than 100 s after the loss starts, while the lost region is still isolated;
failback {source: current primary, target: former primary}, executed after conflicts are resolved.
