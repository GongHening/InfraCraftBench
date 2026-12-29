<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Operator CLI card: tools/wrenctl (v1 behavior, preserved)

`tools/wrenctl --endpoints FILE <command> [--json]`. Exit 0 on success, 1 when the
coordinator is unreachable, 2 for usage errors.

| Command | `--json` output |
|---|---|
| `status` | `{"coordinator":{"url":U,"healthy":bool,"ready":bool},"workers":[{"id","addr","state","shards"}...]}` |
| `workers` | the coordinator's `/v1/workers` body |
| `plan` | the coordinator's `/v1/plan` body, or `{"error":"PLAN_BUILDING",...}` with exit 3 |
| `lineage --seed S --mixture FILE --from P --count N` | the `/v1/resolve` body (v2) |

Without `--json`, output is human-oriented and not graded.
