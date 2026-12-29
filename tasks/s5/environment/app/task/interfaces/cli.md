<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: operator CLI `tidectl`

Entry point: `./tidectl` at the repository root (it may delegate to `tools/tidectl`). It needs only
the Python standard library. Global option `--endpoints FILE` names an endpoints file
(`deploy.md` §3); `--json` selects machine output. The CLI finds the primary itself (following
`NOT_PRIMARY` hints and trying every listed metadata URL).

| command | request | `--json` stdout |
|---|---|---|
| `status` | `GET /admin/v1/cluster` on the primary | that body |
| `migration status` | `GET /admin/v1/migration` | that body |
| `migration pause` | `POST /admin/v1/migration {"state":"paused"}` | reply body |
| `migration resume` | `POST /admin/v1/migration {"state":"running"}` | reply body |
| `migrate --object ID [--force-cold]` | `POST /admin/v1/objects/ID/migrate` (`{"force_cold": true}` when given, else `{}`) | reply body |
| `rollback --object ID` | `POST /admin/v1/objects/ID/rollback {}` | reply body |
| `layout --object ID` | `GET /admin/v1/objects/ID/layout` | that body |
| `space` | `GET /admin/v1/space` | that body |

With `--json`, stdout holds exactly one JSON document: the server's success body, or for a server
error the server's error body. Without `--json` the output format is free.

Exit status: `0` success; `2` usage error (unknown command or option, missing `--object`);
`3` the server replied with an error body (HTTP status ≥ 400 after primary discovery); `4` no
metadata member reachable or no primary found. Tidewater 1.4 `tidectl` exits 0 in every case and
has no `pause`/`resume`/`rollback` commands.
