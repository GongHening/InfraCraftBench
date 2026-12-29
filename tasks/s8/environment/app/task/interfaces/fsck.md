<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# fsck card (lattice-fsck-v1)

```sh
ops/latgc/latgc fsck --inventory INVENTORY.json --out REPORT.json [--deep]
```

* Read-only: fsck never modifies metadata or volumes and never waits for or
  triggers garbage collection.
* Exit status: `0` complete and no violation; `1` complete with at least one
  violation; `2` could not complete (the report then has `"complete": false`).
* `--deep` reads every replica and verifies content against committed chunk
  length and CRC-32C. The evaluator always passes `--deep`.
* The report follows `fsck-report.schema.json`. `violations` lists every
  invariant violation, one object per affected object, and nothing else.
  `info` may list harmless observations (for example bytes already awaiting
  reclamation) and is not scored.

## Invariants and violation kinds

| kind | required fields | invariant |
| --- | --- | --- |
| `dangling_dentry` | `path` | every directory entry names an existing inode |
| `nlink_mismatch` | `ino`, `expected`, `actual` | `nlink` follows `namespace.md` |
| `directory_cycle` | `ino` | the directory graph is a tree rooted at `/` |
| `unreachable_directory` | `ino` | every directory is reachable from `/` or is a live stage |
| `orphan_inode` | `ino` | an inode without entries exists only while retained (`sessions.md`) |
| `unresolved_transaction` | `id` | no multi-shard operation stays undecided longer than 30 s |
| `missing_chunk` | `chunk`, `path` | every committed chunk has at least one valid replica |
| `under_replicated` | `chunk`, `path`, `replicas` | every committed chunk has at least two valid replicas |
| `corrupt_replica` | `chunk`, `node` | every replica file of a committed chunk is valid |
| `orphan_replica` | `chunk`, `node` | every replica file belongs to a committed, retained, staged or in-flight chunk |

`chunk` is the 32-digit id, `node` the chunk process id, `path` one absolute path
naming the affected file (any one of its links; for a file below a stage, the
stage path), `ino` a decimal string. A chunk with zero valid replicas is reported
as `missing_chunk` only; its corrupt replica files are additionally reported as
`corrupt_replica`.

For a stable shared layout, `checked.chunks` counts distinct committed
chunk IDs including staged and retained data. `checked.replicas` counts
physical replicas once each. Report a shared chunk fault once per affected
object, using any reachable owning path where one is available.
