<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# ckptd

Node-local checkpoint writer used by Osprey training ranks. One daemon runs on
every worker node and listens on a UNIX socket (`/tmp/osprey/ckptd.sock`).

## OSPW framing

Every message is a 16-byte little-endian header followed by `length` bytes:

| offset | size | field |
|---:|---:|---|
| 0 | 4 | magic `0x5753504F` (bytes `O P S W`) |
| 4 | 1 | type: 1 BEGIN, 2 DATA, 3 END, 4 PING, 5 STATS, 6 ABORT; replies 0x81 ACK, 0x82 ERROR, 0x84 PONG |
| 5 | 1 | flags (unused) |
| 6 | 2 | reserved |
| 8 | 4 | request id |
| 12 | 4 | payload length |

A transfer is `BEGIN` (JSON: `job_id`, `attempt_id`, `step`, `world_size`,
`payload_bytes`, `tensors`, `meta` as a JSON string), any number of `DATA`
frames carrying payload bytes in order, then `END` (JSON `{"sha256": ...}` of the
payload). The daemon replies to BEGIN and END with ACK or ERROR. The END ACK
carries `{"path", "bytes", "sha256"}` of the written `state.osck`.

## Storage

`<root>/<job_id>/step-<step>/state.osck` holds the 56-byte `V1Header`
(`src/store.h`), the JSON index (`{"tensors": [...], "meta": {...}}`) and the
payload. `manifest.json` is written next to it after the data. With
`compact_moments = true`, `*/exp_avg_sq` tensors are stored as bfloat16 and the
header flag bit 0 is set.

Build with `make` (C++17, no third-party libraries); `make test` runs the unit tests.
