<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Workloads (synthetic)

`generate.py` produces the request bodies and arrival sequences from a seed:

```sh
python3 generate.py --plan mixed --seed 7 --summary   # counts by phase, kind and class
python3 generate.py --plan cancel --seed 7            # one JSON object per request
python3 generate.py --cases                            # the existing-API cases
```

`task/faults/plans.json` is the graded schedule. It takes its requests from the generator as follows;
the other plan names of `generate.py` (`link-down`, `decode-fault`, `prefill-fault`, `slow-prefill`)
are longer WL-STEADY loads for local experiments.

| Graded plan | Requests |
|---|---|
| `mixed` | the `disagg` phase of `--plan mixed`: trace requests of the first 300 s, the burst moved from 420 s to 170 s, the probes moved to one every 4.5 s from 75 s |
| `ratio` | `--plan existing-api`, then the first 225 s of `--plan ratio` |
| `fault-recovery` | `wl_steady(seed, 203000, label="link")` and `wl_steady(seed, 398000, label="device-faults")` |
| `cancel` | `--plan cancel`: the first 260 cancel requests, one every 0.8 s, and the background requests of the first 210 s |
| `decode-migrate` | `--plan decode-migrate` |

The evaluator adds the streams that `plans.json` lists under `additional_load_ms`, with the kinds
`config-probe`, `fault-probe` and `recovery-probe`. Their bodies follow the same class formats. Where
`plans.json` names a `max_tokens` or a sampling, it replaces that of the class.

Each request has an `id` (used as `X-Fennel-Request-Id`), a `phase`, an `offset_ms` from the start
of its phase, a `kind` (`trace`, `burst`, `probe`, `cancel`, `background`, `existing`, `migration`), a
`class` (`long`, `medium`, `short`, `multibyte`, `case`), a `tenant` and the request `body`. Cancel
requests and the second migration stream carry the point at which the client closes the connection.

The content is synthetic and has no relation to any real service. Long and medium prompts end with a
record payload that alternates one ASCII letter and one digit, so that every byte is one token;
short prompts have at most about 1020 bytes of content in all messages (fewer than 1024 tokens);
multibyte prompts mix ASCII letters with CJK characters and emoji. The evaluator uses its own copy
of this generator and one fixed seed; for boundary probes it may add stop strings and change the
sampling parameters, and for the migration streams it may advance the seed (Sections 5.1 and 5.5 of
`task/spec.md`). Development seeds 7 and 11 are fine for local experiments.
