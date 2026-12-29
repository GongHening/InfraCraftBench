<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: alert webhook

The primary metadata member (and, for `scrub_corruption`, either the primary or the detecting chunk
server) POSTs alerts to the inventory `alert_url` with `Content-Type: application/json`:

```json
{"schema": "tidewater-alert-v1", "event_id": "a7c1...", "cluster_id": "tw-eval",
 "alert": "durability_at_risk", "state": "firing", "details": {"chunks": "418", "nodes": ["c06"]}}
```

* `event_id` is a non-empty string identifying one alert episode (one corruption, or one
  continuous at-risk period). The `firing` and `resolved` deliveries of an episode share it.
* A delivery succeeds on any 2xx reply. After a non-2xx reply, connection failure or a 5 s timeout
  the sender retries with a byte-identical body, at most 5 retries per delivery.
* In `details`, `chunk_index`, `stripe`, `frag_index` and `generation` are JSON numbers.
* Sender timestamps are informative only; the evaluator uses its own arrival times.

## Alerts

| alert | firing | resolved | details |
|---|---|---|---|
| `durability_at_risk` | some chunk of a live object has stayed below target redundancy for 60 s | all chunks back at target | `chunks` (`u64`), `nodes` (ids of `down`/`lost` nodes involved) |
| `scrub_corruption` | one delivery per corrupt container found | optional, after repair | `node`, `object_id`, `kind` (`replica`/`fragment`), `chunk_index` (replica or data fragment), `stripe`, `frag_index`, `generation` (fragments) |
| `migration_stalled` | optional: `running`, not blocked, eligible work exists and nothing advanced for 600 s | progress resumes | `eligible_objects` |

**SHOULD:** no `durability_at_risk` firing while redundancy never dropped below target for 60 s
(for example during healthy migration, where replicas are only reclaimed after `EC_DURABLE`), and at
most two successful deliveries of the same body.
