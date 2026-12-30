<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Rollout events

The controller sends each event as `POST <controller.event_webhook>` with
`Content-Type: application/json` and this body (keys in any order):

```
{"schema":"bramble-event-v1","event_id":"<string>","type":"<type>","cluster_id":"<inventory cluster_id>",
 "rollout":"r-7","model":"sim-70b","root":"<pinned root>","node":null,"time_ms":1700000000000,"detail":{}}
```

| type | node | when (evaluator-observable trigger) |
| --- | --- | --- |
| `rollout.started` | null | the 201 response of `POST /v1/rollouts` |
| `rollout.canary_passed` | null | rollout state leaves `soaking` for `distributing` |
| `rollout.completed` | null | rollout state becomes `completed` |
| `rollout.aborted` | null | rollout state becomes `aborting` (abort request or unhealthy canary) |
| `rollout.rolled_back` | null | rollout state becomes `rolled_back` |
| `node.peer_blacklisted` | the daemon's node | that daemon received a corrupt body from a peer; `detail` is `{"peer":"n05"}` |

Every event carries all the fields above:

* `event_id` is a non-empty string. `cluster_id` equals the inventory value.
* `rollout`, `model` and `root` (64 lowercase hex) are the `id`, `model` and `root`
  of the rollout's status body. For `node.peer_blacklisted` they identify the
  rollout for which the daemon was fetching the corrupt chunk; when several
  rollouts share the transfer, any one that authorizes the node.
* `node` is null or an inventory node id, as listed in the table.
* `time_ms` is an integer. `detail` is an object, `{}` when there is nothing to add.

Each daemon that receives a corrupt body from a peer causes a
`node.peer_blacklisted` event naming that daemon and that peer. No event is sent
before the request or response that triggers it.

A delivery succeeds on any 2xx response. On a non-2xx response, a connection
failure or no response within 5 s, the controller retries the byte-identical
body with backoff for at least 5 minutes or until success. Delivery and retry timing
are measured against the reference. `event_id` is unique per event and identical
across retries. `time_ms` is informational.
Events for one rollout may arrive out of order.

## Restart of the controller

An event belongs to its trigger: once the trigger was acknowledged or shown in a
status body, the event is delivered even if the controller is killed at any moment
after that (REQ-S9-EVT-003). A restarted controller attempts every event that has no
successful delivery within 10 s of its own `/healthz` becoming ready, and then goes on
retrying as above. A body that was sent before the restart is sent again unchanged,
with its `event_id`. The restarted controller does not create another event for a
trigger that already has one. An event whose delivery succeeded just before the kill
may be delivered once more with the same `event_id` and body.
