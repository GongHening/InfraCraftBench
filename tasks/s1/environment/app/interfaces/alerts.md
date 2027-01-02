<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Slow-node alerts

The inventory's `alert_url` is an evaluator-owned HTTP webhook. POST JSON:

```json
{"schema":"s1-alert-v1","event_id":"unique-event-id","cluster_id":"trial-1","node":"d3","event":"node_slow","state":"firing","device":"data-d3","reason":"disk_latency","observed_p99_seconds":0.25}
```

Every firing and resolved alert carries all of these fields:

* `schema` is `s1-alert-v1`, `event` is `node_slow` and `reason` is `disk_latency`.
  These strings are fixed.
* `cluster_id` equals the inventory's `cluster_id`. `node` is the inventory `id` of
  the slow node and `device` is exactly that node's inventory `device` value.
  `data-d3` above is only an example; do not derive the name from the node id.
* `event_id` is a nonempty string. `observed_p99_seconds` is a JSON number.

`state` is firing or resolved. Detection is the first observed admin state of slow
or isolated during the fault. Deliver a firing alert for the detected node, and
report the state on the controllers before the alert or together with it.
The first delivery receives HTTP 503. Retry with the same event_id and identical
wire payload until the webhook accepts the event with HTTP 204. Send no other
firing alert before that retry is accepted. Deliver a resolution after
the final injected delay ends. In jitter this is the final on-to-off transition.
In the single-host profile the webhook must accept the resolution by the scheduled
end of load, 26 s after the incident ends. In jitter the incident includes the final
6 s off interval.
The webhook can refuse alerts with 503 for a longer time, and the controller that
sends them can be killed. Another controller then continues with the same event: it
repeats the same bytes until they are accepted, at least once in 60 s. In the control
plan each incident has one firing and one resolved event, and the resolution follows
the accepted firing alert.
Retaining quarantine for hysteresis is allowed. An alert about any node other
than the slow one is an error. Observed p99 must be finite and positive.
The witness measures time from onset to firing, from the first failure to retry,
and from fault removal to successful resolution on its monotonic clock.
Duplicate successful deliveries SHOULD be bounded to one extra copy per event.
Healthy baselines SHOULD produce no node_slow.
