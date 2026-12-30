<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Controller HTTP API

The controller listens on `controller.listen`. Error bodies use the origin format.
Times are integers in milliseconds of the controller's wall clock and are
informational only; the evaluator never uses them as deadlines.

## Rollouts

`POST /v1/rollouts`

```
{"model":"sim-70b","version":"v2","strategy":"canary","canary":["n03","n17"],"soak_seconds":30}
```

* `model`, `version` are required. `strategy` is `canary` (default) or `all`.
  `canary` defaults to the first two nodes of the inventory `nodes` array;
  `soak_seconds` defaults to 30 and must be 0..3600.
* The controller fetches `.../manifest?format=v2` from the origin, validates it
  (`manifest.md`) and pins its root.
* 201 with the rollout status body below. Errors: 400 `INVALID_ARGUMENT`
  (unknown node in `canary`, bad strategy), 404 `NOT_FOUND`, 409 `NOT_SEALED`,
  409 `ROLLOUT_ACTIVE` (another non-terminal rollout of the same model), 502
  `ORIGIN_UNAVAILABLE`.

Always preserve the requested model and version in status, including when
the first seal used different labels. Different models may use the same root
concurrently. Each rollout has its own ID and its own `previous_root` map,
captured for the requested model at acceptance. Reports, gates and aborts
apply only to the specified rollout. A shared publication alone never implies
that a node is active for another rollout.

Legacy callers send only `model` and `version`; they get the default policy.

`GET /v1/rollouts` returns `{"rollouts":[<status>...]}` ordered by creation.
`GET /v1/rollouts/{id}` returns one status or 404 `NOT_FOUND`:

```
{"canary":["n03","n17"],"created_ms":1700000000000,"id":"r-7","model":"sim-70b",
 "nodes":[{"active":true,"bytes":268436869,"id":"n01","role":"bulk","state":"active"}],
 "previous_root":{"n01":"<hex or null>"},"root":"<pinned hex>","soak_seconds":30,
 "state":"distributing","strategy":"canary","version":"v2"}
```

Rollout `state`: `canary` -> `soaking` -> `distributing` -> `completed`, or any
non-terminal state -> `aborting` -> `rolled_back`; `failed` when the controller
gives up (for example the origin lost the root). Terminal states are
`completed`, `rolled_back` and `failed`. With `strategy:"all"` the rollout starts
in `distributing`.

Node `state`: `pending` (not yet assigned), `downloading`, `blocked` (daemon
reported `NO_SPACE`), `published`, `active` (published and active on the pinned
root), `rolled_back`, `failed`. `bytes` is the verified byte count the daemon
reported. `nodes` lists every inventory node exactly once, in inventory order.

Every status body, including the 201 and 202 responses, has all the fields shown:

* `canary` lists the canary node ids and `soak_seconds` the effective soak of this
  rollout. With `strategy:"all"` no canary report is awaited, whatever `canary`
  contains.
* `previous_root` has one key per inventory node; the value is that node's active
  root of the requested model at acceptance, or null.
* In `nodes`, `role` is `canary` for the rollout's canary nodes and `bulk` for all
  others, `state` is one of the values above, `bytes` is a non-negative integer and
  `active` is a boolean. `active` is true when the pinned root is active on that
  node through this rollout; a terminal rollout keeps its final values. When the
  rollout is `completed` every node has `state` `active` and `active` true; when it
  is `rolled_back` every `active` is false and no node is in state `active`.

`POST /v1/rollouts/{id}/canary-report`

```
{"node":"n03","healthy":true,"detail":"engine probe loaded release"}
```

200 `{"accepted":true}`. 400 for a node that is not a canary of the rollout, 409
`NOT_PUBLISHED` when that canary is not yet published, 409 `TERMINAL` for a terminal
rollout. An unhealthy report aborts and rolls back the rollout. A healthy report
is required for every canary before soaking ends.

`POST /v1/rollouts/{id}/abort` -> 202 with the status body, whose `state` is
`aborting` or `rolled_back`; idempotent; 409
`TERMINAL` once completed.

## Restart

All state that these answers show lives in `controller.state_dir`. A controller that
is started again on that directory after a SIGKILL continues where it stopped
(REQ-S9-CTL-001 and REQ-S9-CTL-002):

* `GET /v1/rollouts` lists every rollout that was answered with 201, in order of
  creation, with the same `id`, `model`, `version`, `root`, `strategy`, `canary`,
  `soak_seconds`, `created_ms` and `previous_root`. A terminal rollout also keeps
  its `state` and the `state` and `active` of its nodes.
* In a rollout that is not terminal, `nodes` may lag until the daemons have reported
  again. It never shows a state that the node has not reached.
* A new rollout gets an `id` that no earlier rollout had.
* Once `/healthz` reports ready, a request gets the answer that it would get without
  the restart. The controller may take up to 10 s for it, to learn the state of the
  nodes. Of several concurrent `POST /v1/rollouts` for one model at most one gets 201
  and the others get 409 `ROLLOUT_ACTIVE`, and `previous_root` in the 201 is complete
  and correct.

## Nodes

`GET /v1/nodes` -> `{"nodes":[{"active":{"<model>":"<root>"},"id":"n01","last_report_ms":T,"releases":["<root>"],"state":"up"}]}`.

The protocol between controller and daemons (announcements, reports, peer
discovery) is internal: change it as you see fit. The legacy implementation uses
`POST {node listen}/v1/announce` and `POST /v1/reports`. The controller may be
unable to connect to a node, so announcements must reach a daemon over requests
that it sends to its `controller_url` (`deploy.md`).
