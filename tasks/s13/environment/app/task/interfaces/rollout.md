<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Rollout API and semantics, halyard-rollout/2

The controller serves this API on the `admin` endpoint (port 8070). Requests carry
`Authorization: Bearer <admin token>` (the inventory's `config.admin_token`); others get 401.
The legacy endpoint `POST /admin/v1/rollouts {"model","version","replicas_per_step"}` is replaced.

## 1. Resources

```
POST /admin/v1/rollouts                 {"family":"sim-7b","to_release":"sim-7b-v2","weight":20}
POST /admin/v1/rollouts/{id}/weight     {"weight":50}
POST /admin/v1/rollouts/{id}/rollback   {}
POST /admin/v1/rollouts/{id}/finalize   {}
GET  /admin/v1/rollouts/{id}
GET  /admin/v1/rollouts
GET  /admin/v1/placement
```

A rollout object:

```json
{"id":"ro-1","family":"sim-7b","from_release":"sim-7b-v1","to_release":"sim-7b-v2","weight":20,
 "state":"active","accepted_at_ms":1731000000000,"updated_at_ms":1731000000000,
 "transitions":[{"state":"active","weight":20,"at_ms":1731000000000}]}
```

| Call | Success | Errors (all definite, no effect) |
|---|---|---|
| create | 201, state `active` | 400 `invalid_release` (not a canonical catalog release of the family, or equal to the stable release), 400 `invalid_weight` (not an integer in 0..100), 409 `rollout_conflict` (an active, rolling_back or finalizing rollout of the family exists) |
| weight | 200 | 400 `invalid_weight`, 409 `invalid_state` (not `active`) |
| rollback | 202, state `rolling_back` | 409 `invalid_state` (not `active`) |
| finalize | 202, state `finalizing` (requires weight 100) | 409 `invalid_state` |
| GET one rollout | 200, the rollout object | 404 `not_found` |
| GET all rollouts | 200 `{"data":[...]}`, every rollout object since the deployment, the oldest first | |

A create that cannot bring up the new release in time is 503 `unavailable`, also without effect.

States: `active` → `rolling_back` → `rolled_back`; `active` → `finalizing` → `finalized`.
`rolled_back` is reached when the new release is unloaded from every device; `finalized` when the
former stable release is unloaded from every device and the new release is the family's stable
release. `accepted_at_ms` of a transition is the controller's epoch-ms time at which it took effect
for admission: from that instant the router applies the new weight or boundary (Section 3).

A POST with an `Idempotency-Key` header that repeats an earlier POST (same key, path and body) returns
the earlier status and body without a second effect, for at least 3600 s. This holds for a success and
for a 4xx error of the table alike, whatever the state of the rollout is by then.

Releases are canonical catalog ids only; `v2`, `sim-7b/v2`, `sim-7b:v2` and other spellings are 400
`invalid_release`.

Every call answers promptly: placement within 10 s, the others within 30 s. A create may first bring
up the new release on some replicas, within this time. The answers to weight, rollback and finalize do
not wait for drains, loads or unloads, which continue in the background.

`GET /admin/v1/placement`:

```json
{"generated_at_ms":1731000000000,"stable":"sim-7b-v1","rollout":"ro-1",
 "replicas":[{"name":"r1","state":"serving","resident":["sim-7b-v1","sim-7b-v2"],
              "adapters":["support-r5","support-r6"],"serving":["sim-7b-v1","sim-7b-v2"]}]}
```

`resident` lists the releases loaded on the device and `serving` the releases the router may dispatch
to that replica now. `state` is

| State | Meaning |
|---|---|
| `serving` | takes requests |
| `draining` | takes no new requests, and earlier ones are still running |
| `starting` | takes no requests: drained and changing its releases, or its engine has started again and is not ready |
| `down` | its engine does not answer |

## 2. Placement and drain

The controller decides which replicas hold which releases. A device can hold both `sim-7b`
releases (48 GiB HBM: 2688 KV blocks with two releases resident, 4416 with one). `LoadModel` and
`UnloadModel` need an empty pool (`simaccel.md` Section 2.1), so changing a replica's resident set
requires a drain:

1. the router stops dispatching new requests to the replica (the replica leaves `serving`);
2. requests running on it finish (they are not aborted, and no device Reset is used);
3. the engine frees its cached blocks and invalidates its cache index;
4. the engine loads/unloads; the replica returns to `serving` only after the load has ended.

At most one replica is draining at a time. The loads of several replicas may overlap. Sessions whose
cache lives on a draining replica move to other replicas of their release.

## 3. Admission rules

- **Split.** The release of a new alias session is the new release with probability `weight/100`,
  else the stable release, using the weight in effect at the session's first admission. Sessions
  are counted, not requests.
- **Stickiness.** The release of a session is fixed when a client receives the beginning of its first
  response: the first event of a stream, or a complete JSON body. Every later request of the session
  is served by this release while the rollout stays `active`, regardless of weight changes and also
  when the first response broke off. Sessions expire after 600 s without a request.
- **Rollback boundary.** From `accepted_at_ms` + 5 s of a rollback, new alias admissions use the
  stable release until the next rollout. Requests already running on the new release complete on it.
- **Finalize boundary.** From `accepted_at_ms` + 5 s of a finalize, every alias request is served
  by the new release.
- A request never changes release after admission (`halyard-api.md` Section 3).

## 4. Timing

Rollback and finalize unload the retired release (and its adapter release) from every device
before reporting the terminal state. The evaluator measures time from acceptance to last unload.
Terminal polling latency is diagnostic. See `task/spec.md` Section 6.4 for rollback measurements.

## 5. Repeated rollouts

A rollback or finalize invalidates prior session assignments for new admissions after the boundary.
A new active rollout may target the release of an earlier rolled-back rollout. It has a distinct id.
Reusing an old session name cannot resurrect its previous binding. Completed idempotent replays
bypass admission, including when their release is no longer serving. They never affect stickiness
or session expiration. A later fresh call uses the binding of the current rollout, or its current
weight if the session has no binding.

## 6. Restarts

SIGKILL of the controller loses no decision. After its restart it lists every rollout with the same id,
releases, weight, state and `accepted_at_ms`, and it answers repeated commands as before (Section 1).
A transition that has been accepted goes on without another command, from the point that the killed
process had reached: every rule of Sections 2 and 4 also holds across the restart. This includes that
one replica drains at a time and that a release which has been unloaded is not loaded again.

An engine can be killed at any point of a rollout, also between the unload of one release and the end
of the load of the other. When it is back, its replica serves the release that the rollout has assigned
to it, and the transition ends as if nothing had happened.

The router keeps the weight, the serving releases and the session assignments over its own restart
(`halyard-api.md` Section 6). While it is down, the controller goes on answering status and placement.
