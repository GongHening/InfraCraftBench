<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Coordinator card: wren-coord HTTP API on port 7400 (normative)

One coordinator runs on the `coord` node with a durable state directory on that
node's `/data` (deploy.md). Worker registration, heartbeats, leases and
assignment messages are internal; their wire format is your choice. The
coordinator must not be on the per-sample data path (loader.md).

## GET /healthz, GET /readyz

`/healthz`: `200 ok` while the process serves (v1 behavior). `/readyz`: `200 ok`
once the plan is complete and at least one worker is registered with a matching
tokenizer identity; otherwise `503`.

## GET /v1/plan[?include=keepers]

* `503 {"error":"PLAN_BUILDING","progress":{"indexed_shards":n,"packed_shards":m,"total_shards":t}}`
  while incomplete (also after a restart until the durable plan is reloaded).
  A start without a durable plan must expose this state: a client that polls every
  100 ms from the moment `deploy.sh start-coord` returns receives at least one such
  `503` before the first `200`.
* `200 {"plan_id":"<hex>","plan":<wren-plan-v1 summary>}`; with `include=keepers`
  also `"keepers":[[[record,...] per shard] per source]` (manifest order).

`sha256(canonical_json(plan)) == plan_id` (plan.md). The default plan A never changes after
it is first complete, including across coordinator restarts.

## POST and GET /v1/revision

Use the publication and recovery rules in `revision.md`. It also defines the
`plan` query parameter for plan and document requests and the `revision`
parameter and per-sample plan IDs for historical resolution. The original
unqualified calls below always refer to A.

## POST /v1/resolve

Request `{"seed":S,"mixture":[...],"from_position":p,"count":n}` with `1 <= n <= 4096`.
Response `200 {"plan_id":"<hex>","samples":[{"position":p,"sid":x,"source":i,"shard":h,
"index":k,"source_epoch":e}, ...]}` for positions `p .. p+n-1` (order.md). `400
INVALID_REQUEST` for an invalid seed, mixture or range; `503 PLAN_BUILDING`.

## GET /v1/samples/{sid}/documents

`200 {"sid":x,"spans":[{"source":i,"shard":h,"record":d,"token_offset":o,"token_count":c,
"doc_sha256":"<hex>"}, ...],"padding":z}` in sample order. `token_offset` is within
the document's packed sequence `encode(N)[0:2048] ++ [EOS]`; the counts plus
`padding` sum to 129; `doc_sha256` is the dedup hash. `404 UNKNOWN_SAMPLE`.

## GET /v1/workers

`200 {"workers":[{"id":"data-0","addr":"http://host:7410","state":S,"reason":R|null,
"shards":n}, ...]}` (v1 fields `id`, `addr`, `state`, `shards` keep their meaning).
`state` is one of `up`, `slow`, `lost`, `draining`, `rejected`. A rejected
worker's `reason` is `TOKENIZER_MISMATCH` when its tokenizer identity (vocab
digest, normalization id or manifest digest) differs from the coordinator's.

`slow` describes the effect on trainers. A worker is `slow` while its CPU is
throttled, and also while its fetch responses reach the trainers late although
the worker itself looks healthy. It is `up` again when neither holds any more.
Trainers that are short of CPU themselves receive every response late. This is
no evidence against any worker: all of them stay `up`. `measurements.md` states
what is observed and when.

## GET /v1/events?after=<seq>

`200 {"events":[{"seq":n,"at_unix_ms":t,"kind":K,"worker":id|null,"source":i|null,
"shard":h|null,"detail":"..."}],"next":m}` ordered by `seq`, durable across
restarts. Kinds: `worker_registered`, `worker_lost`, `worker_slow`,
`worker_rejected`, `shard_reassigned`, `plan_complete`, `coordinator_recovered`,
`fallback_engaged` (reported by clients).

## GET /metrics

Prometheus text format 0.0.4; families in `metrics.md`.

## CLI

`wren-coord validate --dataset DIR` (v1): exit 0 for a valid manifest; exit 2 and a
stderr line starting `INVALID_MANIFEST: ` otherwise (dataset.md lists the cases).
