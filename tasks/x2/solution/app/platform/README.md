<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# The Quarry platform

Python services that need nothing outside the standard library but `hng`, `simaccel` and `simtok`,
which `build.sh` adds to the image. `service.py` is the entry point of every container. It runs the
HTTP listener and, behind it, the role that `QUARRY_ROLE` names.

| Role | Modules | Task |
| --- | --- | --- |
| `gateway` | `gateway.py` | Credentials, validation, session tokens and server-sent events in front of the coordinator. Holds no state but its request counts. |
| `ingest` | `election.py`, `leader.py`, `state.py`, `writer.py`, `quotas.py`, `replicas.py`, `operations.py` | The coordinator. One instance leads and executes every request, another one stands by while instances are replaced. |
| `shard` | `index.py` | A replica of one shard: an exact, filtered nearest-neighbor index of all tenants. |
| `generator` | `generation.py` | Prompts and device sequences on the SimAccel device of its worker. |

`quarry.py` (calls, validation, tokens, chunking), `storage.py` (objects in the bucket) and
`observability.py` are shared. `deploy.py` implements `deploy.sh` for a kind cluster.

## Retrieval and answer evidence

Both routes search the same index. Each shard filters its live chunks, scores the
matches and includes ties at the cutoff before ordering by the full key. The
coordinator merges the local top k lists and keeps the first k entries globally.
The generator sends every retrieved identity and score in the answer metadata.
It shortens only the prompt and citations to meet the token budget. A replay
reuses the stored metadata and checks all returned versions, including uncited ones.

## Durable state

Containers have no volumes, so everything that must survive is an object in the run's bucket.

| Object | Content |
| --- | --- |
| `log/<tenant>/<shard>/<serial>` | One write: the document version, or its deletion, together with the receipt of the request. Created once, never replaced. |
| `journal/<writer>/<segment>` | Receipts of queries, and those of writes whose log record has been emptied. |
| `index/<number>` | One switch to a new index generation. The last one serves. |
| `operations/<id>` | A rebuild or a compaction. |
| `metrics/<service>/<id>` | The request counts of one gateway instance. |

A **receipt** is the charge of an operation, its stored response and the key that repeats it, in one
record. A write is committed exactly when its log object exists, so there is no moment at which the
document is durable but its charge or its key is not. A query is answered after its receipt is
durable. A temporary bucket outage delays the reply (the final event for a stream). If the
wait times out the outcome is indefinite. A replay also waits for the pending receipt.

## How failures are handled

- **Coordinator.** A new leader first takes the next serial of every log. After that an older one
  cannot commit anything any more, and it steps down as soon as it notices. The new leader derives its
  state from the bucket, including open views, query credit, running rebuilds and replaced records that
  still have to be emptied. A gateway repeats a request whose connection broke. The request has an ID,
  so a repetition finds the receipt of the first execution.
- **Lost reply of the bucket.** The append is repeated until it is known whether the record exists.
  Until then nothing else is appended to that log, and the request ends with `definite=false`.
- **Shard replica.** Its state follows from the logs alone. Every search names the serial that the
  result must reflect. A replica behind it reads the missing records from the bucket or refuses, and
  the coordinator asks the other replica. So it makes no difference what a replica missed while it was
  isolated, stopped or being replaced. A result leaves a shard out only when no connection to any of
  its replicas can be opened. If one is there but does not deliver, the request fails and can be
  repeated.
- **Generator or device.** An answer depends only on its sources and parameters. Another generator
  executes it again, and the events that the client already has are skipped. Each generator watches
  its device and loads the model again when the device has lost it.
- **Removed versions.** The text of a version exists in its log object and in the replicas, nowhere
  else: stored responses name their chunks without the text. A replacement removes it from the replicas
  and from every later result, and the log object is emptied once its receipt is in the journal.

A **view** is the vector of the four log heads at one instant, together with the generation that
served then. A replica keeps the previous model for as long as a view can need it, and searches only
the versions up to the head.

## Limits

One coordinator executes all requests of all tenants, so its CPU limit bounds the throughput. The
index scans every live chunk of a tenant. That is fast for corpora of thousands of chunks. A tenant
with a million of them needs an approximate structure in the place of `Vectors.matrix`.
