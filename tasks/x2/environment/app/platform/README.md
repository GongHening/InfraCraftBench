<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Platform (not implemented)

This directory is where the Quarry platform goes. Keep the supplied `Dockerfile` unchanged
for single-host grading and implement `service.py` (see `task/interfaces/deploy.md` §8).
The starter `main.py` only exits
with an error, `build.sh --target images` and every `deploy.sh` lifecycle command exit with status
2. Nothing in the base repository serves the API.

What has to exist, from `task/spec.md` and the interface cards, is roughly:

- gateways: authentication, tenant resolution, idempotency store, session tokens, deadlines,
  global rate and token quotas, routing to the other services, SSE answers;
- ingestion: validation, durable writes to the BlobStore, versions, chunking, embedding with
  `hng`, an ordered apply stream per shard;
- a sharded, replicated vector index with deletes, filters, catch-up after partitions, online
  rebuild to a new embedding model and compaction;
- retrieval fan-out and merge, partial-result handling, caches that respect tenants, generations
  and deletes;
- answer generation on the SimAccel devices of `w5`/`w6` (weights from the models bucket,
  prompt assembly, token budget, citations, request tags);
- metering ledger, usage API and ledger export; purge of every durable copy within 600 s;
- traces, metrics, alerts; kind manifests, configuration distribution, rolling upgrade and
  rollback; Python, TypeScript and Go SDKs with testees.

The decomposition, languages and storage formats are your choice. Keep text at rest in plaintext
(`task/interfaces/deletion.md` section 3), give every Pod exactly one role label, and do not
hard-code identifiers, markers or texts of the synthetic workload.
