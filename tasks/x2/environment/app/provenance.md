<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limits of realism

Quarry is an original synthetic system written for InfraCraftBench. Its API, embedding library,
chunking algorithm, prompt templates, workload generator, clients and contracts were authored
for this task; no code, document, trace or incident of any organization was used, and the task
is not affiliated with any vendor of search, vector-database or language-model products.

Public facts borrowed: the general shape of retrieval-augmented generation (retrieve, then
generate from cited context); approximate nearest-neighbor search measured by recall@k against
exact search; hashing-trick features with FNV-1a and the splitmix64 finalizer, both public-domain
algorithms; W3C Trace Context, OTLP and the Prometheus text format; the common practice of
idempotency keys, tombstones and session tokens. The SimAccel device, its tokenizer cards and
headers are copied unchanged from the InfraCraftBench F2 family (interface 0.3).

Limits of realism:

- The corpus and queries are synthetic word salad with controlled Unicode content. `hng`
  embeddings measure byte-sequence similarity, not meaning, and SimAccel generates
  deterministic pseudo-random tokens, not answers. Recall and citation checks are therefore
  exact and reproducible, but they say nothing about answer quality.
- Corpus sizes (about 1.1 million chunks at most), rates and resource limits are small enough
  for a kind cluster; production systems are larger.
- Thresholds (freshness, deletion, purge, recall, availability) were chosen for this task. They
  are not measurements of a production system.
- The deletion check inspects raw bytes for markers; it requires plaintext storage, which a
  real system might replace with encryption plus key destruction.
- The BlobStore, the fault injection and the load driver are small programs written for this task.
  They implement the contracts in `task/interfaces/`, not a commercial service.
