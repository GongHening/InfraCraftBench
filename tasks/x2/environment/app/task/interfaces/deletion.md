<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deletion compliance

A version of a document is **removed** when a delete of the document, or an overwrite that
replaces that version, is acknowledged. Removal has two deadlines measured from the
acknowledgement a (end of the success response observed by the client):

| Deadline | Value | Obligation |
| --- | --- | --- |
| T_del | 2000 ms | no retrieval, answer citation or answer `retrieval` entry of a request starting at or after a + T_del contains a chunk of the removed version |
| T_purge | 600 000 ms | no byte sequence of the removed version's marker remains in durable storage |

Within a session that covers the removal, the removed version is invisible immediately
(`index.md` section 4).

## 1. Visibility (T_del)

The rule applies to every path that can return chunks: ANN search on any replica, replicas that
missed updates while partitioned, unindexed tails searched exhaustively, retrieval and answer
caches, idempotent replays, rebuild generations, both binary versions during upgrades, and
delete requests that arrive while the ingest of the same version is still being indexed
(a delete acknowledged after an ingest acknowledgement always wins; late or retried apply
operations of the removed version must not resurrect it).

`GET` of a removed document returns the latest live version or `404 DOCUMENT_NOT_FOUND`; `GET`
of a removed chunk returns `404 CHUNK_NOT_FOUND`. These 404 bodies are identical (except request
IDs) to those for identifiers that never existed and to those for other tenants' identifiers.

Idempotent replays: a replay whose stored response contains a chunk of a version removed at
least 2000 ms earlier returns `409 REPLAY_EXPIRED` (definite, not charged). Within the first
2000 ms after the removal both this error and the stored response are allowed, but only the error
in a session that covers the removal. Other replays return the stored response.

## 2. Purge (T_purge)

Every generated document version contains a unique ASCII marker `QX2-` followed by 24 lower-case
hex digits (`task/workload/generate.py`, function `marker`). From a + T_purge on, the marker of a
removed version must not occur anywhere in:

- any file on any PVC mounted by any SUT Pod: data files, write-ahead logs, snapshots, segment
  files, temporary and trash directories, caches spilled to disk, idempotency records, and logs;
- any object of the run's BlobStore bucket, including the object holding the version itself.

The models bucket and the evaluator's own services are out of scope; so is memory (covered by the
visibility rule). Container stdout/stderr must never contain document text (`observability.md`).
Identifiers (collection, doc_id, version, chunk_id) MAY remain in tombstones and ledgers.

## 3. Inspectability

Raw inspection only works if text at rest is plaintext. Document text, chunk text and persisted
responses containing them MUST be stored as UTF-8 plaintext (JSON string escapes of non-ASCII
characters are allowed; the marker is ASCII), without application-level compression or
encryption, on PVCs and in the BlobStore bucket. The markers of live versions MUST be found in the
BlobStore bucket, and the body of the PUT that makes a version durable contains its marker as plain
bytes. Binary vector data may use any encoding.

## 4. Definition of a raw inspection

Sections 2 and 3 are defined by a byte-wise search of every PVC bound to a SUT Pod and of every
object of the run's bucket, also in the standard base64 alphabet at all three alignments. A hit for
a marker past its purge deadline is a violation; a missing live marker is an inspectability
violation. The search has no knowledge of your file formats.

## 5. Historical evidence

A view pins a version identity only while that version is live. All views, including ones
created before an overwrite, are subject to T_del and T_purge. Immediately after a covering
session write and no later than T_del globally, a replay referring to any removed result
must return 409 REPLAY_EXPIRED. A fresh request with the same view must still work and
refill the ranking. Do not keep deleted text for view reconstruction. Sections 2 and 3 apply
to data used in both the pinned and active generations.
