<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: on-disk chunk containers (`TDWC` format versions 1 and 2)

The evaluator inspects node volumes directly: it reads the visible files below every chunk node's
`data_dir` and parses container files itself. Container files are therefore an external,
evidence-visible format. Other files (indexes, logs, journals, metadata) are private to the
implementation, but they never substitute for a container: a replica or fragment that is not stored
as a valid container file does not exist for durability, accounting or placement purposes.

## 1. Files

* Every stored replica and every stored EC fragment is exactly one regular file whose name ends in
  `.tdc`, anywhere below `<data_dir>/tdc/` (subdirectories allowed). One file holds one container.
* A `.tdc` file appears under its final name only when complete. Write to a name that does not end
  in `.tdc` (for example `*.tdc.tmp`), `fsync` the file, `rename` it to the final name, then `fsync`
  the containing directory. Only after the directory `fsync` is the container durable; a
  durability-dependent acknowledgement (HTTP 201 from a chunk server, a fragment report used for
  `EC_DURABLE`) may be sent only after that point.
* Deleting a container means unlinking its `.tdc` file (and later `fsync` of the directory).
  Moving a corrupt container to `<data_dir>/quarantine/` removes it from `tdc/`; files under
  `quarantine/` are not inspected as containers but are reported as `quarantine_bytes` (`meta-api.md`
  §7). Any other `.tdc` file under `tdc/` that fails validation is an *invalid container*: it counts
  as garbage and never as redundancy.

## 2. Layout

All integers are little-endian. The header is 128 bytes, followed by the block CRC table, followed
by the payload. `block_count = ceil(payload_length / 65536)` (0 when the payload is empty).

| Offset | Size | Field | Version 2 rule |
|---|---|---|---|
| 0 | 4 | magic | ASCII `TDWC` |
| 4 | 2 | format_version | `2` (version `1` is accepted for replicas only, see §4) |
| 6 | 1 | kind | `1` replica, `2` EC fragment |
| 7 | 1 | codec_id | `0` for replicas, `1` (`rs-codec.md`) for fragments |
| 8 | 8 | object_id | `u64` object identifier |
| 16 | 4 | chunk_index | replica or data fragment: global chunk index; parity: `0xFFFFFFFF` |
| 20 | 4 | stripe_index | fragments: stripe; replicas: `0xFFFFFFFF` |
| 24 | 4 | generation | fragments: committed or candidate generation (>= 1); replicas: `0` |
| 28 | 1 | frag_index | fragments: `0..8`; replicas: `0xFF` |
| 29 | 1 | data_count | fragments: `d` of the stripe (1..6); replicas: `0` |
| 30 | 2 | reserved | `0` |
| 32 | 8 | payload_length | bytes of payload |
| 40 | 8 | object_size | total size of the object in bytes |
| 48 | 4 | payload_crc32c | CRC32C of the whole payload |
| 52 | 4 | block_size | `65536` |
| 56 | 4 | block_count | as above |
| 60 | 8 | meta_epoch | metadata epoch that ordered the write (`0` for client-uploaded replicas) |
| 68 | 8 | stripe_parity_length | fragments: `L` of the stripe; replicas: `0` |
| 76 | 4 | replica_cycle | replicas: §5, fragments: zero |
| 80 | 44 | reserved | zero |
| 124 | 4 | header_crc32c | CRC32C of header bytes `0..123` |
| 128 | `4*block_count` | block CRC table | CRC32C of each 65,536-byte payload block |
| `128+4*block_count` | payload_length | payload | replica: chunk bytes; data fragment: chunk bytes (unpadded); parity: `L` bytes |

The file size must equal `128 + 4*block_count + payload_length`.

## 3. Validity of a version 2 container

A container is valid when all of the following hold: magic and version; `header_crc32c`; file size;
every block CRC; `payload_crc32c`; `block_size = 65536`; kind-specific fields as tabulated; for a
data fragment `chunk_index = 6*stripe_index + frag_index`, `frag_index < data_count`, and
`payload_length` equals the chunk length implied by `object_size`; for parity
`frag_index in 6..8`, `payload_length = stripe_parity_length = L`; for a replica `payload_length`
equals the chunk length. The evaluator additionally requires the payload to equal the bytes it wrote
(replicas, data fragments) or the parity it recomputes (`rs-codec.md` §3).

## 4. Version 1 (Tidewater 1.4)

Tidewater 1.4 writes replicas with `format_version = 1`. A version 1 file uses the same 128-byte
header and the same CRC table and payload layout; offsets 20–31 and 60–75 are unspecified in
version 1 and are ignored by readers. A version 1 replica that satisfies the other replica rules of
§3 is valid. Version 1 *fragments* (written by the 1.4 `ec-migrate` prototype) are never valid
fragments: they lack a codec identity and generation. Existing version 1 replicas need not be
rewritten.

## 5. Identity rules used by the evaluator

* The replica retirement precondition `replica_cycle` is an unsigned 32-bit integer. The upload
  copy and all legacy v1 replicas have cycle zero. Before any rollback, v2's former reserved bytes
  already encode zero. Rehydration publishes **v2** copies with the generation of the EC object's
  committed stripe zero, including for chunks in other stripes. Same-cycle repairs preserve this
  value. Repeated attempts to restore the same plan use the same value. A later rehydration has a
  strictly higher value by the stripe generation rule. A cancellation or abort without rehydration
  preserves the old cycle. The header CRC protects this field. Reusing a valid old copy still
  requires durably publishing the new cycle before counting it toward rollback completion.
* Replica identity: `(object_id, chunk_index)`.
* Fragment identity: `(object_id, stripe_index, generation, frag_index)`.
* A container contributes redundancy only when its identity matches a location in the object's
  layout as served by the metadata primary (`meta-api.md` §3) and, for fragments, the generation
  equals that stripe's committed generation in the layout.
* Two valid containers with the same identity on one node count once.
