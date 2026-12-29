<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Dataset card: wren-corpus-v1 (normative)

The evaluator mounts a frozen, read-only base dataset at `/datasets/wren-corpus-v1` on
every coordinator, data and trainer node. Its `dataset.json` digest is pinned by
the runtime lock (`environment.md`). A development dataset with the same layout is
produced by `task/workload/gen_corpus.py` (synthetic; see `task/workload/README.md`).
A revision job adds a separately pinned, complete read-only directory with this
same layout during training (see `revision.md`). Never fetch, regenerate or
rewrite data at evaluation time.

## Layout

```
dataset.json                       manifest (this card)
sources/<source>/<shard>.wrs       raw documents, wren-shard-v1
tokenizer/vocab.tsv                4096-entry vocabulary (tokenizer.md)
eval/eval.bin                      held-out evaluation tokens, read only by train.py
```

## Manifest

`dataset.json` is UTF-8 JSON. Unknown top-level keys must be ignored. Required fields:

| Field | Meaning |
|---|---|
| `format` | `"wren-corpus-v1"` |
| `tokenizer.format` | `"wren-tok-v2"` |
| `tokenizer.normalization` | `"WNF-1"` (the v1 manifests used a different key; it is gone) |
| `tokenizer.vocab`, `tokenizer.vocab_sha256` | relative path and lowercase SHA-256 of the vocabulary file |
| `tokenizer.vocab_size`, `max_doc_tokens`, `sample_tokens`, `min_tail_tokens` | exactly 4096, 2048, 129, 64 |
| `tokenizer.specials` | `{"PAD":0,"BOS":1,"EOS":2,"SEP":3}` |
| `sources[]` | ordered list; `sources[i].name` matches `^[a-z0-9][a-z0-9._-]{0,63}$`, unique |
| `sources[i].shards[]` | ordered list of `{name, path, sha256, bytes, records}`; names unique within the source |
| `eval` | `{path, sha256, samples, sample_tokens: 129}` |

**Indices come from manifest order only.** Source index `i` is the position of the
source in `sources`; shard index `h` is the position of the shard in that source's
`shards` array. Shard names, file names and directory listings carry no ordering
meaning; manifests deliberately list shards in non-lexicographic order and sources
in non-alphabetical order. 1 <= number of sources <= 255; shards per source < 2^24.

A manifest is invalid (diagnostic `INVALID_MANIFEST`) if a required field is missing
or differs from the fixed values above, a name is malformed or duplicated, a path
leaves the dataset root, a shard's size or SHA-256 differs from the file, or a
shard's record count differs from its header.

## wren-shard-v1 (`.wrs`)

All integers little-endian.

```
offset 0   4 bytes  magic "WRS1"
offset 4   u32      version = 1
offset 8   u64      record count N
then N records:
           u32      payload length L
           u32      CRC-32 (IEEE 802.3, reflected, as zlib.crc32 / Go crc32.ChecksumIEEE) of the payload
           L bytes  payload: raw document bytes, intended but NOT guaranteed to be UTF-8
```

The file ends exactly after the last record. A record index `d` is the 0-based
position of the record in its shard. Payloads may be empty, may start with a BOM,
may contain CR LF, lone CR, NUL, or ill-formed UTF-8; tokenizer.md defines how
every byte sequence is handled. A CRC mismatch or truncated file is a data fault:
the shard must not be served (report it; never skip records silently).

## eval/eval.bin

`samples x 129` unsigned 16-bit little-endian token ids produced by the reference
tokenizer from held-out ASCII text. Only the immutable `train.py` reads it
(rank 0 draws 4 samples every 50 steps with its stateful evaluation RNG).
