<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Release manifests

## Names

* model: `^[a-z0-9][a-z0-9-]{0,62}$`
* version: `^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`
* file name: `^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$`, never `MANIFEST.json`
* digest and root: exactly 64 lowercase hexadecimal characters

Files of a release are ordered by the bytewise order of their UTF-8 names.

## Legacy manifest (v1, unchanged)

`GET .../manifest` without `format` returns the v1 manifest, canonical JSON as
defined below:

```
{"files":[{"bytes":3000,"name":"layers-00.bin","sha256":"<hex>"}],"model":"sim-70b","total_bytes":3000,"version":"v1"}
```

`sha256` is the digest of the whole file. A v1 manifest has no chunk information
and no root; it cannot identify content across a re-seal.

## Manifest v2

```
{"chunk_bytes":4194304,"files":[{"bytes":B,"chunks":["<hex>",...],"name":"N","sha256":"<hex>"}],"format":"bramble-manifest-v2","merkle_root":"<hex>","model":"M","total_bytes":T,"version":"V"}
```

* `chunk_bytes` is 4194304 for every v2 manifest.
* File `f` of `bytes` B has `ceil(B / 4194304)` chunks. Chunk j covers bytes
  `[j*4194304, min(B, (j+1)*4194304))`. A zero-length file has no chunks. Each
  `chunks` entry is the SHA-256 of that chunk's bytes. `sha256` is the digest of
  the whole file. `total_bytes` is the sum of `bytes`.
* A release has at least one chunk.

### Canonical encoding

UTF-8 JSON without insignificant white space; object keys sorted by their UTF-8
bytes at every level; integers in shortest decimal form; strings escape only `"`,
`\` and control characters (as `\uXXXX`, lowercase hex, except `\n`, `\r`, `\t`,
`\b`, `\f`). No trailing newline. The origin stores and serves exactly these bytes
and the daemon writes exactly these bytes as `MANIFEST.json`.

### Merkle root (RFC 6962 style)

Leaves are the chunks of all files, in file order and then chunk order. For a
chunk of file name `N` (UTF-8), byte offset `o` within the file, length `l` and
raw 32-byte digest `d`:

```
leaf_data = "bramble-leaf-v2" 0x00 N 0x00 u64be(o) u64be(l) d
leaf_hash = SHA-256(0x00 || leaf_data)
```

For a list `D` of n >= 1 leaf hashes: `MTH([h]) = h`; for n > 1, with k the largest
power of two strictly less than n,
`MTH(D) = SHA-256(0x01 || MTH(D[0:k]) || MTH(D[k:n]))`.
`merkle_root` is the lowercase hex of `MTH` over all leaf hashes.

A manifest is **valid for root R** when it is canonical, every field obeys this
card, and the root recomputed from its `files` equals both `merkle_root` and R.
Two names that seal identical bytes share a root. The root covers content
(names, offsets, lengths and digests), not the model or version label. The
first seal supplies the canonical v2 manifest of a root. Later seals of the
same files under another label reuse those exact manifest bytes.

Worked example (one file `a.bin`, 5 bytes `hello`):
chunk digest `2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824`;
`leaf_data` = `62 72 61 6d 62 6c 65 2d 6c 65 61 66 2d 76 32 00 61 2e 62 69 6e 00`
`00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 05` followed by the 32 digest bytes;
the root is the SHA-256 of `00 || leaf_data`,
`fdecee248088dfb3d14987cb7571950e1cdb605c396a65c4d140f10fb5875421`.
