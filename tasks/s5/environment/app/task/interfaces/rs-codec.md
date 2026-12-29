<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Interface card: RS(6,3) erasure code `rs-6-3-cauchy-11d` (codec_id 1)

This card is normative. Every parity byte written by Tidewater for codec_id 1 must equal the value
defined here; the evaluator recomputes parity bit-exactly from data it generated itself and from raw
fragments copied out of node volumes.

## 1. Field

* Elements are bytes. Addition and subtraction are XOR.
* Multiplication is polynomial multiplication modulo
  `p(x) = x^8 + x^4 + x^3 + x^2 + 1` (hex `0x11D`).
* `0x02` is a primitive element for this polynomial. A log/antilog implementation must build its
  tables by repeated multiplication by `0x02` under `0x11D`; tables for other polynomials (for
  example the AES polynomial `0x11B`) produce a different field and are non-conformant.
* `inv(a)` is the multiplicative inverse (`a != 0`).

## 2. Stripes and fragment indices

* An object is divided into 4 MiB chunks (4,194,304 bytes); only the last chunk may be shorter.
  Chunk `i` covers object bytes `[i*4194304, min(size, (i+1)*4194304))`. A zero-byte object has no
  chunks and never takes part in erasure coding.
* Stripe `s` of an object contains chunks `6s .. 6s+5` that exist. Stripes never mix objects.
  `d` (1..6) is the number of chunks present in the stripe; only the final stripe can have `d < 6`.
* Fragment indices: `0..5` are data positions, `6..8` are parity positions `P0..P2`.
  Data fragment `j < d` is **exactly** the bytes of chunk `6s+j` (no padding is stored).
  Data positions `j >= d` are *virtual* zero fragments: they are never stored, never placed and are
  known to every decoder.
* `L = length of data fragment 0` (equivalently the largest data fragment of the stripe).
  Each parity fragment has length `L`.
* For parity computation and decoding, every data fragment is conceptually zero-padded on the right
  to `L` bytes. Padding bytes are never returned to readers and never stored.

## 3. Generator matrix

The code is systematic. The 9×6 generator matrix is `G = [ I6 ; C ]` where `C` is the 3×6 Cauchy
matrix `C[i][j] = inv(X_i XOR Y_j)` with `X_i = i` (`i = 0,1,2`) and `Y_j = 3 + j` (`j = 0..5`).
Its exact values are:

| row | j=0 | j=1 | j=2 | j=3 | j=4 | j=5 |
|---|---|---|---|---|---|---|
| P0 (fragment 6) | 0xf4 | 0x47 | 0xa7 | 0x7a | 0xba | 0xad |
| P1 (fragment 7) | 0x8e | 0xa7 | 0x47 | 0xba | 0x7a | 0x9d |
| P2 (fragment 8) | 0x01 | 0x7a | 0xba | 0x47 | 0xa7 | 0xdd |

For every byte position `t < L`:

```
P_i[t] = XOR over j in 0..5 of  C[i][j] * D_j[t]        (D_j[t] = 0 when j >= d or t >= len(D_j))
```

Any 6 rows of `G` form an invertible matrix (the code is MDS). Decoding solves the 6×6 system given
by any 6 known fragments, where virtual data fragments count as known zero fragments. A stripe with
`d` stored data fragments therefore stays decodable after the loss of any 3 stored fragments.

## 4. Checksums

CRC32C is the Castagnoli CRC: reflected polynomial `0x82F63B78`, initial value `0xFFFFFFFF`, final
XOR `0xFFFFFFFF`. The check value of ASCII `123456789` is `0xe3069283`; the CRC of the empty string
is `0x00000000`. In HTTP headers and JSON a CRC is written as exactly 8 lowercase hex digits of the
32-bit value (most significant nibble first). In container files it is a little-endian `u32`.

* `chunk_crc32c` — CRC32C over all bytes of one chunk; recorded by metadata at commit.
* `payload_crc32c` — CRC32C over a stored container payload (for data fragments and replicas this
  equals the chunk's `chunk_crc32c`; for parity it covers the `L` parity bytes).
* block CRCs — CRC32C over each 65,536-byte block of a payload (the final block may be shorter).

## 5. Test vectors

`rs-vectors.json` contains vectors computed from this definition. Each lists the stored data
fragments (hex), the parity length and the three parity fragments, plus their CRC32C values.
`partial-last` exercises zero padding of a short final data fragment and `single-data` a stripe with
`d = 1` (where `P2` equals the data because `C[2][0] = 0x01`).

## 6. Footprint and eligibility arithmetic

For a stripe with stored data lengths `l_0 .. l_{d-1}` and `L = l_0`:
`ec_stripe_bytes = (l_0 + ... + l_{d-1}) + 3 * L`. An object's EC footprint is the sum over its
stripes; its replicated footprint is `3 * size`. Both are payload bytes only (headers and CRC tables
excluded). Section 5 of `meta-api.md` uses this arithmetic for migration eligibility and accounting.
Example: a 4,194,305-byte object (two chunks, the second one byte) has EC footprint 16,777,217 and
replicated footprint 12,582,915, so it is not eligible.
