<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deterministic chunking, version quarry-chunk-v1

Every document version is split into chunks by the algorithm below, applied to the exact UTF-8
bytes of the stored text with the effective configuration values `chunk.max_bytes` (M) and
`chunk.overlap_bytes` (O). The configuration schema restricts `256 <= M <= 4096` and
`0 <= O <= floor(M / 4)`. Offsets are byte offsets into the UTF-8 text; `end` is exclusive.
Nothing here depends on Unicode properties: the only Unicode rule is that a chunk never starts
or ends inside the encoding of one character.

## 1. Algorithm

```
chunks(b, M, O):                      # b: bytes, n = len(b) >= 1
    spans = []
    start = 0
    while start < n:
        hard = min(start + M, n)
        end  = n if hard == n else break_point(b, start, hard, M)
        spans.append((start, end))
        if end == n: stop
        next = max(end - O, start + 1)
        while next < end and is_continuation(b[next]): next += 1
        start = next
    return spans

break_point(b, start, hard, M):        # the chosen end lies in (low, hard]
    low = start + floor(M / 2)
    1. paragraph: the largest e with low < e <= hard and b[e-2] = 0x0A and b[e-1] = 0x0A
    2. sentence:  the largest e with low < e <= hard, b[e-2] in {'.', '!', '?'} and b[e-1] in {' ', 0x0A}
    3. space:     the largest e with low < e <= hard and b[e-1] in {' ', 0x0A, 0x09, 0x0D}
    4. fallback:  e = hard; while e > start + 1 and is_continuation(b[e]): e -= 1
    return the first rule that yields a value

is_continuation(x) = (x & 0xC0) == 0x80
```

Rules are tried in order; a later rule is used only when every earlier rule finds no position.
Only ASCII bytes are separators: CR LF CR LF is not a paragraph separator, U+00A0 and U+3002 are
not white space or sentence ends.

## 2. Chunk identity

Chunk `i` (0-based ordinal in span order) of version `v` of document `d` has chunk ID
`d~v~i`, e.g. `d-07-000123~114580000000065536~3`. Its text is `b[start:end]`, decoded as UTF-8
(always valid, because the spans never cut a character of valid UTF-8 text). Chunks overlap by up
to O bytes. Chunk IDs are unique within a tenant's collection; the ranking key orders equal
scores by collection, then chunk ID, as byte strings.

## 3. Examples (M = 768, O = 96)

- A 3-byte text `Hi.` is one chunk (0, 3).
- `y` x 766, then U+1F600 (4 bytes), then `z` x 900 and more words: the first hard limit 768 falls
  inside the emoji and no separator lies in (384, 768], so the first chunk is (0, 766); the next
  starts at 766 - 96 = 670.
- A run of the CJK sentence `日本語の文書。` repeated: no ASCII separator exists; every chunk
  ends at the hard limit moved back to the start of a 3-byte character.

`vectors/chunking-public.json` holds public test vectors (inputs as hex, M, O and expected spans)
computed with the evaluator's reference implementation. The evaluator uses different documents.

## 4. Where chunking is observable

`GET .../documents/{doc_id}` lists the chunks; every retrieval result, chunk read and citation
carries `start`, `end` and the chunk text; prompts contain chunk texts (`prompt.md`); embeddings
are computed per chunk text (`embedding.md`); billing counts chunks (`metering.md`). Every
service that produces or consumes these values must agree on the same spans, under the
configuration supplied in the inventory rather than built-in defaults.
