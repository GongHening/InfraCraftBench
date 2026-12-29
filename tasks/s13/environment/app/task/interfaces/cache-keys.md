<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Prefix-cache keys and affinity, hyk/2

The legacy key `hyk/1` (FNV-1a 64 over the token ids of a block chain, nothing else) is deprecated:
it lets any two sequences with equal token prefixes share KV, whatever their release, adapter,
template or tenant. SimAccel slot content depends on the model release and the adapter release
(`simaccel.md` Sections 1.2 and 3.7), so such sharing returns wrong tokens; sharing across tenants
leaks cache timing. `hyk/2` replaces it in the engines and in the router.

## 1. Cache domain

```
domain = (release, adapter, template, tokenizer, scope)
adapter = adapter release id, or "-" without an adapter
scope   = the tenant's cache_group if the inventory sets one, else the tenant id
```

## 2. Chain

```
D    = SHA-256("hyk/2" 0x00 release 0x00 adapter 0x00 template 0x00 tokenizer 0x00 scope)
h[0] = SHA-256(D      || LE32(t[0])  || ... || LE32(t[15]))
h[i] = SHA-256(h[i-1] || LE32(t[16i]) || ... || LE32(t[16i+15]))
```

`t` are the prompt token ids of the request's rendering for its serving tuple. Only full 16-token
blocks have a hash; a prompt of `m` tokens has `floor(m/16)` hashes. Hex is lower case. Because
`D` starts every chain, two requests share a block hash only if their domains are equal and their
token prefixes are equal up to the end of that block.

## 3. Engine rules

- An engine maps a block hash to a physical block only for blocks it wrote for a client request of
  that domain on the same device (no warm-up prefill, no copying from other devices).
- A cached block is valid only for the device epoch and the load incarnation of the release in
  which it was written. A Reset, a device fault, a node wipe, an `UnloadModel`/`LoadModel` of the
  release (or of any release, which empties the pool) invalidates the entries. Block ids are reused
  by the device; a stale entry maps memory that belongs to somebody else.
- Reuse starts at a block boundary: a request that reuses `k` blocks starts its prefill at
  position `16k` (and must still prefill at least its last prompt token, so `k <= floor((m-1)/16)`).
- Capacity: cached blocks plus blocks of running sequences never exceed the current
  `kv_blocks_total` (it changes with every load and unload, `simaccel.md` Section 2.1). Cached
  blocks that no running sequence maps are evicted (LRU or better) before an admission is refused.

## 4. Router affinity

The router computes the same chain for the request's serving tuple and scope and prefers the
replica whose cache holds the longest prefix of it among the replicas that can serve the tuple.
It learns cache contents from the engines' digest feed (Section 5) or from its own placement
history; either way the hashes it compares are `hyk/2` hashes of the same rendering the engine
prefills. When no replica holds a prefix, placement is stable under membership changes
(rendezvous hashing of `h[0]` over eligible replicas, not modulo hashing).

## 5. Digest feed (internal, hyd/2)

`GET /internal/v1/cache/digest?cursor=<n>` on an engine returns

```json
{"protocol":"hyd/2","incarnation":"<random id of this engine process>","cursor":1234,
 "reset":false,"stored":["<hex>",...],"removed":["<hex>",...]}
```

`stored` and `removed` list the hashes whose state changed after `cursor`. `reset: true` means the
receiver must drop everything it knows about this engine (new incarnation, epoch change, reload,
or a cursor older than the engine's retained history) and treat `stored` as the full set. The
legacy feed `hyd/1` has no incarnation, no removals and restarts its cursor at 0. Internal
protocols may be changed; the graded effects are those of `task/spec.md` (hit ratios, provenance,
rollback recovery), so stale router knowledge costs hit ratio rather than correctness.
