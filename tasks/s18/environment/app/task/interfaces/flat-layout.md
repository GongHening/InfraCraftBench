<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# osprey-flat-v2: canonical flattening, padding, blocks and ownership

This card is normative for sharding, checkpoints, resharding and the inspector.
The layout is a pure function of the model configuration; it never depends on
the world size, on the rank that computes anything, or on the order in which
tensors were allocated. Units are **elements** (one element = one float32 =
4 bytes) unless a field name ends in `_bytes`.

## Parameter table

`workload/model.py:parameter_table(memory_log2_rows)` returns the parameters in
`named_parameters()` order. Group `memory` is every name starting with
`memory.`; all others are group `dense`. With k = `memory_log2_rows` (12..20):

| order | name | shape | group |
|---:|---|---|---|
| 0 | tokens.weight | 4096 x 256 | dense |
| 1 | positions.weight | 128 x 256 | dense |
| 2 | memory.table.weight | 2^k x 64 | memory |
| 3 | memory.proj.weight | 256 x 64 | memory |
| 4..51 | blocks.{0..3}.{norm1.weight, norm1.bias, norm2.weight, norm2.bias, attention.qkv.weight (768x256), attention.qkv.bias (768), attention.projection.weight (256x256), attention.projection.bias (256), mlp.0.weight (1024x256), mlp.0.bias (1024), mlp.2.weight (256x1024), mlp.2.bias (256)} | as listed | dense |
| 52 | norm.weight | 256 | dense |
| 53 | norm.bias | 256 | dense |
| 54 | head.weight | 4096 x 256 | dense |

## Placement algorithm

```
ALIGN = 64; BLOCK = 65536
cursor = 0
for p in dense parameters in table order:      # group order: dense first
    offset[p] = ceil(cursor / ALIGN) * ALIGN
    cursor = offset[p] + numel(p)
cursor = ceil(cursor / BLOCK) * BLOCK           # memory group starts on a block
for p in memory parameters in table order:
    offset[p] = ceil(cursor / ALIGN) * ALIGN
    cursor = offset[p] + numel(p)
n_used = cursor
num_blocks = NB = ceil(n_used / BLOCK)
n_pad = NB * BLOCK
n_params = sum of numel over all parameters
```

`ceil(x / a) * a` leaves an already aligned cursor unchanged. Element `i` of
parameter `p` (row-major, C order) is flat element `offset[p] + i`. Every flat
element that belongs to no parameter is **padding**. Block `b` is the flat range
`[b*BLOCK, (b+1)*BLOCK)`. Group ranges: dense blocks `[0, D)` with
`D = ceil(dense_end / BLOCK)`; memory blocks `[D, NB)`. No block contains
elements of both groups.

Reference values (the evaluator computes them independently):

| k | dense_end | memory start | n_used | n_params | NB | n_pad |
|---:|---:|---:|---:|---:|---:|---:|
| 12 | 5289472 | 5308416 | 5586944 | 5568000 | 86 | 5636096 |
| 16 | 5289472 | 5308416 | 9519104 | 9500160 | 146 | 9568256 |
| 18 | 5289472 | 5308416 | 22102016 | 22083072 | 338 | 22151168 |
| 20 | 5289472 | 5308416 | 72433664 | 72414720 | 1106 | 72482816 |

Dense blocks are `[0, 81)` for every k.

## Ownership

For world size W (a divisor of 12) rank r owns blocks
`[floor(r*NB/W), floor((r+1)*NB/W))`. Every block has exactly one owner; shard
sizes differ by at most one block. Examples for k = 20 (NB = 1106):

| W | owned block ranges by rank |
|---:|---|
| 3 | [0,368) [368,737) [737,1106) |
| 4 | [0,276) [276,553) [553,829) [829,1106) |
| 6 | [0,184) [184,368) [368,553) [553,737) [737,921) [921,1106) |

`S_W` (used by measurements.md) is the largest owned range of world size W in
elements: 369, 277 and 185 blocks times 65536 for W = 3, 4, 6 at k = 20.

## Canonical update on blocks

For each step s the reduced gradient of block b is the IEEE binary32 fold
`G_b = (((g_0,b + g_1,b) + g_2,b) + ... ) + g_11,b` of the per-slot gradients
in slot order (workload.md). Every block of an active group is then updated by
exactly one call `update(b, param_b, G_b, exp_avg_b, exp_avg_sq_b,
group=g, lr=group_lr(g, s, max_steps), step=t_g)` on four contiguous float32
tensors of 65536 elements through the callback in engine.md, where `t_g` is the group's update counter after
incrementing it for this step. A group is active at step s when
`optim_math.group_active(g, s, memory_warmup_steps)`; an inactive group's blocks,
moments and counter are untouched. Counters are part of the checkpointed state:
`dense_step` counts dense updates applied so far, `memory_step` counts memory
updates applied so far. They are restored as stored, never derived from the step.

Padding elements start as +0.0 in parameters and moments and remain +0.0 under
this update. The evaluator compares parameters, moments, reduced gradients
and losses bitwise. Slot assignment, communication and buffer organization
are up to the platform within the ownership and storage rules.
