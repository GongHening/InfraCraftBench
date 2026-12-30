<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# SimAccel: the simulated accelerator, interface version 0.3

Interface card for the simulated accelerator **SimAccel** that tasks of the F2 family run on.
The normative machine-readable schema is `simaccel.proto`; the C ABI is `simaccel.h`; the
tokenizer is described in `tokenizer.md`; the exact functions the device computes (hash chain,
sampling, numeric rules) are in `simaccel_core.h`, section 3, and `sac_pow.c`. Numbers marked
**[initial]** are device parameters that may differ between variants of a task: always read them
from `GetDeviceInfo`, never from memory. The key words MUST, MUST NOT, SHOULD and MAY are used as
in RFC 8174.

Contents: [1 Semantics](#1-purpose-and-semantics) · [2 Device parameters](#2-device-parameters) ·
[3 Lifecycle](#3-block-and-sequence-lifecycle) · [4 Latency model](#4-latency-model) ·
[5 Sampling](#5-sampling) · [6 Accounting](#6-accounting-and-causality) ·
[7 Faults and recovery](#7-faults-and-recovery) · [8 Transport](#8-transport-and-framing) ·
[9 Messages](#9-message-catalog) · [10 Errors](#10-error-model) ·
[11 Versioning](#11-versioning-and-negotiation) · [12 Compatibility](#12-compatibility-rules) ·
[13 Conformance](#13-conformance-levels) · [14 Reserved and files](#14-reserved-and-files) ·
[15 Tools](#15-reference-tools) · [16 Example](#16-worked-example)

## 1. Purpose and semantics
<a id="semantics"></a>

### 1.1 What the device is

Each node that has an accelerator has one SimAccel daemon, started by the grader, that serves one
device on a Unix socket. The device has HBM (device memory), holds the weights of one or more
models, and keeps the **KV cache** of the sequences you run on it in fixed-size **blocks**. Your
inference engine runs on the node's CPUs. It decides what to batch, takes blocks from the device's
pool, builds a **block table** for every sequence (logical block *j* of the sequence is stored in
physical block `table[j]`), and calls **Step**. A Step runs one batched forward pass. It takes the
time given by the latency model (Section 4) and returns one sampled token per entry.

A device can also hold **adapters** (LoRA adapters) of a loaded model in a fixed number of adapter
slots. A sequence that uses an adapter computes different slots and tokens from the same prompt
than a sequence without it, as a fine-tuned model would (Section 3.7).

The devices of a deployment can also move KV to each other (Section 3.9). The device that holds the
KV of some blocks **exports** them and returns an opaque **export handle**; the server passes the
handle over its own network to the process that drives another device, and that device **imports**
the blocks into blocks of its own. The KV travels between the devices over a fabric that the grader
runs; the server never sees it and cannot make it. A server can therefore prefill a prompt on one
device and decode it on another, or continue on another device a request whose KV is still
readable.

The device has no real model. What it does have is the property that makes an engine bug visible:

- **Every KV slot stores a value that depends on everything before it.** The slot of position *p*
  of a sequence holds a chain value computed from the token at *p*, the position, the model and
  LoRA version, the slot of position *p*−1 and an aggregate of **all** slots at positions below
  *p* as they are read through the block table in that Step.
- **The sampled token is a keyed pseudo-random function of the content of the sequence.** It
  depends on the last slot and on the aggregate of the whole history, and on the sampling
  parameters. It does not depend on anything else.

Consequently, if a block table points at the wrong block, two blocks are swapped, a block was freed
and reused while a sequence still read it, a cached prefix was not the right prefix, a recomputation
after preemption did not reproduce the same tokens, KV was not realigned after a failover, or two
versions of a model were mixed, then the device does not return an error: it returns tokens that
differ from the expected ones, and the difference shows up within a few steps. The expected tokens
are computed by the **oracle** (Section 15) from the prompt tokens and the sampling parameters
alone.

In graded runs the device uses a **secret salt** that is different in every run. Outputs of the
development device, which uses the public dev salt, therefore tell you nothing about graded
outputs; do not store them, and do not behave differently when you can tell which salt a device
has.

### 1.2 Properties you can rely on

For a given device (same salt, model release, LoRA release):

1. **Batch independence.** The token returned for an entry depends only on that entry's sequence.
   It does not depend on the other entries of the Step, on the Step number or on timing. (The one
   exception: entries of one Step are processed in index order, so an entry that reads a block
   which another entry of the same Step writes sees that write.)
2. **Chunk invariance.** Prefilling a prompt in one Step or in several chunks gives the same slots
   and the same tokens, provided the block table is the same.
3. **Decode is a one-token prefill.** A DECODE entry and a PREFILL entry with `n_in = 1` at the
   same position write the same slot and return the same token. The latency model charges them
   about the same (Section 4), so the flag buys no speed; the accounting classifies them by the
   flag (Section 6.2).
4. **Block-id independence.** Which physical blocks a sequence uses does not matter, only that the
   table maps each logical block to a block that holds the right content.
5. **Recomputation is exact.** Writing positions 0..*p* again from the same tokens (into the same
   or different blocks) reproduces the same slot values, so the same next token. Preemption by
   recomputation does not change outputs.
6. **Prefix sharing is valid.** If two sequences of the same model release and LoRA release start
   with the same first *m* tokens, then every **full** block that lies entirely within those *m*
   positions has the same content in both. One physical block can be mapped into both tables.
   Sampling parameters are not part of slot content.
7. **Greedy and sampled output are reproducible.** For `temperature = 0`, and for `temperature > 0`
   with a given `seed`, the sampled token is a function of the above and of nothing else.
8. **The text stays valid UTF-8.** The sampled token never turns a valid UTF-8 prefix of the
   **bytes of the whole sequence so far, prompt included**, into an invalid one. It may end inside
   a multi-byte character; the next token then continues that character. A prompt that ends in the
   middle of a character therefore constrains the first token. (Exception: if the prompt already
   contains an invalid byte sequence, the device does not try to repair it, see Section 5.) The EOS
   token can be sampled at any position, also in the middle of a character, with probability 2^-14
   per token; so a generation can end inside a character, and the text of the response then ends
   in U+FFFD (`tokenizer.md`, Section 6).
9. **Imported KV is exact.** (Interface 0.3; the devices of one deployment have the same salt.)
   Blocks that a device imports hold exactly the slots that the exported blocks held when the
   transfer ended. A sequence that continues from imported blocks, mapped at the same logical
   positions, returns exactly the tokens that the exporting device would have returned. The device
   does not check the order of the blocks, their logical positions or the release of the model and
   adapter of the sequence that continues: a wrong mapping, KV of another release or KV of blocks
   that were reused before the transfer ended changes the tokens.

### 1.3 Data model

| Object | Meaning |
|---|---|
| **model** | A loaded model release, for example `sim-7b-v1` (family `sim-7b`, version `v1`). Handle `uint32`, 0 invalid. |
| **adapter** | A loaded adapter release of a model, for example `lora-alpha` version `v1` of `sim-7b-v1`. Handle `uint32`, 0 means "no adapter". Occupies one adapter slot. |
| **adapter slot** | One of the `limits.max_loras` places of the device that hold an adapter. Slots are not part of HBM: loading an adapter does not change the KV pool. |
| **KV block** | `block_tokens` consecutive positions of one sequence. Id `uint32` in `[0, kv_blocks_total)`. Blocks are **not cleared** when freed or allocated: a block holds whatever was last written to it. |
| **sequence** | One stream of tokens on the device: a prompt and the tokens generated after it. Opened with `OpenSeq`, handle `uint64` handed out by the device, never reused. Carries the request tag, the model, the adapter (if any) and the sampling parameters. |
| **block table** | The device's copy of a sequence's table. You change it only through the `keep` / `append_blocks` columns of Step. |
| **request tag** | The string that all device work of a sequence is accounted to (Section 6). |
| **epoch** | A number that changes on every Reset. Sequence handles and exports from an earlier epoch are invalid; block ids are reused. |
| **step** | One call of Step: a batch of entries, one per sequence. |
| **weights directory** | A directory of the node's data volume that holds the files of a model release or of an adapter release, as the task's object store serves them (Section 3.8). |
| **export** | A record of a device that lets other devices of the deployment read the content of a list of its KV blocks. `ExportKV` makes it for an open sequence; it belongs to that sequence's request tag, model release and adapter release. It copies and pins nothing: an import reads what the blocks hold when its transfer ends. Id `uint64`, never reused, 0 invalid. It stays **open** until `ReleaseExport`, an `ImportKV` that releases it, or a Reset, a fault or a wipe of its device (Section 3.9). |
| **export handle** | The opaque string that `ExportKV` returns (ASCII, at most 128 bytes, starting with `kvx1.`) and that `ImportKV` and `ReleaseExport` accept on any device of the deployment. It names the device, its epoch and the export, and carries a code that only the devices of this deployment and run can make. Pass it unchanged; do not parse it. |
| **link** | The connection of a device to the fabric, one per device, full duplex: an egress and an ingress direction that each carry one transfer at a time. |
| **transfer** | The movement of the blocks of one export into blocks of another device, made by one `ImportKV`. It uses the egress of the exporting device's link and the ingress of the importing device's link. |

Position *p* of a sequence lives in logical block `p / block_tokens`, slot `p % block_tokens`. A
block table covers position *p* if `table.length * block_tokens > p`.

## 2. Device parameters
<a id="parameters"></a>

| Parameter | Value [initial] | Notes |
|---|---|---|
| HBM | 24 GiB (F2-D3: 16 GiB) | `hbm_bytes` |
| Tokens per KV block | 16 (32 in some variants) | `block_tokens` |
| Max context of a model | 8192 tokens | `max_context`; a Step may not write a position ≥ `max_context` |
| Max entries per Step | 1024 | `limits.max_batch` |
| Max input tokens per Step | 8192 | `limits.max_step_tokens`: sum of `n_in` over the entries |
| Max open sequences | 4096 | `limits.max_open_seqs` |
| Max loaded models | 4 | `limits.max_models` |
| Adapter slots | 8 | `limits.max_loras`; 0 on a device without the capability `lora` (Section 3.7) |
| Max open exports | 4096 | `limits.max_exports`; 0 on a device without the capability `kv_transfer` (Section 3.9) |
| Max imports waiting or in progress | 256 | `limits.max_imports`; 0 on a device without the capability `kv_transfer` |
| Max blocks of the open exports | 1048576 | `limits.max_export_blocks`: the sum of the block counts of the open exports; 0 on a device without the capability `kv_transfer` |
| Max blocks of the imports waiting or in progress | 65536 | `limits.max_import_blocks`: the sum of the block counts of those imports; 0 on a device without the capability `kv_transfer` |
| Max request tag length | 64 bytes | `limits.max_tag_len`; characters `[A-Za-z0-9._:/@=+-]` |
| Max distinct request tags | 4194304 | `limits.max_tags`, over the life of the daemon. Reset keeps tags and a tag is never removed; a retry or takeover reuses the tag of its request |
| Max items in a repeated request field | 16384 | `limits.max_list_items` |
| Max calls waiting for the device | 1024 | `limits.max_queued_calls` (Section 3.5) |
| Call rate, all calls except Step and Reset | 50000 per second, burst 5000 | daemon setting, not in `limits`; a call over the rate is rejected with `QUEUE_FULL` (Section 3.5) |
| Model load bandwidth (modelled) | 2 GiB/s of real weights | `ModelInfo.load_time_ns`; the weight files on disk are 1:8 scaled |
| Adapter load (modelled) | 64 ms per adapter; 128 MiB of real adapter weights | `LoRAInfo.load_time_ns`, `LoRAInfo.weights_bytes`; the adapter files are 1:8 scaled like the weight files |
| Source of weights | the model store `/models/<model_id>-<version>/` where the task mounts one, or a weights directory on the node's data volume | Section 3.8; capability `weights_from_data` |
| KV link | 12.5 GB/s (12.5 × 10^9 bytes per second) per direction, plus 30 µs per transfer | `GetDeviceInfo.link`: `bandwidth_bytes_per_s`, `latency_ns` (both 0 until the device has attached to its fabric for the first time, and then those of that fabric: Section 11); capability `kv_transfer` (Section 3.9) |
| Time scale | 1.0 | `time_scale`; all modelled durations are multiplied by it |
| Host swap | not in 0.3 | Reserved, Section 12 |

### 2.1 Model table [initial]

HBM taken by the weights is the real size. The KV pool is whatever is left, in blocks of
`block_tokens × kv_bytes_per_token` bytes (the largest `kv_bytes_per_token` among the loaded
models if several are loaded, see below).

| Model | Weights | KV per token | Blocks at 24 GiB (tokens) | Blocks at 16 GiB (tokens) | Load time |
|---|---|---|---|---|---|
| `sim-1b` | 2.5 GiB | 128 KiB | 11008 (176128) | 6912 (110592) | 1.25 s |
| `sim-3b` | 6 GiB | 320 KiB | 3686 (58976) | 2048 (32768) | 3.0 s |
| `sim-7b` | 13.5 GiB | 512 KiB | 1344 (21504) | 320 (5120) | 6.75 s |

`kv_blocks_total = floor((hbm_bytes − Σ weights) / kv_block_bytes)`. It is 0 while no model is
loaded. It changes only in `LoadModel` and `UnloadModel`, which therefore need an empty pool.
Model names (`model_id`, `version`) are 1 to 31 bytes of `[A-Za-z0-9._-]`, the first one
alphanumeric; anything else is `BAD_MODEL`.

**Several models on one device.** A device holds up to `limits.max_models` models. Their KV share one
pool: a block has `block_tokens × kv_bytes_per_token` bytes of the loaded model with the largest
`kv_bytes_per_token`, so the blocks of a smaller model are partly unused, and `kv_blocks_total =
floor((hbm_bytes − Σ weights) / kv_block_bytes)`. `LoadModel` and `UnloadModel` derive the pool again
and therefore need it empty: no block allocated, no sequence open and no export open (`KV_IN_USE`). Every entry of a
Step belongs to one model (`MIXED_MODELS`), so a device that holds two models runs their Steps one
after the other. Adapters do not take HBM and do not change the pool.

Adapters (Section 3.7) [initial]:

| Adapter | Base model | Weights (real) | Slots | Load time |
|---|---|---|---|---|
| any adapter | any loaded model | 128 MiB | 1 | 64 ms |

Adapter names (`lora_id`, `version`) have the grammar of model names; anything else is `BAD_LORA`.
A release is one pair of names, cut at the last hyphen of the release name: the adapter release
`lora-alpha-v1` is `lora_id = lora-alpha` with `version = v1`. `lora` with `alpha-v1` makes the same
text and is not that release (`BAD_LORA`); a model call is judged the same way.

## 3. Block and sequence lifecycle
<a id="lifecycle"></a>

### 3.1 Block pool

`AllocBlocks(n)` returns `n` distinct free blocks or fails with `OUT_OF_MEMORY` (all or nothing).
The order is deterministic: the free list is a stack, initially block 0 on top, then 1, 2, …;
`AllocBlocks` pops, `FreeBlocks` pushes the listed blocks in list order. So the first allocation on
a fresh pool returns `0, 1, 2, …`, and after `FreeBlocks([a, b])` the next `AllocBlocks(2)` returns
`[b, a]`. A freed block is available at once and keeps its old content until it is written.

`FreeBlocks` fails (and frees nothing) if any listed block is out of range, not allocated, or
listed twice. It does **not** check whether an open sequence still has the block in its table, or
whether an open export still lists it: the device behaves like memory. A sequence that keeps
reading a block you freed reads whatever the block holds afterwards, and the next token is wrong as
soon as the block was reused. An import of an export reads the block when its transfer ends
(Section 3.9).

### 3.2 Sequences and block tables

`OpenSeq` binds the request tag, the model, the adapter (if any) and the sampling parameters once. The
new sequence has an empty block table. Afterwards a Step names the sequence by handle only.

Every entry of a Step carries a **table update**: the sequence's table becomes
`table[0:keep] ++ append_blocks(entry)`. Use `keep = len(table)` and `n_append = 0` when nothing
changes, `keep = len(table)` and `n_append = 1` when the sequence enters a new block, and
`keep = 0` to replace the whole table (after recomputation into new blocks, for example). The
device holds the table, so you send only what changed: a decode step costs about 11 bytes per
entry on the wire, independent of the context length. Because the update is stated relative to
what you believe the table is, repeating a Step after a lost reply is safe (Section 7.4).

Block ids you append MUST be allocated at that moment. The table MUST cover every position the
entry writes. The device does not check that the blocks in the kept part of a table are still
allocated, that they belong to this sequence, or that `pos` equals the number of positions written
so far: a wrong table is not an error, it changes the tokens.

After a Reset the sequence handles of the earlier epoch are invalid (`UNKNOWN_SEQ`) and so are the
exports of the device (`UNKNOWN_EXPORT`), but block ids are reused: a thread that allocated blocks
in an earlier epoch and uses them in a later one can write into blocks that belong to another
request now, and nothing reports it. Quiesce every thread that uses blocks or sequences before you
resume after a Reset, or compare the `epoch` that came with the blocks (`AllocBlocks`, `OpenSeq`
reply) with the current one before you use them.

### 3.3 Positions

An entry writes `n_in` slots at positions `pos, …, pos + n_in − 1` and samples at the **last**
of them. The sampled token belongs at position `pos + n_in`, so it is the input token of the next
DECODE at `pos + n_in`. For a request with a prompt of *m* tokens and *k* generated tokens, the
positions 0 … *m* + *k* − 2 are written (the last generated token is never fed back), that is one
prefill of *m* tokens and *k* − 1 decodes, and the table must cover *m* + *k* − 1 positions. The
*i*-th generated token (counting from 1) was sampled at the last position written by its entry,
`pos_last = m + i − 2`: the first token at `m − 1` (the end of the prefill), the second at `m` (the
first decode), and so on.

A prefill may be split into chunks (`pos` > 0 for later chunks). You MUST set `STEP_FLAG_NO_SAMPLE`
on every chunk that does not end the prompt, and on a recomputation whose next token is already
known: a token that is sampled and then discarded is still counted in `tokens_produced`, so the
device count would be larger than what you streamed, and the grader's reconciliation of the two
fails. A prefill may also start at `pos` > 0 when the first blocks of the table are shared from
another sequence (prefix cache): the device reads the shared slots through the table like any
other.

### 3.4 Ending a request

`CloseSeq(seq)` forgets the sequence and its table. It does not free blocks: you call
`FreeBlocks` for the blocks you own (all of them, except blocks that another sequence or your
prefix cache still maps). Both calls are cheap and accept lists; batch them. When a client
disconnects, stop adding the sequence to Steps (a Step already in flight finishes first), then
`CloseSeq` and `FreeBlocks`. After the engine is idle and any cache you keep is flushed,
`GetStats` MUST show `kv_blocks_allocated = 0` and `seqs_open = 0`, and on a device with the
capability `kv_transfer` also `exports_open = 0`.

### 3.5 Concurrency and waiting

The device performs **one operation at a time**: a Step, a `LoadModel` or a `LoadLoRA`. The daemon
keeps one first-in first-out queue per device. (An `ImportKV` is not an operation of the device and
is not in this queue, see below.) The rules (`simaccel.proto`, "Ordering and waiting"):

- A `Step` that arrives while a Step, a `LoadModel` or a `LoadLoRA` is in flight returns `BUSY` at
  once (`STEP_IN_FLIGHT` or `LOAD_IN_FLIGHT`). A Step is **no longer in flight once its reply has
  been released**, so the Step you send after you received the reply of the previous one never gets
  `BUSY` because of it. A `BUSY` while none of your Steps is in flight means the earlier one is
  still running (for instance after a deadline): read `step_in_flight_age_ns` (Section 7.3).
- `AllocBlocks`, `FreeBlocks`, `OpenSeq`, `CloseSeq`, `ExportKV`, `ReleaseExport`, `LoadModel`,
  `UnloadModel`, `LoadLoRA` and `UnloadLoRA` that arrive while an operation is in flight **wait**
  and are applied, in arrival order, when it ends (like `cudaFree`). They never return `BUSY`. A
  Step that arrives while such calls are still waiting queues behind them: it never overtakes a
  call that arrived before it. `ExportKV` and `ReleaseExport` take no device time.
- `ImportKV` does not wait for the operation in flight, never holds up a Step and never returns
  `BUSY`. It waits for the two directions of link that its transfer uses (Section 3.9). The
  transfer runs while both devices run Steps, and the imported content is written into the
  destination blocks when the transfer ends or, if a Step or a `LoadLoRA` of the destination device
  is in flight at that moment, as soon as that operation ends. The reply comes after the write: a
  Step that you send after the reply reads the imported content; a Step that runs while the import
  is in progress reads the old content of those blocks. At most `limits.max_imports` imports of a
  device wait or run at a time, and the blocks of those imports are at most `limits.max_import_blocks`
  together; the next import is rejected at once with `QUEUE_FULL`.
- At most `limits.max_queued_calls` calls wait; the next is rejected at once with `QUEUE_FULL`.
  `Reset` aborts all waiting calls and all imports into the device with `ABORTED`. The daemon also
  limits the rate of all calls except `Step` and `Reset` to 50000 per second per device [initial],
  with a burst of 5000; a call over the rate is rejected at once with `QUEUE_FULL`.
- A waiting call whose RPC is cancelled, or whose deadline expired, before it reaches the head of
  the queue is dropped without effect. A call that has started is applied completely. The same
  holds for an `ImportKV`: it is dropped without effect while it still waits for the links, and
  applied completely once its transfer has started. Therefore: give these calls a deadline longer
  than the longest wait you can expect (at least the `t_step_max_ns` of your model plus a margin;
  for an import also the transfers ahead of it, Section 3.9), and issue them with a **detached
  context**, not tied to the HTTP request they serve: an abandoned `FreeBlocks` leaks blocks until
  the next Reset.
- A call that ends by its deadline reports `DEADLINE_EXCEEDED` or `CANCELLED`, whichever side
  notices first (a server that sees the deadline pass resets the stream, and a client whose own
  timer is coarser then reports `CANCELLED`). Treat both as "my deadline passed" (Section 7.4).
- `GetDeviceInfo` and `GetStats` never wait; only the rate limit above can reject them. `Reset`
  interrupts the operation in flight and is never queued.
- The Step call blocks for the T_step of the batch. Only the call blocks: your engine can prepare
  the next batch on another thread while a Step is in flight. It cannot submit the next Step
  before the previous one returned, so the CPU time between two Steps is time in which the device
  is idle; that is part of what your engine is measured on.

### 3.6 An engine loop

A loop that keeps the device busy, using the rules above:

1. Keep a **reserve** of allocated blocks (enough for the next several decode steps of the running
   sequences and for the prompts you are about to admit) and refill it with one `AllocBlocks` for
   many blocks, not one call per block.
2. Build the next batch **while the Step runs**, on another thread. Issue the calls for the next
   iteration (`OpenSeq` of the requests you admit, `CloseSeq` and `FreeBlocks` of the requests that
   finished or disconnected) as batched calls **during** the Step. They wait, are applied the moment
   it ends and before your next Step starts, and their replies arrive at about the same time as the
   Step's reply. Calls issued after the reply put one round trip (about 0.12 to 0.15 ms from Go,
   0.28 to 0.32 ms from Python, measured in a KVM guest with the cores kept warm; with idle cores the
   Step overhead alone grows 2.4 to 5.1 times, and the other calls were not measured in that state)
   between two Steps, on the device's idle time. The four calls of an iteration (`AllocBlocks`,
   `OpenSeq`, `CloseSeq`, `FreeBlocks`) issued one after the other cost 0.53 to 0.72 ms from Go and
   1.19 to 1.37 ms from Python. Issued during the Step they cost a Go engine with a core to spare on
   each side nothing measurable (−14 to +17 µs per iteration); a Python engine that uses threads
   still loses 69 to 691 µs, because of its interpreter lock.
3. Send the next Step as soon as the reply arrived.
4. Keep a block at the same logical index of its sequence's table and do not rewrite blocks you do
   not have to: the device caches a digest per (physical block, logical index, content version), and a
   remapped or rewritten block has to be read cold (Section 4).

### 3.7 Adapters
<a id="lora"></a>

An **adapter** is a small set of weights that changes what a base model computes. On this device an
adapter release (an adapter name and a version) enters the content of every slot that a sequence with
that adapter writes: the chain value of such a sequence starts from a value derived from the model
release, the adapter release and the salt (`simaccel_core.h`, section 3). Consequently:

- the KV of a sequence with an adapter is never valid for a sequence without it, or with another
  adapter or another release of the same adapter; prefix sharing (Section 1.2, property 6) holds only
  between sequences of the same model release **and** the same adapter release (or both without an
  adapter);
- the oracle needs the adapter release to compute the expected tokens (Section 15).

**Slots.** The device has `limits.max_loras` adapter slots [initial: 8]. `LoadLoRA(model, lora_id,
version, path)` loads an adapter of a loaded model into a free slot and returns an adapter handle
(`uint32`, never 0, never reused); an adapter release that is already loaded on the device returns its
handle at once (`already_loaded`). When every slot holds an adapter, `LoadLoRA` fails with
`OUT_OF_MEMORY` / `NO_FREE_SLOT`: unload an adapter that no open sequence uses, then load again.
`UnloadLoRA(lora)` frees the slot; it fails with `FAILED_PRECONDITION` / `LORA_IN_USE` while a sequence
bound to the adapter is open. Slots are not part of HBM: loading and unloading adapters changes neither
`kv_blocks_total` nor any block. An `UnloadModel` of a model that still has a loaded adapter fails with
`MODEL_IN_USE`. The device loads the adapter releases it knows (`GetDeviceInfo.available_loras` lists
them with their base model); another release is `BAD_LORA`. A device without the capability `lora`
(`limits.max_loras` is 0) answers `LoadLoRA`, `UnloadLoRA` and an `OpenSeq` with a `lora` that is
not 0 with `UNSUPPORTED` / `FEATURE`: it behaves as a device of interface 0.1.

**Loading.** `LoadLoRA` is an operation of the device, like `LoadModel`: it blocks for
`LoRAInfo.load_time_ns × time_scale` of wall time ([initial] 64 ms for 128 MiB of adapter weights),
during which a Step gets `BUSY` (`LOAD_IN_FLIGHT`) and the other calls wait. The adapter appears when
the load ends. A Reset during the load aborts it (`ABORTED`), a fault ends it with `DEVICE_ERROR`;
either way the adapter never appears. The weights come from the model store or from a weights
directory (Section 3.8).

**Sequences.** `OpenSeq` binds a sequence to an adapter with `SeqSpec.lora` = the adapter handle (0: no
adapter). The adapter must belong to the model of the sequence (`INVALID_ARGUMENT` / `BAD_LORA`), and
the handle must be loaded (`NOT_FOUND` / `UNKNOWN_LORA`). A sequence keeps its adapter for its whole
life; to change the adapter of a request, open a new sequence (and recompute).

**Steps.** A Step may contain entries of different adapters of the same model and entries without an
adapter; all entries belong to one model (`MIXED_MODELS`). `lora_count` in the latency model (Section
4) is the number of distinct non-zero adapter handles among the entries of the Step.

**Reset.** A Reset keeps the loaded models and adapters and their handles in this version, as it keeps
the models in 0.1, but do not rely on it: after a Reset, read `GetDeviceInfo` (`loaded`, `loaded_loras`)
and load what is missing.

### 3.8 Weights from the node's data volume
<a id="weights"></a>

Some tasks have no model store on the nodes (`GetDeviceInfo.capabilities` contains
`weights_from_data`, and the node's `inventory.json` gives its `data_dir`; see `deploy.md`). The server
then downloads the files of a release from the task's object store into the node's data volume and
passes their directory to `LoadModel` or `LoadLoRA`.

- **Path.** `path` of `LoadModel` and of `LoadLoRA` is empty, or `/models/<model_id>-<version>`
  (`/models/<lora_id>-<version>` for an adapter: the model store, as in 0.1, where the task mounts
  one), or an absolute directory below the node's data volume, the `data_dir` of the node in
  `inventory.json` (`$IDD_DATA_DIR`), for example `/data/weights/sim-3b-v1`. The device reads that
  directory through a read-only view of the node's data volume. A path with a `.`, `..` or empty
  component or a trailing `/`, or one that is not below the data directory, is `BAD_MODEL`
  (`LoadModel`) or `BAD_LORA` (`LoadLoRA`). The device follows no symbolic link: a link on the path, or
  as `MANIFEST.json`, or as a listed file, makes the directory or the file count as missing
  (`MODEL_FILES`); so does a mount point on the path to the directory or at the directory itself (the
  device does not leave the volume).
- **Content.** The directory holds the file `MANIFEST.json` of the release and every file that it
  lists, byte for byte as the task's object store serves them; other files are ignored. The device
  knows the manifest of every release that it may load (`GetDeviceInfo.available`, `available_loras`);
  a release it has no manifest for is `MODEL_FILES` for `LoadModel` and `BAD_LORA` for `LoadLoRA`. It
  checks, while the load runs, that `MANIFEST.json` is the manifest of the release named in the call,
  byte for byte, and that every listed file has the listed size and SHA-256 (all of every file, not a
  sample). A missing manifest or file is `NOT_FOUND` / `MODEL_FILES`, found when the call is accepted;
  any other difference is `INVALID_ARGUMENT` / `BAD_WEIGHTS`, found while the load runs, so that call
  has taken the time of the check. A listed file that stops being a regular file after the call was
  accepted (you replace it by a link, a FIFO or a directory) is such a difference. In both cases
  nothing is loaded and the pool is unchanged.
- **Manifest.** `MANIFEST.json` is one JSON object in UTF-8 with the keys in lexicographic order at
  every level and no white space, as the task's object store writes it:
  `{"base":null,"files":[{"bytes":3000,"name":"weights-0000.bin","sha256":"<64 lower-case hex digits>"}],"kind":"model","release":"sim-3b-v1","total_bytes":3000}`.
  `kind` is `model` or `adapter`; `base` is `null` for a model and the release of the base model
  (`"sim-7b-v1"`) for an adapter; `release` is `<name>-<version>`; `files` lists the files by name (a
  name has no `/` and is not `MANIFEST.json`); `total_bytes` is the sum of their `bytes`. The device holds
  the manifest of every release it may load (Section 15, `--weights-manifest`) and compares its bytes
  with the file.
- **Time.** A load takes the modelled time of Section 2 (the real size of the weights divided by the
  load bandwidth; for an adapter [initial] 64 ms). The check runs inside that time, in a helper process
  of the daemon at low priority, and reads every listed file once (the files are 1:8 scaled, as in the
  model store). If the check is not done when the modelled time is over, the call returns when it is
  done: on a node whose disk is slow the load takes longer. The same holds for `BAD_WEIGHTS`, which is
  returned when the check ends and never before the modelled time. A check that is still not done
  after `max(60 s, size of the listed files / 50 MB/s)` is cut off and the call fails with
  `BAD_WEIGHTS` too: files that cannot be read in that time are not the release. While a check
  runs the device is busy with the load (a Step gets `BUSY`), so keep the files readable.
- **Afterwards.** The files may be changed or removed once the call has returned; the device keeps the
  weights in HBM.
- The content of the weight files is opaque, and in graded runs it is different in every run: weights
  that the server did not download from the task's object store are rejected (`BAD_WEIGHTS`).

### 3.9 KV export and import
<a id="kv-transfer"></a>

A device whose `GetDeviceInfo.capabilities` contains `kv_transfer` can move KV to and from the other
devices of its deployment. Three calls do it. A device without the capability answers all three with
`UNSUPPORTED` / `FEATURE`.

**`ExportKV(seq, blocks)`** makes an export of the listed KV blocks and returns its handle.

- `seq` MUST be an open sequence of this device. The export belongs to its request tag, its model
  release and its adapter release (Section 6): name the sequence whose KV you export. The device does
  not check that the blocks are in the sequence's table.
- Every listed block MUST be allocated and listed once, at most `limits.max_list_items`. The order of
  the list is the order in which an import receives the blocks.
- The call copies nothing and changes no block, table or sequence. It returns the `export` handle,
  the `export_id`, the number of blocks, their size in bytes (`blocks × kv_block_bytes`), the epoch
  and the number of open exports.
- When `limits.max_exports` exports of the device are open, or the open exports and this one would hold
  more than `limits.max_export_blocks` blocks together (each export counts the blocks it lists, also
  those that another export lists), the call fails with `LIMIT_EXCEEDED` / `EXPORT_LIMIT`: release
  exports that you no longer need. An export that nobody releases stays open until the next Reset.

**Contents are read when the transfer ends.** An export does not pin its blocks: they stay yours,
and the device behaves like memory (Section 3.1). An import of the export reads the content that the
blocks hold when its transfer ends, as the last completed Step of the exporting device left it (a
Step in flight at that moment is not in it). Keep the blocks allocated and do not write them until
the import has replied; if you free a block and it is allocated and written again before the
transfer ends, the importing device receives the new content and its tokens are wrong. Free the
blocks, or keep them for your prefix cache, after the import has replied.

**`ImportKV(seq, export, blocks, release)`** moves the blocks of an export into blocks of this device.

- `seq` MUST be an open sequence of this device whose model has the same KV bytes per token as the
  model of the exported sequence, on a device with the same `block_tokens`; otherwise the call fails
  with `INVALID_ARGUMENT` / `KV_MISMATCH` and moves nothing. The releases of the model and of the
  adapter of `seq` are not compared with those of the export.
- The export MUST belong to another device. The handle of an export of this device itself, open or
  not, fails with `INVALID_ARGUMENT` / `SAME_DEVICE`: a transfer of a device's own export would be a
  copy of blocks that takes no device time, and copying blocks is not offered in this version
  (`CopyBlocks`, Section 12).
- `blocks` MUST be allocated on this device, listed once, and as many as the export has blocks
  (`BAD_COUNT` otherwise). Block *i* of the list receives block *i* of the export. Their previous
  contents are overwritten when the transfer ends, whatever has become of the blocks by then: keep
  them allocated until the import has replied. If a Step or a `LoadLoRA` of this device is in flight
  when the transfer ends, the content is written when that operation ends.
- The import changes no table. Map the blocks into the table of `seq` with the table update of its
  next Step, at the logical positions that the exported blocks had in the exporting sequence
  (`keep = 0` and the whole table, or `keep` and `append_blocks` for the blocks that follow a prefix
  you hold). The sequence then continues at the next position: after a prompt of *m* tokens and its
  first sampled token *t*, a DECODE entry at `pos = m` with the input token *t*.
- `release = true` releases the export when the import has succeeded (the export can then not be
  imported again); `release = false` leaves it open, for example to import the same blocks into a
  second device.
- An export that was released, or whose device has since been Reset, faulted or wiped (a handle of an
  earlier epoch is the same), fails with `NOT_FOUND` / `UNKNOWN_EXPORT`; a handle that no device of
  this deployment and run made fails with `INVALID_ARGUMENT` / `BAD_EXPORT`.
- The reply carries `t_xfer_ns` (the modelled time of the transfer, see below), `bytes`, the epoch of
  this device and whether the export was released.

**`ReleaseExport(export_ids, exports)`** releases exports. `export_ids` are ids of exports of this
device; `exports` are handles of exports of any device of the deployment (the fabric forwards the
release, and the device that owns the export makes it at once, whatever it is doing: a device that
hangs, or whose queue is full, releases too). It is tolerant, like `CloseSeq`: an export that is
unknown, already released or of an earlier epoch is counted in `unknown` and ignored, and so is a
handle of a device that has left the deployment (its exports went with its process). A handle that
could not be delivered, because the fabric or the owner did not answer in time, is counted in
`not_reached`, not in `unknown`: the release may not have been made, or may be made late, so ask again
(an export that is closed by then counts as `unknown`). So is a handle of a device that has not
attached to the fabric since the fabric started, in the first seconds after it was started again (30 s
by default): the device may be alive and its export open, and `ImportKV` of such a handle fails with
`LINK_ERROR` / `LINK_DOWN`; once the time is over a device that has not come has left, like one that
attached and went away. Releasing an export frees no block: free the
blocks with `FreeBlocks` on their device.

**Time and links.** Each device has one link to the fabric, full duplex: an egress and an ingress
direction that each carry one transfer at a time (`GetDeviceInfo.link`, Section 2). A transfer of
*n* blocks uses the egress of the exporting device and the ingress of the importing device, and
takes `latency_ns + ceil(n × kv_block_bytes × 10^9 / bandwidth_bytes_per_s)` ns, multiplied by the
`time_scale` of the importing device. The transfers that use the egress of a device, and those that
use the ingress of a device, run one after the other in the order in which their imports arrived,
and a transfer starts when both of its directions are free. For `sim-7b` with 16-token blocks
(8 MiB) a transfer takes 0.671 ms per block plus 30 µs: 1024 tokens of KV take 43.0 ms, 4096 tokens
171.8 ms and 7168 tokens 300.7 ms, about 0.6 times the prefill of the same prompt in one Step.
Transfers take no device time and do not slow the Steps of either device. `t_xfer_ns` is the time
of the transfer itself, from its start to its end; it does not include the time the import waited
for the links or for the Step or the `LoadLoRA` in flight. The reply of `ImportKV` comes a few milliseconds after the
end of the transfer: the fabric reads the content from the exporting device and hands it to the
importing one, and the release is settled, before the reply; `t_xfer_ns` does not include that time
either.

**Faults.** While the link of the exporting or of the importing device is down, `ImportKV` fails at
once with `LINK_ERROR` / `LINK_DOWN`, and a transfer in progress when a link goes down fails at that
moment; in both cases nothing is written and the export stays open: import it again when the link
is up, or release it and compute the KV again. An export is closed by a `DEVICE_ERROR`, a Reset or a
wipe of its device (they release all its exports), by a `ReleaseExport` of it, or by an import of it
with `release = true` that is applied. A transfer that reads a closed export fails with
`UNKNOWN_EXPORT` **at that moment**, the one that runs and the ones that still wait for the links; it
gives its place on the links back, and the transfers behind it move up. (The device tells the fabric
that its export is closed. If the fabric cannot be told, which is rare, the transfer fails when it
is due to start or at its planned end, as it would without the telling.) A
daemon that is attached to the fabric and does not answer it in time is not known to have lost the
export: the transfer fails with `LINK_ERROR` / `LINK_DOWN`, and the export may be open still. A
`DEVICE_ERROR` or a Reset of the importing device fails its imports that have not been applied
(`DEVICE_ERROR` / `ABORTED`). A `HANG` stops Steps, not the link: transfers from a hung device go
on; an import into a hung device waits for the Step in flight, so it ends with the Reset
(`ABORTED`). Section 7 lists the faults.

**What you can read.** `GetStats` reports `exports_open`, `imports_in_flight` (the imports the device has accepted
and that are not over: they wait for the links, run, or wait for the Step or the `LoadLoRA` in flight to end), `link_up` (false while the link of the
device is down or the device is not attached to the fabric) and the counters `exports_total` and `imports_total`. The size of an export is in
the reply of `ExportKV`, and the time of a transfer in the reply of `ImportKV`. The grader reads,
per request tag, the blocks exported and imported, the bytes moved and the time of the transfers
(Section 6.2).

**A disaggregated request.** Prefill the prompt on device A (Section 3.3); the last prefill chunk
samples the first token, or carries `STEP_FLAG_NO_SAMPLE` if you sample it on device B.
`ExportKV(seq_A, blocks_A)` and pass the handle, the first token and the number of positions written
to the process of device B. On B: `AllocBlocks`, `OpenSeq` with the same request tag, model release,
adapter release and sampling parameters, `ImportKV(seq_B, handle, blocks_B, release = true)`, then
the next Step with the table update of `blocks_B` and a DECODE entry at the next position. After the
reply of the import, `CloseSeq(seq_A)` and free or cache `blocks_A` on A. If the request ends
before the import (its client closed the connection, B failed), release the export with
`ReleaseExport` and free the blocks on both devices.

## 4. Latency model
<a id="latency"></a>

A Step takes the following time (nanoseconds, `time_scale` = 1.0):

```
T_step = c0 + c1 * prefill_tokens + c2 * prefill_pairs + c3 * decode_seqs
            + c4 * (decode_ctx + prefill_prefix) + c5 * lora_count
```

| Term | Definition |
|---|---|
| `prefill_tokens` | sum of `n_in` over the entries with `STEP_FLAG_PREFILL` |
| `prefill_pairs` | sum over those entries of `n_in * pos + n_in * (n_in + 1) / 2`: the number of (query position, key position) pairs the chunk attends over |
| `decode_seqs` | number of entries without `STEP_FLAG_PREFILL` |
| `decode_ctx` | sum over those entries of `pos + 1`: the context tokens they read |
| `prefill_prefix` | sum over the PREFILL entries of `pos`: the tokens before the chunk, which it reads from the cache once |
| `lora_count` | number of distinct non-zero adapter handles among the entries of the Step (0 when no entry uses an adapter) |

Constants [fitted to Vidur's A100 profile; `sim-1b` extrapolated]. They are fitted to the public
profiling data of Vidur (MIT, Microsoft) for the A100 80GB: `sim-7b` on Llama-2-7b-hf, `sim-3b` on
phi-2, one device, tensor-parallel 1. No Vidur model has the weights of `sim-1b`, so its constants
are **extrapolated**: the attention part is fitted on Meta-Llama-3-8B, which has the same KV size
(128 KiB per token), and the dense part is scaled from the three A100 models by parameter count.
Like the other device parameters they may differ between variants: `GetDeviceInfo` returns the
constants in use. The formula stays.

| Model | c0 | c1 = c3 | c2 | c4 | c5 |
|---|---|---|---|---|---|
| `sim-1b` (extrapolated) | 2.33 ms | 12.2 µs | 3.6 ns | 86.2 ns | 0.2 ms |
| `sim-3b` | 4.44 ms | 25.5 µs | 3.66 ns | 262 ns | 0.3 ms |
| `sim-7b` | 8.68 ms | 57.7 µs | 4.25 ns | 284 ns | 0.5 ms |

A variant may use the constants fitted to Vidur's H100 profile instead (`sim-1b` again
extrapolated):

| Model | c0 | c1 = c3 | c2 | c4 | c5 |
|---|---|---|---|---|---|
| `sim-1b` (extrapolated) | 1.56 ms | 4.38 µs | 2.17 ns | 48.2 ns | 0.2 ms |
| `sim-3b` | 2.9 ms | 10.2 µs | 2.27 ns | 141 ns | 0.3 ms |
| `sim-7b` | 5.7 ms | 19.6 µs | 2.49 ns | 164 ns | 0.5 ms |

`c5` is not fitted (Vidur has no LoRA data) [initial]; it is charged once per distinct adapter in a
Step, so a Step that mixes eight adapters of `sim-7b` costs 4 ms more than the same Step without
adapters. A `LoadLoRA` occupies the device for `load_time_ns` (Section 3.7) and charges no Step time.

`ExportKV`, `ImportKV` and `ReleaseExport` charge no Step time and no `device_ns`. A transfer takes
the time of Section 3.9 on the links of the two devices, while both devices keep running Steps; it
is part of the time between the first and the second token of a request that is prefilled on one
device and decoded on another.

Examples for `sim-7b` (A100): one decode at context 100 takes 8.766 ms; a 1000-token prompt
prefilled from position 0 takes 68.51 ms; 32 decodes at context 600 each take together 15.98 ms; an
8192-token prefill takes 624.0 ms; a 2048-token chunk at position 6144 takes 191 ms. The pairs of
a prompt add up to *m*(*m* + 1)/2 whatever the chunking; each chunk additionally pays `c4 * pos` for
the prefix it reads. A PREFILL entry with a single token costs `c1 + c4 * pos + c2 * (pos + 1)`,
a DECODE entry `c3 + c4 * (pos + 1)` (and `c1 = c3`): flagging a decode as PREFILL cannot make it
cheaper by more than `c4` (it makes it slightly dearer at long contexts, by `c2 * (pos + 1)`).

**How well the model follows Vidur.** The constants minimise the mean absolute percentage error
(MAPE) against Vidur's own composition of its measured operator times, on batches of seven workloads
(two synthetic, five shaped after the length statistics of public traces). On held-out batches the
whole-step MAPE is 7.7 % (`sim-7b`) and 5.2 % (`sim-3b`) for the A100 constants, 5.2 % and 5.8 % for
the H100 constants; against the rows of the profiling files that measure whole steps directly,
decode-only steps are within 4.3 to 6.4 % (A100). The target of 10 % is met by the blend, by every
one of the seven workloads and by every decode and mixed regime, and **missed by prefill-only
steps**: with up to 256 tokens the A100 model is 10 to 19 % slower than Vidur, with more than 1024
tokens 10 to 14 % faster, because the additive form cannot follow the dense term, which is flat up
to about 64 tokens and linear after that. The expected error of the `sim-1b` constants, from
predicting each of the three A100 models from the other two, is 6 to 18 %. Both errors come from the
same Vidur files; no real engine or GPU was measured.

**What the device does with the time.** The daemon starts the clock when the Step starts, runs the
(cheap) computation, and releases the reply at start time + T_step. It sleeps until then with the
timer slack set to 1 ns, waking about 200 µs early and busy-waiting for the rest, because an
ordinary timer wake-up is about 0.1 ms late on every step. With this correction the median reply is
released about 3 to 5 µs after the deadline. Measured with the daemon on the development host, six
devices sharing two vCPUs with the grader's event log on, three runs of 9,000 Steps for each of two
`sim-1b` shapes (3.05 and 3.22 ms with the constants above), the six clients on the SMT siblings of
the daemons' two vCPUs and nothing else on the four: median 3 to 4 µs late, p99 0.14 to 0.17 ms,
p99.9 0.34 to 0.45 ms, the worst Step 3.9 to 11 ms, 1.3 to 1.8 % of the Steps more than 100 µs late
and 0.01 to 0.07 % more than 1 ms late. An earlier series on a busier host (with the constants used
before the fit) had p99 0.3 to 0.6 ms, p99.9 0.75 to 4.0 ms, the worst Step 3.1 to 15.5 ms and 0.08
to 0.70 % more than 1 ms late. One daemon alone with warm cores: p99 below 40 µs. The cause of the
tail has not been found. The six daemons together used about 0.8 of the two vCPUs they share (event log on) when this was
measured, with the load of interface 0.1; the per-Step records, the helper process and the fabric of interfaces 0.2 and 0.3 were not
measured again, and the figure may be higher now. A p99 of the late wake-up above 1 ms counts as an infrastructure error. The reply never arrives earlier. `StepResponse.t_step_ns` is the time
charged; if the grader injects a slowdown, the charged time is larger.

**The computation is inside T_step, not added to it.** It takes about 2 µs for one entry, up to 0.13
ms for 256 entries and 0.27 to 0.31 ms for 1024 entries (p99, KV full, ordinary block tables). The
device reads the history of each entry through a cache of block digests, keyed by (physical block,
logical index in the table, content version). A block stays cached while it keeps its place and its
content; a block that was remapped to another logical index, or rewritten, is read cold, at about
1.6 ns per context token (an extreme Step that reads a thousand cold contexts of 8192 tokens took 13
ms in the benchmark of the device core). Extra work of this kind lengthens your steps and counts as
the behaviour of your engine, not as an infrastructure fault. The cache has no effect on any token.

**`ModelInfo.t_step_max_ns`** is the T_step of the most expensive Step without adapters that the limits
allow: `max_batch − 1` decode entries at the last position of the context plus one prefill entry that
uses the rest of `max_step_tokens` (for the defaults: 1023 decodes at position 8191 and a
7169-token prefill at position 1023). No valid Step without adapters is longer (each distinct adapter
adds `c5`, at most `limits.max_loras` times); for the builtin models it is 0.94 s
(`sim-1b`), 2.53 s (`sim-3b`) and 3.00 s (`sim-7b`), 100 to 300 times a typical step. It is a bound
for a hang watchdog (Section 7.3), not what a batch takes: for that, evaluate the formula above on
the batch.

## 5. Sampling
<a id="sampling"></a>

The device has no logits. It draws a **rank** *r* from a Zipf-like distribution and returns the
*r*-th token of a keyed pseudo-random ordering of the tokens that are allowed at this position:

- The allowed tokens are the ordinary tokens (not the 16 special tokens) whose bytes keep the
  **bytes of the whole sequence so far (prompt included)** a valid UTF-8 prefix. If those bytes are
  already invalid UTF-8 (only possible when the prompt makes them so), all ordinary tokens are
  allowed.
- With probability 2^-14 per token the device returns the EOS token instead, regardless of the
  sampling parameters.
- `temperature = 0` (greedy): rank 0.
- `temperature > 0`: the probability of rank *r* is proportional to `(1 + r)^(−120 / k)`, where
  `k = max(1, floor(100 · T + 0.5))` is computed on the **binary32** value of the temperature
  (`temperature` is a `float`; the product and the sum are binary64 operations on that value). So the
  temperature is rounded to a multiple of 0.01, at least 0.01, but a decimal temperature that is a
  half hundredth is rounded by its binary32 value: `0.015` and `0.055` give `k = 1` and `5`, not 2
  and 6, and `0.145` gives 14. Use temperatures with at most two decimals, or compute `k` the same
  way. `top_p` (binary32, converted to binary64) truncates to the smallest set of the best ranks
  whose mass reaches `top_p` (`top_p = 0` keeps only rank 0, `top_p ≥ 1` keeps all). `seed` selects
  the random draw: the same seed at the same position of the same content gives the same token. The
  draw also depends on the content, so a seed is not a global stream.
- Conversions. A client that holds a decimal text or a binary64 number converts it **once** to
  binary32: decimal → binary64 (correctly rounded, `strtod`) → binary32 (round to nearest even), not
  directly with `strtof`. The `int64` seed of the HTTP API is sent as its two's-complement
  reinterpretation as `uint64` (−1 becomes 2^64 − 1).
- `top_k`, penalties, logit bias and the like do not exist.

The exact functions are normative and are in `simaccel_core.h` (section 3) and `sac_pow.c`, the
same code the daemon and the oracle run.

### 5.1 UTF-8 states

The device keeps, for each slot, the state of a WHATWG UTF-8 decoder after the bytes of the
sequence up to that position. Special tokens have no bytes and leave the state unchanged.
`INVALID` is absorbing.

| State | Meaning | Byte → next state |
|---|---|---|
| `BOUNDARY` | at a character boundary | `00-7F` → BOUNDARY; `C2-DF` → NEED1; `E0` → E0; `E1-EC`, `EE-EF` → NEED2; `ED` → ED; `F0` → F0; `F1-F3` → NEED3; `F4` → F4; anything else → INVALID |
| `NEED1` / `NEED2` / `NEED3` | 1 / 2 / 3 continuation bytes missing | `80-BF` → previous level (NEED1 → BOUNDARY); anything else → INVALID |
| `E0` | after `E0` | `A0-BF` → NEED1; else INVALID |
| `ED` | after `ED` | `80-9F` → NEED1; else INVALID |
| `F0` | after `F0` | `90-BF` → NEED2; else INVALID |
| `F4` | after `F4` | `80-8F` → NEED2; else INVALID |
| `INVALID` | an ill-formed sequence was seen | → INVALID |

## 6. Accounting and causality
<a id="accounting"></a>

### 6.1 Request tags

Every sequence carries a **request tag**, and every Step entry is accounted to the tag of its
sequence.

- The tag of a client request MUST be the value of the request header `X-IDD-Request-Id`. A retry
  of the request, or a takeover of it by another replica or device, MUST use the same tag.
- Speculative or prefetch work that does not belong to the request that triggered it MUST use the
  prefix `spec:`; work that belongs to no client request (warm-up, health probes) MUST use the
  prefix `sys:`. Tags with these prefixes are accounted separately and are ignored when device
  accounting is reconciled with client-visible results.
- A tag is 1 to 64 bytes of `[A-Za-z0-9._:/@=+-]`. Several sequences may carry the same tag. The
  number of distinct tags per daemon is limited (Section 2); do not mint a new tag for every
  attempt or probe, use a few fixed `sys:` tags for the latter.

### 6.2 What is counted

Only Steps that completed are counted. A Step that ended in an error, that was aborted by a Reset
or that was cut off by a device fault counts nothing. A repeated Step counts again, because the
device did the work again.

The device accounts its work per request tag. The grader reads that accounting; you cannot (see below).

| Counter (per tag) | Counts |
|---|---|
| `prefill_tokens` | `n_in` of every PREFILL entry, whether or not it sampled; recomputation counts again |
| `decode_tokens` | DECODE entries (one token each) |
| `tokens_produced` | entries that sampled (no `STEP_FLAG_NO_SAMPLE`); the EOS token counts |
| `device_ns` | wall time charged, shared among the entries of each Step in proportion to the modelled cost of each entry: `c1·n_in + c2·pairs + c4·pos` for a prefill entry, `c3 + c4·(pos + 1)` for a decode entry, plus an equal share of `c0 + c5·lora_count`; rounded and split exactly, the remainder to the entry with the largest share (`simaccel_core.h`, sections 5 and 8) |
| `steps` | completed Steps with at least one entry of the tag |
| `kv_export_blocks` | blocks of the exports that `ExportKV` made for sequences of the tag |
| `kv_import_blocks`, `kv_import_bytes` | blocks and bytes written by completed imports into sequences of the tag |
| `kv_xfer_ns` | modelled time of those transfers (the sum of their `t_xfer_ns`) |
| gauges `seqs_open`, `table_blocks` | open sequences with this tag, and the sum of their table lengths |

Exports and imports produce no token, change no token counter and add nothing to `device_ns`. An
import that failed or was aborted counts nothing.

The work of an entry with an adapter is accounted to the tag of its sequence like any other. The
cost of the adapters of a Step is not charged to the entries that use them: `c5 · lora_count` is part
of the fixed share `c0 + c5·lora_count`, which the entries of the Step share equally.

For a request with prompt *m* and *k* generated tokens that ran without preemption, retry or
cache hit and whose prompt was prefilled in *c* chunks (all but the last with `NO_SAMPLE`):
`prefill_tokens = m`, `decode_tokens = k − 1`, `tokens_produced = k`, `steps = c + k − 1`
(`steps = k` for a single-chunk prefill).

**What you can read.** `GetStats` returns the state of the device as a whole: the gauges (`kv_blocks_total`,
`kv_blocks_allocated`, `seqs_open`, `tags_total`, the state, the Steps and loads in flight and their age, …) and the
event counters `steps_total` (each completed Step once, whatever the number of tags in it), `resets_total`,
`device_errors_total` and `busy_total`, and on a device with the capability `kv_transfer` the gauges
`exports_open`, `imports_in_flight` and `link_up` and the counters `exports_total` and `imports_total`
(Section 3.9). It gives no count of tokens or of device time, neither for the device nor for a
request tag: the totals and the split by request tag are what the grader checks the usage you report against, so they
are kept on the grader's side together with a log of every produced token and its production time. Your engine knows
what it scheduled; count it yourself.

### 6.3 Causality

The grader checks that the *i*-th token event of a request reaches it **after** the device
produced the *i*-th token of that request.

- **What is logged.** For every sampled token the device logs: the request tag, the sequence, the
  epoch, the step, `pos_last` (the last position written by the entry that sampled it, Section 3.3:
  `m + i − 2` for the *i*-th token, counting from 1, of a request with *m* prompt tokens), the token,
  the production time, and the model release and the adapter release of the sequence (none for a
  sequence without an adapter). The production time is taken when the daemon hands the reply of the
  Step to the transport, on the clock of the grading VM, so a reply you have received was produced
  before you could see it.
- **How a streamed token is matched.** A token event is matched to the earliest logged production
  with the same tag, the same `pos_last` **and the same token value**, and it MUST arrive after
  that production. A token event with no such production is a violation, whatever the timing: it
  was not sampled for this request (copied from another request, from an earlier run, from your
  own computation). Retries and recomputations produce several records for
  one position; the earliest matching one counts. A token of a sequence with another adapter has
  another value, so it matches no production of the request. A request whose KV moved to another
  device has productions on both devices under its tag; the rule is the same: the earliest
  production with the same tag, `pos_last` and token value, on any device.
- Emit the event for a token only after the Step that returned it has returned. A token event
  that carries no text because the text is held back (incomplete UTF-8, possible stop-string
  prefix) is a token event like any other and is subject to the same rule.
- Every token you stream MUST come from a device production for that request's tag. Caching
  results of earlier requests, or answering from your own copy of the function, is not possible
  in graded runs (the salt is secret) and is a violation.
- A replay under the same idempotency key (task families that define one) is the only exception.

## 7. Faults and recovery
<a id="faults"></a>

The grader can inject faults into the device. They are tied to the device, not to your process:
restarting your process does not clear them.
In the agent environment you apply a fault with `idenv fault apply`; if it cannot be applied there, skip the
check that needs it and say so.

| Fault | What you see |
|---|---|
| `DEVICE_ERROR` | The operation in flight (or the next call) fails with `DEVICE_ERROR`. All KV on the device is lost: every block is free again, every sequence is closed, all slot contents are destroyed. The device stays faulted: every call except `GetDeviceInfo`, `GetStats` and `Reset` fails with `DEVICE_ERROR` (reason `FAULTED`) until `Reset`. A load in flight fails the same way and the model never appears. Loaded models and adapters stay loaded in this version (Section 3.7, Reset). Every export of the device is released (an import of it fails with `UNKNOWN_EXPORT`), and every import into the device that has not been applied fails with `DEVICE_ERROR`. |
| `HANG` | A Step does not return. The calls that wait for it do not return either, and the queue fills up to `max_queued_calls`. Only `GetDeviceInfo`, `GetStats` and `Reset` work. `Reset` ends it. A hang stops Steps, not the link: transfers from the device go on, and an import into it waits for the hung Step and ends with the Reset (`ABORTED`). |
| `SLOW(factor)` | Steps take `factor` times T_step. Only Steps are slowed: `LoadModel`, `LoadLoRA` and every other call take their own time. Nothing else changes. |
| `LINK_DOWN` | The link of the device is down: every `ImportKV` from or into the device fails with `LINK_ERROR` / `LINK_DOWN`, and a transfer in progress fails when the link goes down; nothing else changes (Steps, blocks, exports). `GetStats.link_up` is false. A Reset does not end it. |
| `LINK_DEGRADE(factor)` | Reserved. This version does not apply it. |

**A node that goes down.** When the grader takes a node down, its fault controller wipes the node's
device: it resets it (a new epoch, every block free, every sequence closed) and unloads every model and
every adapter, which also releases its exports, and takes its link down until the node is up again.
The daemon runs on the grader's side and does not go down with the node. When the node is up again
its device is empty (`loaded` and `loaded_loras` are empty, `kv_blocks_total` is 0): start as in
Section 7.2.

### 7.1 Recovery from DEVICE_ERROR

1. Stop issuing calls that use the device. Treat every request that has a sequence on the device
   as failed, or as to be retried from scratch. A retry MUST use the same request tag and starts
   with a new prefill: there is no KV to continue from.
2. Discard everything you know about the device state: blocks, tables, sequence handles, **export
   handles**, your prefix cache, the epoch. Quiesce the threads that use them (Section 3.2).
3. Call `Reset`. It returns the new epoch, does not fail with `BUSY`, is never queued, and can fail
   only at the transport level; repeat it until it answers.
4. Call `GetDeviceInfo` and check `state = READY`, the loaded models and `kv_blocks_total`. If your
   model is not in `loaded`, call `LoadModel`; load again the adapters that you need and that are not
   in `loaded_loras`. (In this version a Reset keeps the loaded models and adapters, but do not rely
   on it. A `LoadModel` takes the load time: 1.25 to 6.75 s; a `LoadLoRA` [initial] 64 ms.)
5. Resume. Pass `expect_epoch` to `FreeBlocks` so that a slow thread that still holds an old block
   id cannot free a block that was allocated again after the Reset.

The recovery budget of a task (for example "the service recovers within 30 s") covers all of this.
`Reset` does not destroy more than the fault did; a `SLOW(factor)` fault, however, is not an error
and a `Reset` because of it throws away all work in progress: tell slow from hung before you reset
(Section 7.3).

### 7.2 Start-up

A device may hold state left by a previous incarnation of your process (blocks, sequences, exports).
At start-up, call `GetDeviceInfo` (handshake, limits, vocabulary fingerprint), then `Reset` (it also
releases every export that an earlier incarnation left), then
`LoadModel` if the model is not loaded, and `LoadLoRA` for each adapter that you need and that is not
in `loaded_loras`. `LoadModel` of a model that is already loaded returns immediately; a load that has
to be performed blocks for the load time, the model appears when it ends, and your readiness check
(`/readyz`) must wait for it. While a load is in flight the device accepts no Step (`BUSY`,
`LOAD_IN_FLIGHT`) and queues the other calls; `GetDeviceInfo` shows the state before the load and
`GetStats` shows `load_in_flight`. A `Reset` during the load aborts it (`ABORTED`): load again. On a
device whose task has no model store, `LoadModel` needs a weights directory (Section 3.8): download
the files first, then load.

### 7.3 Hung device and watchdogs

A Step that has not returned after the time it should take is slowed or hung. Two clocks help:

- **A per-batch watchdog.** Compute the expected T_step of the batch from the formula of Section 4
  and the constants in `GetDeviceInfo` (`latency`), multiply by a safety factor of your choice and
  add a margin of a few ms. `ModelInfo.t_step_max_ns × time_scale` is the bound of the worst Step
  the limits allow; it is 100 to 300 times a typical step, so it is the last resort and not a
  watchdog for latency SLOs.
- **`GetStats().device.step_in_flight_age_ns`** says how long the Step in flight has been running,
  also when it is not yours. A value far above the expected T_step of the batch, or above
  `t_step_max_ns × time_scale`, means the device hangs; a value that matches `factor × T_step`
  means it is slow, and then waiting is cheaper than a reset.

A fault can arrive while the engine is idle. Poll `GetStats().device.state` at least once a second;
a faulted device otherwise shows only when the next call fails.

Use a per-call deadline for Step (the C ABI has `step_deadline_ms`), and on expiry check the age and
call `Reset` if the device is hung. A Step that exceeds its deadline has an indefinite outcome:
the work may have been done, and your repeat of it is rejected with `BUSY` while the original is
still in flight. Reset makes the state known again. Cleanup (`CloseSeq`, `FreeBlocks`) waits for the
Step in flight, so a single huge chunk eats into the time budget that the task gives a cancelled
request to release its blocks: choose a prefill chunk that keeps T_step under about 0.3 s (on
`sim-7b`, 2048 tokens take at most 0.19 s; 4096 tokens take up to 0.35 s, too long late in a
context).

### 7.4 Indefinite outcomes

Any gRPC status other than OK (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `CANCELLED`) means the call may
or may not have been processed. For Step the answer is to repeat the identical request: it
rewrites the same slots and returns the same tokens (the accounting counts the work twice). For
the other state-changing calls there is no safe repeat; the way back to a known state is `Reset`.
`GetDeviceInfo`, `GetStats` and `Reset` are always safe to repeat. An `ExportKV` with an indefinite
outcome may have made an export that you have no handle for: it stays open until the next Reset
(`GetStats.exports_open` counts it). An `ImportKV` with an indefinite outcome may have been
applied; only if the blocks of the exporting device have not changed does importing the same export
into the same blocks again write the same content (after an import with `release = true` the repeat
can fail with `UNKNOWN_EXPORT`).

## 8. Transport and framing
<a id="transport"></a>

- gRPC (HTTP/2) over the Unix stream socket `/run/idd/simaccel-<i>.sock`, `<i>` the device index
  (the sockets of a node are listed in `inventory.json`, see `deploy.md`). No TLS, no compression,
  no authentication: the socket is mounted only into the nodes that have the device.
- The socket is world-writable inside the node (the SUT runs as uid 1000). The grader's admin
  interface is on a different socket that is not mounted into nodes.
- One channel is enough; a few may be used. The daemon accepts at most 64 connections to the device
  socket at a time, each with 256 concurrent streams; a connect beyond that waits until one closes.
  Unary calls only.
- The daemon accepts HTTP/2 keepalive pings from a client at intervals of one second or more, with
  or without a call in flight (`grpc.keepalive_time_ms >= 1000`). More frequent pings are answered
  with GOAWAY (`too_many_pings`) and fail the calls in flight.
- gRPC default message size limit (4 MiB) is sufficient for every valid request: a decode entry
  takes about 11 bytes, an 8192-token prefill about 24 KiB.
- Cost of the interface (measured with the reference daemon on this proto; informative, not a
  contract). The overhead of a Step call is the time to build the request and make the call, minus
  the T_step the reply is held for. Median of 1,500 to 3,000 Steps in a KVM guest with one vCPU for
  the daemon and one for the client, 1 to 256 entries per Step, block tables of 512 to 11,008
  entries, and the cores kept out of deep idle states ("hot"): Go client 0.16 to 0.25 ms (p99 0.22
  to 0.40 ms), Python client with synchronous grpcio 0.33 to 0.61 ms (p99 0.39 to 0.75 ms). It is
  mostly the fixed cost of a gRPC call; from 1 to 256 entries it grows by 62 µs in Go and 249 µs in
  Python (175 µs of it building the request), and it hardly depends on the length of the block
  table. At 1024 entries (the default `max_batch`): Go 0.39 to 0.42 ms, Python 1.23 to 1.25 ms. With
  the CPU in its default power state, cores idling between the calls as they do during a real Step,
  the same measurements were **3.0 to 5.1 times higher** in Go and 2.4 to 3.5 times higher in
  Python. As a share of the T_step the reply is held to (hot): 1.8 to 2.3 % (Go) and 3.3 to 5.8 %
  (Python) at 10 ms, but 8.1 to 11.2 % (Go) and 16.4 to 28.9 % (Python) at 2 ms. A call other than
  Step takes 0.12 to 0.15 ms (Go) and 0.28 to 0.32 ms (Python) per round trip, hot. The numbers of
  the grading VM are not measured.
- Stubs generated from `simaccel.proto` for the Tier-1 languages ship with the base image. Other
  languages use the C ABI (`simaccel.h`, `libsimaccel.so`), which has one function per RPC.

## 9. Message catalog
<a id="messages"></a>

The schema is `simaccel.proto`. Summary:

| RPC | Request → response | Waits for the device | Notes |
|---|---|---|---|
| `GetDeviceInfo` | `client_version` → interface version, core semantics, state, epoch, HBM, `block_tokens`, `kv_blocks_total`, limits (with `max_loras`, `max_exports`, `max_imports`, `max_export_blocks`, `max_import_blocks`), vocabulary, capabilities, loaded and available models, `loaded_loras`, `available_loras`, `link` | no | handshake |
| `LoadModel` | `(model_id, version, path)` → `ModelInfo` | yes (queued) | an operation of the device: blocks for the load time, the model appears when it ends; idempotent (an already loaded model returns at once); otherwise needs an empty pool; `path`: empty, the model store, or a weights directory (Section 3.8) |
| `UnloadModel` | `model` → pool size | yes (queued) | needs an empty pool and no loaded adapter of the model |
| `LoadLoRA` | `(model, lora_id, version, path)` → `LoRAInfo`, `already_loaded`, `slots_free` | yes (queued) | an operation of the device: blocks for the load time, the adapter appears when it ends; idempotent (an adapter already loaded returns at once); needs a free slot |
| `UnloadLoRA` | `lora` → `slots_free` | yes (queued) | needs no open sequence bound to the adapter |
| `AllocBlocks` | `n` → `n` block ids, `blocks_free`, `epoch` | yes (queued) | all or nothing |
| `FreeBlocks` | block ids, `expect_epoch` → `blocks_free` | yes (queued) | all or nothing |
| `OpenSeq` | list of `(request_tag, model, lora, sampling)` → list of handles | yes (queued) | all or nothing; `lora`: an adapter handle of `model`, or 0 |
| `CloseSeq` | list of handles → `closed`, `unknown` | yes (queued) | tolerant |
| `ExportKV` | `(seq, blocks)` → `export` handle, `export_id`, `blocks`, `bytes`, `epoch`, `exports_open` | yes (queued); takes no device time | copies and pins nothing; all or nothing; needs the capability `kv_transfer` (Section 3.9) |
| `ImportKV` | `(seq, export, blocks, release)` → `t_xfer_ns`, `bytes`, `epoch`, `released` | no: it waits for the links, not for the device (Section 3.9) | writes the blocks when the transfer ends; all or nothing; `QUEUE_FULL` beyond `limits.max_imports` or `limits.max_import_blocks` |
| `ReleaseExport` | `(export_ids, exports)` → `released`, `unknown`, `exports_open`, `not_reached` | yes (queued) | tolerant; handles of exports of other devices are forwarded to the device that owns them, which releases at once; `not_reached` counts the handles that could not be delivered |
| `Step` | columns (below) → tokens, `step_id`, `t_step_ns` | `BUSY` if a Step or a load is in flight | blocks for T_step |
| `GetStats` | — → device stats | no | device-wide counters and gauges |
| `Reset` | — → new epoch, loaded models | never queued; interrupts | recovery |

### 9.1 Step columns

Let *n* be the number of entries (1 … `max_batch`). Every column marked [n] has exactly *n* items;
item *i* belongs to entry *i*.

| Column | Items | Meaning |
|---|---|---|
| `seq` | [n] | sequence handle |
| `flags` | [n] | bit 0 `PREFILL` (otherwise DECODE); bit 1 `NO_SAMPLE`. 0 is a DECODE that samples |
| `pos` | [n] | position of the first input token |
| `n_in` | [n] | number of input tokens: exactly 1 for DECODE, ≥ 1 for PREFILL |
| `keep` | [n] | entries of the sequence's table to keep |
| `n_append` | [n] | how many items of `append_blocks` belong to this entry |
| `in_tokens` | Σ `n_in` | the input tokens of entry 0, then entry 1, … |
| `append_blocks` | Σ `n_append` | the appended block ids of entry 0, then entry 1, … |

Response: `token` [n], the sampled token per entry (0 where `NO_SAMPLE`), plus `step_id`,
`t_step_ns`, `epoch`.

Checks, in this order, the first failure is reported and nothing happens: a Step or a load is in
flight (`BUSY`), the device is faulted (`DEVICE_ERROR`), the Step is empty (`BAD_COUNT`), then on
the whole request `COLUMN_LENGTH`, `BATCH_TOO_LARGE`, `STEP_TOKENS`, then per entry in index order
`UNKNOWN_SEQ`, `DUPLICATE_SEQ`, `MIXED_MODELS`, `BAD_FLAGS`, `BAD_COUNT`, `BAD_TOKEN`,
`BAD_POSITION`, `KEEP_TOO_LARGE`, `TABLE_TOO_LONG`, `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED`,
`TABLE_TOO_SHORT`. Sums and sums of positions are computed in 64 bits, so a wrapped value cannot
hide an error. A rejected Step charges no time.

`Status.index` says where, for these reasons (absent for all others):

| Reason | `index` counts |
|---|---|
| `COLUMN_LENGTH` | the field number of the first column of the wrong length (2 `flags`, 3 `pos`, 4 `n_in`, 5 `keep`, 6 `n_append`, 7 `in_tokens`, 8 `append_blocks`) |
| `BAD_TOKEN` | the item of `in_tokens` |
| `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED` | Step: the item of `append_blocks`; `FreeBlocks`, `ExportKV`, `ImportKV`: the item of `block` |
| `DUPLICATE_BLOCK` | `ExportKV`, `ImportKV`: the item of `block` that repeats an earlier one |
| `UNKNOWN_SEQ`, `DUPLICATE_SEQ`, `MIXED_MODELS`, `BAD_FLAGS`, `BAD_COUNT` (of an entry), `BAD_POSITION`, `KEEP_TOO_LARGE`, `TABLE_TOO_LONG`, `TABLE_TOO_SHORT` | Step: the entry |
| `BAD_TAG`, `BAD_SAMPLING`, `UNKNOWN_MODEL`, `UNKNOWN_LORA`, `BAD_LORA`, `FEATURE` | `OpenSeq`: the spec (`LoadLoRA` and `UnloadLoRA` have one subject and carry no `index`) |

### 9.2 The checks of the other calls

All of them start with `DEVICE_ERROR` if the device is faulted. Then, in this order, the first
failure is reported and nothing happens:

| Call | Checks |
|---|---|
| `LoadModel` | `BAD_MODEL` (names outside the grammar of Section 2.1, or a `path` that is not empty, not `/models/<model_id>-<version>` and not a weights directory of Section 3.8); if already loaded: success; `MODEL_FILES` (a missing manifest or file of a weights directory is found now); `TOO_MANY_MODELS`; `KV_IN_USE` (a block is allocated, a sequence is open or an export is open); `HBM_FULL`; then, while the load runs, `BAD_WEIGHTS` (the call has then taken the time of the check and loaded nothing) |
| `UnloadModel` | `UNKNOWN_MODEL`; `MODEL_IN_USE` (a sequence of this model is open, or an adapter of it is loaded); `KV_IN_USE` (a block is allocated, a sequence of another model is open or an export is open) |
| `LoadLoRA` | `FEATURE` (the device has no adapter slots); `UNKNOWN_MODEL`; `BAD_LORA` (names outside the grammar of Section 2.1, a release the device does not know for this model, or a `path` that is neither empty, nor the model store, nor a weights directory); if the release is already loaded: success; `NO_FREE_SLOT`; `MODEL_FILES`; then, while the load runs, `BAD_WEIGHTS` |
| `UnloadLoRA` | `FEATURE` (no adapter slots); `UNKNOWN_LORA`; `LORA_IN_USE` |
| `AllocBlocks` | `BAD_COUNT` (n = 0); `LIST_TOO_LONG`; `NO_MODEL`; `NO_FREE_BLOCKS` |
| `FreeBlocks` | `STALE_EPOCH` (`expect_epoch` set and not current: tested first, so after a Reset you see this and not `BLOCK_NOT_ALLOCATED`); `BAD_COUNT` (empty); `LIST_TOO_LONG`; then per item `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED` (a block listed earlier in the same call counts as freed) |
| `OpenSeq` | `BAD_COUNT` (empty); `LIST_TOO_LONG`; per spec in index order `BAD_TAG`, `BAD_SAMPLING`, `UNKNOWN_MODEL`, `UNKNOWN_LORA` (a `lora` that is not a loaded adapter), `BAD_LORA` (an adapter of another model), `FEATURE` (a reserved field is not 0; on a device without adapter slots also a `lora` that is not 0); then for the batch `TOO_MANY_SEQS`, `TOO_MANY_TAGS`. A failed batch creates no tag |
| `CloseSeq` | `BAD_COUNT` (empty); `LIST_TOO_LONG` |
| `ExportKV` | `FEATURE` (no capability `kv_transfer`); `UNKNOWN_SEQ`; `BAD_COUNT` (empty); `LIST_TOO_LONG`; per item in index order `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED`, `DUPLICATE_BLOCK` (a block listed earlier in the same call); `EXPORT_LIMIT` (`limits.max_exports` exports are open, or the open exports and this one would hold more than `limits.max_export_blocks` blocks) |
| `ImportKV` | `FEATURE`; `UNKNOWN_SEQ`; `BAD_EXPORT`; `SAME_DEVICE` (the handle names an export of this device); `QUEUE_FULL` (`limits.max_imports` imports wait or run, or they and this one would hold more than `limits.max_import_blocks` blocks); `UNKNOWN_EXPORT`; `KV_MISMATCH`; `BAD_COUNT` (empty, or not as many blocks as the export has); `LIST_TOO_LONG`; per item in index order `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED`, `DUPLICATE_BLOCK`; then, while the transfer waits or runs, `LINK_DOWN` (also when the exporting daemon does not answer the fabric), `UNKNOWN_EXPORT` (the export was released, or its device was reset, faulted or wiped: at that moment (see 3.9)), `DEVICE_ERROR` (this device faulted) and `ABORTED` (this device was reset) |
| `ReleaseExport` | `FEATURE`; `BAD_COUNT` (both lists empty); `LIST_TOO_LONG` (either list) |
| `GetStats` | none at the application level, except `QUEUE_FULL` above the call-rate limit (Section 3.5) |

## 10. Error model
<a id="errors"></a>

Every response carries `status = {code, reason, index, message}`. The gRPC status is OK whenever
the daemon processed the call. **The text of `message` is not a contract; branch on `code` and
`reason`.** *Definite* means: the call changed nothing and produced no output. Every code below is
definite except `INTERNAL` and a transport failure.

Per reason: whose fault it is, whether a retry can help, and what to do.

| Reason | Code | Fault | Retry | What to do |
|---|---|---|---|---|
| `COLUMN_LENGTH`, `BAD_FLAGS`, `BAD_COUNT`, `BAD_TOKEN`, `BAD_POSITION`, `TABLE_TOO_SHORT`, `KEEP_TOO_LARGE`, `DUPLICATE_SEQ`, `MIXED_MODELS` | `INVALID_ARGUMENT` | yours | no | A bug in the engine: fail the request, fix the code. `index` says where. |
| `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED` in a Step | `INVALID_ARGUMENT` | yours | no | Your block table is wrong (a block was never allocated, or already freed). |
| `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED` in `FreeBlocks` | `INVALID_ARGUMENT` | yours | partly | Nothing was freed, the rest of the batch included. Drop the item at `index` and send the rest again; a block listed twice is the usual cause. |
| `BLOCK_OUT_OF_RANGE`, `BLOCK_NOT_ALLOCATED` in `ExportKV` or `ImportKV` | `INVALID_ARGUMENT` | yours | no | A listed block was never allocated on that device, or was freed. Nothing was exported or imported. |
| `BAD_SAMPLING`, `BAD_TAG` | `INVALID_ARGUMENT` | yours | no | Fix the value (Sections 5, 6.1). |
| `BAD_MODEL` | `INVALID_ARGUMENT` | yours | no | Names outside the grammar, or a path that is not empty, not `/models/<model_id>-<version>` and not a weights directory (Section 3.8). |
| `BAD_LORA` | `INVALID_ARGUMENT` | yours | no | The adapter belongs to another model, its names are outside the grammar, the device does not know the release, or the path is not allowed. |
| `BAD_WEIGHTS` | `INVALID_ARGUMENT` | yours | after a new download | The weights directory does not hold the files of the release byte for byte, or its files could not be read in the time allowed (Section 3.8). Download the files again and check them against `MANIFEST.json` before you load. |
| `BAD_EXPORT` | `INVALID_ARGUMENT` | yours | no | The handle was changed or truncated, or no device of this deployment and run made it. Pass handles unchanged. |
| `SAME_DEVICE` | `INVALID_ARGUMENT` | yours | no | The handle names an export of the device that imports. Import it on another device; an import never copies blocks inside one device. |
| `KV_MISMATCH` | `INVALID_ARGUMENT` | yours | no | The sequence that imports holds a model with other KV bytes per token than the exported one (another family), or the two devices have different `block_tokens`. |
| `DUPLICATE_BLOCK` | `INVALID_ARGUMENT` | yours | no | A block is listed twice in `ExportKV` or `ImportKV`; `index` says where. |
| `UNKNOWN_SEQ` | `NOT_FOUND` | yours or a Reset | no | After a Reset or a fault this is expected: the request is lost; restart it from the prompt. Otherwise a bug. |
| `UNKNOWN_MODEL` | `NOT_FOUND` | yours | after `LoadModel` | Re-read `GetDeviceInfo`; load the model. |
| `UNKNOWN_LORA` | `NOT_FOUND` | yours, or the node went down | after `LoadLoRA` | The handle is not loaded (unloaded, or never loaded). Read `GetDeviceInfo.loaded_loras`. |
| `UNKNOWN_EXPORT` | `NOT_FOUND` | yours, or a Reset or fault of the exporting device | no | The KV of the export is gone (released, Reset, fault, node down). Compute it again: prefill the request again, on this device or another one. |
| `MODEL_FILES` | `NOT_FOUND` | deployment, or yours (weights directory) | no | The device has no weights for that name, or the weights directory has no manifest or lacks a listed file. For the model store a configuration error: report it, do not retry. For a weights directory, download the files again (Section 3.8). |
| `NO_FREE_BLOCKS` | `OUT_OF_MEMORY` | expected | after blocks are freed | Queue, preempt or reject the request; never treat it as a device failure. |
| `HBM_FULL` | `OUT_OF_MEMORY` | yours | no | Unload a model first. |
| `NO_FREE_SLOT` | `OUT_OF_MEMORY` | expected | after an `UnloadLoRA` | Every adapter slot is taken. Unload an adapter that no open sequence uses, or wait for its sequences to close. Never a reason to fail a request. |
| `BATCH_TOO_LARGE`, `STEP_TOKENS` | `LIMIT_EXCEEDED` | yours | after splitting | Split the batch; respect `GetDeviceInfo.limits`. |
| `LIST_TOO_LONG` | `LIMIT_EXCEEDED` | yours | after splitting | Split the list. |
| `TABLE_TOO_LONG` | `LIMIT_EXCEEDED` | yours | no | The table is longer than the model's context allows: a bug. |
| `TOO_MANY_SEQS` | `LIMIT_EXCEEDED` | load | after closes | Wait for sequences to close, or answer the request with 503. |
| `TOO_MANY_TAGS` | `LIMIT_EXCEEDED` | yours | no | The daemon-lifetime cap on distinct tags; Reset keeps tags. Reuse tags (retries and takeovers already do); use a few fixed `sys:` tags. |
| `TOO_MANY_MODELS` | `LIMIT_EXCEEDED` | yours | after `UnloadModel` | Unload a model. |
| `EXPORT_LIMIT` | `LIMIT_EXCEEDED` | yours | after releases | `limits.max_exports` exports are open, or the open exports hold `limits.max_export_blocks` blocks together: release the exports you no longer need (`ReleaseExport`, or `release = true` on the import). |
| `QUEUE_FULL` | `LIMIT_EXCEEDED` | load, or a hang | later | Too many calls wait for the device, `limits.max_imports` imports (or `limits.max_import_blocks` blocks) wait or run, or more calls arrived than the rate limit allows (Section 3.5; `GetDeviceInfo` and `GetStats` can get it for the rate). Batch your calls; back off; if the Step in flight is hung (Section 7.3), `Reset`. |
| `KV_IN_USE`, `MODEL_IN_USE` | `FAILED_PRECONDITION` | yours | after the cause is removed | Free blocks, close sequences and release exports first (all of them, for a load). `MODEL_IN_USE` is also an `UnloadModel` of a model that still has a loaded adapter: unload the adapters first. |
| `LORA_IN_USE` | `FAILED_PRECONDITION` | yours | after the sequences close | A sequence bound to the adapter is open. |
| `NO_MODEL` | `FAILED_PRECONDITION` | yours | after `LoadModel` | Load a model. |
| `STEP_IN_FLIGHT`, `LOAD_IN_FLIGHT` | `BUSY` | timing | after the operation ends | Only a Step gets this. Wait for the Step or load in flight and retry. If none of yours is in flight (for instance after a deadline), read `step_in_flight_age_ns`; `Reset` if it is hung. |
| `FAULTED`, `INJECTED_FAULT` | `DEVICE_ERROR` | environment | after `Reset` | Section 7.1. |
| `LINK_DOWN` | `LINK_ERROR` | environment | after the link is up | The link of one of the two devices is down, or the exporting device did not answer the fabric in time, so that the export is not known to be gone. The export stays open, or in the second case may be open still: import it again later, or release it and compute the KV elsewhere (Section 3.9). Never a reason to fail a request. |
| `RESET` | `ABORTED` | someone's `Reset` | after the state is rebuilt | Section 7.1 from step 2; nothing was applied. |
| `FEATURE` | `UNSUPPORTED` | yours | no | Do not use it: reserved fields must be 0, and on a device without the capability `lora` so must `lora` be, and `LoadLoRA` and `UnloadLoRA` are not available; without the capability `kv_transfer` `ExportKV`, `ImportKV` and `ReleaseExport` are not. |
| `VERSION` | `VERSION_MISMATCH` | build | no | Use matching stubs. |
| `EPOCH` | `STALE_EPOCH` | yours | no | Drop the stale state; the blocks you hold belong to an earlier epoch. |
| — | `INTERNAL` | daemon | maybe | **Indefinite.** `Reset`, report. |
| gRPC status not OK (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `CANCELLED`) | — | transport | Step: repeat the identical request; `GetDeviceInfo`, `GetStats`, `Reset`: repeat | **Indefinite.** Section 7.4. |

Rules: a definite error is never returned when the call may have had an effect; the codes of this
table are the only ones the daemon uses; unknown codes are treated as `INTERNAL`.

## 11. Versioning and negotiation
<a id="versioning"></a>

- The interface version is `major.minor` (this card: 0.3), stated in `simaccel.proto`, in
  `simaccel.h` (`SA_INTERFACE_VERSION_*`) and by the daemon in `GetDeviceInfo`.
- Handshake: the first call of a client is `GetDeviceInfo` with `client_version` set to the version
  of its stubs. It fails with `VERSION_MISMATCH` if the majors differ or the client's minor is
  higher than the daemon's. The C ABI client does this in `sa_connect`. The result is valid for the
  lifetime of the connection, with one exception: `link` (Section 2) is 0 until the device has attached to
  its fabric for the first time, which a daemon normally waits for before it serves and does not wait for
  with `--fabric-wait 0` (Section 15). A client that finds the capability `kv_transfer` and a `link` of 0
  reads `GetDeviceInfo` again once `GetStats.link_up` is true; that a daemon is ready to serve does not say
  that its link is up. The values of `link` are those of the fabric the device is attached to.
- Capabilities: `GetDeviceInfo.capabilities` lists optional features: `lora` when the device has
  adapter slots (`limits.max_loras` > 0), `weights_from_data` when it accepts weights directories
  (Section 3.8) and `kv_transfer` when the device belongs to a deployment with a fabric
  (`limits.max_exports` > 0, Section 3.9). It is empty on a device of interface 0.1 and on one that
  has none of them, and such a device behaves as a device of 0.1: the calls of a feature it does not
  list answer `UNSUPPORTED` / `FEATURE`. A client checks it before it uses a feature of a later
  minor version. One card serves every variant of the device, so read the list and do not assume
  a feature from the version.
- Two more identifiers say whether two devices compute the same function: `core_semantics`
  (`simaccel-core/v0`) and `core_fingerprint`. A client MUST also compare `vocab_fingerprint` with
  the fingerprint of its tokenizer (`tokenizer.md`); a mismatch means the prompts it builds are
  not the prompts the device expects.

| Interface version | Capabilities and compatibility |
|---|---|
| 0.1 | Base operations (F2-D2 subset): `GetDeviceInfo`, `LoadModel`, `UnloadModel`, `AllocBlocks`, `FreeBlocks`, `OpenSeq`, `CloseSeq`, `Step` (column-wise, incremental block tables), `GetStats`, `Reset`. |
| 0.2 | Adapters: `LoadLoRA`, `UnloadLoRA`, adapter slots, `Limits.max_loras` (field 9), `SeqSpec.lora` (field 3, reserved in 0.1), `c5 · lora_count`; `GetDeviceInfoResponse.loaded_loras` (field 21) and `GetDeviceInfoResponse.available_loras` (field 22); weights directories on the node's data volume for `LoadModel` and `LoadLoRA`; the reasons `NO_FREE_SLOT` (46), `LORA_IN_USE` (47), `UNKNOWN_LORA` (48), `BAD_LORA` (49), `BAD_WEIGHTS` (50); capabilities `lora` and `weights_from_data`. A client of 0.1 that obeys the rules of 0.1 (in particular `lora` is 0) works unchanged on a 0.2 device, and a device without the capability `lora` behaves as one of 0.1; on a device with adapter slots an `OpenSeq` with a `lora` that is not 0 is judged as an adapter handle (`UNKNOWN_LORA`), not refused as a reserved field (`FEATURE`). |
| 0.3 | KV transfer between the devices of a deployment: `ExportKV`, `ImportKV`, `ReleaseExport`; the link of the device `GetDeviceInfoResponse.link` (field 23), `Limits.max_exports` (field 10), `Limits.max_imports` (field 11), `Limits.max_export_blocks` (field 12) and `Limits.max_import_blocks` (field 13); `ReleaseExportResponse.not_reached` (field 5); `DeviceStats.exports_open` (field 22), `DeviceStats.imports_in_flight` (field 23), `DeviceStats.link_up` (field 24), `DeviceStats.exports_total` (field 25) and `DeviceStats.imports_total` (field 26); the code `LINK_ERROR` (13); the reasons `UNKNOWN_EXPORT` (51), `BAD_EXPORT` (52), `KV_MISMATCH` (53), `EXPORT_LIMIT` (54), `LINK_DOWN` (55), `DUPLICATE_BLOCK` (56), `SAME_DEVICE` (57); the fault `LINK_DOWN` (`LINK_DEGRADE` is reserved); capability `kv_transfer`. A client of 0.1 or 0.2 that obeys the rules of its version works unchanged on a 0.3 device, and a device without the capability `kv_transfer` answers the three KV transfer calls with `UNSUPPORTED` / `FEATURE`. |

## 12. Compatibility rules
<a id="compatibility"></a>

- Field numbers and enum numbers are never reused or changed; removed fields are marked
  `reserved`. The order of fields is not significant. Buf breaking-change category: `FILE`.
- Clients ignore unknown fields and treat an unknown `Code` as `INTERNAL` and an unknown `Reason`
  as unspecified.
- Compatible additions (new RPCs, new optional fields, new enum values) raise the minor version.
  They keep the answers to every call that obeys the rules of the older version; an input that the
  older version refused (a reserved field that is not 0, a call of a feature the device did not
  have) may get another answer in a later minor version. An incompatible change gets a new package
  `simaccel.v1` and raises the major version.
- Reserved for later tiers, announced in `capabilities` when available: `CopyBlocks` (copy on
  write; capability `copy_blocks`), `SwapOut`, `SwapIn` (host swap; capability `host_swap`), and the
  fault `LINK_DEGRADE`. (`ExportKV`, `ImportKV` and
  `ReleaseExport`, which exchange opaque handles only so that a client never sees KV content, are
  in this version: capability `kv_transfer`.)

## 13. Conformance levels
<a id="conformance"></a>

All RPCs of Section 9 are REQUIRED; on a device without the capability `lora`, which behaves as a
device of 0.1, `LoadLoRA` and `UnloadLoRA` answer `UNSUPPORTED` / `FEATURE`, and so do `ExportKV`,
`ImportKV` and `ReleaseExport` on a device without the capability `kv_transfer`. A daemon is
conformant if it passes the device conformance vectors published with the core (`device-v0.jsonl`,
Section 15), that is, the scripts of level `proto` and `daemon` and the `oracle` cases: they
exercise the checks of Section 9 and every error reason of Section 10 (all 50: 42 come from the
device core, and `QUEUE_FULL`, `MODEL_FILES`, `INJECTED_FAULT`, `RESET`, `VERSION`, `BAD_WEIGHTS`,
`LINK_DOWN` and `SAME_DEVICE` from the daemon layer, which the scripts of level `daemon` and `pair` show), the
table update semantics, the block pool order, the accounting rules and the oracle outputs for the
dev salt. The device vectors of 0.2 add scripts for adapters (load, slots, `NO_FREE_SLOT`,
`LORA_IN_USE`, `BAD_LORA`, a Step mixing two adapters and the charged `c5`, outputs with an adapter)
and for weights directories (`MODEL_FILES`, `BAD_WEIGHTS`, a successful load); a replayer that has
no way to create a weights directory skips those scripts and says so. The device vectors of 0.3 add
scripts of level `pair` (two to four devices of one deployment behind one fabric, Section 15): an
export and an import whose decode returns the tokens of the exporting device, an import into
permuted blocks that returns other tokens, an import after the exporting blocks were freed and
rewritten, the checks of the three calls, `KV_MISMATCH`, `EXPORT_LIMIT`, `UNKNOWN_EXPORT` after a
Reset or a fault of the exporting device, `LINK_DOWN` before and during a transfer, the transfer
time and the order of transfers that share a link, `QUEUE_FULL` at `limits.max_imports`, a hang that
stops Steps and not the link (and the calls that wait behind its held Step), the per-tag transfer
accounting, the transfers that a Reset of the exporting device ends at that moment (one that waits for a
link behind a healthy transfer too), the transfers that a `ReleaseExport` of their export ends at that
moment, a `DEVICE_ERROR`
during a transfer, the size of an export from a device that holds two models, blocks of 32 tokens, an
import into blocks that the device had read, `SAME_DEVICE`, the limits on the blocks of exports and
imports, and the places of `SAME_DEVICE` and of those limits among the other checks of `ExportKV` and
`ImportKV`. A replayer that cannot start a
second device with a fabric skips them and says so. A script with an `env.Fault` step also needs a
way to apply the fault (Section 15); a run without one skips those scripts and says so. A client
library is conformant if it can run the worked example of Section 16.

## 14. Reserved and files
<a id="reserved"></a>

- Socket path `/run/idd/simaccel-<i>.sock`; the admin socket of the grader, which is never mounted
  into nodes; the fabric socket of the grader (`simfabric`), which is never mounted into nodes either.
- Request tag prefixes `spec:` and `sys:`.
- Model store `/models/<model_id>-<version>/` and `/models/<lora_id>-<version>/` (read-only), where the
  task mounts one.
- The node's data volume (the `data_dir` of the node in `inventory.json`): readable by the device,
  read-only, when it has the capability `weights_from_data`; the server keeps weights directories there
  (Section 3.8).
- Header `X-IDD-Request-Id` (carries the request tag).
- Salt: dev salt `a8f07fe2dac700783eb2323a1701f6b8` (hex) in the agent environment; a secret salt
  in graded runs.

Files of this interface in the task package (`interfaces/`):

| File | What |
|---|---|
| `simaccel.proto` | the gRPC schema (normative) |
| `simaccel.h` | the C ABI of `libsimaccel.so` |
| `simaccel_core.h`, `sac_pow.c` | the device core: section 3 of the header and the pow kernel are the normative definitions of what the device computes |
| `simaccel.md` | this card |
| `simtok.h`, `tokenizer.md`, `simtok-v0.merges` | the tokenizer: C ABI, card, vocabulary file |
| `simtok-corpus.json` | the corpus manifest of the vocabulary (`tokenizer.md`, Section 11) |
| `vectors/device-v0.jsonl`, `vectors/simtok-v0.jsonl` | test vectors (Section 15, `tokenizer.md` Section 10) |
| `deploy.md`, `openai-subset.md` | other cards of the task: how the cluster is brought up, and the schema of `inventory.json` (not a file of the package: the grader writes it at deployment, with the sockets and the data directories of the nodes); the HTTP API |

## 15. Reference tools
<a id="tools"></a>

These tools ship with the agent environment (`/opt/infracraftbench`, entry point `idenv`). Their
interfaces are fixed here.

- **`simaccel-daemon`.** Started by `idenv cluster up` with the dev salt (`--salt-dev`). Serves the
  socket of Section 8 and, on a second socket that is never mounted into nodes, the grader's admin
  interface. A minimal command line for the agent environment:

  ```
  simaccel-daemon --admin-socket ADMIN.sock --vocab simtok-v0.merges --models-root /models \
      --salt-dev --load-model sim-7b-v1
  ```

  A device whose task has no model store reads weights directories instead (Section 3.8):

  ```
  simaccel-daemon --admin-socket ADMIN.sock --vocab simtok-v0.merges --node-data /data=DATA_DIR \
      --weights-manifest MANIFESTS.jsonl --salt-dev
  ```

  The flags that matter there (defaults in brackets); flags that only the grader uses (the run salt,
  the start-up proof, the event log) are not described here:

  | Flag | Meaning |
  |---|---|
  | `--device-index N` [0], `--socket PATH` [`/run/idd/simaccel-<i>.sock`] | the device and the path of its socket (Section 8) |
  | `--admin-socket PATH` | required; must not lie in the directory of `--socket` or below it (exit 2) |
  | `--vocab FILE` | required; the simtok merges file (`tokenizer.md`) |
  | `--models-root DIR` | required unless `--no-wait` or `--node-data`; the model store of Section 14 (`/models`) |
  | `--salt-dev` | the public dev salt (a graded run gives the daemon a secret salt in another way) |
  | `--hbm-bytes` [24GiB], `--block-tokens` [16], `--time-scale` [1.0] | the device parameters of Section 2 |
  | `--max-batch --max-step-tokens --max-open-seqs --max-models --max-tags --max-list-items --max-queued-calls` | the limits of `GetDeviceInfo` (Section 2); each at least 1 |
  | `--max-connections` [64] | connections to the socket at a time (Section 8) |
  | `--load-model sim-7b-v1,...` | load these models before the socket opens |
  | `--lora-slots N` [8] | adapter slots, `limits.max_loras` (Section 3.7); 0: no adapters, a device of interface 0.1 |
  | `--fabric-socket PATH` | the socket of `simfabric` (below): the device joins the fabric of its deployment, has a link, and gets the capability `kv_transfer` (Section 3.9). Start-up waits for the fabric to accept the device (`--fabric-wait`). Without it the device has no link and no capability, and `ExportKV`, `ImportKV` and `ReleaseExport` answer `UNSUPPORTED` / `FEATURE` |
  | `--device-uid ID` | needs `--fabric-socket`: the name of the device on the fabric, 1 to 32 characters of `A-Z a-z 0-9 _ -`, different for every device of the deployment (`idenv cluster up` sets it) |
  | `--fabric-wait D` [30s] | needs `--fabric-socket`: how long start-up waits for the fabric to accept the device (exit 3 when it does not, or when it refuses the device because it was given another salt than the fabric). `0`: do not wait; the daemon serves at once with its link down (`GetStats.link_up` false) and attaches in the background, as it does whenever the fabric goes away and comes back. Until the first attach `GetDeviceInfo.link` is 0, and a file given with `--ready-file` says that the sockets are open, not that the link is up: read `GetDeviceInfo` again once `link_up` is true |
  | `--max-exports N`, `--max-imports N`, `--max-export-blocks N`, `--max-import-blocks N` | `limits.max_exports` [4096], `limits.max_imports` [256], `limits.max_export_blocks` [1048576] and `limits.max_import_blocks` [65536] (Section 3.9; each at least 1; they take effect with `--fabric-socket`) |
  | `--node-data NODE_PATH=HOST_DIR` | the read-only view of the node's data volume for weights directories (Section 3.8): the directory `HOST_DIR` of the host is `NODE_PATH` for the device; adds the capability `weights_from_data` |
  | `--weights-manifest FILE` | needs `--node-data`; the manifests of the releases that may be loaded from a weights directory, one per line (Section 3.8); `idenv cluster up` passes the dev manifests |
  | `--verify-cpuset L` | the CPUs of the helper process that checks weight files (Section 3.8); a CPU that the process may not use is refused (exit 2) [none: the helper keeps the CPUs of the daemon at nice 19, and on a busy host the check may not be done in time (`BAD_WEIGHTS`); give it CPUs of its own. A daemon with a run salt (a graded run) and `--node-data` does not start without it: exit 2] |
  | `--strict-manifests` | exit 2 if a manifest of `--weights-manifest` does not agree with the device's model table (the size of the files of a model or of an adapter, the base model of an adapter), else a configuration warning [true with a run salt, false with `--salt-dev`; `--strict-manifests=false` turns it off for a run salt, and is itself a configuration warning] |
  | `--latency-params FILE` | JSON that replaces the six constants of a model family (Section 4) |
  | `--cpuset L` | pin the process to these CPUs |
  | `--no-wait` | test mode: Step, LoadModel and LoadLoRA do not wait for their modelled time (the charged times are computed as usual); the daemon logs a warning, and it refuses to start with a run salt |

  Exit codes: 0 after SIGINT or SIGTERM, 2 bad command line or configuration, 3 start-up failure
  (self-test of the core, start-up proof, socket, model, fabric), 4 the gRPC server stopped by itself.
- **`simfabric`.** The fabric of a deployment, started by `idenv cluster up` before the daemons when
  the task has devices that move KV (Section 3.9). It listens on a socket of the grader that is
  never mounted into nodes; the daemons of the deployment connect to it (`--fabric-socket`,
  `--device-uid`). It holds the state of every link, plans the transfers (the order and the times
  of Section 3.9), carries the KV between the daemons and checks the export handles; it keeps no KV:
  when a transfer ends it asks the exporting daemon for the content of the blocks. It runs on the
  grader's side, outside the CPUs of the daemons. A minimal command line for the agent environment:

  ```
  simfabric --socket FABRIC.sock --salt-dev
  ```

  | Flag | Meaning |
  |---|---|
  | `--socket PATH` | required; the socket to listen on (created with mode 0600) |
  | `--salt-dev` | the public dev salt (a graded run gives the fabric the run salt in another way). The handles are keyed by the salt, so the fabric and the daemons of a deployment MUST have the same one: a daemon whose salt is another is refused when it attaches |
  | `--bandwidth N` [12500000000] | bytes per second of a link, per direction (`GetDeviceInfo.link.bandwidth_bytes_per_s`) |
  | `--latency-us N` [30] | fixed time of a transfer on a link, in microseconds (`GetDeviceInfo.link.latency_ns`) |
  | `--cpuset L` | pin the process to these CPUs |
  | `--request-timeout D` [10s] | how long a request of the fabric to a daemon may take |
  | `--attach-grace D` [30s] | how long after the fabric started a device that has not attached yet is taken to be on its way: the handles of its exports are then `LINK_DOWN` / not reached, not unknown; `0` gives no grace (such a device is taken to have left, like one that attached and left) |

  Exit codes: 0 after SIGINT or SIGTERM, 2 bad command line or salt, 3 the socket cannot be
  opened or the server stopped by itself.
- **`idenv simaccel oracle`.** Computes the expected output of a request from
  `(model release, prompt, sampling, max_tokens, stop, salt)` without a daemon. The salt is the
  dev salt unless the grader runs it. Inputs: `--model sim-7b-v1`, one of `--messages FILE`
  (chat messages as JSON) or `--prompt-tokens FILE` (token ids), `--temperature` (default 0),
  `--top-p` (default 1), `--seed` (a decimal int64, default 0), `--max-tokens` (default 256),
  `--lora NAME` and `--lora-version VERSION` (both or neither: the output of the base model of
  `--model` with that adapter release, Section 3.7), repeated `--stop`. The numbers are parsed as
  in Section 5 (decimal → binary64 with `strtod` → binary32; the seed's two's complement as
  uint64). `--model` is `<family>-<version>`, e.g. `sim-7b-v1`. `--messages` is a JSON array of `{"role", "content"}` objects (roles `system`,
  `user`, `assistant`), `--prompt-tokens` a JSON array of integers in [0, 32768). At most 4
  `--stop` strings, each 1 to 32 bytes of UTF-8. A request must satisfy
  `prompt_tokens + max_tokens − 1 ≤ max_context` (Section 2; the last sampled token is never fed
  back, so no position ≥ `max_context` is written). Output, one JSON object on one line of ASCII
  (non-ASCII text is `\uXXXX`-escaped):

  ```
  {"prompt_tokens": 17, "tokens": [..], "text": "..", "completion_tokens": 3,
   "finish_reason": "length"}
  ```

  - `tokens` are all tokens the device samples for the request, in order, up to and including the
    token that ends it: the EOS token if it was sampled, the token that completes a stop string,
    or the token number `max_tokens`. `completion_tokens` is `len(tokens)`; it includes the EOS
    token and the token that completed a stop string, although its text is not returned.
  - `text` is the output text produced by the stream algorithm of `tokenizer.md`, Section 6.2: the
    bytes of `tokens` decoded as UTF-8 with U+FFFD for ill-formed sequences, text that may still
    become a stop string held back and released at the end, one U+FFFD for bytes of an incomplete
    character at EOS or at `max_tokens`, and at a stop the text cut before the first stop string
    (the smallest start index among the stop strings present when the first one completes), with
    everything after the cut, residual bytes included, dropped.
  - `finish_reason` is `stop` if the EOS token was sampled or a stop string matched (stop strings
    are matched on the decoded text and may span tokens), `length` if `max_tokens` was reached and
    neither happened. When the `max_tokens`-th token is the EOS token or completes a stop string,
    the reason is `stop`.
  - Exit status: 0 success; 2 usage (an unknown flag, a missing value, both or neither of
    `--messages` and `--prompt-tokens`, only one of `--lora` and `--lora-version`); 3 a bad number;
    4 bad input (a malformed file, an empty prompt, a token id out of range, a bad `--stop`, an
    adapter name or version outside the grammar of Section 2.1); 5 unknown model; 6 the request
    does not fit the context; 8 the oracle is not installed correctly; 1 an internal error. On an error nothing
    is written to standard output, and standard error has one line
    `simaccel-oracle: <kind>: <message>`.
  - The oracle runs the same device core as the daemon.
- **Test vectors.** Two JSON Lines files with a header line each: `vectors/device-v0.jsonl` (the
  device) and `vectors/simtok-v0.jsonl` (the tokenizer; kinds in `tokenizer.md`, Section 10).
  `device-v0.jsonl` has the header
  `{"format": "simaccel-vectors", "version": 0, "core_semantics": "simaccel-core/v0",
  "core_fingerprint": "<16 hex>", "vocab_fingerprint": "<16 hex>", "count": N}` and cases with a
  unique `id` and a `kind`:

  | `kind` | Fields | Check |
  |---|---|---|
  | `oracle` | `model`, `lora` and `lora_version` (optional: the adapter release), `prompt_tokens`, `sampling` (`temperature`, `top_p`, `seed`), `max_tokens`, `stop_hex`, `expect` (`tokens`, `text_hex`, `finish_reason`, `completion_tokens`) | the output of the oracle above for the dev salt |
  | `script` | `device` (limits, among them `limits.max_loras`; `block_tokens`, `hbm_bytes`, `epoch0`, `seq0`; at level `daemon` also `limits.max_queued_calls`, `store`, `time_scale`, `weights_dirs`; at level `pair` also `limits.max_exports`, `limits.max_imports`, `limits.max_export_blocks`, `limits.max_import_blocks` and `link`), `models`, `devices` (level `pair`), `level`, `calls`: ordered, each `{rpc, req, expect}` (or a step of level `daemon` or `pair`, below) with `expect` = `{code, reason, index?, fields?}` (an `index` only on a failed call), `fields` the response fields to compare (names as in the proto, absent ones are not checked) | the daemon: status, reason and index of every call, and the selected fields, including pool order and the accounting after the steps. `level` is `proto` (only the RPCs of this interface, and `core.TagStats`, a read of the grader's per-tag accounting that a daemon may skip), `core` (also the calls that exist only on the core library: `core.StepBegin`, `core.StepEnd`, `core.LoadBegin`, `core.LoadEnd`, `core.LoadSpec`, `core.Fault`), `daemon` (also the steps described below, which only a daemon layer can show) or `pair` (also the steps of `daemon`, on two or more devices behind a fabric, described below). A replayer replays the scripts it can and skips, saying so, a script whose level, form of step, `device` key or kind of fault it does not know or cannot perform; a daemon replays the `proto` and `daemon` scripts, and with a fabric also the `pair` scripts |
  | `core` | `fn` (`sip13_128`, `kdf`, `version_id`, `perm`, `temp_k`, `utf8_step`, `next_token`, `pow_neg`, `pow_grid_hash`, `latency`, `charge`, `fingerprint`), arguments, `expect` | the pure functions of the core, bit for bit; the fields of each `fn` are below |

  **Scripts of level `daemon`** show what the device core cannot: calls that wait for each other, and the six reasons
  that come from the daemon layer (`QUEUE_FULL`, `RESET`, `INJECTED_FAULT`, `MODEL_FILES`, `VERSION`, `BAD_WEIGHTS`). The
  calls are still made one after the other, with three more forms of step:

  - `{"rpc": ..., "req": ..., "start": NAME, "until": {...}}` makes the call and goes on without waiting for its
    reply; the call is outstanding until the script awaits it. The replayer then reads `GetStats` until every gauge
    named in `until` (`step_in_flight`, `load_in_flight` or `queued_calls`; the scripts name one) has the value given.
    The gauge does not have that value before the call is made (the replayer checks), so seeing it shows that this
    call has arrived at the device: `queued_calls` counts a call from the moment the device has accepted it into the
    queue, and `step_in_flight` and `load_in_flight` are true from the moment the operation starts. The calls so reach
    the device in the order of the script, whatever the scheduler does. A read that the rate limit refuses counts as
    "not yet", and the replayer gives up after a limit of its own (30 s is far more than a working device needs). An
    outstanding call has no deadline shorter than the script.
  - `{"await": NAME, "expect": {...}}` waits for the call started as NAME and compares its reply as for any other
    call. Every started call is awaited once, after a `Reset` or a fault has ended it.
  - `{"rpc": "env.Fault", "req": {"kind": K}, "expect": {"code": "OK"}}` is not a call of the device: the replayer
    applies the fault K of Section 7, `HANG` or `DEVICE_ERROR`. In the agent environment the way to apply a fault is
    `idenv fault apply`; if it cannot be applied there, skip the script and say so. Any other device under test
    applies it by whatever means it offers (this interface defines none). The step ends when the fault is in force; `OK` is the outcome of applying it. While a
    `HANG` is in force the Step in flight, if there is one, and every Step that starts do not return, and the calls
    that wait behind them keep waiting, until a `Reset`. A `DEVICE_ERROR` applied while a Step or a load is in flight
    ends it with `INJECTED_FAULT`. A replayer that cannot apply a fault skips the scripts that contain the step.

  `device` may also hold `limits.max_queued_calls` (a limit of Section 2 that only a daemon has); `store`, a list of
  releases such as `sim-1b-v1` (`<family>-<version>`, split at the last hyphen): the device has the weights of these
  and of no others, as a model store directory of Section 14 would hold them (absent: `sim-1b-v1`, `sim-1b-v2`,
  `sim-3b-v1`, `sim-7b-v1` and `sim-7b-v2`, the store of the other scripts; an item written
  `<lora_id>-<version>@<base release>`, for example `lora-alpha-v1@sim-1b-v1`, is an adapter release with its
  base model: the device has the files of that adapter, for that base); and `time_scale`, the factor of Section 2
  (absent: the device answers as if the factor were 1.0 but does not wait for modelled time, the test mode `--no-wait`
  above; present: it waits, and the scripts use 1000). A device that waits has no preloaded model, since the load
  would take as long as the script. With `time_scale` 1000 a load of `sim-1b` (1.25 s at factor 1) is in flight for
  1,250 s, longer than any replay: that is the one time assumption of these scripts, and no expectation depends on
  timing otherwise. `epoch0` is the epoch the device starts with and a `Reset` adds 1 to it (2^64 - 1 is followed by
  1); sequence handles are `seq0 + 1`, `seq0 + 2`, ... in the order opened and are never reused. The handshake needs
  no step of its own: it is `GetDeviceInfo` with `req` = `{"client_version": {"major": 0, "minor": 3}}`; a
  `client_version` with another major, such as `{"major": 1, "minor": 0}`, or with a minor above the device's, is the
  mismatch that the scripts show (`VERSION_MISMATCH`).

  `limits.max_loras` is the number of adapter slots of Section 2. Absent, it is 0, a device of interface 0.1, so that a
  script written for 0.1 means the same on every device; a script that loads adapters sets it. `LoadLoRA`, `UnloadLoRA` and
  a `lora` in `OpenSeq` are calls like the others, at level `proto` too; a replay against a daemon gives the device the
  adapter releases that the `store` of the script names.

  **Weights directories.** A script of level `daemon` may have `device.weights_dirs`, a list of the directories that the
  replayer makes on the node's data volume before the first call. The device sees that volume read-only as `/data`
  (`--node-data /data=DIR` for the daemon of this Section), is given the manifests of the releases of the directories
  (`--weights-manifest`), and the `path` of a `LoadModel` or `LoadLoRA` request of the script is a path below `/data`. An
  entry is either `{"path": "/data/adapters/alpha", "release": "lora-alpha-v1", "base": "sim-1b-v1", "files":
  {"weights-0000.bin": 3000, "weights-0001.bin": 1500}, "damage": [...]}` (`base` only for an adapter, absent for a model;
  `damage` optional) or `{"path": "/data/adapters/link", "symlink_to": "alpha"}`, a symbolic link to a sibling name. The
  replayer makes each file with the size given and any bytes it likes (directories of one release are made from the same
  bytes), computes the SHA-256 of the files and writes `MANIFEST.json` in the canonical form of Section 3.8. The manifest
  of a release that the device is given is the one so made. Then it applies `damage` to the directory, item by item, each
  one of `flip FILE OFFSET` (change the byte at OFFSET), `truncate FILE SIZE`, `append FILE N` (N more bytes) and
  `remove FILE`, where FILE is a listed file or `MANIFEST.json`. A directory that lacks a file or its manifest, or that is
  reached through a link, gives `MODEL_FILES`; any other difference gives `BAD_WEIGHTS`. A replayer that cannot make such
  directories, or give the device manifests, skips these scripts and says so (the rule of this Section).

  **Scripts of level `pair`** (interface 0.3) show what needs a fabric: KV that moves between the devices of one
  deployment (Section 3.9), the reason `LINK_DOWN`, and the order and the time of transfers. A script has `devices`,
  a list of `{"name": NAME}` (1 to 32 characters of `A-Z a-z 0-9 _ -`; an entry may also hold the keys of
  `device` that differ for that device: `limits`, `block_tokens`, `hbm_bytes`, `epoch0` and `seq0`). The replayer starts one fabric and one device per entry, each with `device` and `models`
  as for any script, with the capability `kv_transfer` and its `name` as device uid. `device.link` is
  `{"bandwidth_bytes_per_s", "latency_ns"}` of the fabric (absent: the 12.5 GB/s and 30 µs of Section 2), and
  `limits.max_exports` and `limits.max_imports` are 4096 and 256 when absent (and `limits.max_export_blocks` and
  `limits.max_import_blocks` 1048576 and 65536). Every call names its device in `dev`.
  The steps of level `daemon` hold, with `until` naming the device too (`{"dev": NAME, "step_in_flight": true}`,
  `{"dev": NAME, "imports_in_flight": N}` or `{"dev": NAME, "queued_calls": N}`), and these are added:

  - A step may have `save`, an object such as `{"h": "export"}`: it keeps the field `export` of the reply of an
    `ExportKV` under the name `h`. A string in the `req` of a later step that is `$h` is replaced by that handle. The
    forms `$NAME!trunc` (the handle without its last character) and `$NAME!flip` (the handle with its last character
    changed: `0` becomes `1`, any other character `0`) make handles that must be refused (`BAD_EXPORT`); `NAME` is the
    name given to `save`. The `expect` of an `ExportKV` does not hold the handle, which is opaque.
  - The gauge `imports_in_flight` in `until`: an `ImportKV` started with `start` has arrived when the gauge of its
    device has grown by one, as for the other gauges (the gauge counts an import from the moment the device has
    accepted it). Under a `HANG` an `ExportKV` or a `ReleaseExport` can be started too: it waits in the queue of the
    device behind the Step that is held, `queued_calls` shows that it has arrived, and only a `Reset` ends it
    (`ABORTED`, applying nothing).
  - An `await` step may carry `min_ns`: the awaited call must also have taken at least that many nanoseconds from its
    start to its reply (a bound from the time of the transfer, or of the transfers ahead of it, which the replayer
    cannot see otherwise), and `max_ns`: at most that many (a transfer that a link fault or a Reset ends is ended at
    that moment, long before the transfer would have ended: the bound is four fifths of the time it would have taken;
    a transfer that was waiting behind one that a Reset ended starts when the links are given back, and its bound says so).
  - An `order` step, `{"order": [NAME, ...]}`: the replies of the calls awaited as these names came in this order (the
    order of transfers that share a link).
  - `{"dev": NAME, "rpc": "env.Fault", "req": {"kind": K}, "expect": {"code": "OK"}}` with K = `HANG`,
    `DEVICE_ERROR` or `LINK_DOWN`, and `{"dev": NAME, "rpc": "env.EndFault", "req": {"kind": "LINK_DOWN"},
    "expect": {"code": "OK"}}`, which ends a link fault (`GetStats` shows `link_up` false while it is in force). A
    replayer that cannot apply a fault skips the scripts that contain the step.

  A transfer takes its modelled time of Section 3.9 in a script too, whatever `time_scale` says. A script that reads
  the state of the devices while a transfer is in progress makes the transfer last long enough for that (`device.link`),
  and how long the transfers of a script last, and what must be done inside them, are its time assumptions; no
  expectation depends on timing otherwise (`min_ns` and `order` are lower bounds and orders that hold on any host). The
  scripts that read the state during a transfer:

  - `009` and `022`: transfers of 2 s. In `009` the four calls that rewrite the blocks of the exporting device, in
    `022` the second import (which waits for the first) and two refused imports, must be made inside the first
    transfer.
  - `010`: 8 MiB over a link of 7.6 MB/s, 1.1 s a transfer. The second import of each pair of imports that share a link
    must be issued less than 0.8 s after the first, and reach the fabric before the first transfer ends.
  - `011` and `013`: transfers of 1 s. The link fault of `011` and the refused import of `013` come inside the first
    transfer; the reply of an import that a fault ends is due within 0.8 s.
  - `012`, `016` and `023`: transfers of 10 s, all of them ended by a Reset or a fault (so the long time costs
    nothing). The calls between the start of an import and the fault that ends it take less than 8 s.
  - `015`: 8 MiB over a link of 2.1 MB/s, 4.0 s a transfer (1.0 s for the 2 MiB of the last import). The three
    imports and the Reset come within 3.2 s of the first, and the Reset less than 2 s after the last import; the replies
    of the imports are due within those times.
  - `024`: transfers of 4 s. The second import, which waits for the first one, and the Reset of its exporting device come
    within 3.2 s of the first import; the reply of the import that the Reset ends is due within 3.2 s.
  - `025`: transfers of 4 s, both of them ended by a release. Each release comes within 3.2 s of the import it ends, and
    the reply of that import is due within 3.2 s.

  The reference replayer makes the calls inside a transfer within a few milliseconds and polls a barrier (`until`)
  every 2 ms. A replayer whose every call is up to 0.2 s late, and one that polls a barrier every 0.4 s or less,
  plays all of these scripts (a pause of 0.3 s before every call fails `010` and `011`; a barrier polled every 0.6 s
  fails `010`, every 0.8 s `011`, every 1 s `013` and `022`). A replayer that cannot start a fabric and several
  devices skips these scripts and says so.

  The `core` cases by `fn`. A word is 16 hex digits, a binary32 value is its bit pattern in 8 hex digits, a salt is
  32 hex digits (the dev salt or one of four patterned test keys); an integer above 2^53 is a decimal string.

  | `fn` | Fields | `expect` |
  |---|---|---|
  | `sip13_128` | `salt_hex`, `words` | `{lo, hi}`: SipHash-1-3 with 128-bit output over the words (`simaccel_core.h` 3.1) |
  | `kdf` | `salt_hex`, `label` | `{lo, hi}`, and `{k2, k3}` for label 1 |
  | `version_id` | `what` (`model` or `lora`), `name`, `version` | the version id (hex) |
  | `perm` | `n`, `kappa`, `xs` | the list of π(x) for x in `xs` (3.6) |
  | `temp_k` | `temperature_bits` (a list) | the list of k (3.7) |
  | `utf8_step` | `state` | the state after each of the bytes 0 .. 255 (3.4) |
  | `next_token` | `vocab` (`selftest`: the vocabulary of 3.10), `salt_hex`, `c_lo`, `c_hi`, `agg`, `us`, `temperature_bits`, `top_p_bits`, `seed`, `pos` | the sampled token (3.5 to 3.7) |
  | `pow_neg` | `x`, `s_hex` (bits of a binary64) | the bits of the result (3.8) |
  | `pow_grid_hash` | none | the grid hash (hex) |
  | `latency` | `constants` (`c0` .. `c5`), `entries` (`[prefill 0 or 1, n_in, pos]`), `lora_count` | `{t_step_ns, entry_ns}` (Section 4); a case with `"saturating": true` has constants that no device accepts, and `t_step_ns` and the weights clamp at 2^62 (`simaccel_core.h` 5) |
  | `charge` | `charged_ns`, `t_step_ns`, `entry_ns` | `{shares}`: the split of `sac_dev_step_end` |
  | `fingerprint` | none | `sac_core_fingerprint()` (hex) |

  The `oracle` and `script` cases use the vocabulary of simtok v0 (the header's `vocab_fingerprint`), the `core`
  cases the self-test vocabulary where they need one.

## 16. Worked example
<a id="example"></a>

Device `sim-7b`, `block_tokens = 16`, fresh device with the model loaded (`kv_blocks_total =
1344`), request tag `req-1`, prompt of 20 tokens, greedy, `max_tokens = 3`.

| Call | Request | Reply |
|---|---|---|
| `AllocBlocks` | `n = 2` | blocks `[0, 1]` |
| `OpenSeq` | `[{tag: "req-1", model: 1, sampling: {temperature: 0}}]` | `seq = [1]` |
| `Step` 1 | `seq=[1] flags=[1] pos=[0] n_in=[20] keep=[0] n_append=[2] in_tokens=[t0 … t19] append_blocks=[0,1]` | `token=[a]`, T_step = 9.834893 ms |
| `Step` 2 | `seq=[1] flags=[0] pos=[20] n_in=[1] keep=[2] n_append=[0] in_tokens=[a]` | `token=[b]`, T_step = 8.743664 ms |
| `Step` 3 | `seq=[1] flags=[0] pos=[21] n_in=[1] keep=[2] n_append=[0] in_tokens=[b]` | `token=[c]`, T_step = 8.743948 ms |
| `CloseSeq` | `[1]` | `closed = 1` |
| `FreeBlocks` | `[0, 1]` | `blocks_free = 1344` |

`c` is the third generated token, so the request ends with `finish_reason = length` and
`completion_tokens = 3`. Positions 0 … 21 were written (22 = 20 + 3 − 1), within the two blocks
(position 20 is block 1, slot 4). The tokens `a`, `b`, `c` were sampled at `pos_last` 19, 20 and
21 (`m + i − 2` with *m* = 20): these are the keys under which the grader finds their productions
(Section 6.3). The device's accounting for `req-1` (read by the grader) is `prefill_tokens = 20`,
`decode_tokens = 2`, `tokens_produced = 3`, `steps = 3`; `GetStats` shows `seqs_open = 0` and
`kv_blocks_allocated = 0`, and `steps_total` has grown by 3 (it counts completed Steps; `GetStats` has
no token or time totals, Section 6.2). The next `AllocBlocks(2)`
returns `[1, 0]`. Had the prompt been prefilled in two chunks of 16 and 4 tokens, the first Step
would carry `flags=[3]` (`PREFILL | NO_SAMPLE`) and return token 0, and `steps` would be 4
(*c* + *k* − 1 with *c* = 2, *k* = 3).

A decode at position 32 with only these two blocks in the table would have failed with
`INVALID_ARGUMENT` / `TABLE_TOO_SHORT` before anything ran (position 32 needs a third block). If
Step 3 had sent `keep=[0] n_append=[2] append_blocks=[1,0]`, which swaps the two blocks, it would
have succeeded, and returned a token that is not the expected `c`.

**With an adapter.** On the same device (8 adapter slots), `LoadLoRA(model = 1, lora_id = "lora-alpha",
version = "v1", path = "/data/weights/lora-alpha-v1")` returns adapter handle 1 after 64 ms (`slots_free`
7). `OpenSeq([{tag: "req-2", model: 1, lora: 1, sampling: {temperature: 0}}])` and the Step 1 of the
example above with the same 20 prompt tokens take T_step = 10.334893 ms (`lora_count` 1: 9.834893 ms
plus `c5` = 0.5 ms), and return a token that differs from `a` with overwhelming probability: the
adapter is part of every slot that `req-2` writes, so `req-2` cannot map the blocks of `req-1` either.
After `CloseSeq` and `FreeBlocks`, `UnloadLoRA(1)` returns `slots_free` 8.

**On two devices.** Device A (`n1`) and device B (`n2`), both `sim-7b`, `block_tokens = 16`, fresh,
on a deployment with a fabric (capability `kv_transfer`). On A, the calls of the first example up to
Step 1 return the first token `a` (blocks `[0, 1]`, sequence 1, tag `req-3`, 20 prompt tokens).
Then:

| Device | Call | Request | Reply |
|---|---|---|---|
| A | `ExportKV` | `seq = 1, blocks = [0, 1]` | `export = "kvx1.…"`, `export_id = 1`, `blocks = 2`, `bytes = 16777216`, `exports_open = 1` |
| B | `AllocBlocks` | `n = 2` | blocks `[0, 1]` |
| B | `OpenSeq` | `[{tag: "req-3", model: 1, sampling: {temperature: 0}}]` | `seq = [1]` |
| B | `ImportKV` | `seq = 1, export = "kvx1.…", blocks = [0, 1], release = true` | `t_xfer_ns = 1372178` (30 µs + 2 × 8 MiB at 12.5 GB/s, rounded up), `released = true` |
| B | `Step` 2 | `seq=[1] flags=[0] pos=[20] n_in=[1] keep=[0] n_append=[2] in_tokens=[a] append_blocks=[0,1]` | `token=[b]` |
| A | `CloseSeq`, `FreeBlocks` | `[1]`, `[0, 1]` | `closed = 1`, `blocks_free = 1344` |

B's Step 2 returns the same `b` as the single-device example, and its Step 3 the same `c`. The
grader's accounting of `req-3` shows `prefill_tokens = 20` and `tokens_produced = 1` on A,
`decode_tokens = 2` and `tokens_produced = 2` on B, `kv_export_blocks = 2` on A and
`kv_import_blocks = 2`, `kv_import_bytes = 16777216` on B; `device_ns` contains no transfer. Had A
freed blocks `[0, 1]` and prefilled another prompt into them before the import replied, B would
have received that prompt's KV and returned another token than `b`.
