<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Releases, templates and stop strings (halyard-release-catalog/1)

`release-catalog.json` in this directory is the machine-readable and normative form of this card.
It is the single source of truth for release names, chat templates, tokenizer versions and default
stop strings. Every component that renders a prompt, computes a cache key, reports usage, labels a
metric, bills a unit or counts tokens in an SDK derives these values from the catalog (copied into
the build); hard-coded copies are not allowed to disagree with it.

## 1. Names

| Kind | Grammar | Examples |
|---|---|---|
| model release | `<model_id>-<version>`, SimAccel name grammar (Section 2.1 of `simaccel.md`), cut at the last hyphen | `sim-7b-v1`, `sim-7b-v2` |
| adapter release | `<lora_id>-<version>`, same grammar | `support-r5`, `support-r6` |
| alias | family name | `sim-7b` |
| adapter alias | `<alias>:<adapter name>` | `sim-7b:support` |
| template | `hy-chat/<n>` | `hy-chat/1`, `hy-chat/2` |
| tokenizer | `simtok-v0` | |

Canonical release ids are exactly the `release` strings of the catalog. Spellings such as
`sim-7b/v2`, `sim-7b:v2`, `v2`, `2`, `SIM-7B-V2` or `sim-7b@2` are not release ids: an external
interface never emits them and the rollout API rejects them (`rollout.md`). SimAccel is called with
`model_id` and `version` from the catalog (`LoadModel("sim-7b", "v2", path)`), adapters with
`lora_id` and `version` (`LoadLoRA(model, "support", "r6", path)`).

## 2. Releases

| Release | Template | Tokenizer | Default stops | Adapter of `support` |
|---|---|---|---|---|
| `sim-7b-v1` | `hy-chat/1` | `simtok-v0` | `"\n\n"` | `support-r5` |
| `sim-7b-v2` | `hy-chat/2` | `simtok-v0` | `"\n\n"`, `"。"` (U+3002) | `support-r6` |

Both releases have the latency constants, KV bytes per token (512 KiB) and context (8192) of
`sim-7b`; their weights differ, so the device produces different tokens for the same prompt
(`simaccel.md` Section 1.1). An adapter release belongs to exactly one base release: a request
for `sim-7b:support` served by `sim-7b-v2` uses `support-r6`, never `support-r5`.

The default stop string `。` of `sim-7b-v2` is a property of that release's generation config. The
simulated device produces pseudo-random text, and the ideographic full stop occurs in it often
enough that a platform which applies the wrong release's stops produces visibly different output.

## 3. Templates

A template turns `messages` (roles `system`, `user`, `assistant`; UTF-8 string content) into token
ids. `enc(x)` is `encode` of `tokenizer.md` Sections 3-4 applied to the UTF-8 bytes of `x`; `BOS`,
`EOS`, `SYSTEM`, `USER`, `ASSISTANT`, `END` are the special token ids 1, 2, 4, 5, 6, 7. Template
fields of the catalog:

| Field | Meaning |
|---|---|
| `bos` | emit `BOS` first |
| `default_system` | if not null and the first message is not a `system` message (or there is no message), emit `SYSTEM enc(default_system) END` right after `BOS` |
| `clean` | content transformations applied, in order, to the content **bytes** of every message before `enc` |
| `eos_after_assistant` | after the `END` of every `assistant` message, emit `EOS` |
| `generation_prompt` | the role token that ends the prompt (`ASSISTANT`) |

Clean steps, defined on bytes, not on characters:

- `crlf_to_lf`: every occurrence of the two bytes `0D 0A` becomes the single byte `0A` (scanning left
  to right without overlap; a lone `0D` stays).
- `strip_trailing_ascii_whitespace`: remove trailing bytes while the last byte is one of `20`, `09`,
  `0A`, `0D`. Nothing else is whitespace here: U+00A0, U+2028, U+3000, U+0085 and `1F` stay.

No template applies Unicode normalization (NFC, NFKC) and none recognizes special-token strings
such as `<|end|>` in content: they are ordinary text (`tokenizer.md` Section 4).

```
hy-chat/1:  BOS  { ROLE(m) enc(m.content) END }*  ASSISTANT
hy-chat/2:  BOS  [ SYSTEM enc("You are Halyard, a concise assistant.") END ]
                 { ROLE(m) enc(clean(m.content)) END [EOS if m.role == assistant] }*  ASSISTANT
```

`hy-chat/1` is identical to `encode_chat` of `tokenizer.md` Section 7. `prompt_tokens` of a
request is the length of its rendering with the template of the served release. Examples (token
ids for `simtok-v0`):

- `[{"role":"user","content":"Hi"}]`, `hy-chat/1` → `[1, 5, 88, 121, 7, 6]` (6 tokens).
- the same messages, `hy-chat/2` → `[1, 4] + enc("You are Halyard, a concise assistant.") + [7, 5, 88, 121, 7, 6]`.
- `[{"role":"user","content":"Hi \r\n"}]`, `hy-chat/2`: the content bytes become `Hi`.
- `[{"role":"user","content":"Hi　"}]`, `hy-chat/2`: the content keeps `E3 80 80`.

## 4. Stop strings

Effective stop strings of a request = the default stops of the served release, in catalog order,
followed by the request's `stop` strings (a string or a list) in request order, with exact
duplicates removed (the first occurrence stays). More than 4 effective stop strings, an empty
string, a string longer than 32 bytes or invalid UTF-8 is a 400 `invalid_request`. Matching follows
`tokenizer.md` Section 6.2 (text-level, across tokens, held-back bytes).

## 5. Serving tuple

The serving tuple of a request is `(release, adapter release or "-", template, tokenizer)`. It is
resolved once, at admission (`halyard-api.md` Section 3), and pinned for the whole request.
