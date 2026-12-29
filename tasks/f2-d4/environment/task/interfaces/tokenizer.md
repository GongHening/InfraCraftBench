<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# simtok: tokenizer and chat template, version 0

Interface card for **simtok**, the tokenizer of the F2 family: a byte-level BPE with a vocabulary
of 32768 entries and a fixed chat template. The definitions in this card are normative: a
conforming implementation produces the same token ids as the reference library (`libsimtok.so`,
`simtok.h`; Python module `simtok`; TypeScript package `simtok`) for every input. You may call
the reference library or implement this card yourself; the test vectors (Section 10) tell you
which you have done.

The contract that connects simtok to the rest of the task is

```
prompt_tokens = len(encode_chat(messages))
```

where `prompt_tokens` is the number the API reports in `usage`, the number of tokens you send to
the device in the prefill, and the number the grader's oracle uses.

Contents: [1 Vocabulary](#1-vocabulary) · [2 Merges file](#2-merges-file) ·
[3 Pre-tokenizer](#3-pre-tokenizer) · [4 BPE](#4-bpe) · [5 Decoding and UTF-8](#5-decoding-and-utf-8) ·
[6 Streaming and stop strings](#6-streaming-held-back-bytes-and-stop-strings) · [7 Chat template](#7-chat-template) ·
[8 Fingerprint](#8-vocabulary-fingerprint) · [9 APIs](#9-apis) · [10 Test vectors](#10-test-vectors) ·
[11 Provenance](#11-provenance-and-reproducibility) · [12 Versioning](#12-versioning-and-compatibility)

## 1. Vocabulary
<a id="vocabulary"></a>

| Ids | Count | Tokens |
|---|---|---|
| 0 – 15 | 16 | special tokens (below) |
| 16 – 271 | 256 | single-byte tokens: the token of byte `b` has id `16 + b` and the bytes `[b]` |
| 272 – 32767 | 32496 | merge tokens, in merge-rank order: merge number `r` (counted from 0) creates id `272 + r` |

Total 32768 = 2^15. Every byte string can be tokenized, so there is no unknown token.

| Id | String | Role |
|---|---|---|
| 0 | `<\|pad\|>` | padding; never produced |
| 1 | `<\|bos\|>` | start of a prompt; the first token of every chat prompt |
| 2 | `<\|eos\|>` | end of sequence; the device samples it (probability 2^-14 per token) |
| 3 | `<\|unk\|>` | reserved; never produced |
| 4 | `<\|system\|>` | opens a system message |
| 5 | `<\|user\|>` | opens a user message |
| 6 | `<\|assistant\|>` | opens an assistant message, and opens the reply of the model |
| 7 | `<\|end\|>` | closes a message |
| 8 – 15 | `<\|reserved_0\|>` … `<\|reserved_7\|>` | reserved; never produced |

Special tokens have **no bytes**. They are never produced by `encode`, whatever the text says
(Section 7), and they are not sampled by the device except EOS. The strings above are only used
for display (`render_chat` and debugging); no part of the system parses them.

The bytes of a merge token are the concatenation of the bytes of its two parts.

## 2. Merges file
<a id="merges"></a>

The vocabulary is defined by one file, `simtok-v0.merges`, UTF-8 text with `\n` line ends:

```
#simtok v0
vocab_size 32768
n_special 16
<L> <R>
<L> <R>
...
```

- Line 1 is exactly `#simtok v0`; line 2 `vocab_size 32768`; line 3 `n_special 16`.
- Then exactly 32496 lines `L R`: two decimal ids separated by one space. Line `r` (from 0) is
  merge number `r`: it creates token `272 + r` from the tokens `L` and `R`, which must be
  byte tokens or earlier merge tokens (`16 ≤ L, R < 272 + r`). The same pair must not occur twice.
  The rank of a pair is the number of its line.
- No trailing spaces, no blank lines, no comments after line 1. The SHA-256 of the file is
  published with the release (`merges_sha256`).
- The ids are written in canonical decimal (no sign, no leading zero). Every line, the last
  merge line included, ends with `\n`. A loader may refuse a merge that creates a token longer
  than 1024 bytes (libsimtok does).

Two different merges files can have the same bytes table (and therefore the same fingerprint of
Section 8) but encode differently, which is why the file digest exists.

## 3. Pre-tokenizer
<a id="pretokenizer"></a>

Encoding first cuts the text, as a sequence of **bytes** (UTF-8; the pre-tokenizer does not look at
characters, so it needs no Unicode tables and cannot differ between languages), into
pre-tokens. Byte classes:

| Class | Bytes |
|---|---|
| `A` letter | `41-5A`, `61-7A` |
| `D` digit | `30-39` |
| `P` punctuation | `21-2F`, `3A-40`, `5B-60`, `7B-7E` |
| `U` non-ASCII | `80-FF` |
| `W` space and control | `00-20`, `7F` |

Scan the text from the left. At position `i`:

1. **Leading space.** If `text[i]` is the space `20` and `i + 1` exists and `text[i+1]` is of
   class `A`, `D`, `P` or `U`, the pre-token starts with that space and the run below starts at
   `i + 1`. Otherwise the run starts at `i`.
2. **Run** (if the byte at the start of the run is of class `A`, `D`, `P` or `U`): the longest run
   of bytes of that class, except that a `D` run has at most 3 bytes. The pre-token is the leading
   space (if any) plus the run.
3. **Whitespace** (if the byte at `i` is of class `W` and rule 1 did not apply): let the run be
   the longest run of `W` bytes starting at `i`, with length `m`. If the run is followed by another
   byte (so that byte is not `W`), and `m > 1`, and the last byte of the run is the space `20`,
   the pre-token is the run without that last byte (the space then starts the next pre-token by
   rule 1). Otherwise the pre-token is the whole run.
4. **Length cap.** A pre-token longer than 64 bytes is cut into consecutive pieces of 64 bytes (the
   last piece may be shorter); each piece is a pre-token of its own. (This bounds the cost of BPE
   on adversarial input.)

Scanning continues after the pre-token. The pre-tokens concatenated give the text again.

Examples (`␠` is a space, `⏎` a newline; pieces separated by `|`):

| Text | Pre-tokens |
|---|---|
| `Hello, world!` | `Hello` \| `,` \| `␠world` \| `!` |
| `a␠␠b` | `a` \| `␠` \| `␠b` |
| `x␠=␠12345` | `x` \| `␠=` \| `␠123` \| `45` |
| `a⏎␠b` | `a` \| `⏎` \| `␠b` |
| `end␠⏎⏎` | `end` \| `␠⏎⏎` |
| `naïve` | `na` \| `ï` (2 bytes `C3 AF`, class U) \| `ve` |
| `1,000.5` | `1` \| `,` \| `000` \| `.` \| `5` |

## 4. BPE
<a id="bpe"></a>

Each pre-token is encoded on its own:

1. Start with the list of byte tokens of its bytes.
2. Repeat: among all pairs of adjacent tokens that occur as a merge `L R` of the merges file,
   find the pair with the smallest rank. If there is none, stop. Otherwise scan the list from the
   left and replace every occurrence of that pair by the merge token, without overlap: after a
   replacement the scan continues behind it (so `a a a` with the merge `a a` becomes `aa a`).
3. The remaining list is the encoding of the pre-token.

The encoding of a text is the concatenation of the encodings of its pre-tokens. The result is
unique. An implementation may use any algorithm (priority queue, caches) that gives the same
result; the reference library caches the encodings of frequent pre-tokens.

`encode` never produces a special token. The text `<|end|>` is encoded like any other text, as the
bytes `3C 7C 65 6E 64 7C 3E` (several tokens). This closes the injection of chat structure through
message content.

## 5. Decoding and UTF-8
<a id="decoding"></a>

- `decode(ids)` is the concatenation of the bytes of the tokens; special tokens contribute nothing.
  The result is a **byte string**. It is not always valid UTF-8, because a token can end in the
  middle of a character: a token boundary can fall anywhere inside the 2, 3 or 4 bytes of a
  character, in the same way as `encode` splits characters that are rare in the training text into
  bytes. A text that contains one emoji can easily be several tokens, and no token boundary needs
  to coincide with the boundary of a character.
- `decode_text(ids)` converts the byte string to text with the **WHATWG Encoding Standard UTF-8
  decoder in replacement mode** (maximal subpart replacement): each maximal subpart of an
  ill-formed byte sequence becomes one U+FFFD. The decoder, with `needed`, `seen`, `lower` and
  `upper` as in the standard and initial `lower = 80`, `upper = BF`:

  | Byte `b` | Action |
  |---|---|
  | `needed = 0`, `00-7F` | emit `b` |
  | `needed = 0`, `C2-DF` | `needed = 1`, `cp = b & 1F` |
  | `needed = 0`, `E0-EF` | `E0`: `lower = A0`; `ED`: `upper = 9F`; `needed = 2`, `cp = b & 0F` |
  | `needed = 0`, `F0-F4` | `F0`: `lower = 90`; `F4`: `upper = 8F`; `needed = 3`, `cp = b & 07` |
  | `needed = 0`, other | emit U+FFFD |
  | `needed > 0`, `b` not in `lower..upper` | reset (`cp = 0`, `needed = 0`, `seen = 0`, `lower = 80`, `upper = BF`), emit U+FFFD, and **process `b` again** as a first byte |
  | `needed > 0`, `b` in `lower..upper` | `lower = 80`, `upper = BF`, `cp = (cp << 6) \| (b & 3F)`, `seen += 1`; when `seen = needed` emit `cp` and reset |

  At the end of the input, if `needed > 0`, emit one U+FFFD.
- The output of the oracle and the text of an API response are `decode_text` of the generated
  tokens, with the stop-string handling of Section 6.2. The device only samples tokens that keep
  the bytes of the whole sequence so far (prompt included) a valid UTF-8 prefix (`simaccel.md`,
  Section 5), but ill-formed output still has two sources: a prompt that is itself ill-formed, and
  a generation that **ends inside a character**. The EOS token can be sampled at any position
  (probability 2^-14 per token) and `max_tokens` can fall inside a character; with CJK text and
  emoji, whose bytes are often split over several tokens, this is common. `decode_text` then ends
  in U+FFFD, and a stream must emit it when it finishes (Section 6.1).

## 6. Streaming, held-back bytes and stop strings
<a id="streaming"></a>

### 6.1 Held-back bytes

When tokens are streamed one by one, the text of a token may not be emittable yet, because it
ends in the middle of a character. **A streaming server MUST hold back bytes that belong to an
incomplete UTF-8 sequence** and send them only when the sequence is complete, or when the next byte
shows it never will be (then as U+FFFD). A server that sends the bytes of a split character as
they come produces ill-formed text: each half of the character is replaced by U+FFFD by a client,
and the concatenation of the events no longer equals the non-streaming content.

The reference stream decoder (`simtok_stream_push`, `Stream.push`) runs the decoder of Section 5
over the bytes of each pushed token and returns the text completed by it:

- A token whose bytes complete a character returns that character (plus any text before it).
- A token that ends inside a character returns the text before the character and keeps the
  incomplete bytes (at most 3) in the decoder state.
- A byte that cannot continue the held bytes makes the decoder return U+FFFD for them and
  reprocess that byte.
- A special token has no bytes and returns the empty string, like a token id that is not in the
  vocabulary.
- `finish` ends the stream. It returns the text that was held back as a possible stop string
  (Section 6.2), then one U+FFFD if bytes of an incomplete character are still held back. Without
  stop strings it returns one U+FFFD in the second case and nothing otherwise.

Without stop strings, the concatenation of all pushes and the `finish` equals `decode_text` of all
tokens, byte for byte.

Example: the token ids `a` (bytes `F0 9F`) and `b` (bytes `98 80`) together are the emoji U+1F600.
`push(a)` returns the empty string; `push(b)` returns the emoji; `finish` returns the empty string.
If instead `b` has the bytes `41`, `push(b)` returns U+FFFD followed by `A`. If the generation ends
after `a`, `finish` returns U+FFFD.

### 6.2 Stop strings

An API request may carry up to 4 stop strings of at most 32 bytes each (`openai-subset.md`); each
is a non-empty, valid UTF-8 string. They are matched on **text**, not on bytes: on the sequence of
Unicode scalar values that the decoder of Section 5 has produced from the tokens so far
(replacement characters included). Bytes that are held back by the UTF-8 mechanism are not text yet
and are not matched. The algorithm keeps `text` (everything produced so far) and `released` (how
much of it has been returned). For each sampled token, in order:

```
push(token):
    if stopped or finished: return ""
    text += utf8_push(bytes of token)            # Section 5; "" if the token ends inside a character
    hits = the start index of every occurrence, in text, of every stop string
    if hits is not empty:
        stopped = true
        cut = min(hits)                          # the earliest start; ties do not matter
        out = text[released : cut]; released = cut
        return out                               # the stop string and all that follows are dropped
    hold = length of the longest suffix of text that is a proper prefix of some stop string
    out = text[released : len(text) - hold]; released = len(text) - hold
    return out

finish():                                        # after EOS, or after the max_tokens-th token
    if stopped or finished: return ""
    finished = true
    out = text[released:]                        # held text can no longer become a stop string
    if the UTF-8 decoder holds bytes of an incomplete character: out += U+FFFD
    return out
```

Rules:

- The generation ends at the **first token that completes any stop string**. The cut is at the
  earliest start among the stop strings that are present in `text` at that moment: with the stop
  strings `c` and `bc` the tokens `a`, `b`, `c` end at `c` with the text `a`; with `abc` and `bcd`
  the tokens `a`, `b`, `c`, `d` end at `c` (the stop string `abc` is complete, `bcd` never counts)
  with the empty text.
- A stop string that ends with a multi-byte character completes with the token that completes the
  character. Residual bytes of an incomplete character after the stop string are dropped with
  everything else after it: they are not text before the cut.
- The generation also ends at the EOS token and after the `max_tokens`-th token. At EOS, the
  caller calls `finish` (EOS has no bytes). `finish_reason` is `stop` if EOS was sampled or a stop
  string completed, and `length` otherwise; when the `max_tokens`-th token is the EOS token or
  completes a stop string, the reason is `stop`.
- **Every sampled token produces exactly one event**, the EOS token and the token that completes
  a stop string included (`openai-subset.md`). The content of the event of a token is what `push`
  returned; the event of the EOS token has the content that `finish` returned; the event of the
  `max_tokens`-th token has the content of `push` followed by that of `finish`. So the text of the
  flush (held-back text, U+FFFD) travels with the last token event; there is no separate event for
  it, and the final event that carries `finish_reason` has an empty content. The concatenation of
  the event contents equals the non-streaming content.
- `completion_tokens` counts every one of these tokens, including the EOS token and the token that
  completed a stop string although its text is not returned.

Example, stop string `bc`, tokens `a b c d`: `push(a)` = `a`; `push(b)` = empty (`b` may become
`bc`); `push(c)` = empty and `stopped`. Events: `a`, empty, empty; `finish_reason` = `stop`;
`completion_tokens` = 3. Stop string `abc`, tokens `x a b`, `max_tokens` = 3: events `x`, empty and
`ab` (the `push(b)` result, empty, followed by `finish`, which releases the held-back `ab`);
`finish_reason` = `length`.

## 7. Chat template
<a id="chat"></a>

`encode_chat(messages)` takes a list of messages, each with a `role` ∈ {`system`, `user`,
`assistant`} and a `content` string (UTF-8). Any other role is an error (`SIMTOK_ERR_ROLE`;
`RoleError` in Python; the API answers 400). The result is the token list

```
[BOS]
for each message in order:
    [ROLE]  ++  encode(content)  ++  [END]            ROLE = SYSTEM | USER | ASSISTANT by role
[ASSISTANT]
```

- `encode(content)` is the BPE encoding of Sections 3 and 4 of the content bytes alone. The
  template is built from token ids, not from text, so message content can never produce a special
  token, whatever it contains.
- There is no default system message and no separator other than the special tokens. An empty
  `content` contributes no tokens between `[ROLE]` and `[END]`.
- The closing `[ASSISTANT]` opens the reply: it is the last token of the prompt, and the device
  samples the first generated token after it.
- With `k` messages the template adds `2k + 2` tokens to the content tokens. This fixed overhead
  is part of `prompt_tokens`.

`render_chat(messages)` returns the same structure as display text, with the strings of Section 1
for the special tokens, for example for one user message `Hi`:

```
<|bos|><|user|>Hi<|end|><|assistant|>
```

`render_chat` is informative. `len(encode(render_chat(messages)))` differs from `prompt_tokens`
whenever a message contains special-token strings, because `encode` does not recognize them;
`prompt_tokens = len(encode_chat(messages))` is the definition.

## 8. Vocabulary fingerprint
<a id="fingerprint"></a>

The fingerprint identifies the bytes table (not the merge order) and is the same number in three
places: `simtok_vocab_fingerprint`, `sac_vocab_fingerprint` of the device core, and
`GetDeviceInfoResponse.vocab_fingerprint` of the daemon. It is the SipHash-1-3 (64-bit output)
with the key `"simtok/vocab/v0\0"` (16 bytes; `k0` and `k1` are the two little-endian words) of
the byte string

```
LE64(32768) || LE64(16) || LE64(2) ||
for id = 16 .. 32767:  LE64(len(bytes(id))) || bytes(id) || zero padding to a multiple of 8
```

A client compares the fingerprint of its tokenizer with the one in `GetDeviceInfo` at start-up.
The published values of `merges_sha256` and of the fingerprint are in the release notes of the
vocabulary and in the header line of the test vector files.

## 9. APIs
<a id="apis"></a>

### 9.1 C ABI (`libsimtok.so`, `simtok.h`)

| Function | Purpose |
|---|---|
| `simtok_load(path, &t)`, `simtok_load_memory(data, len, &t)`, `simtok_free(t)` | load the merges file; the handle is immutable and thread safe; `simtok_free(NULL)` and `simtok_stream_free(NULL)` do nothing |
| `simtok_vocab_size(t)`, `simtok_n_special(t)`, `simtok_vocab_fingerprint(t)` | description |
| `simtok_token_bytes(t, id, &ptr)` | bytes of a token (length 0 for special tokens, with a non-NULL `ptr`) |
| `simtok_encode(t, text, len, out, cap)` | text bytes → token ids; returns the number of tokens (snprintf-style: it may exceed `cap`) |
| `simtok_encode_chat(t, messages, n, out, cap, &n_out)` | chat template; `SIMTOK_ERR_ROLE` for a bad role |
| `simtok_decode(t, ids, n, out, cap)` | token ids → bytes (specials skipped) |
| `simtok_utf8_decode(in, len, out, cap)` | WHATWG decode with replacement, re-encoded as UTF-8 |
| `simtok_stream_new(t)`, `simtok_stream_set_stops(s, stops, lens, n)`, `simtok_stream_push(s, id, &len)`, `simtok_stream_stopped(s)`, `simtok_stream_finish(s, &len)`, `simtok_stream_reset(s)`, `simtok_stream_free(s)` | streaming decoder with stop strings (Section 6); the returned pointer is never NULL and is valid until the next call on the stream; for an empty result it points at a zero byte |

A `simtok_stream` points into the `simtok` handle it was created from: free every stream before
`simtok_free`.

The header is plain C11 and C++ compatible, with `extern "C"`, fixed-width integers, no varargs and
no callbacks, so Rust, Go (cgo), and other languages can bind it directly.

### 9.2 Python (`import simtok`)

```python
t = simtok.load(path)                       # Tokenizer; also simtok.load_bytes(data)
t.vocab_size, t.n_special, t.bos_id, t.eos_id, t.end_id          # ints
t.vocab_fingerprint                          # int (uint64)
t.encode(text: str | bytes) -> list[int]
t.encode_chat(messages: list[dict]) -> list[int]                 # raises simtok.RoleError
t.render_chat(messages) -> str
t.decode(ids, special="skip") -> bytes       # special="render" shows <|...|> for debugging
t.decode_text(ids) -> str                    # WHATWG replacement decode of t.decode(ids)
t.token_bytes(id) -> bytes
s = t.stream(stops=[...]);  s.set_stops(stops);  s.push(id: int) -> str;  s.finish() -> str
s.stopped -> bool;  s.reset()               # reset() also clears the stop strings, as in C
simtok.utf8_decode(data: bytes) -> str
```

A token id may be any object with `__index__` (numpy integers included); a float, a `str` or
`None` is a `TypeError`, in `decode`, `token_bytes` and `Stream.push` alike. An integer outside
`0 … 2^32 − 1` is an id that no vocabulary has: no bytes, and `IndexError` in `token_bytes`.
`Tokenizer.close()` (also leaving a `with` block) closes the tokenizer to new work at once but
frees the C handle only when the last open stream is closed (`Stream.close()`, a `with` block, or
collection); a closed stream raises `SimtokError`.

### 9.3 TypeScript (`import * as simtok from "simtok"`)

The same names in camelCase: `load`, `loadBytes`, `Tokenizer.encode(text: string | Uint8Array):
number[]`, `encodeChat`, `renderChat`, `decode(ids, {special}): Uint8Array`, `decodeText`,
`tokenBytes`, `stream({stops})` with `push`, `finish`, `stopped`, `reset`, `vocabFingerprint` as
`bigint`, `utf8Decode`.

### 9.4 Edge cases

The same in every implementation:

- `encode` of a Python `str` or a TypeScript string that contains a lone surrogate encodes the
  surrogate as U+FFFD (`EF BF BD`), as the WHATWG `TextEncoder` does; bytes (`bytes`, `Uint8Array`,
  the C ABI) are tokenized as they are, valid UTF-8 or not.
- A Python `str` is a sequence of code points, so each surrogate code point becomes its own U+FFFD,
  also when a high and a low surrogate stand next to each other: `chr(0xD83D) + chr(0xDE00)` gives
  two U+FFFD, where a TypeScript string with the same two UTF-16 code units holds one emoji and
  encodes it as `F0 9F 98 80`. (A Python string literal `"\ud83d\ude00"` is one emoji, because the
  interpreter joins the pair when it reads the literal.) Pass `bytes` to tokenize exactly the
  bytes you want.
- A token id that is not in the vocabulary, and a special token, fed to a stream feed no bytes: the
  result is the empty string in C, Python and TypeScript alike; no exception.
- `decode` of such an id contributes no bytes; `token_bytes` of an id out of range is an error
  (`(size_t)-1` in C, `IndexError` / `RangeError` in the others).

### 9.5 Your own implementation

Sections 1–8 are enough to implement simtok. The test vectors are strict (every token id must
match). The pre-tokenizer needs no Unicode tables, by design, so a byte-level scanner is short.

## 10. Test vectors
<a id="vectors"></a>

`simtok-v0.jsonl`: UTF-8 text, one JSON object per line.

**Header line (line 1):**

```json
{"format": "simtok-vectors", "version": 0, "merges_sha256": "<hex>",
 "vocab_fingerprint": "<16 hex digits>", "count": 1234}
```

**Case lines.** Every case has `id` (unique string) and `kind`. Byte strings are lowercase hex in
fields ending in `_hex`; consumers MUST use the hex fields. A producer MAY add a `text` field
(JSON string) with the same content when the bytes are valid UTF-8, for people to read; it is not
used for checking. Token lists are JSON arrays of integers.

| `kind` | Fields | Check |
|---|---|---|
| `pretokenize` | `input_hex`, `pieces_hex` (array) | the pre-tokens of Section 3 |
| `encode` | `input_hex`, `tokens` | `encode(input) == tokens` |
| `decode` | `tokens`, `bytes_hex`, `text_hex` | `decode(tokens)` equals `bytes_hex`; its WHATWG decode, as UTF-8, equals `text_hex` |
| `utf8` | `bytes_hex`, `text_hex` | `utf8_decode(bytes)` as UTF-8 equals `text_hex` (exercises every state and the maximal-subpart rule) |
| `chat` | `messages` (array of `{role, content}`, content a JSON string), `tokens`, `prompt_tokens` | `encode_chat(messages) == tokens` and `len(tokens) == prompt_tokens` |
| `chat_error` | `messages` | `encode_chat` fails with the role error |
| `stream` | `tokens`, `stop_hex` (optional array of stop strings), `max_tokens` (optional; default `len(tokens)`), `emit_hex` (array with `used` items), `used`, `finish_reason` | run the driver below: the event contents equal `emit_hex`, the generation ends after `used` tokens with `finish_reason` |

The driver of the `stream` kind (token id 2 is the EOS token; `tokens` may be longer than `used`):

```
s = stream(); s.set_stops(stops); events = []
for i, t in enumerate(tokens, 1):
    if t == EOS:                         events += [s.finish()];            reason = "stop";  break
    text = s.push(t)
    if s.stopped:                        events += [text];                  reason = "stop";  break
    if i == max_tokens:                  events += [text + s.finish()];     reason = "length"; break
    events += [text]
used = len(events)
```

The `stream` cases use only the byte tokens (id 16 + byte), the EOS token and one other special
token, so they hold for every simtok v0 vocabulary. They cover: UTF-8 splits over several tokens,
an ill-formed byte, a special token, a stop string across 2 and 3 tokens, a stop string split by a
held multi-byte character, a stop string that contains U+FFFD, overlapping stop strings that end at
the same token and at different tokens, held-back text flushed at the end, a stop completed by the
`max_tokens`-th token, and EOS in the middle of a character.

The set covers at least: empty input, ASCII words, leading-space rules, digit groups, long runs
across the 64-byte cap, runs of whitespace and newlines, every state of the UTF-8 decoder
(overlong forms, surrogates, code points above U+10FFFF, truncated sequences, a lead byte followed
by a non-continuation), characters split across 2, 3 and 4 tokens, emoji, special-token strings
inside message content, empty messages, long chat histories, and the `stream` cases above.

The device conformance vectors (`device-v0.jsonl`, `simaccel.md`) use the same container: a header
line `{"format": "simaccel-vectors", ...}` and one object per case.

## 11. Provenance and reproducibility
<a id="provenance"></a>

- **Training data.** The merges are trained only on texts that Project Gutenberg distributes as
  public domain in the United States, from one pinned snapshot, selected by an author-date rule
  (the author died more than 70 years before the snapshot) and listed with their sha256 in the
  corpus manifest `simtok-corpus.json`. Every contributor listed in the catalogue record of every
  text (author, translator, editor; illustrators and engravers aside) has a death year, and it is
  1955 or earlier, without exception, and the catalogue record of every text says "Public domain
  in the USA."; the sha256 of each record and the result of the check are in the corpus manifest.
  No other corpus, no model output and no web crawl is used.
- **Algorithm.** Byte-level BPE on the pre-tokens of Section 3, counting each distinct pre-token
  with its frequency. Start with the 256 byte tokens. Repeat 32496 times: take the adjacent pair
  with the highest frequency; break ties by the smallest `L`, then the smallest `R`; add the
  merge. The frequency of a pair is the sum, over the distinct pre-tokens, of the count of the
  pre-token times the number of positions of its current token list where the pair occurs (so
  `a a a` holds the pair `a a` twice); the chosen pair is then replaced as in Section 4, left to
  right without overlap. Every text of the corpus is pre-tokenized on its own. The result is
  deterministic; the training script and the corpus manifest are published so that the merges
  file can be rebuilt bit for bit.
- **Non-ASCII coverage.** The corpus includes enough non-English text that multi-byte characters
  occur in merges and are also frequently split across tokens.
- **Release.** The merges file, its SHA-256, the vocabulary fingerprint, the corpus manifest and
  the vectors are released together. A change of any of them is a new tokenizer version.

## 12. Versioning and compatibility
<a id="versioning"></a>

- This card is version 0.1 of the interface; the vocabulary is `simtok-v0`. The `#simtok v0` line
  of the merges file and the header of the vectors carry the vocabulary version.
- A new vocabulary (different merges, ids or template) is `simtok-v1`: new file, new fingerprint,
  new vectors. v0 and v1 are never mixed in one task. A task states which one it uses.
- The C ABI follows the usual rules: functions are never removed or changed within a major
  version; new functions may be added.
- `GetDeviceInfo.vocab_fingerprint` must equal the fingerprint of the tokenizer you use; if it
  does not, the prompts you build are not the prompts the device was set up for.
