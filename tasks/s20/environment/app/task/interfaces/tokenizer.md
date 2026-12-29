<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Tokenizer card: WNF-1 normalization and wren-tok-v2 (normative)

Every component that turns raw document bytes into tokens (the Rust worker, the
Python fallback, any cache rebuild) must produce **identical bytes** for every
input. The definition below plus `wnf1.tsv` is the whole specification. No
implementation may consult another Unicode database (ICU, Python `unicodedata`,
Rust/Go Unicode crates or packages) for normalization decisions: those follow
their own Unicode version and full NFC/NFKC, which differ from WNF-1.

## 1. Decoding

Decode the raw payload as UTF-8. Replace every **maximal subpart of an ill-formed
subsequence** with one U+FFFD (Unicode Standard section 3.9, "U+FFFD Substitution
of Maximal Subparts"). Example: `61 F1 80 80 E1 80 C2 62 80 63 80 BF 64` decodes
to `a FFFD FFFD FFFD b FFFD c FFFD FFFD d`. Ill-formed bytes are never dropped.

## 2. WNF-1 (Wren Normal Form 1)

Applied to the decoded code point sequence, in this order:

1. If the first code point is U+FEFF, remove it. Only one, and only at position 0;
   every other U+FEFF is kept.
2. Replace every CR LF pair with LF, then every remaining CR with LF. No other
   character is a line break for WNF-1 (VT, FF, U+001C-U+001E, U+0085, U+2028 and
   U+2029 are ordinary characters and stay unchanged).
3. Canonical decomposition, canonical ordering and canonical composition, using
   only `wnf1.tsv`:
   * `C cp ccc`: canonical combining class of `cp` (absent: class 0).
   * `D cp a [b]`: single-level canonical mapping of `cp`. Full decomposition
     applies `D` recursively to every resulting code point.
   * `X cp`: `cp` has a `D` record but is never produced by composition.
   * The primary composite of the pair (a, b) is the `cp` of a two-element `D`
     record that has no `X` record.
   * Ordering: within every maximal run of characters with nonzero class, stably
     sort by class.
   * Composition: scan left to right keeping the last starter (class 0 character
     that was not itself composed away). A character C combines with that starter
     when no character between them has class 0 or class >= class(C), and the
     pair has a primary composite; the starter is then replaced by the composite
     and C is removed. Unicode UAX #15 describes the same algorithm.
4. Code points absent from the table have class 0 and no mapping. Consequently
   WNF-1 equals NFC on the table's repertoire but **does not** compose results
   outside it (for example `=` + U+0338 stays two code points; NFC would give
   U+2260), never applies Hangul syllable composition, and never applies
   compatibility mappings (U+FB01, fullwidth letters, superscripts, U+00A0 stay).

The output is encoded as UTF-8 ("normalized bytes"). It is the input to
tokenization and to deduplication hashing (`plan.md`).

## 3. wren-tok-v2

`tokenizer/vocab.tsv` lines are `id<TAB>kind<TAB>value`; `#` lines are comments.
ids 0-3 are specials `PAD BOS EOS SEP`; ids 4-259 are the 256 single bytes
(`kind=byte`, value two lowercase hex digits, id = 4 + byte); ids 260-4095 are
pieces (`kind=piece`, value = lowercase hex of 2..32 bytes, all distinct). A
piece is an arbitrary byte string and **may begin or end inside a multi-byte
UTF-8 character**; matching is over bytes, never over code points.

Encoding of normalized bytes `B`: at position `i`, emit the id of the longest
piece that equals `B[i : i+len]`; if no piece matches, emit `4 + B[i]` and
advance one byte. Specials are never produced from text. The vocabulary digest
(`vocab_sha256`) and normalization id `WNF-1` identify the tokenizer; components
must load both from the dataset manifest, never from a local default.

## 4. Conformance vectors

`tokenizer-golden.jsonl` holds public vectors. `kind=normalization` vectors give
`input_hex` and `normalized_hex` (vocabulary independent). `kind=tokenization`
vectors additionally give `tokens` for the development vocabulary produced by
`gen_corpus.py --profile dev --seed 7`; with any other vocabulary only
`normalized_hex` applies. The evaluator uses additional hidden and generated
inputs with the evaluation vocabulary. Passing the public file is necessary, not
sufficient.

## 5. Interfaces that expose the tokenizer

* Worker `POST /v1/tokenize` (`worker-api.md`).
* Python `wrenloader.fallback.Tokenizer` (`wrenloader.pyi`), used by the trainer
  when no worker can serve and by the immutable `tokenizer_probe.py`.
