<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Prompt assembly and answer generation, templates rag-v1 and rag-v2

An answer's text is fully determined by: the configured device model `generation.model`, the
request's sampling parameters, and the chat messages assembled below from the cited chunks and
the question. The evaluator rebuilds those messages from the response's `citations`,
`template_version` and the question, and computes the expected tokens with the SimAccel oracle
(`simaccel.md` section 15) under the run's secret salt. Any byte of difference in the messages
changes the tokens. `prompt-templates.json` is the machine-readable copy of the strings below
and is immutable.

## 1. Messages

For template T, sources s_1..s_m (the first m retrieval results, in rank order) and question q:

```
messages = [{"role": "system", "content": T.system},
            {"role": "user",   "content": T.user with {sources} and {question} replaced}]
{sources}  = T.separator.join(T.source with fields of s_i, for i = 1..m)   if m > 0
           = T.no_sources                                                  if m = 0
```
Placeholders are replaced literally, once, by the values below; no escaping, quoting or
normalization is applied; text inserted by a replacement is never scanned for placeholders.

| Placeholder | Value |
| --- | --- |
| `{n}` | the citation number i, decimal |
| `{collection}`, `{doc_id}`, `{chunk_id}` | identifiers of the chunk |
| `{doc_version}` | the version, decimal string |
| `{start}`, `{end}` | UTF-8 byte offsets, decimal |
| `{text}` | the chunk text: the document bytes [start, end) decoded as UTF-8 |
| `{question}` | the question string exactly as received (after JSON decoding) |

rag-v1: system `You answer questions for Quarry. Use only the numbered sources. Cite each claim
with its source number in square brackets, for example [1]. If the sources do not contain the
answer, reply that you do not know.`; source `[{n}] {collection}/{doc_id} (version
{doc_version}, bytes {start}-{end})` + newline + `{text}`; separator: two newlines; user
`{sources}` + two newlines + `Question: {question}`; no sources: `No sources were found.`

rag-v2: system `Answer the question from the sources between <source> tags. Cite sources by their
id in square brackets, for example [2]. Do not use outside knowledge.`; source `<source
id="{n}" chunk="{chunk_id}">{text}</source>`; separator: one newline; user `Question:
{question}` + two newlines + `Sources:` + newline + `{sources}`; no sources: `(none)`.

## 2. Token budget

`tokens(j)` is `len(encode_chat(messages built from the first j results))` with the simtok
tokenizer (`tokenizer.md` section 7). With n retrieved results and P =
`generation.max_prompt_tokens`, the number of cited sources is

```
m = the largest j in {n, n-1, ..., 0} with tokens(j) <= P
```
found by trying j = n, n-1, ... in that order. If `tokens(0) > P`, the request fails with `400
PROMPT_TOO_LONG` before any device work and is not charged. `usage.prompt_tokens = tokens(m)`.

## 3. Generation

The device model release is `generation.model` (graded value in the inventory configuration);
temperature and top_p are converted to binary32 and the seed is the int64 value of the request
(`simaccel.md` section 5). Prefill the prompt tokens, then decode until EOS or `max_tokens`
tokens; there are no stop strings. `finish_reason` is `stop` when EOS was sampled, else
`length`. `completion_tokens` counts every sampled token including EOS. The answer text and the
streaming token texts are those of the simtok stream decoder (`tokenizer.md` section 6). The
device sequence's request tag is the request's `X-Quarry-Request-Id`.

## 4. Template resolution

The request's `template` wins; otherwise the tenant's configured `default_template`
(`tenants.<id>.default_template`). The resolved template is reported in `template_version` and
`X-Quarry-Template`. Changing a tenant's default or upgrading the platform never changes the
template of a request that names one. A cached or replayed answer is only valid for the same
resolved template, retrieval generation and visible sources.

## 5. Worked example (structure only)

Question `Where is plun used?`, rag-v1, two sources:

```
system: You answer questions for Quarry. Use only the numbered sources. ...
user:   [1] kb/d-04-000005 (version 114580000000065536, bytes 0-761)
        Reference QX2-... for rilrolkar ...
        (blank line)
        [2] wiki/d-04-000917 (version 114580000000131072, bytes 665-1427)
        ... chunk text ...
        (blank line)
        Question: Where is plun used?
```
The rendered line breaks above are the literal `\n` characters of the template.
