"""Reference prompt assembly and token budget (prompt.md sections 1 and 2)."""
from __future__ import annotations

import re

from common import HERE, load_json

TEMPLATES = load_json(HERE / "oracle" / "prompt-templates.json")["templates"]
SOURCE_FIELDS = ("n", "collection", "doc_id", "chunk_id", "doc_version", "start", "end", "text")
_SOURCE = re.compile(r"\{(" + "|".join(SOURCE_FIELDS) + r")\}")
_USER = re.compile(r"\{(sources|question)\}")


def _fill(pattern, template, values):
    return pattern.sub(lambda m: values[m.group(1)], template)


def messages(template, sources, question):
    """sources: dicts with collection, doc_id, chunk_id, doc_version, start, end, text (str)."""
    t = TEMPLATES[template]
    if sources:
        rendered = []
        for n, s in enumerate(sources, 1):
            values = {"n": str(n), "collection": s["collection"], "doc_id": s["doc_id"], "chunk_id": s["chunk_id"],
                      "doc_version": str(s["doc_version"]), "start": str(s["start"]), "end": str(s["end"]),
                      "text": s["text"]}
            rendered.append(_fill(_SOURCE, t["source"], values))
        block = t["separator"].join(rendered)
    else:
        block = t["no_sources"]
    user = _fill(_USER, t["user"], {"sources": block, "question": question})
    return [{"role": "system", "content": t["system"]}, {"role": "user", "content": user}]


def fitting_prefix(template, sources, question, budget, count):
    """(m, tokens(m), checked) where m is the largest j in n..0 with tokens(j) <= budget, found by
    trying j = n, n-1, ...; m is None when even j = 0 exceeds the budget."""
    checked = {}
    for j in range(len(sources), -1, -1):
        tokens = count(messages(template, sources[:j], question))
        checked[j] = tokens
        if tokens <= budget:
            return j, tokens, checked
    return None, None, checked
