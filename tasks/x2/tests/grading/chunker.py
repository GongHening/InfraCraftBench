"""Reference implementation of task/interfaces/chunking.md (evaluator copy).

chunk(data, max_bytes, overlap) returns [(start, end)] UTF-8 byte offsets, end exclusive.
"""
from __future__ import annotations

SENTENCE_END = b".!?"
SENTENCE_GAP = b" \n"
WHITESPACE = b" \n\t\r"


def _continuation(byte):
    return (byte & 0xC0) == 0x80


def _break(data, start, hard, max_bytes):
    low = start + max_bytes // 2
    # 1. after the last paragraph separator "\n\n" ending in (low, hard]
    j = data.rfind(b"\n\n", low - 1, hard)
    if j >= 0:
        return j + 2
    # 2. after the last sentence end: one of . ! ? followed by space or newline
    e = hard
    while e > low:
        if data[e - 2] in SENTENCE_END and data[e - 1] in SENTENCE_GAP:
            return e
        e -= 1
    # 3. after the last ASCII white-space byte
    e = hard
    while e > low:
        if data[e - 1] in WHITESPACE:
            return e
        e -= 1
    # 4. at the hard limit, moved back to the start of a UTF-8 character
    e = hard
    while e > start + 1 and _continuation(data[e]):
        e -= 1
    return e


def chunk(data: bytes, max_bytes: int, overlap: int):
    if not (256 <= max_bytes <= 4096) or not (0 <= overlap <= max_bytes // 4):
        raise ValueError("chunk parameters outside the configuration schema")
    n = len(data)
    spans = []
    start = 0
    while start < n:
        hard = min(start + max_bytes, n)
        end = n if hard == n else _break(data, start, hard, max_bytes)
        spans.append((start, end))
        if end == n:
            break
        following = max(end - overlap, start + 1)
        while following < end and _continuation(data[following]):
            following += 1
        start = following
    return spans


def chunk_ids(doc_id, version, spans):
    return ["%s~%s~%d" % (doc_id, version, ordinal) for ordinal in range(len(spans))]
