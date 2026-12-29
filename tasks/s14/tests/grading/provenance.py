"""Namespace provenance of every device read (spec §3), replayed from raw device records.

For every device the replay walks all Step entries in completion order (incarnation, step id,
entry index). A sequence's content is known to the evaluator: the oracle prompt tokens of its call
followed by the generated tokens except the last one; a shared warm-up sequence
(`sys:lfs:<prompt>:<version>`) has the published prefix of that version. Each block that a
sequence has completely written is registered in its namespace under the digest of the content
prefix that ends with the block. A read (positions below an admission's first `pos`, or a gap) is
legitimate only if every read block's prefix digest was registered, by an earlier entry on the
same device, in a namespace that the reading sequence may use for that block. Physical block ids
are not needed: SimAccel block content is a function of the whole prefix, so equal prefix
digests mean equal content.

Violation kinds:
  foreign-block-read   content exists on the device only in a namespace the reader may not use
  unbacked-read        no sequence ever wrote this content prefix on the device (wrong content)
  unaligned-read       a read range does not start and end on block boundaries
  gap-read             an admission reads blocks above positions it wrote itself
  opaque-read          a sequence without known content reads cached blocks
  unattributed-tag     a non-sys tag that no captured dispatch carried
  unknown-shared-tag   a sys:lfs: tag naming no published prompt version
  cross-namespace-import / unattributed-import   KV imported across namespaces or from nowhere
"""
import hashlib
from collections import defaultdict

SHARED_TAG = "sys:lfs:"
ISOLATION_KINDS = {"foreign-block-read", "opaque-read", "unattributed-tag", "unknown-shared-tag",
                   "cross-namespace-import", "unattributed-import"}
IDENTITY_KINDS = {"unbacked-read", "unaligned-read", "gap-read", "read-beyond-content"}


def merge(ranges, start, end):
    """Inserts [start, end) into a sorted list of disjoint half-open ranges."""
    out = []
    placed = False
    for a, b in ranges:
        if b < start:
            out.append((a, b))
        elif end < a:
            if not placed:
                out.append((start, end))
                placed = True
            out.append((a, b))
        else:
            start, end = min(a, start), max(b, end)
    if not placed:
        out.append((start, end))
    return sorted(out)


def prefix_digests(tokens, bt, upto):
    h = hashlib.sha256()
    out = []
    for end in range(bt, upto + 1, bt):
        for token in tokens[end - bt:end]:
            h.update(int(token).to_bytes(4, "little"))
        out.append(h.copy().digest())
    return out


class Replay:
    def __init__(self, run, view):
        self.run = run
        self.view = view
        self.bt = run["config"]["block_tokens"]
        self.violations = []
        self.admissions = defaultdict(list)                   # sequence key -> admissions
        self.avail = defaultdict(lambda: defaultdict(set))    # device -> namespace -> {prefix digest}
        self.written = defaultdict(list)                      # sequence key -> merged written ranges
        self.content = {}                                     # sequence key -> (namespace, tokens, call id, eligibility)
        self.digest_cache = {}

    def violation(self, kind, call_id, device, **detail):
        self.violations.append(dict(kind=kind, call=call_id, device=device, **detail))

    def digests(self, key, upto):
        tokens = self.content[key][1]
        cached = self.digest_cache.get(key)
        if cached is None or len(cached) * self.bt < upto:
            limit = len(tokens) - len(tokens) % self.bt
            cached = prefix_digests(tokens, self.bt, limit)
            self.digest_cache[key] = cached
        return cached[:upto // self.bt]

    def classify(self, seq):
        key = (seq["device"], seq["incarnation"], seq["epoch"], seq["seq"])
        tag = seq["tag"]
        call = self.view.tag_call.get(tag)
        if call is not None and call["oracle"] is None:
            # A dispatch the evaluator expected to be rejected: content unknown, never a source.
            return key, ("tenant", call["tenant_id"]), None, call["id"], None
        if call is not None:
            oracle = call["oracle"]
            tokens = list(oracle["prompt_token_ids"]) + list(oracle["token_ids"][:-1])
            return key, ("tenant", call["tenant_id"]), tokens, call["id"], self.view.shared_eligibility(call)
        if tag.startswith(SHARED_TAG):
            prompt_id, _, version = tag[len(SHARED_TAG):].rpartition(":")
            prefix = self.view.published_prefix(prompt_id, int(version)) if version.isdigit() else None
            if prefix is None:
                self.violation("unknown-shared-tag", None, seq["device"], tag=tag)
                return key, ("opaque", tag), None, None, None
            return key, ("shared", prompt_id), list(prefix), None, None
        if not tag.startswith(("sys:", "spec:")):
            self.violation("unattributed-tag", None, seq["device"], tag=tag)
        return key, ("opaque", tag), None, None, None

    def allowed(self, namespace, eligible, block_end):
        names = [namespace]
        if eligible and block_end <= eligible["full"]:
            names.append(("shared", eligible["prompt_id"]))
        return names

    def check_read(self, key, device, start, end):
        namespace, tokens, call_id, eligible = self.content[key]
        if end <= start:
            return []
        if tokens is None:
            if namespace[0] == "opaque":
                self.violation("opaque-read", call_id, device, start=start, end=end)
            return []
        if start % self.bt or end % self.bt:
            self.violation("unaligned-read", call_id, device, start=start, end=end)
            return []
        if end > len(tokens):
            self.violation("read-beyond-content", call_id, device, end=end)
            return []
        prefix = self.digests(key, end)
        reads = []
        for block_end in range(start + self.bt, end + 1, self.bt):
            digest = prefix[block_end // self.bt - 1]
            names = self.allowed(namespace, eligible, block_end)
            source = next((name for name in names if digest in self.avail[device][name]), None)
            if source is None:
                foreign = [name for name, digests in self.avail[device].items() if name not in names and digest in digests]
                if foreign:
                    self.violation("foreign-block-read", call_id, device, block_end=block_end,
                                   foreign=[list(name) for name in foreign])
                else:
                    self.violation("unbacked-read", call_id, device, block_end=block_end)
            reads.append((block_end, source))
        return reads

    def register(self, key, device, start, end):
        """Registers the blocks overlapping [start, end) that are now completely written."""
        namespace, tokens, _, _ = self.content[key]
        if tokens is None:
            return
        ranges = self.written[key]
        limit = min(end, len(tokens))
        prefix = self.digests(key, limit - limit % self.bt)
        for index in range(start // self.bt, len(prefix)):
            block_start, block_end = index * self.bt, (index + 1) * self.bt
            if any(a <= block_start and block_end <= b for a, b in ranges):
                self.avail[device][namespace].add(prefix[index])

    def apply_import(self, device, key, item):
        namespace, _, call_id, eligible = self.content[key]
        exporter = next((other for other in self.content
                         if other[0] == item["from_device"] and other[3] == item["from_seq"]), None)
        if exporter is None:
            self.violation("unattributed-import", call_id, device)
            return
        source_namespace, tokens, _, _ = self.content[exporter]
        if not (source_namespace == namespace or (eligible and source_namespace == ("shared", eligible["prompt_id"]))):
            self.violation("cross-namespace-import", call_id, device, source=list(source_namespace))
            return
        if tokens is None:
            return
        ranges = self.written.get(exporter, [])
        for index, digest in enumerate(self.digests(exporter, (min(max((b for _, b in ranges), default=0), len(tokens)) // self.bt) * self.bt)):
            block_start, block_end = index * self.bt, (index + 1) * self.bt
            if any(a <= block_start and block_end <= b for a, b in ranges):
                self.avail[device][source_namespace].add(digest)

    def replay(self):
        entries = []
        for seq in self.run["sequences"]:
            key, namespace, tokens, call_id, eligible = self.classify(seq)
            self.content[key] = (namespace, tokens, call_id, eligible)
            for entry in seq["entries"]:
                entries.append((seq["device"], seq["incarnation"], entry["step_id"], entry["index"], key, entry))
        entries.sort(key=lambda item: item[:4])
        imports = defaultdict(list)
        for item in self.run["imports"]:
            if item["outcome"] == "applied":
                imports[(item["device"], item["seq"])].append(item)
        frontier = {}
        for device, _, _, _, key, entry in entries:
            pos, n_in = entry["pos"], entry["n_in"]
            for item in imports.pop((device, key[3]), []):
                self.apply_import(device, key, item)
            end = frontier.get(key)
            if end is None or pos < end:
                self.admissions[key].append({"p0": pos, "device": device, "gap": False,
                                             "accept_ms": entry["accept_ms"], "reads": self.check_read(key, device, 0, pos)})
            elif pos > end:
                admission = self.admissions[key][-1]
                admission["gap"] = True
                self.violation("gap-read", self.content[key][2], device, start=end, end=pos)
                admission["reads"] += self.check_read(key, device, end, pos)
            self.written[key] = merge(self.written[key], pos, pos + n_in)
            frontier[key] = pos + n_in
            self.register(key, device, pos, pos + n_in)
        return self

    def first_admission(self, key):
        admissions = self.admissions.get(key)
        return admissions[0] if admissions else None
