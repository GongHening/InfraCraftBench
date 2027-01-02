"""Reference model of the Lattice namespace (task/interfaces/namespace.md).

A state maps path tuples (relative to a cell root, which is the empty tuple) to
(type, identity). Identities are inode numbers observed from the system, or
Wildcard objects for entries created by ambiguous operations. Errors follow the
card's ordered checks exactly; the result of every operation is deterministic.
"""

DIR = "d"
FILE = "f"
MAX_NAME = 255


class Wildcard:
    """Identity of an entry created by an ambiguous operation; binds at its first observation."""

    __slots__ = ("origin",)

    def __init__(self, origin):
        self.origin = origin

    def __repr__(self):
        return f"?{self.origin}"

    def __eq__(self, other):
        return isinstance(other, Wildcard) and other.origin == self.origin

    def __hash__(self):
        return hash(("wildcard", self.origin))


def same_identity(model_ident, observed):
    return isinstance(model_ident, Wildcard) or model_ident == observed


def split(path):
    """'a/b' -> ('a', 'b'); '' -> () (the cell root). '.' stays a (invalid) component."""
    if path == "":
        return ()
    return tuple(path.split("/"))


def name_error(name):
    raw = name.encode("utf-8", "surrogateescape")
    if len(raw) > MAX_NAME:
        return "ENAMETOOLONG"
    if raw in (b"", b".", b"..") or b"/" in raw or b"\0" in raw:
        return "EINVAL"
    return None


class State:
    """Immutable namespace state of one cell."""

    __slots__ = ("entries", "used", "_key")

    def __init__(self, entries, used=frozenset()):
        self.entries = entries
        self.used = used
        self._key = None

    @classmethod
    def initial(cls, root_ino):
        return cls({(): (DIR, root_ino)})

    def key(self):
        if self._key is None:
            self._key = (frozenset(self.entries.items()), self.used)
        return self._key

    def children(self, path):
        depth = len(path)
        return sorted((p[-1], node) for p, node in self.entries.items()
                      if len(p) == depth + 1 and p[:depth] == path)

    def nlink(self, path):
        kind, ident = self.entries[path]
        if kind == DIR:
            return 2 + sum(1 for _, node in self.children(path) if node[0] == DIR)
        return sum(1 for node in self.entries.values() if node == (FILE, ident))

    def identities(self):
        return {node[1] for node in self.entries.values()}

    def resolve_parent(self, path):
        for k in range(1, len(path)):
            node = self.entries.get(path[:k])
            if node is None:
                return "ENOENT"
            if node[0] != DIR:
                return "ENOTDIR"
        return None

    def with_changes(self, removals=(), additions=()):
        entries = dict(self.entries)
        for p in removals:
            entries.pop(p, None)
        for p, node in additions:
            entries[p] = node
        return State(entries, self.used)


def apply(state, op, args, new_ident=None):
    """Return (result, new_state). result is ("ok", payload) or ("err", ERRNAME).

    For mkdir/create, new_ident is the identity assigned on success.
    """
    paths = [split(a) for a in args]
    if op in ("mkdir", "create"):
        (p,) = paths
        if not p:
            return ("err", "EEXIST"), state
        err = name_error(p[-1]) or state.resolve_parent(p)
        if err:
            return ("err", err), state
        if p in state.entries:
            return ("err", "EEXIST"), state
        kind = DIR if op == "mkdir" else FILE
        return ("ok", new_ident), state.with_changes(additions=[(p, (kind, new_ident))])
    if op in ("unlink", "rmdir"):
        (p,) = paths
        if not p:
            return ("err", "EBUSY"), state
        err = name_error(p[-1]) or state.resolve_parent(p)
        if err:
            return ("err", err), state
        node = state.entries.get(p)
        if node is None:
            return ("err", "ENOENT"), state
        if op == "unlink" and node[0] == DIR:
            return ("err", "EISDIR"), state
        if op == "rmdir":
            if node[0] != DIR:
                return ("err", "ENOTDIR"), state
            if state.children(p):
                return ("err", "ENOTEMPTY"), state
        return ("ok", None), state.with_changes(removals=[p])
    if op == "link":
        s, d = paths
        if not s or not d:
            return ("err", "EBUSY" if not s else "EEXIST"), state
        err = name_error(s[-1]) or name_error(d[-1]) or state.resolve_parent(s)
        if err:
            return ("err", err), state
        node = state.entries.get(s)
        if node is None:
            return ("err", "ENOENT"), state
        if node[0] == DIR:
            return ("err", "EPERM"), state
        err = state.resolve_parent(d)
        if err:
            return ("err", err), state
        if d in state.entries:
            return ("err", "EEXIST"), state
        return ("ok", None), state.with_changes(additions=[(d, node)])
    if op == "rename":
        s, d = paths
        if not s or not d:
            return ("err", "EBUSY"), state
        err = name_error(s[-1]) or name_error(d[-1]) or state.resolve_parent(s)
        if err:
            return ("err", err), state
        src = state.entries.get(s)
        if src is None:
            return ("err", "ENOENT"), state
        err = state.resolve_parent(d)
        if err:
            return ("err", err), state
        dst = state.entries.get(d)
        if dst is not None and dst[1] == src[1]:
            return ("ok", None), state
        if src[0] == DIR and d[:len(s)] == s:
            return ("err", "EINVAL"), state
        if dst is not None:
            if src[0] == FILE and dst[0] == DIR:
                return ("err", "EISDIR"), state
            if src[0] == DIR and dst[0] == FILE:
                return ("err", "ENOTDIR"), state
            if dst[0] == DIR and state.children(d):
                return ("err", "ENOTEMPTY"), state
        moved = [(p, node) for p, node in state.entries.items() if p[:len(s)] == s]
        removals = [p for p, _ in moved] + [d]
        additions = [(d + p[len(s):], node) for p, node in moved]
        return ("ok", None), state.with_changes(removals=removals, additions=additions)
    if op == "stat":
        (p,) = paths
        if p:
            err = state.resolve_parent(p)
            if err:
                return ("err", err), state
        node = state.entries.get(p)
        if node is None:
            return ("err", "ENOENT"), state
        return ("ok", (node[1], node[0], state.nlink(p))), state
    if op == "readdir":
        (p,) = paths
        if p:
            err = state.resolve_parent(p)
            if err:
                return ("err", err), state
        node = state.entries.get(p)
        if node is None:
            return ("err", "ENOENT"), state
        if node[0] != DIR:
            return ("err", "ENOTDIR"), state
        listing = tuple((name.encode("utf-8", "surrogateescape"), child[1], child[0]) for name, child in state.children(p))
        return ("ok", tuple(sorted(listing))), state
    raise ValueError(f"model has no operation {op}")


def observed_matches(op, model_result, observed):
    """Compare a model result with an observed definite outcome.

    observed is ("ok", payload) or ("err", ERRNAME). stat payloads are
    (ino, type, nlink); readdir payloads are sorted (name_bytes, ino, type) tuples.
    """
    m_kind, m_value = model_result
    o_kind, o_value = observed
    if m_kind != o_kind:
        return False
    if m_kind == "err":
        return m_value == o_value
    if op == "stat":
        ident, kind, nlink = m_value
        o_ino, o_type, o_nlink = o_value
        return same_identity(ident, o_ino) and kind == o_type and nlink == o_nlink
    if op == "readdir":
        if len(m_value) != len(o_value):
            return False
        return all(m_name == o_name and m_type == o_type and same_identity(m_ident, o_ino)
                   for (m_name, m_ident, m_type), (o_name, o_ino, o_type) in zip(m_value, o_value))
    return True


def step(state, op, args, outcome, payload, origin):
    """Next states consistent with one observed operation (empty when inconsistent).

    outcome: "ok", "err" or "info" (ambiguous). For ok mkdir/create the payload is
    the returned inode number, which must be new. For err it is the errno name.
    """
    if outcome == "info":
        ident = Wildcard(origin) if op in ("mkdir", "create") else None
        _, nxt = apply(state, op, args, new_ident=ident)
        return [nxt]
    if op in ("mkdir", "create") and outcome == "ok":
        if payload in state.used or payload in state.identities():
            return []
        result, nxt = apply(state, op, args, new_ident=payload)
        return [State(nxt.entries, state.used | {payload})] if result[0] == "ok" else []
    result, nxt = apply(state, op, args)
    observed = ("ok", payload) if outcome == "ok" else ("err", payload)
    if not observed_matches(op, result, observed):
        return []
    if outcome != "ok" or op not in ("stat", "readdir"):
        return [nxt]
    pairs = ([(result[1][0], payload[0])] if op == "stat" else
             [(expected[1], actual[1]) for expected, actual in zip(result[1], payload)])
    bindings = {}
    for ident, ino in pairs:
        if not isinstance(ident, Wildcard):
            continue
        if ident in bindings:
            if bindings[ident] != ino:
                return []
        elif ino in state.used or ino in state.identities() or ino in bindings.values():
            return []
        else:
            bindings[ident] = ino
    if bindings:
        # All hard links share the binding, which is local to this search branch.
        entries = {p: (kind, bindings.get(ino, ino)) for p, (kind, ino) in nxt.entries.items()}
        # Unlinking the last alias does not make the observed number reusable.
        nxt = State(entries, state.used.union(bindings.values()))
    return [nxt]
