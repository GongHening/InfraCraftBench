package engine

// Fenced reports whether the parent group has committed its irreversible split marker.
func (g *Engine) Fenced() bool {
    g.mu.RLock()
    defer g.mu.RUnlock()
    return g.m[""] != nil
}

// SplitKey chooses a live median key. The read lock pins the index walk only.
func (g *Engine) SplitKey() []byte {
    g.mu.RLock()
    defer g.mu.RUnlock()
    index:=int64(0)
    for n:=g.idx.head.next[0];n!=nil;n=n.next[0] {
        if n.key==""||!n.e.live{continue}
        if index>=g.live/2{return []byte(n.key)}
        index++
    }
    return nil
}
