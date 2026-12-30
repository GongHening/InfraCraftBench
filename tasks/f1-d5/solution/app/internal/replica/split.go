package replica

import (
    "bytes"
    "context"
    "errors"
    "os"
    "time"

    "kvref/internal/engine"
)

const RangeMoved Kind = QuotaNeeded+1

// Seal inserts a durable fence in the parent state machine. Repeating the same
// seal is idempotent and child bootstrap never unseals a retired parent.
func (n *Node) Seal() (uint64,error) {
    if !n.eng.Fenced() {
        o := n.WriteSync(EncodePut(nil, nil, true, 0, 0, false, 0, 0))
        if o.Kind!=Done || (o.Result!=engine.OK && o.Result!=engine.VersionMismatch) { return 0,errors.New("fence not committed") }
    }
    return n.Applied(),nil
}

type rangeCursor struct {
    *engine.Cursor
    start, end []byte
}

func (c rangeCursor) Next(n int) ([]engine.Mutation, bool) {
    rows, done := c.Cursor.Next(n)
    out := rows[:0]
    for _, m := range rows {
        key := []byte(m.Key)
        if len(key) > 0 && bytes.Compare(key, c.start) >= 0 && (c.end == nil || bytes.Compare(key, c.end) < 0) {
            out = append(out, m)
        }
    }
    return out, done
}

// Fork creates a new, independent Raft origin. Its index and term are identical
// on every peer; its log never appends to the parent's WAL. Persisted versions,
// absolute expiries, tombstones and retained retry replies survive the cut.
func (n *Node) Fork(dir string, start, end []byte, voters []string, left bool) error {
    n.snapMu.Lock()
    defer n.snapMu.Unlock()
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    st, err := n.snapshotCut(ctx)
    if err != nil {
        return err
    }
    defer st.cur.Close()
    if !st.fenced {
        return errors.New("parent has not applied its fence")
    }
    if err := os.MkdirAll(dir, 0755); err != nil {
        return err
    }

    // Keep the parent index for the install check, and use its frozen clock,
    // usage and quota from this same cut to bootstrap the child at index one.
    child := st.meta
    child.Index, child.Term, child.Voters = 1, 1, voters
    slack := max(0, st.meta.QuotaLimit-st.used)
    childShare := slack / 2
    if left {
        childShare += slack % 2
    }
    child.QuotaLimit = -1 - childShare // Resolve inherited usage when loading the child.
    _, _, err = writeSnapshot(dir, child, st.sess, rangeCursor{st.cur, start, end},
        n.snapshotPublisher(context.Background(), st))
    return err
}

// Discard closes a permanently retired split parent and releases its disk.
func (n *Node) Discard() error {
    n.Stop()
    <-n.applyDone
    n.snapMu.Lock()
    defer n.snapMu.Unlock()
    return os.RemoveAll(n.cfg.DataDir)
}
