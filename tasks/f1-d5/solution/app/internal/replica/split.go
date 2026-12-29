package replica

import (
    "bytes"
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
        done:=make(chan Outcome,1)
        n.Write(EncodePut(nil,nil,true,0,0,false,0,0),func(o Outcome){done<-o})
        o:=<-done
        if o.Kind!=Done || (o.Result!=engine.OK && o.Result!=engine.VersionMismatch) { return 0,errors.New("fence not committed") }
    }
    return n.Applied(),nil
}

type rangeCursor struct { source *engine.Cursor; start,end []byte; route func([]byte) []byte }
func (c rangeCursor) Next(n int)([]engine.Mutation,bool) {
    rows,done:=c.source.Next(n); out:=rows[:0]
    for _,m:=range rows {
        key:=[]byte(m.Key)
        if c.route!=nil {key=c.route(key)}
        if len(key)>0 && bytes.Compare(key,c.start)>=0 && (c.end==nil || bytes.Compare(key,c.end)<0) {out=append(out,m)}
    }
    return out,done
}

// Fork creates a new, independent Raft origin. Its index and term are identical
// on every peer; its log never appends to the parent's WAL. Persisted versions,
// absolute expiries, tombstones and retained retry replies survive the cut.
func (n *Node) Fork(dir string,start,end []byte, voters []string, left bool) error {
    if !n.eng.Fenced() { return errors.New("parent has not applied its fence") }
    n.snapMu.Lock();defer n.snapMu.Unlock()
    ch:=make(chan snapState,1)
    n.enqueueApply(applyTask{snap:&snapStart{reply:ch}})
    var st snapState
    select {
    case st=<-ch:
    case <-n.stopc:return errors.New("parent is stopping")
    case <-time.After(5*time.Second):return errors.New("snapshot cut unavailable")
    }
    defer st.cur.Close()
    if err:=os.MkdirAll(dir,0755);err!=nil{return err}
    // Use the time carried by the fence (for all peers), never a local clock.
    st.meta.Index,st.meta.Term,st.meta.Voters=1,1,voters
    _, used, _ := n.eng.Stats()
    slack := max(0, st.meta.QuotaLimit-used)
    childShare := slack/2
    if left {childShare += slack%2}
    st.meta.QuotaLimit = -1-childShare // Resolve the inherited usage while loading the child.
    _,_,err:=writeSnapshot(dir,st.meta,st.sess,rangeCursor{st.cur,start,end,n.cfg.RangeKey})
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
