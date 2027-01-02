package main

import (
    "bytes"
    "fmt"
    "slices"
    "time"
    "kvref/internal/engine"
    "kvref/internal/proto"
    "kvref/internal/raft"
    "kvref/internal/replica"
)

const wrongShard = proto.StWrongShard
const quotaRequired = -1
const leaderMissing = -2
type Request struct {
    Op int; Key,Value,Start,End,Cursor []byte; Limit int; Cond,Session,HasEpoch bool
    Expected,TTL,Client,Seq,Epoch uint64; Shard string; Budget int; QuotaRefused bool
}
type Result struct {
    uncertain bool // Local routing detail. KVP retains its ordinary status.
    Status int; Version,Epoch uint64; Value,Cursor []byte; Entries []engine.ScanEntry; Hint string; More bool; QuotaBytes int64; Applied uint64
}
func result(o replica.Outcome)Result{
    switch o.Kind{
    case replica.NotLeader:return Result{Status:proto.StNotLeader,Hint:o.Hint}
    case replica.Timeout:return Result{Status:proto.StTimeout}
    case replica.NoSpace:return Result{Status:proto.StNoSpace}
    case replica.SessionExpired:return Result{Status:proto.StSessionExpired}
    case replica.RangeMoved:return Result{Status:wrongShard}
    case replica.QuotaNeeded:return Result{Status:quotaRequired,QuotaBytes:o.Bytes,Applied:o.Index}
    }
    states:=[]int{proto.StOK,proto.StNotFound,proto.StVersionMismatch,proto.StNoSpace}
    if int(o.Result)<0||int(o.Result)>=len(states){return Result{Status:proto.StInternal}}
    return Result{Status:states[int(o.Result)],Version:o.Version}
}
type Internal struct{s *Service}
func (a *Internal) Execute(q Request,out *Result)error{
    g:=a.s.local(q.Shard)
    if g==nil {out.Status=wrongShard;return nil}
    if leader,hint:=g.node.Leading();!leader{out.Status=proto.StNotLeader;out.Hint=hint;return nil}
    if g.eng.Fenced(){out.Status=wrongShard;return nil}
    switch q.Op{
    case proto.OpPut,proto.OpDelete:
        var cmd []byte
        if q.Op==proto.OpPut{cmd=replica.EncodeBudgetPut(q.Key,q.Value,q.Cond,q.Expected,q.TTL,q.Session,q.Client,q.Seq,q.QuotaRefused)}else{cmd=replica.EncodeDelete(q.Key,q.Cond,q.Expected,q.Session,q.Client,q.Seq)}
        *out = result(g.node.WriteSync(cmd))
    case proto.OpGet,proto.OpScan:
        before := g.node.Status()
        if before.Role != raft.RoleLeader {
            *out = Result{Status: proto.StTimeout}
            return nil
        }
        o := g.node.ReadSync(true)
        if o.Kind != replica.Done {
            *out = result(o)
            return nil
        }
        if g.eng.Fenced() {
            *out = Result{Status: wrongShard}
            return nil
        }
        var reply Result
        if q.Op == proto.OpGet {
            ver, v, r, _ := g.eng.GetAt(q.Key, o.ReadAt)
            reply = result(replica.Outcome{Kind: replica.Done, Version: ver, Result: r})
            reply.Value = v
        } else {
            reply.Entries, reply.More, _ = g.eng.ScanAt(string(q.Start), string(q.End), q.Limit, q.Budget, 16, o.ReadAt)
        }
        // A snapshot install after a leadership change can reset and reload
        // the engine between the barrier and the lookup. Discard that view.
        if after := g.node.Status(); after.Role != raft.RoleLeader || after.Term != before.Term {
            *out = Result{Status: proto.StTimeout}
            return nil
        }
        if g.eng.Fenced() {
            *out = Result{Status: wrongShard}
            return nil
        }
        *out = reply
    default:return fmt.Errorf("unknown operation")
    }
    g.ops.Add(1);return nil
}
func(s *Service) kvAddress(id string)string{if h,ok:=s.hosts[id];ok{return h.Address+":7001"};return ""}
func(s *Service) ownerHint(sh *Shard)string{
    if g:=s.local(sh.ID);g!=nil{st:=g.node.Status();if slices.Contains(sh.Replicas,st.Leader){return s.kvAddress(st.Leader)}}
    return s.kvAddress(sh.Leader)
}
func (s *Service) onShard(sh Shard, q Request) Result {
    q.Shard = sh.ID
    order := append([]string{sh.Leader}, sh.Replicas...)
    if g := s.local(sh.ID); g != nil {
        if leader := g.node.Status().Leader; leader != "" {
            order = append([]string{leader}, order...)
        }
    }

    mutation := q.Op == proto.OpPut || q.Op == proto.OpDelete
    tried := make(map[string]bool)
    indefinite := false
    for len(order) > 0 {
        id := order[0]
        order = order[1:]
        if _, known := s.hosts[id]; !known || tried[id] {
            continue
        }
        tried[id] = true
        var reply Result
        var err error
        if id == s.self.ID {
            err = (&Internal{s}).Execute(q, &reply)
        } else {
            err = s.rpcCall(id, "Execute", q, &reply, 2800*time.Millisecond)
        }
        if err != nil {
            if mutation {
                // A failed RPC can conceal a committed write.
                indefinite = true
                if !q.Session {
                    _, unsent := err.(unsentRPC)
                    return Result{Status: proto.StUnavailable, uncertain: !unsent}
                }
            }
            continue
        }
        if reply.Status != proto.StNotLeader {
            if reply.Status == wrongShard && indefinite {
                return Result{Status: proto.StUnavailable}
            }
            return reply
        }
        // During a move the old members can already know a new leader
        // before the controller publishes the new placement.
        for _, peer := range s.data {
            if reply.Hint == s.kvAddress(peer) && !tried[peer] {
                order = append([]string{peer}, order...)
                break
            }
        }
    }
    if indefinite {
        return Result{Status: proto.StUnavailable}
    }
    return Result{Status: leaderMissing}
}
func (s *Service) current(force bool) *Table {
	if cached := s.table.Load(); !force && cached != nil {
		return cached
	}
	return s.reloadTable(nil)
}

// Requests blocked by the same split can share a refresh of the placement
// they observed. A direct ownership check always asks for a fresh read.
func (s *Service) reloadTable(observed *Table) *Table {
	s.routeMu.Lock()
	defer s.routeMu.Unlock()
	if cached := s.table.Load(); observed != nil && cached != observed {
		return cached
	}
	t, _, err := s.fetchCatalog()
	if err != nil {
		return nil
	}
	if cached := s.table.Load(); cached != nil && cached.Epoch > t.Epoch {
		return cached
	}
	s.table.Store(t)
	s.refreshes.Add(1)
	return t
}

// A member can lead before a stable voter set reaches the shard table.
func(s *Service) leads(shard string)bool{
    g:=s.local(shard);if g==nil{return false}
    leading,_:=g.node.Leading();return leading
}

// A sealed parent cannot execute any more requests. The controller publishes
// its children only after bootstrap. Sending clients back to the parent would
// exhaust all their redirects while it still appears in the shard table.
func (s *Service) afterFence(observed *Table) *Table {
	deadline := time.Now().Add(1200 * time.Millisecond)
	t := s.reloadTable(observed)
	// The catalog admits one placement operation at a time. For SCAN, the
	// fence may belong to a later range than the one containing Start.
	for t != nil && slices.ContainsFunc(t.Ops, func(op Operation) bool {
		return op.Kind == "split" && op.State == "running"
	}) {
		if !time.Now().Before(deadline) {
			return nil
		}
		select {
		case <-s.stopping:
			return nil
		case <-time.After(40 * time.Millisecond):
		}
		t = s.reloadTable(t)
	}
	return t
}

func (s *Service) route(q Request, router bool) Result {
	var fenced *Table
	for i := 0; i < 3; i++ {
		var t *Table
		if fenced != nil {
			t = s.afterFence(fenced)
			fenced = nil
		} else {
			t = s.current(i > 0)
		}
		if t == nil {
			return Result{Status: proto.StUnavailable}
		}
		if q.Op == proto.OpPut && !t.QuotaReady && len(t.Shards) > 0 {
			if i == 0 {
				continue
			}
			return Result{Status: proto.StUnavailable}
		}
		if q.HasEpoch && q.Epoch > t.Epoch && i == 0 {
			continue
		}
		key := q.Key
		if q.Op == proto.OpScan {
			key = q.Start
		}
		sh := t.find(key)
		if sh == nil {
			return Result{Status: proto.StUnavailable}
		}
		// A removed voter may still cache the old placement. Consult the
		// catalog before a redirect or any direct SCAN that can forward.
		// The current leader validates its own requests through Raft.
		if !router && i == 0 && (q.Op == proto.OpScan || !s.leads(sh.ID)) {
			continue
		}
		if q.HasEpoch && q.Epoch > t.Epoch || !router && !slices.Contains(sh.Replicas, s.self.ID) && !s.leads(sh.ID) {
			return Result{Status: wrongShard, Epoch: t.Epoch, Hint: s.ownerHint(sh)}
		}
		var r Result
		if q.Op == proto.OpScan {
			r = s.scanAll(t, q)
			if router && i == 0 && len(q.Cursor) > 0 && r.Status == proto.StUnavailable {
				// A moved leader can leave every replica in the cached set unable
				// to serve. Resume from the original cursor against newer placement.
				if fresh := s.current(true); fresh != nil && fresh.Epoch > t.Epoch {
					r = s.scanAll(fresh, q)
				}
			}
		} else if router {
			r = s.onShard(*sh, q)
		} else {
			q.Shard = sh.ID
			_ = (&Internal{s}).Execute(q, &r)
			if r.Status == proto.StNotLeader && r.Hint == "" {
				r.Hint = s.ownerHint(sh)
			}
		}
		if r.Status == leaderMissing {
			continue
		}
		if r.Status == quotaRequired {
			request := QuotaRequest{Shard: sh.ID, Bytes: r.QuotaBytes, Index: r.Applied}
			decision := s.requestQuota(request)
			if decision == quotaFull {
				if q.Session {
					q.QuotaRefused = true
					continue
				}
				return Result{Status: proto.StNoSpace}
			}
			if decision != quotaGranted {
				return Result{Status: proto.StUnavailable}
			}
			continue
		}
		if r.Status != wrongShard {
			return r
		}
		fenced = t
	}
	return Result{Status: proto.StUnavailable}
}

func(s *Service) scanAll(t *Table,q Request)Result{
    from:=q.Start
    if len(q.Cursor)>0 {if len(q.Cursor)<2||q.Cursor[0]!=1||len(q.Cursor)>1025{return Result{Status:proto.StBadRequest}}
        next:=append(slices.Clone(q.Cursor[1:]),0);if bytes.Compare(next,from)>0{from=next}}
    budget:=s.schema.MaxFrame-14-2-4-4-1025
    out:=Result{Entries:[]engine.ScanEntry{}}
    for _,sh:=range t.Shards{
        if sh.End!=nil && bytes.Compare(from,sh.End)>=0 {continue}
        start:=from;if bytes.Compare(start,sh.Start)<0{start=sh.Start}
        end:=q.End;if len(end)==0 || sh.End!=nil && bytes.Compare(sh.End,end)<0{end=sh.End}
        if len(end)>0 && bytes.Compare(start,end)>=0 {continue}
        if len(out.Entries)==q.Limit {out.More=true;break}
        part:=q;part.Start,part.End,part.Limit,part.Budget=start,end,q.Limit-len(out.Entries),budget
        r:=s.onShard(sh,part)
        if r.Status!=proto.StOK{return r}
        for _,entry:=range r.Entries{size:=16+len(entry.Key)+len(entry.Value)
            if size>budget{out.More=true;break}
            out.Entries=append(out.Entries,entry);budget-=size}
        if r.More||out.More{out.More=true;break}
    }
    if out.More && len(out.Entries)>0{out.Cursor=append([]byte{1},out.Entries[len(out.Entries)-1].Key...)}
    return out
}
func(s *Service) totals(t *Table)(live,used int64){
    if t==nil||s.self.Role!="data"{return}
    for _,sh:=range t.Shards{if !slices.Contains(sh.Replicas,s.self.ID){continue};if g:=s.local(sh.ID);g!=nil{k,u,_:=g.eng.Stats();if g.eng.Fenced(){k--};live+=k;used+=u}}
    return
}
