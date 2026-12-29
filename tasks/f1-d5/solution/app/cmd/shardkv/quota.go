package main

import (
	"errors"
	"slices"
	"time"

	"kvref/internal/replica"
)

const (
	quotaRetry = iota
	quotaGranted
	quotaFull
)

type QuotaRequest struct {
	Shard string
	Bytes int64
	Index uint64
}

type QuotaChange struct {
	Shard string
	Epoch uint64
	Limit int64
}

type QuotaState struct {
	Limit, Used int64
	Applied     uint64
	Term        uint64
}

func (s *Service) initialQuota(shard string) int64 {
	if shard == "catalog" {
		return s.inv.Config.Capacity
	}
	counts := make(map[string]int64)
	var maxCount int64
	for _, def := range s.initial().Shards {
		for _, id := range def.Replicas {
			counts[id]++
			maxCount = max(maxCount, counts[id])
		}
	}
	return s.inv.Config.Capacity / max(1, maxCount)
}

func (a *Internal) QuotaState(shard string, out *QuotaState) error {
	g := a.s.local(shard)
	if g == nil {
		return errors.New("unknown shard")
	}
	st := g.node.Status()
	ch := make(chan replica.Outcome, 1)
	g.node.ReadThroughTail(func(o replica.Outcome) { ch <- o })
	if (<-ch).Kind != replica.Done {
		return errors.New("shard quorum unavailable")
	}
	account, available := g.node.Accounting()
	if leading, _ := g.node.Leading(); !available || !leading || g.node.Status().Term != st.Term || g.eng.Fenced() {
		return errors.New("shard leadership or placement changed")
	}
	*out = QuotaState{Limit: account.Limit, Used: account.Used, Applied: account.Index, Term: st.Term}
	return nil
}

func (a *Internal) ChangeQuota(q QuotaChange, out *int64) error {
	g := a.s.local(q.Shard)
	if g == nil {
		return errors.New("unknown shard")
	}
	o := propose(g.node, replica.EncodeQuota(q.Epoch, q.Limit))
	if o.Kind != replica.Done || o.Version != q.Epoch {
		return errors.New("quota change did not commit")
	}
	*out = o.Bytes
	return nil
}

type QuotaReply struct {
	Handled  bool
	Decision int
}

func (a *Internal) AdmitQuota(q QuotaRequest, reply *QuotaReply) error {
	s := a.s
	if s.catalog == nil {
		return errors.New("not a controller")
	}
	if leading, _ := s.catalog.node.Leading(); !leading {
		return nil
	}
	reply.Handled = true
	s.adminLock.Lock()
	defer s.adminLock.Unlock()
	table, version, err := s.fetchCatalog()
	if err != nil {
		return err
	}
	if table.shard(q.Shard) == nil {
		return errors.New("shard placement changed")
	}
	op, err := s.admit(table, version, Operation{Kind: "quota", Quota: &q})
	if err != nil {
		return err
	}
	table, version, err = s.fetchCatalog()
	if err != nil {
		return err
	}
	pending := table.operation(op.ID)
	if pending == nil {
		return errors.New("quota operation not found")
	}
	if err = s.applyPending(table, version, pending); err != nil {
		return err
	}
	reply.Decision = pending.QuotaDecision
	return nil
}

func (s *Service) requestQuota(q QuotaRequest) int {
	deadline := time.Now().Add(4 * time.Second)
	for _, id := range s.controls {
		var reply QuotaReply
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		err := s.rpcCall(id, "AdmitQuota", q, &reply, remaining)
		if err == nil && reply.Handled {
			return reply.Decision
		}
	}
	return quotaRetry
}

type shardQuota struct {
	shard  Shard
	leader string
	state  QuotaState
	err    error
}

func (s *Service) quotaStates(shards []Shard) (map[string]shardQuota, error) {
	out := make(map[string]shardQuota, len(shards))
	results := make(chan shardQuota, len(shards))
	for _, shard := range shards {
		go func() {
			leader, _, err := s.leader(shard)
			row := shardQuota{shard: shard, leader: leader, err: err}
			if err == nil {
				row.err = s.rpcCall(leader, "QuotaState", shard.ID, &row.state, 2500*time.Millisecond)
			}
			results <- row
		}()
	}
	var err error
	for range shards {
		row := <-results
		out[row.shard.ID] = row
		err = errors.Join(err, row.err)
	}
	return out, err
}

func overlappingShards(table *Table, hosts []string, except string) []Shard {
	var peers []Shard
	for _, shard := range table.Shards {
		if shard.ID != except && slices.ContainsFunc(shard.Replicas, func(id string) bool { return slices.Contains(hosts, id) }) {
			peers = append(peers, shard)
		}
	}
	return peers
}

func allowance(capacity int64, hosts []string, shards map[string]shardQuota) int64 {
	remaining := capacity
	for _, host := range hosts {
		available := capacity
		for _, row := range shards {
			if slices.Contains(row.shard.Replicas, host) {
				available -= max(row.state.Used, row.state.Limit)
			}
		}
		remaining = min(remaining, available)
	}
	return max(0, remaining)
}

func (s *Service) reduceGrants(states map[string]shardQuota, epoch uint64, share int64) error {
	results := make(chan error, len(states))
	for id, row := range states {
		target := min(row.state.Limit, row.state.Used+share)
		go func() {
			q := QuotaChange{Shard: id, Epoch: epoch, Limit: target}
			var held int64
			results <- s.rpcCall(row.leader, "ChangeQuota", q, &held, 2500*time.Millisecond)
		}()
	}
	var err error
	for range states {
		err = errors.Join(err, <-results)
	}
	return err
}

func (s *Service) rebalanceQuota(table *Table, request QuotaRequest, epoch uint64) (int, error) {
	shard := table.shard(request.Shard)
	if shard == nil {
		return quotaRetry, nil
	}
	peers := overlappingShards(table, shard.Replicas, shard.ID)
	states, err := s.quotaStates(peers)
	if err != nil {
		return quotaRetry, err
	}
	available := allowance(s.inv.Config.Capacity, shard.Replicas, states)
	if available < request.Bytes {
		if err = s.reduceGrants(states, epoch, 0); err != nil {
			return quotaRetry, err
		}
		if states, err = s.quotaStates(peers); err != nil {
			return quotaRetry, err
		}
		available = allowance(s.inv.Config.Capacity, shard.Replicas, states)
	}
	target, err := s.quotaStates([]Shard{*shard})
	if err != nil {
		return quotaRetry, err
	}
	t := target[shard.ID]
	if available >= request.Bytes {
		if t.state.Limit >= request.Bytes {
			return quotaGranted, nil
		}
		var assigned int64
		// Leave room for grants to other shards so that one pressure event
		// does not capture all of the newly unallocated capacity.
		headroom := s.inv.Config.Capacity / 32
		limit := request.Bytes + min(headroom, available-request.Bytes)
		q := QuotaChange{Shard: shard.ID, Epoch: epoch, Limit: limit}
		err = s.rpcCall(t.leader, "ChangeQuota", q, &assigned, 2500*time.Millisecond)
		return quotaGranted, err
	}

	// A grant can exceed current use. Confirm a stable double collect of
	// actual usage before publishing a definite NO_SPACE result.
	if t.state.Applied != request.Index {
		return quotaRetry, nil
	}
	verified, err := s.quotaStates(append(peers, *shard))
	if err != nil {
		return quotaRetry, err
	}
	if verified[shard.ID].state != t.state {
		return quotaRetry, nil
	}
	for id, row := range states {
		if verified[id].state != row.state {
			return quotaRetry, nil
		}
		row.state.Limit = row.state.Used
		states[id] = row
	}
	if allowance(s.inv.Config.Capacity, shard.Replicas, states) < request.Bytes {
		return quotaFull, nil
	}
	return quotaRetry, nil
}

// A legacy catalog has no grants. Start from exactly the data already
// present on each shard before admitting new PUTs using the allocation.
func (s *Service) enableQuota(table *Table, version uint64) error {
	states, err := s.quotaStates(table.Shards)
	if err != nil {
		return err
	}
	epoch := table.Epoch + 1
	if err := s.reduceGrants(states, epoch, 0); err != nil {
		return err
	}
	table.Epoch = epoch
	table.QuotaReady = true
	return s.storeCatalog(table, version)
}

func (s *Service) reserveMove(table *Table, shard Shard, destination string) error {
	peers := overlappingShards(table, []string{destination}, shard.ID)
	states, err := s.quotaStates(peers)
	if err != nil {
		return err
	}
	target, err := s.quotaStates([]Shard{shard})
	if err != nil {
		return err
	}
	t := target[shard.ID]
	available := allowance(s.inv.Config.Capacity, []string{destination}, states)
	if available < t.state.Limit {
		// Share destination headroom with its current shards so a routine
		// learner copy cannot force those shards onto quota admission.
		free := s.inv.Config.Capacity - t.state.Used
		for _, row := range states {
			free -= row.state.Used
		}
		share := max(0, free/int64(len(states)+1))
		if err = s.reduceGrants(states, table.Epoch, share); err != nil {
			return err
		}
		if states, err = s.quotaStates(peers); err != nil {
			return err
		}
		available = allowance(s.inv.Config.Capacity, []string{destination}, states)
	}
	if available >= t.state.Limit {
		return nil
	}
	var assigned int64
	q := QuotaChange{Shard: shard.ID, Epoch: table.Epoch, Limit: available}
	if err = s.rpcCall(t.leader, "ChangeQuota", q, &assigned, 2500*time.Millisecond); err != nil {
		return err
	}
	if assigned > available {
		return errors.New("migration would exceed destination capacity")
	}
	return nil
}
