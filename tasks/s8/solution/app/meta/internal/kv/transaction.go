// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// A replicated decision record orders namespace transactions. A coordinator
// records the complete write set before applying it to any participant. Every
// metadata server can finish a decided transaction after the original server
// goes away. A participant's epoch and its writes advance in the same KV TXN.
package kv

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

const decisionKey = "system/decision"
const appliedKey = "system/applied"

type Store interface {
	Get(int, string) (Item, error)
	Scan(int, string, string, int) ([]Item, bool, error)
	Txn(int, []Cond, []Mutation) (uint64, error)
}

// Transaction is the buffered view handed to the namespace dispatcher.
type Transaction interface {
	Store
	DiscardWrites()
}

type decision struct {
	Epoch  uint64
	Shards [][]Mutation `json:",omitempty"`
	Local  []string
	Writer string `json:",omitempty"`
}

type decisionSlot struct {
	decision
	shard   int
	version uint64
}

func (c *Cluster) readDecision(shard int) (decisionSlot, error) {
	slot := decisionSlot{shard: shard}
	item, err := c.Get(shard, decisionKey)
	if errors.Is(err, ErrNotFound) {
		return slot, nil
	}
	if err != nil {
		return slot, err
	}
	slot.version = item.Version
	err = json.Unmarshal(item.Value, &slot.decision)
	return slot, err
}

// A decided slot points to the next shard. The next slot becomes the head
// only after the current decision's participants have committed their writes.
func (c *Cluster) decision() (head, target decisionSlot, err error) {
	deadline := time.Now().Add(c.RetryBudget)
	head, err = c.readDecision(int(c.decisionShard.Load()))
	if err != nil {
		return head, target, err
	}
	c.cache.advance(head)
	target = head
	for head.Shards != nil {
		if time.Now().After(deadline) {
			return head, target, ErrUnavailable
		}
		target, err = c.readDecision((head.shard + 1) % len(c.groups))
		if err != nil {
			return head, target, err
		}
		if target.Epoch < head.Epoch {
			break
		}
		head = target
		c.cache.advance(head)
	}
	if head.shard != 0 && head.version == 0 {
		return head, target, ErrUnavailable
	}
	c.decisionShard.Store(int32(head.shard))
	return head, target, nil
}

func (s decisionSlot) sameHead(other decisionSlot) bool {
	return s.shard == other.shard && s.version == other.version
}

func jsonPut(key string, data any) Mutation {
	value, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	return Mutation{Key: key, Value: value}
}

func (c *Cluster) applyParticipant(shard int, changes []Mutation, epoch uint64) (bool, error) {
	for {
		item, err := c.Get(shard, appliedKey)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return false, err
		}
		if err == nil {
			var applied uint64
			if err = json.Unmarshal(item.Value, &applied); err != nil {
				return false, err
			}
			if applied >= epoch {
				return false, nil
			}
		}
		writes := append(append([]Mutation{}, changes...), jsonPut(appliedKey, epoch))
		_, err = c.Txn(shard, []Cond{{Key: appliedKey, Expect: item.Version}}, writes)
		if !IsConditionFailed(err) {
			return err == nil, err
		}
	}
}

// Only the local batch worker uses appliedEpoch. Every new decision requires
// the previous one to have been applied, so one confirmed epoch covers its
// predecessors as well.
func (c *Cluster) applyDecision(slot decisionSlot) (bool, error) {
	if slot.Epoch <= c.appliedEpoch {
		return false, nil
	}
	type result struct {
		wrote bool
		err   error
	}
	applied := make(chan result, len(slot.Shards))
	pending := 0
	for shard, changes := range slot.Shards {
		if len(changes) != 0 {
			pending++
			go func(shard int, changes []Mutation) {
				wrote, err := c.applyParticipant(shard, changes, slot.Epoch)
				applied <- result{wrote, err}
			}(shard, changes)
		}
	}
	var failed error
	wrote := false
	for i := 0; i < pending; i++ {
		r := <-applied
		if r.err != nil && failed == nil {
			failed = r.err
		}
		wrote = wrote || r.wrote
	}
	if failed == nil {
		c.appliedEpoch = slot.Epoch
	}
	return wrote, failed
}

const namespaceCacheBytes = 16 << 20

type namespaceCache struct {
	epoch uint64
	bytes int
	items []map[string]Item
}

func cacheItemBytes(key string, item Item) int {
	return len(key) + len(item.Value) + 128
}

func (c *namespaceCache) invalidate(shard int, key string) {
	if value, ok := c.items[shard][key]; ok {
		c.bytes -= cacheItemBytes(key, value)
		delete(c.items[shard], key)
	}
}

// A cache entry describes one applied decision epoch. A coordinator can keep
// unchanged entries only when it has seen every intervening decision.
func (c *namespaceCache) advance(slot decisionSlot) {
	if slot.Epoch <= c.epoch {
		return
	}
	if slot.Epoch != c.epoch+1 || slot.Local == nil || c.items == nil {
		c.items = nil
		c.bytes = 0
	} else {
		for shard, changes := range slot.Shards {
			for _, change := range changes {
				c.invalidate(shard, change.Key)
			}
		}
		for _, key := range slot.Local {
			c.invalidate(slot.shard, key)
		}
	}
	c.epoch = slot.Epoch
}

func (c *namespaceCache) remember(epoch uint64, s *batchSnapshot) {
	if c.epoch != epoch {
		return
	}
	if c.items == nil {
		c.items = make([]map[string]Item, len(s.items))
	}
	for shard, group := range s.items {
		for key, read := range group {
			if strings.HasPrefix(key, "system/") || strings.HasPrefix(key, "receipt/") {
				continue
			}
			if read.err != nil && !errors.Is(read.err, ErrNotFound) {
				continue
			}
			size := cacheItemBytes(key, read.item)
			if c.bytes+size > namespaceCacheBytes {
				c.items = nil
				c.bytes = 0
				return
			}
			if c.items[shard] == nil {
				c.items[shard] = make(map[string]Item)
			}
			c.items[shard][key] = read.item
			c.bytes += size
		}
	}
}

type batchRead struct {
	item Item
	err  error
	done chan struct{}
}

type batchSnapshot struct {
	*Cluster
	mu    sync.Mutex
	items []map[string]*batchRead
	cache []map[string]Item
}

func (s *batchSnapshot) Get(shard int, key string) (Item, error) {
	if s.cache != nil {
		if item, ok := s.cache[shard][key]; ok {
			if item.Version == 0 {
				return Item{}, ErrNotFound
			}
			return item, nil
		}
	}
	s.mu.Lock()
	group := s.items[shard]
	r := group[key]
	if r == nil {
		if group == nil {
			group = make(map[string]*batchRead)
			s.items[shard] = group
		}
		r = &batchRead{done: make(chan struct{})}
		group[key] = r
		s.mu.Unlock()
		r.item, r.err = s.Cluster.Get(shard, key)
		close(r.done)
	} else {
		s.mu.Unlock()
		<-r.done
	}
	return r.item, r.err
}

const tentativeVersion = math.MaxUint64 - 1

type View struct {
	cluster Store
	changes []map[string]Mutation
	cached  []map[string]Item
	scanned []map[string]struct{}
}

// DiscardWrites keeps the read and scan dependencies for conflict checking.
// This lets a rejected mutation commit just its receipt against this snapshot.
func (v *View) DiscardWrites() { clear(v.changes) }

func (v *View) Get(shard int, key string) (Item, error) {
	if m, ok := v.changes[shard][key]; ok {
		if m.Delete {
			return Item{}, ErrNotFound
		}
		return Item{Key: key, Version: tentativeVersion, Value: m.Value}, nil
	}
	if item, found := v.cached[shard][key]; found {
		if item.Version == 0 {
			return item, ErrNotFound
		}
		return item, nil
	}
	item, err := v.cluster.Get(shard, key)
	if err == nil || errors.Is(err, ErrNotFound) {
		if v.cached[shard] == nil {
			v.cached[shard] = make(map[string]Item)
		}
		v.cached[shard][key] = item
	}
	return item, err
}

func (v *View) Txn(shard int, conds []Cond, muts []Mutation) (uint64, error) {
	for i, cond := range conds {
		item, err := v.Get(shard, cond.Key)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return 0, err
		}
		if cond.Expect != item.Version && !(cond.Expect == ExpectPresent && err == nil) {
			return 0, &ConditionFailed{Index: uint32(i)}
		}
	}
	if v.changes[shard] == nil {
		v.changes[shard] = make(map[string]Mutation)
	}
	for _, m := range muts {
		v.changes[shard][m.Key] = m
	}
	return tentativeVersion, nil
}

func (v *View) Scan(shard int, prefix, after string, limit int) ([]Item, bool, error) {
	if v.scanned[shard] == nil {
		v.scanned[shard] = make(map[string]struct{})
	}
	v.scanned[shard][prefix] = struct{}{}
	pending := v.changes[shard]
	if len(pending) == 0 {
		return v.cluster.Scan(shard, prefix, after, limit)
	}
	// A buffered deletion may expose a later page. Read through the first
	// limit+1 surviving keys before merging inserts.
	rows := map[string]Item{}
	cursor := after
	for len(rows) <= limit {
		page, more, err := v.cluster.Scan(shard, prefix, cursor, limit+1)
		if err != nil {
			return nil, false, err
		}
		for _, item := range page {
			cursor = item.Key
			if _, replaced := pending[item.Key]; !replaced {
				rows[item.Key] = item
			}
		}
		if !more {
			break
		}
	}
	for key, m := range pending {
		if !m.Delete && key > after && strings.HasPrefix(key, prefix) {
			rows[key] = Item{Key: key, Version: tentativeVersion, Value: m.Value}
		}
	}
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	more := len(keys) > limit
	if more {
		keys = keys[:limit]
	}
	result := make([]Item, 0, len(keys))
	for _, k := range keys {
		result = append(result, rows[k])
	}
	return result, more, nil
}

// CoordinatorMoved names a metadata peer that advanced the decision during a
// speculative operation. The operation has no effects and may be sent there.
type CoordinatorMoved struct {
	ID string
}

func (e *CoordinatorMoved) Error() string { return "kv: namespace coordinator moved to " + e.ID }

type atomicRequest struct {
	deadline time.Time
	body     func(Transaction) error
	observe  func(shards int, committed, recovered bool)
	done     chan error
}

type prepared struct {
	view   View
	result error
}

const (
	atomicBatchLimit = 64
	atomicBatchBytes = 8 << 20
)

// Atomic serializes a namespace operation with other namespace operations.
func (c *Cluster) Atomic(body func(Store) error) error {
	return c.AtomicObserved(time.Now().Add(c.RetryBudget), func(tx Transaction) error {
		return body(tx)
	}, nil)
}

func (c *Cluster) AtomicObserved(deadline time.Time, body func(Transaction) error, observe func(shards int, committed, recovered bool)) error {
	req := &atomicRequest{deadline: deadline, body: body, observe: observe, done: make(chan error, 1)}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case c.requests <- req:
	case <-timer.C:
		return ErrUnavailable
	}
	// Once enqueued, the callback may be in flight and owns the caller's result.
	// An expired request is retired by the worker before a new evaluation.
	return <-req.done
}

func (c *Cluster) runAtomic() {
	var batch []*atomicRequest
	for {
		if len(batch) == 0 {
			batch = append(batch, <-c.requests)
		}
	drain:
		for len(batch) < atomicBatchLimit {
			select {
			case req := <-c.requests:
				batch = append(batch, req)
			default:
				break drain
			}
		}
		active := batch[:0]
		for _, req := range batch {
			if time.Now().Before(req.deadline) {
				active = append(active, req)
			} else {
				req.done <- ErrUnavailable
			}
		}
		clear(batch[len(active):])
		batch = active
		if len(batch) != 0 {
			batch = c.atomicBatch(batch)
		}
	}
}

// An earlier write must not change any observation made by a later member.
// Read-only operations and definite errors also participate in this check.
// Conflicting operations are evaluated again against the next committed head.
func (p *prepared) conflicts(writes []map[string]Mutation) bool {
	for shard, group := range writes {
		for key := range group {
			if _, read := p.view.cached[shard][key]; read {
				return true
			}
			if _, written := p.view.changes[shard][key]; written {
				return true
			}
			for prefix := range p.view.scanned[shard] {
				if strings.HasPrefix(key, prefix) {
					return true
				}
			}
		}
	}
	return false
}

func (c *Cluster) afterContention(batch []*atomicRequest, epoch uint64) []*atomicRequest {
	head, _, err := c.decision()
	local, _ := c.coordinator.Load().(string)
	if err != nil || head.Epoch <= epoch || head.Writer == "" || head.Writer == local {
		return batch
	}
	pending := batch[:0]
	for _, req := range batch {
		if req.observe == nil {
			pending = append(pending, req)
		} else {
			req.done <- &CoordinatorMoved{ID: head.Writer}
		}
	}
	clear(batch[len(pending):])
	return pending
}

func (c *Cluster) atomicBatch(batch []*atomicRequest) []*atomicRequest {
	head, target, err := c.decision()
	if err != nil {
		for _, req := range batch {
			req.done <- err
		}
		return nil
	}
	// The successor's CAS both records the next decision and retires this
	// one. Until that CAS, the prepared reads see this head's applied state.
	if head.Shards != nil {
		applied, err := c.applyDecision(head)
		if err != nil {
			for _, req := range batch {
				req.done <- err
			}
			return nil
		}
		if applied && batch[0].observe != nil {
			batch[0].observe(0, true, true)
		}
	}

	snapshot := &batchSnapshot{Cluster: c, items: make([]map[string]*batchRead, len(c.groups))}
	if c.cache.epoch == head.Epoch {
		snapshot.cache = c.cache.items
	}
	preparedOps := make([]prepared, len(batch))
	var readers sync.WaitGroup
	for i, req := range batch {
		readers.Add(1)
		go func(i int, req *atomicRequest) {
			defer readers.Done()
			p := &preparedOps[i]
			p.view = View{cluster: snapshot, changes: make([]map[string]Mutation, len(c.groups)),
				cached: make([]map[string]Item, len(c.groups)), scanned: make([]map[string]struct{}, len(c.groups))}
			p.result = req.body(&p.view)
		}(i, req)
	}
	readers.Wait()

	writes := make([]map[string]Mutation, len(c.groups))
	accepted := make([]bool, len(batch))
	mutates := make([]bool, len(batch))
	answered := make([]bool, len(batch))
	scopes := make([]int, len(batch))
	writer, _ := c.coordinator.Load().(string)
	next := decision{Epoch: head.Epoch + 1, Shards: make([][]Mutation, len(c.groups)), Writer: writer}
	dirty := false
	bytesUsed := 0
	for i := range batch {
		p := &preparedOps[i]
		if p.conflicts(writes) {
			continue
		}
		bytesNeeded := 0
		if p.result == nil {
			for _, changes := range p.view.changes {
				for key, m := range changes {
					// Include both the encoded decision and participant data.
					bytesNeeded += len(key)*6 + len(m.Value)*2 + 128
				}
			}
		}
		if dirty && bytesNeeded != 0 && bytesUsed+bytesNeeded > atomicBatchBytes {
			continue
		}
		accepted[i] = true
		bytesUsed += bytesNeeded
		if p.result != nil {
			continue
		}
		for shard, changes := range p.view.changes {
			if len(changes) == 0 {
				continue
			}
			if writes[shard] == nil {
				writes[shard] = make(map[string]Mutation)
			}
			namespace := false
			for key, m := range changes {
				writes[shard][key] = m
				next.Shards[shard] = append(next.Shards[shard], m)
				namespace = namespace || !strings.HasPrefix(key, "receipt/")
			}
			if namespace {
				scopes[i]++
			}
			dirty = true
			mutates[i] = true
		}
	}
	if dirty {
		local := next.Shards[target.shard]
		next.Shards[target.shard] = nil
		next.Local = make([]string, 0, len(local))
		for _, change := range local {
			next.Local = append(next.Local, change.Key)
		}
		commit := []Mutation{jsonPut(decisionKey, next)}
		// The decision shard can materialize its own writes in the same log
		// entry, leaving only the other participants for the recovery phase.
		commit = append(commit, local...)
		version, e := c.Txn(target.shard, []Cond{{Key: decisionKey, Expect: target.version}}, commit)
		for i, req := range batch {
			if req.observe != nil && scopes[i] > 0 && (e == nil || IsConditionFailed(e)) {
				req.observe(scopes[i], e == nil, false)
			}
		}
		if IsConditionFailed(e) {
			return c.afterContention(batch, head.Epoch)
		}
		if e == nil {
			// The successful CAS validates the snapshot. Accepted read-only
			// operations can reply while the new decision is materialized.
			for i, req := range batch {
				if accepted[i] && !mutates[i] {
					req.done <- preparedOps[i].result
					answered[i] = true
				}
			}
			slot := decisionSlot{decision: next, shard: target.shard, version: version}
			c.cache.remember(head.Epoch, snapshot)
			c.cache.advance(slot)
			c.decisionShard.Store(int32(target.shard))
			_, e = c.applyDecision(slot)
		}
		err = e
	} else {
		end, e := c.readDecision(target.shard)
		if e == nil {
			if !end.sameHead(target) {
				return c.afterContention(batch, head.Epoch)
			}
			c.cache.remember(head.Epoch, snapshot)
		}
		err = e
	}
	pending := batch[:0]
	for i, req := range batch {
		if !accepted[i] {
			pending = append(pending, req)
		} else if answered[i] {
			continue
		} else if err != nil {
			req.done <- err
		} else {
			req.done <- preparedOps[i].result
		}
	}
	clear(batch[len(pending):])
	return pending
}
