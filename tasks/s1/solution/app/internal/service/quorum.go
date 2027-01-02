// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"infracraftbench.local/harborstone/internal/store"
)

const (
	hedgeDelay  = 25 * time.Millisecond // far above a healthy read, far below a slow one
	hedgeShare  = 0.1                   // of all reads can go to a second replica
	hedgeBurst  = 10                    // of them at once
	suspicion   = time.Second           // for which a late node is not asked first
	fetchTime   = 2 * time.Second       // for a read without a lock
	resendDelay = 200 * time.Millisecond
	copyTime    = 10 * time.Second // for one attempt to store a copy
	openRecords = 64               // per shard
)

var errBusy = errors.New("too many records are on their way")

// ask reads the record of a key from one replica.
func (g *gateway) ask(ctx context.Context, node, path, key string) (Record, error) {
	var record Record
	err := g.call(ctx, g.node(node).URL+path, query{Key: key, Fence: g.lineage.Fence}, &record)
	if err == nil && record.Version > 0 && record.Key != key {
		err = fmt.Errorf("%s returned the record of another key", node)
	}
	return record, err
}

// fetch reads a known record from one replica. If that takes too long, a second replica is asked
// as well. The share of such reads is limited, because a second one makes things worse when all
// replicas are slow.
func (g *gateway) fetch(ctx context.Context, want Header) (Record, bool) {
	ctx, cancel := context.WithTimeout(ctx, fetchTime)
	defer cancel()
	type answer struct {
		node   string
		record Record
		err    error
	}
	ids := g.readers(want.Key)
	answers := make(chan answer, len(ids))
	var late <-chan time.Time
	asked, waiting := 0, 0
	next := func() {
		if asked == len(ids) {
			return
		}
		id := ids[asked]
		asked, waiting = asked+1, waiting+1
		late = time.After(hedgeDelay)
		go func() {
			record, err := g.ask(ctx, id, "/internal/get", want.Key)
			answers <- answer{id, record, err}
		}()
	}
	next()
	for waiting > 0 {
		select {
		case a := <-answers:
			waiting--
			if a.err == nil && a.record.Version == want.Version && a.record.Digest == want.Digest {
				return a.record, true
			}
			if a.err != nil {
				g.suspect(a.node)
			}
			next()
		case <-late:
			g.suspect(ids[asked-1])
			if asked < len(ids) && g.hedge() {
				next()
			}
		case <-ctx.Done():
			return Record{}, false
		}
	}
	return Record{}, false
}

// readers returns the replicas that may serve a read, the best one first.
func (g *gateway) readers(key string) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hedges = min(g.hedges+hedgeShare, hedgeBurst)
	ids := g.seen.View.healthy(key)
	now, leader := time.Now(), g.seen.View.Routes[shard(key)].Leader
	rank := func(id string) int {
		switch {
		case now.Before(g.suspects[id]):
			return 2
		case id != leader:
			return 1
		}
		return 0
	}
	slices.SortStableFunc(ids, func(a, b string) int { return rank(a) - rank(b) })
	return ids
}

func (g *gateway) suspect(node string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.suspects[node] = time.Now().Add(suspicion)
}

func (g *gateway) hedge() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.hedges < 1 {
		return false
	}
	g.hedges--
	return true
}

// adopt settles which record of a key is the current one, when the index does not know it or no
// replica has the one that it knows. After a power loss the replicas can hold different records,
// and one that nobody can reach now can hold yet another. The newest of two answers wins. Writing
// it again under the own fence makes it newer than whatever is hidden, now and for every later
// gateway. That is not necessary if all three replicas have answered and two agree.
func (g *gateway) adopt(ctx context.Context, key, path string, known Header) (Record, error) {
	ids := g.targets(key)
	if path == "/internal/get" {
		// No client may read from an isolated node, whatever that costs.
		if ids = g.view().healthy(key); len(ids) < 2 {
			return Record{}, errors.New("too few healthy replicas")
		}
	}
	var nodes []Node
	for _, id := range ids {
		nodes = append(nodes, g.node(id))
	}
	found := gather(ctx, nodes, func(ctx context.Context, n Node) (Record, error) {
		return g.ask(ctx, n.ID, path, key)
	}, func(found map[string]Record) bool { return len(found) >= 2 })
	if len(found) < 2 {
		return Record{}, errors.New("too few replicas answer")
	}
	var newest Record
	for _, record := range found {
		if record.compare(newest.Header) > 0 {
			newest = record
		}
	}
	copies := 0
	for _, record := range found {
		if record.compare(newest.Header) == 0 && record.Digest == newest.Digest {
			copies++
		}
	}
	switch order := newest.compare(known); {
	case order < 0:
		return Record{}, errors.New("the replicas have lost a record")
	case order == 0 && (newest.Version != 0 || newest.Fence == g.lineage.Fence || len(found) == 3):
		return newest, nil
	case len(found) == 3 && copies >= 2:
		g.remember(newest)
		return newest, nil
	}
	// Two empty replies can hide a first write on the absent replica. Fence
	// the absence on a quorum before answering, without consuming version 1.
	newest.Key, newest.Fence = key, g.lineage.Fence
	return newest, g.commit(newest)
}

// recall returns the receipt of an earlier mutation with the same session and sequence. Its key
// can be any other one, so the answers have to cover all shards.
func (g *gateway) recall(ctx context.Context, key, token, signature string, head Header) (Receipt, error) {
	var receipt Receipt
	err := load(g.db, "receipt/"+token, &receipt)
	if err != nil || receipt.Digest != "" || g.lineage.Complete {
		return receipt, err
	}
	v := g.view()
	nodes := g.members("data")
	if v.covers(v.usable) {
		nodes = slices.DeleteFunc(nodes, func(n Node) bool { return !v.usable(n.ID) })
	}
	enough := func(found map[string]Receipt) bool {
		return v.covers(func(id string) bool { _, ok := found[id]; return ok })
	}
	found := gather(ctx, nodes, func(ctx context.Context, n Node) (Receipt, error) {
		var r Receipt
		err := g.call(ctx, n.URL+"/internal/receipt", query{Key: token, Fence: g.lineage.Fence}, &r)
		return r, err
	}, enough)
	if !enough(found) {
		return Receipt{}, errors.New("too few data nodes answer")
	}
	for _, r := range found {
		ours := r.Key == key || r.Digest == signature
		if r.Digest == "" || ours && !head.includes(r) {
			continue // there is none, or it is what an interrupted mutation has left behind
		}
		if r.Digest == signature {
			return r, nil
		}
		receipt = r
	}
	return receipt, nil
}

// targets returns the replicas that get new records of a key at once. The others receive theirs
// through the outbox, unless they are needed for the second copy.
func (g *gateway) targets(key string) []string {
	v := g.view()
	if ids := v.healthy(key); len(ids) >= 2 {
		return ids
	}
	return v.Routes[shard(key)].Replicas
}

// commit makes a record the current one. It returns when two replicas have it, however long that
// takes, because no other record may get the same version from this process. Only a full shard is
// an error without consequences.
func (g *gateway) commit(record Record) error {
	slot := g.slots[shard(record.Key)]
	select {
	case slot <- struct{}{}:
		defer func() { <-slot }()
	default:
		return errBusy
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	missing, err := g.spread(g.life, record.Key, raw)
	if err != nil {
		return err
	}
	var rows []store.Row
	for _, id := range missing {
		rows = append(rows, store.Row{Key: fmt.Sprintf("outbox/%s/%s/%020d", id, record.Key, record.Version), Value: raw})
	}
	g.remember(record, rows...)
	return nil
}

// remember writes the index entry and the receipt of a record that two replicas have, together with
// other rows.
func (g *gateway) remember(record Record, rows ...store.Row) {
	rows = append(rows, row("index/"+record.Key, record.Header))
	if record.SessionKey != "" {
		rows = append(rows, row("receipt/"+record.SessionKey, record.receipt()))
	}
	if err := g.db.Write(rows...); err != nil {
		// The index may or may not know the record. Only a new start can tell.
		log.Fatalf("gateway volume: %v", err)
	}
}

// spread sends a record to its replicas until two have stored it, and returns the ones that are
// left. A third one that is about as fast as the others is worth a short wait.
func (g *gateway) spread(ctx context.Context, key string, raw []byte) (missing []string, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		node string
		err  error
	}
	replicas := g.view().Routes[shard(key)].Replicas
	results := make(chan result, len(replicas))
	asked, stored := map[string]bool{}, map[string]bool{}
	open := 0
	send := func() {
		for _, id := range g.targets(key) {
			if asked[id] {
				continue
			}
			asked[id] = true
			open++
			go func() {
				ctx, cancel := context.WithTimeout(ctx, copyTime)
				defer cancel()
				_, err := g.post(ctx, g.node(id).URL+"/internal/replicate", raw)
				results <- result{id, err}
			}()
		}
	}
	began := time.Now()
	resend := time.NewTicker(resendDelay)
	defer resend.Stop()
	var enough <-chan time.Time
	send()
	for len(stored) < 2 || open > 0 {
		select {
		case r := <-results:
			open--
			switch {
			case errors.Is(r.err, errReplaced):
				g.claimed.Store(false)
				return nil, r.err
			case r.err != nil:
				asked[r.node] = false
			default:
				stored[r.node] = true
				if len(stored) == 2 {
					enough = time.After(time.Since(began)/4 + 3*time.Millisecond)
				}
			}
		case <-resend.C:
			if len(stored) < 2 {
				send()
			}
		case <-enough:
			open = 0
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	for _, id := range replicas {
		if !stored[id] {
			missing = append(missing, id)
		}
	}
	return missing, nil
}

// deliver brings a data node the records that it has missed.
func (g *gateway) deliver(ctx context.Context, n Node) {
	prefix := "outbox/" + n.ID + "/"
	for sleep(ctx, time.Second) {
		after := ""
		for g.view().reachable(n.ID) {
			rows, err := g.db.Page(prefix, after, 64)
			if err != nil || len(rows) == 0 {
				break
			}
			after = rows[len(rows)-1].Key
			var delivered []store.Row
			for _, r := range rows {
				if g.hand(ctx, n, r.Value) == nil {
					delivered = append(delivered, store.Row{Key: r.Key})
				} else if !sleep(ctx, pause) || !g.view().reachable(n.ID) {
					break
				}
			}
			if len(delivered) > 0 && g.db.Write(delivered...) != nil {
				break
			}
		}
	}
}

func (g *gateway) hand(ctx context.Context, n Node, raw []byte) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, err := g.exchange(ctx, n.URL+"/internal/repair/apply", raw, g.lane.out(ctx), g.lane.in(ctx))
	return err
}
