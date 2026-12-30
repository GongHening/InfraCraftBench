// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"context"
	"errors"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"infracraftbench.local/harborstone/internal/store"
)

// gateway decides the order of the mutations of every key. There is one at a time, and its volume
// can be empty.
//
// Each start of the process takes a new fence, which is higher than all earlier ones, and has it
// promised by data nodes that hold two replicas of every shard. From then on these refuse the
// writes of its predecessors, also those that are still under way.
//
// The volume keeps index/<key> with the header of the current record, receipt/<token> with the
// receipts of the mutations that this volume has seen, and outbox/<node>/<key>/<version> with
// records that a replica has missed. A client learns nothing that is not in the index. A record
// that a power loss interrupted has no owner until adopt has settled it.
type gateway struct {
	*Server
	db    *store.DB
	names names                     // one lock per receipt and per key, taken in this order
	slots [ShardCount]chan struct{} // records of each shard that are on their way to the replicas
	lane  lane                      // for the outbox

	claimed atomic.Bool // the gateway may work, and lineage is valid
	lineage lineage

	mu       sync.Mutex
	seen     sighting             // the newest view of any controller
	suspects map[string]time.Time // data nodes that were late, and until when the others go first
	hedges   float64              // reads that may be sent to a second replica
}

// lineage is what the volume of a gateway says about itself.
type lineage struct {
	Fence uint64 `json:"fence"` // of the last process
	// Complete says that the volume has seen every mutation there ever was, so that nobody else
	// has to be asked for a receipt.
	Complete bool `json:"complete"`
}

const (
	patience     = 5 * time.Second // for all that comes before the first copy of a record
	answerTime   = 8 * time.Second // before the client is told that the outcome is open
	viewInterval = 150 * time.Millisecond
	viewTimeout  = 250 * time.Millisecond
)

func newGateway(s *Server) (*gateway, error) {
	g := &gateway{Server: s, suspects: map[string]time.Time{}, hedges: hedgeBurst}
	err := os.MkdirAll(s.Self.DataDir, 0o700)
	if err != nil {
		return nil, err
	}
	if g.db, err = store.Open(s.Self.DataDir); err != nil {
		return nil, err
	}
	for i := range g.slots {
		g.slots[i] = make(chan struct{}, openRecords)
	}
	g.seen.View = s.firstView()
	for _, n := range s.members("control") {
		s.run(func(ctx context.Context) { g.follow(ctx, n) })
	}
	for _, n := range s.members("data") {
		s.run(func(ctx context.Context) { g.deliver(ctx, n) })
	}
	s.run(g.takeOver)
	return g, nil
}

func (g *gateway) handle(mux *http.ServeMux) { mux.HandleFunc("/v1/op", g.operate) }

func (g *gateway) metrics() string { return "" }

func (g *gateway) close() { g.db.Close() }

func (g *gateway) ready() bool {
	v := g.view()
	return g.claimed.Load() && v.covers(v.reachable)
}

func (g *gateway) view() View {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.seen.View
}

// follow keeps up with the view of one controller.
func (g *gateway) follow(ctx context.Context, n Node) {
	for sleep(ctx, viewInterval) {
		var found sighting
		attempt, cancel := context.WithTimeout(ctx, viewTimeout)
		err := g.call(attempt, n.URL+"/internal/view", nil, &found)
		cancel()
		if err != nil || len(found.View.Routes) != ShardCount {
			continue
		}
		g.mu.Lock()
		if found.Origin != g.seen.Origin || found.newer(g.seen) {
			g.seen = found
		}
		g.mu.Unlock()
	}
}

// takeOver makes this process the gateway as soon as enough data nodes answer.
func (g *gateway) takeOver(ctx context.Context) {
	reported := ""
	for {
		err := g.claim(ctx)
		if err == nil {
			log.Printf("gateway with fence %d", g.lineage.Fence)
			return
		}
		if reported != err.Error() {
			reported = err.Error()
			log.Printf("not yet the gateway: %v", err)
		}
		if !sleep(ctx, pause) {
			return
		}
	}
}

func (g *gateway) claim(ctx context.Context) error {
	var own lineage
	if err := load(g.db, "lineage", &own); err != nil {
		return err
	}
	answers, err := g.canvass(ctx, 0)
	if err != nil {
		return err
	}
	var highest uint64
	for _, a := range answers {
		highest = max(highest, a.Fence)
	}
	if own.Fence < highest {
		// Another gateway has worked since then, so the index is out of date. The receipts and the
		// outbox belong to mutations that have succeeded, and stay valid.
		if err := g.forget("index/"); err != nil {
			return err
		}
		own.Complete = false
	}
	own.Fence = max(own.Fence, highest) + 1
	if err := g.db.Write(row("lineage", own)); err != nil {
		return err
	}
	if answers, err = g.canvass(ctx, own.Fence); err != nil {
		return err
	}
	// Nobody else can write any more. If there is no receipt now, this volume will see them all.
	blank := len(answers) == len(g.members("data"))
	for _, a := range answers {
		blank = blank && !a.Receipts
	}
	if blank && !own.Complete {
		own.Complete = true
		if err := g.db.Write(row("lineage", own)); err != nil {
			return err
		}
	}
	g.lineage = own
	g.claimed.Store(true)
	return nil
}

// canvass asks the data nodes which fence is in use, or to accept a new one. It fails if the
// answers do not cover all shards. Any two canvasses that succeed have nodes in common, so a fence
// cannot escape the next gateway.
func (g *gateway) canvass(ctx context.Context, fence uint64) (map[string]promised, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	found := gather(ctx, g.members("data"), func(ctx context.Context, n Node) (promised, error) {
		var p promised
		err := g.call(ctx, n.URL+"/internal/fence", query{Fence: fence}, &p)
		return p, err
	}, everyone[promised])
	if !g.view().covers(func(id string) bool { _, ok := found[id]; return ok }) {
		return nil, errors.New("too few data nodes answer")
	}
	return found, nil
}

// forget deletes all rows with a prefix.
func (g *gateway) forget(prefix string) error {
	for {
		rows, err := g.db.Page(prefix, "", 256)
		if err != nil || len(rows) == 0 {
			return err
		}
		for i := range rows {
			rows[i].Value = nil
		}
		if err := g.db.Write(rows...); err != nil {
			return err
		}
	}
}

func (g *gateway) operate(w http.ResponseWriter, req *http.Request) {
	var q Request
	if !decode(w, req, &q) {
		return
	}
	key, token, err := validate(q)
	if err != nil {
		reply(w, http.StatusBadRequest, fail("INVALID_REQUEST", true, false))
		return
	}
	answer := fail("UNAVAILABLE", true, true)
	if g.claimed.Load() {
		if token == "" {
			answer = g.read(req.Context(), key)
		} else {
			answer = g.finish(req.Context(), fail("UNAVAILABLE", false, true), func(ctx context.Context) Response {
				return g.mutate(ctx, q, key, token)
			})
		}
	}
	reply(w, http.StatusOK, answer)
}

// finish does work that must come to its end, also when the client has left. If it takes too
// long, the client gets the other answer.
func (g *gateway) finish(ctx context.Context, otherwise Response, work func(context.Context) Response) Response {
	ctx, cancel := context.WithTimeout(ctx, answerTime)
	defer cancel()
	done := make(chan Response, 1)
	g.run(func(ctx context.Context) { done <- work(ctx) })
	select {
	case answer := <-done:
		return answer
	case <-ctx.Done():
		return otherwise
	}
}

// read serves a GET. If the index knows the record, it needs no lock: the version was current when
// the index was read. Otherwise the reader waits for the mutation in progress, or settles the key.
func (g *gateway) read(ctx context.Context, key string) Response {
	unavailable := fail("UNAVAILABLE", true, true)
	_, record, ok := g.current(ctx, key)
	if ok {
		return record.answer()
	}
	if ctx.Err() != nil {
		return unavailable // the client has left
	}
	return g.finish(ctx, unavailable, func(ctx context.Context) Response {
		ctx, cancel := context.WithTimeout(ctx, patience)
		defer cancel()
		unlock, err := g.names.lock(ctx, key)
		if err != nil {
			return unavailable
		}
		defer unlock()
		head, record, ok := g.current(ctx, key)
		if !ok {
			if record, err = g.adopt(ctx, key, "/internal/get", head); err != nil {
				return unavailable
			}
		}
		return record.answer()
	})
}

// current returns the header that the index has, and the record if a replica still has it.
func (g *gateway) current(ctx context.Context, key string) (head Header, record Record, ok bool) {
	if err := load(g.db, "index/"+key, &head); err != nil || head.Version == 0 {
		return head, record, false
	}
	if head.Deleted {
		return head, Record{Header: head}, true
	}
	record, ok = g.fetch(ctx, head)
	return head, record, ok
}

// mutate puts a new record on top of the current one. It holds both locks until the outcome is
// known, however long that takes. Until commit, nothing has happened and the client may retry.
func (g *gateway) mutate(ctx context.Context, q Request, key, token string) Response {
	unavailable := fail("UNAVAILABLE", true, true)
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	for _, name := range []string{token, key} {
		unlock, err := g.names.lock(ctx, name)
		if err != nil {
			return unavailable
		}
		defer unlock()
	}
	var head Header
	if err := load(g.db, "index/"+key, &head); err != nil {
		return unavailable
	}
	if head.Version == 0 {
		record, err := g.adopt(ctx, key, "/internal/lookup", head)
		if err != nil {
			return unavailable
		}
		head = record.Header
	}
	signature := digest(q)
	earlier, err := g.recall(ctx, key, token, signature, head)
	switch {
	case err != nil:
		return unavailable
	case earlier.Digest == signature:
		return earlier.Response
	case earlier.Digest != "":
		return fail("SESSION_CONFLICT", true, false)
	case q.ExpectedVersion != "" && q.ExpectedVersion != strconv.FormatUint(head.Version, 10),
		head.Version == math.MaxUint64:
		return fail("CONFLICT", true, false)
	}
	record := head.next(q, key, token, g.lineage.Fence)
	switch g.commit(record) {
	case nil:
		return record.Response
	case errBusy:
		return unavailable
	default:
		return fail("UNAVAILABLE", false, true)
	}
}
