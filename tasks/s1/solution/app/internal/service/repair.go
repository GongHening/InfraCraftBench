// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	laneRate  = 20_000_000 // bytes per second
	laneChunk = 32 << 10
	movers    = 4 // records that a repair copies at the same time
)

// lane carries the repair traffic of one node. All transfers in both directions share its rate,
// which stays far below the limit of 50 MB in any second.
type lane struct {
	mu             sync.Mutex
	next           time.Time
	sent, received atomic.Uint64
}

// wait takes the turn of n bytes.
func (l *lane) wait(ctx context.Context, n int) error {
	l.mu.Lock()
	start := time.Now()
	if start.Before(l.next) {
		start = l.next
	}
	l.next = start.Add(time.Duration(n) * time.Second / laneRate)
	l.mu.Unlock()
	if pause := time.Until(start); pause > 0 && !sleep(ctx, pause) {
		return ctx.Err()
	}
	return nil
}

// paced passes a stream on at the rate of its lane.
type paced struct {
	ctx    context.Context
	lane   *lane
	count  *atomic.Uint64
	stream io.Reader
}

func (p paced) Read(b []byte) (int, error) {
	n, err := p.stream.Read(b[:min(len(b), laneChunk)])
	if n > 0 {
		p.count.Add(uint64(n))
		if late := p.lane.wait(p.ctx, n); late != nil {
			return n, late
		}
	}
	return n, err
}

func (l *lane) out(ctx context.Context) func(io.Reader) io.Reader {
	return func(r io.Reader) io.Reader { return paced{ctx, l, &l.sent, r} }
}

func (l *lane) in(ctx context.Context) func(io.Reader) io.Reader {
	return func(r io.Reader) io.Reader { return paced{ctx, l, &l.received, r} }
}

// receive reads a request that came in on the lane, reply answers it.
func (l *lane) receive(req *http.Request, v any) ([]byte, error) {
	raw, err := readAll(l.in(req.Context())(req.Body), req.ContentLength)
	if err != nil {
		return nil, err
	}
	return raw, json.Unmarshal(raw, v)
}

func (l *lane) reply(w http.ResponseWriter, req *http.Request, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = io.Copy(w, l.out(req.Context())(bytes.NewReader(body)))
}

// apply stores a record that this node has missed.
func (r *replica) apply(w http.ResponseWriter, req *http.Request) {
	var h Header
	raw, err := r.lane.receive(req, &h)
	if err == nil {
		err = r.install(req.Context(), h, raw)
	}
	if err != nil {
		refuse(w, err)
		return
	}
	r.lane.reply(w, req, []byte("{}"))
}

// fetch returns a record to a node that repairs itself.
func (r *replica) fetch(w http.ResponseWriter, req *http.Request) {
	var q query
	_, err := r.lane.receive(req, &q)
	var raw []byte
	if err == nil {
		raw, err = r.readCurrent(req.Context(), q.Key)
	}
	if err != nil {
		refuse(w, err)
		return
	}
	r.lane.reply(w, req, raw)
}

// listing asks for one page of what a node holds for a target: the headers of its records, or its
// receipts.
type listing struct {
	Prefix   string `json:"prefix"`
	Target   string `json:"target"`
	Receipts bool   `json:"receipts"`
	After    string `json:"after"`
}

type page struct {
	After    string     `json:"after"` // the last row that was looked at, empty at the end
	Records  []Header   `json:"records,omitempty"`
	Receipts []tokenRow `json:"receipts,omitempty"`
}

type tokenRow struct {
	Token   string  `json:"token"`
	Receipt Receipt `json:"receipt"`
}

func (r *replica) list(w http.ResponseWriter, req *http.Request) {
	var q listing
	if _, err := r.lane.receive(req, &q); err != nil {
		refuse(w, err)
		return
	}
	found, err := r.collect(q)
	if err != nil {
		refuse(w, err)
		return
	}
	body, err := json.Marshal(found)
	if err != nil {
		refuse(w, err)
		return
	}
	r.lane.reply(w, req, body)
}

func (r *replica) collect(q listing) (found page, err error) {
	prefix := q.Prefix
	if q.Receipts {
		prefix = "session/"
	}
	rows, err := r.db.Page(prefix, q.After, 256)
	if err != nil {
		return found, err
	}
	for _, row := range rows {
		found.After = row.Key
		if q.Receipts {
			var receipt Receipt
			if err := json.Unmarshal(row.Value, &receipt); err != nil {
				return found, fmt.Errorf("%s: %w", row.Key, err)
			}
			// A receipt of v0 does not name its key, so nobody can tell which nodes should have
			// it. The gateway still finds it here.
			if strings.HasPrefix(receipt.Key, q.Prefix) && r.assigned(receipt.Key, q.Target) {
				found.Receipts = append(found.Receipts, tokenRow{row.Key, receipt})
			}
			continue
		}
		key := strings.TrimPrefix(row.Key, absentPrefix)
		if !r.assigned(key, q.Target) {
			continue
		}
		var h Header
		if err := json.Unmarshal(row.Value, &h); err != nil {
			return found, fmt.Errorf("%s: %w", row.Key, err)
		}
		found.Records = append(found.Records, Header{Key: key, Version: h.Version, Fence: h.Fence})
	}
	return found, nil
}

// repair brings this node up to date with another replica. It answers when all copies are durable.
func (r *replica) repair(w http.ResponseWriter, req *http.Request) {
	var q struct {
		Source string `json:"source"`
		Prefix string `json:"prefix"`
	}
	if !decode(w, req, &q) {
		return
	}
	source := r.node(q.Source)
	if source.Role != "data" || source.ID == r.Self.ID || q.Prefix != "kv/" && q.Prefix != "obj/" {
		reply(w, http.StatusBadRequest, fail("INVALID_REQUEST", true, false))
		return
	}
	var copied atomic.Uint64
	unlock, err := r.repairs.lock(req.Context(), "repair")
	if err == nil {
		defer unlock()
		err = r.pull(req.Context(), source, q.Prefix, &copied)
	}
	if err != nil {
		log.Printf("repair of %s from %s: %v", q.Prefix, source.ID, err)
		reply(w, http.StatusServiceUnavailable, fail("UNAVAILABLE", false, true))
		return
	}
	reply(w, http.StatusOK, map[string]any{"status": "ok", "records": copied.Load()})
}

// pull copies the current records, fenced absences and receipts. The receipts need a pass of their own:
// a record that is up to date says nothing about the earlier mutations of its key.
func (r *replica) pull(ctx context.Context, source Node, prefix string, copied *atomic.Uint64) error {
	for _, q := range []listing{
		{Prefix: prefix, Target: r.Self.ID},
		{Prefix: absentPrefix + prefix, Target: r.Self.ID},
		{Prefix: prefix, Target: r.Self.ID, Receipts: true},
	} {
		for {
			answer, err := r.ask(ctx, source.URL+"/internal/repair/list", q)
			if err != nil {
				return err
			}
			var found page
			if err := json.Unmarshal(answer, &found); err != nil {
				return err
			}
			if found.After == "" {
				break
			}
			if found.After <= q.After {
				return errors.New("the source repeats itself")
			}
			q.After = found.After
			err = each(ctx, found.Records, func(ctx context.Context, theirs Header) error {
				return r.catchUp(ctx, source, theirs, copied)
			})
			if err != nil {
				return err
			}
			err = each(ctx, found.Receipts, func(ctx context.Context, theirs tokenRow) error {
				return r.restore(ctx, source, theirs, copied)
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// ask sends a request to another node on the repair lane.
func (r *replica) ask(ctx context.Context, url string, input any) ([]byte, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return r.exchange(ctx, url, body, r.lane.out(ctx), r.lane.in(ctx))
}

// catchUp copies a record if the source has a newer one.
func (r *replica) catchUp(ctx context.Context, source Node, theirs Header, copied *atomic.Uint64) error {
	unlock, err := r.keys.lock(ctx, theirs.Key)
	if err != nil {
		return err
	}
	have, err := r.header(theirs.Key)
	unlock()
	if err != nil || theirs.compare(have) <= 0 {
		return err
	}
	raw, err := r.ask(ctx, source.URL+"/internal/repair/fetch", query{Key: theirs.Key})
	if err != nil {
		return err
	}
	var h Header
	if err := json.Unmarshal(raw, &h); err != nil {
		return err
	}
	if h.SessionKey != "" {
		if _, err := r.holds(h.SessionKey, h.receipt()); err != nil {
			return err
		}
	}
	copied.Add(1)
	return r.install(ctx, h, raw)
}

// restore copies a receipt if its mutation is part of the history of the local record. The others
// belong to mutations that have lost their version, and stay behind.
func (r *replica) restore(ctx context.Context, source Node, theirs tokenRow, copied *atomic.Uint64) error {
	receipt := theirs.Receipt
	// If the mutation came after the pass over the records, its record comes first.
	latest := Header{Key: receipt.Key, Version: receipt.version(), Fence: receipt.Origin}
	if err := r.catchUp(ctx, source, latest, copied); err != nil {
		return err
	}
	unlock, err := r.keys.lock(ctx, receipt.Key)
	if err != nil {
		return err
	}
	defer unlock()
	have, err := r.header(receipt.Key)
	if err != nil || !have.includes(receipt) {
		return err
	}
	if held, err := r.holds(theirs.Token, receipt); err != nil || held {
		return err
	}
	return r.db.Write(row(theirs.Token, receipt))
}

// holds reports whether the node has a receipt already. It fails if the node has the receipt of a
// different request for the same session and sequence: no copy may decide which of them is right.
func (r *replica) holds(token string, theirs Receipt) (bool, error) {
	var ours Receipt
	if err := load(r.db, token, &ours); err != nil {
		return false, err
	}
	if ours.Digest != "" && ours.Digest != theirs.Digest {
		return false, fmt.Errorf("different receipts for %s", token)
	}
	return ours == theirs, nil
}

// each runs a function for all items on a few workers. The first error stops the others.
func each[T any](ctx context.Context, items []T, work func(context.Context, T) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	queue := make(chan T, len(items))
	for _, item := range items {
		queue <- item
	}
	close(queue)
	var workers sync.WaitGroup
	for i := 0; i < min(movers, len(items)); i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for item := range queue {
				if ctx.Err() != nil {
					return
				}
				if err := work(ctx, item); err != nil {
					cancel(err)
					return
				}
			}
		}()
	}
	workers.Wait()
	return context.Cause(ctx)
}
