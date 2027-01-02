// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"infracraftbench.local/harborstone/internal/store"
)

const testKey = "kv/6b" // the storage key of "k"

func written(version uint64, digest string) Header {
	return Header{Key: testKey, Version: version, SessionKey: "session/" + digest + "/1", Digest: digest,
		Response: Response{Status: "ok", Definite: true, Version: strconv.FormatUint(version, 10)}}
}

func TestInterruptedMutationLosesItsVersionForGood(t *testing.T) {
	acknowledged, interrupted := written(3, "third"), written(4, "fourth")
	head := acknowledged
	head.Fence = 2 // this gateway has not seen the interrupted record
	rival := head.next(Request{Op: "put", Key: "aw==", Value: "dg==", Session: "r", Sequence: "1"}, testKey, "session/r/1", 2)
	if rival.Version != 4 || rival.compare(interrupted) <= 0 {
		t.Fatal("the interrupted record would replace its rival", rival.Header)
	}
	later := rival.next(Request{Op: "delete", Key: "aw==", Value: "dg==", Session: "r", Sequence: "2"}, testKey, "session/r/2", 3)
	if later.Version != 5 || !later.Deleted || later.Value != "" {
		t.Fatal("wrong tombstone", later)
	}
	for _, current := range []Header{rival.Header, later.Header} {
		if !current.includes(acknowledged.receipt()) || !current.includes(rival.receipt()) {
			t.Fatal("an acknowledged mutation is missing in", current)
		}
		if current.includes(interrupted.receipt()) {
			t.Fatal("the interrupted mutation has come back in", current)
		}
	}
}

func TestInterruptedMutationKeepsItsVersionWhenAdopted(t *testing.T) {
	interrupted := written(4, "fourth")
	adopted := interrupted
	adopted.Fence = 2
	if adopted.compare(interrupted) <= 0 || adopted.receipt() != interrupted.receipt() {
		t.Fatal("writing a record again has changed its origin", adopted)
	}
	next := adopted.next(Request{Op: "put", Key: "aw==", Session: "n", Sequence: "1"}, testKey, "session/n/1", 2)
	if !next.includes(interrupted.receipt()) {
		t.Fatal("the adopted mutation is missing in", next.Header)
	}
}

// A v0 write reached only A. The first read sees B and C. A new gateway
// with no index or outbox then has to answer from A and B alone.
func TestFirstReadAfterPowerLossBindsTheNextGateway(t *testing.T) {
	for _, name := range []string{"missing", "missing with repair", "existing"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			open := func() *store.DB {
				db, err := store.Open(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(db.Close)
				return db
			}
			s := fiveNodes()
			s.life, s.client = ctx, http.DefaultClient
			members := s.routes()[shard(testKey)].Replicas
			replicas := map[string]*replica{}
			for i, n := range s.Config.Nodes {
				r := &replica{Server: &Server{Self: n, client: s.client}, db: open(), placement: s.routes()}
				mux := http.NewServeMux()
				r.handle(mux)
				web := httptest.NewServer(mux)
				t.Cleanup(web.Close)
				s.Config.Nodes[i].URL = web.URL
				replicas[n.ID] = r
			}
			start := func(fence uint64, absent string) *gateway {
				g := &gateway{Server: s, db: open(), lineage: lineage{Fence: fence}, suspects: map[string]time.Time{}}
				g.seen.View = s.firstView()
				for i, n := range g.seen.View.Nodes {
					g.seen.View.Nodes[i].Reachable = n.ID != absent
				}
				g.slots[shard(testKey)] = make(chan struct{}, openRecords)
				return g
			}
			var before Record
			if name == "existing" {
				before = Record{Header: written(1, "old"), Value: "YQ=="}
				for _, id := range members {
					if err := replicas[id].db.Write(row(testKey, before), row(before.SessionKey, before.receipt())); err != nil {
						t.Fatal(err)
					}
				}
			}
			a := replicas[members[0]]
			lost := Record{Header: written(before.Version+1, "lost"), Value: "Yg=="}
			if err := a.db.Write(row(testKey, lost), row(lost.SessionKey, lost.receipt())); err != nil {
				t.Fatal(err)
			}
			first := start(1, members[0])
			if answer := first.read(ctx, testKey); answer != before.answer() {
				t.Fatal("wrong initial answer", answer)
			}
			if name == "missing with repair" {
				if err := a.pull(ctx, s.node(members[1]), "kv/", new(atomic.Uint64)); err != nil {
					t.Fatal(err)
				}
				for _, key := range []string{testKey, lost.SessionKey} {
					if _, err := a.db.Get(key); !errors.Is(err, store.ErrMissing) {
						t.Fatal("repair retained a losing v0 row", key, err)
					}
				}
			}
			next := start(2, members[2])
			if answer := next.read(ctx, testKey); answer != before.answer() {
				t.Fatal("the interrupted write reappeared", answer)
			}
			q := Request{Op: "put", Key: "aw==", Session: "new", Sequence: "1", Value: "Yw==",
				ExpectedVersion: strconv.FormatUint(before.Version, 10)}
			if answer := next.mutate(ctx, q, testKey, "session/new/1"); answer != lost.Response {
				t.Fatal("the interrupted write consumed the next version", answer)
			}
			overwrite := q
			overwrite.Session, overwrite.Value, overwrite.ExpectedVersion = "later", "ZA==", lost.Response.Version
			latest := next.mutate(ctx, overwrite, testKey, "session/later/1")
			if latest.Status != "ok" {
				t.Fatal("overwrite failed", latest)
			}
			// The replacement gateway has to recover even a superseded receipt.
			replaced := start(3, members[0])
			if answer := replaced.mutate(ctx, q, testKey, "session/new/1"); answer != lost.Response {
				t.Fatal("lost the original receipt", answer)
			}
			if answer := replaced.read(ctx, testKey); answer.Version != latest.Version || answer.Value != overwrite.Value {
				t.Fatal("retry changed the current record", answer)
			}
		})
	}
}

func TestLimitsOfRequests(t *testing.T) {
	good := Request{Op: "put", Key: "aw==", Value: "dg==", Session: "s", Sequence: "18446744073709551615", ExpectedVersion: "0"}
	if key, token, err := validate(good); err != nil || key != testKey || token != "session/s/18446744073709551615" {
		t.Fatal(key, token, err)
	}
	for name, change := range map[string]func(*Request){
		"operation":        func(q *Request) { q.Op = "copy" },
		"empty key":        func(q *Request) { q.Key = "" },
		"line break":       func(q *Request) { q.Value = "dg=\n=" },
		"loose padding":    func(q *Request) { q.Value = "dh==" },
		"no session":       func(q *Request) { q.Session = "" },
		"slash":            func(q *Request) { q.Session = "a/b" },
		"sequence zero":    func(q *Request) { q.Sequence = "0" },
		"sequence too big": func(q *Request) { q.Sequence = "18446744073709551616" },
		"leading zero":     func(q *Request) { q.ExpectedVersion = "01" },
	} {
		bad := good
		change(&bad)
		if _, _, err := validate(bad); err == nil {
			t.Error("accepted:", name)
		}
	}
}
