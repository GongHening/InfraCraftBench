// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package repair

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
)

func takeover(t *testing.T, inv *config.Inventory, id string, epoch uint64, previous *Monitor) *Monitor {
	t.Helper()
	log, err := wal.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	core := cluster.New(inv, config.Node{ID: id}, state.New(), log)
	if previous != nil {
		if err := core.Replicate(epoch-1, previous.core.Self.ID, previous.core.Log.From(0, 0)); err != nil {
			t.Fatal(err)
		}
		if err := core.State.Reset(log); err != nil {
			t.Fatal(err)
		}
	}
	if err := core.Promote(epoch, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	return New(core)
}

func TestRiskAfterFailover(t *testing.T) {
	deliveries := make(chan []byte, 8)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		deliveries <- body
		if len(deliveries)%2 == 1 {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(204)
		}
	}))
	defer sink.Close()
	inv := &config.Inventory{AlertURL: sink.URL}
	start := time.Unix(1000, 0)
	missing := map[string]bool{"c01": true}
	first := takeover(t, inv, "a", 1, nil)
	first.updateRisk(1, missing, 1, start)
	first.updateRisk(1, missing, 1, start.Add(59*time.Second))
	if len(deliveries) != 0 {
		t.Fatal("premature alert")
	}
	first.updateRisk(1, missing, 1, start.Add(time.Minute))
	first.updateRisk(1, missing, 1, start.Add(62*time.Second))
	if len(deliveries) != 2 {
		t.Fatal("missing firing or retry")
	}
	second := takeover(t, inv, "b", 2, first)
	second.updateRisk(1, missing, 2, start.Add(70*time.Second))
	second.updateRisk(0, nil, 2, start.Add(80*time.Second))
	third := takeover(t, inv, "a", 3, second)
	third.updateRisk(0, nil, 3, start.Add(90*time.Second))
	third.updateRisk(0, nil, 3, start.Add(92*time.Second))
	if len(deliveries) != 4 || third.core.State.Risk().SinceNS != 0 {
		t.Fatal("missing or repeated resolution")
	}
	id := ""
	for _, expected := range []string{"firing", "resolved"} {
		body, retry := <-deliveries, <-deliveries
		var doc struct {
			EventID string `json:"event_id"`
			State   string `json:"state"`
		}
		if err := json.Unmarshal(body, &doc); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(body, retry) || doc.State != expected || doc.EventID == "" || id != "" && id != doc.EventID {
			t.Fatalf("inconsistent alert: %s, retry %s", body, retry)
		}
		id = doc.EventID
	}
}

func TestRiskLastAttemptAcrossTakeover(t *testing.T) {
	var count atomic.Int32
	sending, finish := make(chan struct{}), make(chan struct{})
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if count.Add(1) == 6 {
			close(sending)
			<-finish
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer sink.Close()
	release := sync.OnceFunc(func() { close(finish) })
	defer release()
	inv := &config.Inventory{AlertURL: sink.URL}
	first := takeover(t, inv, "a", 1, nil)
	start := time.Unix(1000, 0)
	missing := map[string]bool{"c01": true}
	first.updateRisk(1, missing, 1, start)
	for i := 0; i < 5; i++ {
		first.updateRisk(1, missing, 1, start.Add(time.Minute+time.Duration(i)*time.Second))
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		first.updateRisk(1, missing, 1, start.Add(65*time.Second))
	}()
	select {
	case <-sending:
	case <-time.After(2 * time.Second):
		t.Fatal("last allowed delivery did not start")
	}
	// The successor sees the replicated log while attempt six is in flight.
	second := takeover(t, inv, "b", 2, first)
	release()
	<-done
	second.updateRisk(1, missing, 2, start.Add(67*time.Second))
	if count.Load() != 6 {
		t.Fatalf("one delivery and five retries allowed, observed %d", count.Load())
	}
}
