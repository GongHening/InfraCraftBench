// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func engineStub(t *testing.T, handler http.HandlerFunc) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewServer(handler)
	return srv, strings.TrimPrefix(srv.URL, "http://")
}

func TestDispatchReadsEvents(t *testing.T) {
	srv, addr := engineStub(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		fmt.Fprintln(w, `{"kind":"start","prompt_tokens":5,"release":"sim-7b-v1","node":"n1"}`)
		fmt.Fprintln(w, `{"kind":"token","index":0,"token_id":300,"text":"Hel"}`)
		fmt.Fprintln(w, `{"kind":"done","finish_reason":"length","prompt_tokens":5,"completion_tokens":1}`)
	})
	defer srv.Close()
	st, err := NewClient().Dispatch(context.Background(), addr, Request{RequestID: "r1", Model: "sim-7b-v1"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if st.First.Kind != "start" || st.First.PromptTokens != 5 {
		t.Fatalf("first event %+v", st.First)
	}
	ev, err := st.Next()
	if err != nil || ev.Kind != "token" || ev.Text != "Hel" || ev.TokenID != 300 {
		t.Fatalf("token event %+v %v", ev, err)
	}
	ev, err = st.Next()
	if err != nil || ev.Kind != "done" || ev.CompletionTokens != 1 {
		t.Fatalf("done event %+v %v", ev, err)
	}
	if _, err := st.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestDispatchDefiniteError(t *testing.T) {
	srv, addr := engineStub(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"error":{"code":"overloaded","definite":true}}`)
	})
	defer srv.Close()
	_, err := NewClient().Dispatch(context.Background(), addr, Request{RequestID: "r2"}, time.Second)
	var de *DispatchError
	if !errors.As(err, &de) || !de.Definite || de.Status != http.StatusServiceUnavailable || !de.Retryable() {
		t.Fatalf("unexpected %v", err)
	}
}

func TestDispatchFirstEventTimeout(t *testing.T) {
	srv, addr := engineStub(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	})
	defer srv.Close()
	_, err := NewClient().Dispatch(context.Background(), addr, Request{RequestID: "r3"}, 100*time.Millisecond)
	var de *DispatchError
	if !errors.As(err, &de) || !de.Timeout {
		t.Fatalf("expected timeout, got %v", err)
	}
}
