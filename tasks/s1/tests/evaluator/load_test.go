// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestResponseDeadline(t *testing.T) {
	for _, test := range []struct{ name, status, code string }{
		{"headers", "info", "TIMEOUT"},
		{"body", "info", "TIMEOUT"},
		{"malformed", "error", "PROTOCOL"},
		{"complete", "ok", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				switch test.name {
				case "complete":
					io.WriteString(w, `{"status":"ok","definite":true,"retryable":false,"version":"1","value":"YQ=="}`)
				case "malformed":
					io.WriteString(w, "{")
				case "headers", "body":
					if test.name == "body" {
						io.WriteString(w, "{")
						w.(http.Flusher).Flush()
					}
					select {
					case <-r.Context().Done():
					case <-time.After(3 * time.Second):
					}
				}
			}))
			defer server.Close()
			row := send(server.Client(), server.URL, demand{Op: "get", Body: []byte("{}")}, monotonic())
			if row["status"] != test.status || row["code"] != test.code {
				t.Fatalf("unexpected response: %v", row)
			}
			if test.code == "TIMEOUT" && row["return"].(int64)-row["scheduled"].(int64) < int64(1490*time.Millisecond) {
				t.Fatal("timeout lost its latency", row)
			}
			if test.name == "body" && row["http"] != http.StatusOK {
				t.Fatal("did not receive response headers", row)
			}
		})
	}
}
