// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type observation struct {
	status int
	body   []byte
	err    error
}

func (g *Gateway) collect(ctx context.Context, method, path string, budget time.Duration) []observation {
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	results := make([]observation, len(g.workers))
	var wg sync.WaitGroup
	for i, worker := range g.workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := g.request(ctx, worker.Admin, path, method, nil)
			if err != nil {
				results[i].err = err
				return
			}
			defer resp.Body.Close()
			results[i].status = resp.StatusCode
			results[i].body, results[i].err = io.ReadAll(resp.Body)
		}()
	}
	wg.Wait()
	return results
}

func (g *Gateway) Admin() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !g.closing.Load() {
			results := g.collect(r.Context(), http.MethodGet, "/readyz", time.Second)
			for _, r := range results {
				if r.status != 200 || r.err != nil {
					w.WriteHeader(503)
					return
				}
			}
			fmt.Fprintln(w, "ready")
			return
		}
		w.WriteHeader(503)
	})
	mux.HandleFunc("GET /metrics", g.serveMetrics)
	mux.HandleFunc("GET "+g.params.Admin.Prefix+"/kv", g.kv)
	mux.HandleFunc("POST "+g.params.Admin.Prefix+"/kv/flush", g.kv)
	return mux
}

func (g *Gateway) kv(w http.ResponseWriter, r *http.Request) {
	results := g.collect(r.Context(), r.Method, r.URL.Path, 4400*time.Millisecond)
	total := make(map[string]int)
	if r.Method == http.MethodPost {
		total["kv_blocks_used"] = 0
	} else {
		total["prefix_cache_blocks"] = 0
	}
	up := 0
	for _, r := range results {
		if r.err != nil {
			continue
		} // a node that is down owns no serving replica
		if r.status != 200 {
			w.WriteHeader(503)
			return
		}
		var view map[string]int
		if json.Unmarshal(r.body, &view) != nil {
			w.WriteHeader(503)
			return
		}
		for _, k := range []string{"kv_blocks_used", "prefix_cache_blocks"} {
			if v, ok := view[k]; ok {
				total[k] += v
			}
		}
		if width := view["block_tokens"]; width > 0 {
			total["block_tokens"] = width
		}
		up++
	}
	if up == 0 {
		w.WriteHeader(503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(total)
}

// Each local exporter owns its counters. Aggregate the reports before exposing one
// public address so a failed replica does not make the entire scrape unavailable.
func (g *Gateway) serveMetrics(w http.ResponseWriter, r *http.Request) {
	var local bytes.Buffer
	g.metrics.Write(&local)
	parts := [][]byte{local.Bytes()}
	for _, ob := range g.collect(r.Context(), http.MethodGet, "/metrics", time.Second) {
		if ob.status == 200 && ob.err == nil {
			parts = append(parts, ob.body)
		}
	}
	headers := make(map[string]bool)
	sums := make(map[string]float64)
	for _, part := range parts {
		s := bufio.NewScanner(bytes.NewReader(part))
		for s.Scan() {
			line := s.Text()
			if strings.HasPrefix(line, "# TYPE ") || strings.HasPrefix(line, "# HELP ") {
				headers[line] = true
				continue
			}
			if line == "" {
				continue
			}
			last := strings.LastIndexByte(line, ' ')
			if last < 1 {
				w.WriteHeader(503)
				return
			}
			v, err := strconv.ParseFloat(line[last+1:], 64)
			if err != nil {
				w.WriteHeader(503)
				return
			}
			sums[line[:last]] += v
		}
		if s.Err() != nil {
			w.WriteHeader(503)
			return
		}
	}
	var lines []string
	for line := range headers {
		lines = append(lines, line)
	}
	sort.Strings(lines)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	for _, line := range lines {
		fmt.Fprintln(w, line)
	}
	lines = lines[:0]
	for k := range sums {
		lines = append(lines, k)
	}
	sort.Strings(lines)
	for _, k := range lines {
		fmt.Fprintf(w, "%s %s\n", k, strconv.FormatFloat(sums[k], 'g', -1, 64))
	}
}
