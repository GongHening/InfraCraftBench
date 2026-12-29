package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"
)

type admission struct {
	Tenant  string
	Key     string
	ID      string
	At      int64
	Adapter boundAdapter
}

type billingEvent struct {
	Admission *admission `json:",omitempty"`
	ID        string     `json:",omitempty"`
	Prompt    int64      `json:",omitempty"`
	Delivered int64      `json:",omitempty"`
}

type billableRequest struct {
	admission
	prompt    int64
	delivered int64
}

type adapterUsage struct {
	mu       sync.Mutex
	file     *os.File
	requests map[string]*billableRequest
}

func openAdapterUsage(dir string) (*adapterUsage, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(dir, "adapter-usage.jsonl"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	u := &adapterUsage{file: file, requests: map[string]*billableRequest{}}
	reader := bufio.NewReader(file)
	var offset int64
	for {
		line, err := reader.ReadBytes('\n')
		if err == io.EOF {
			if len(line) != 0 {
				err = file.Truncate(offset)
				if err != nil {
					file.Close()
					return nil, err
				}
			}
			return u, nil
		}
		if err != nil {
			file.Close()
			return nil, err
		}
		var event billingEvent
		if err := json.Unmarshal(line, &event); err != nil {
			file.Close()
			return nil, err
		}
		u.apply(event)
		offset += int64(len(line))
	}
}

func (u *adapterUsage) apply(event billingEvent) {
	if a := event.Admission; a != nil {
		u.requests[a.ID] = &billableRequest{admission: *a}
		return
	}
	if request := u.requests[event.ID]; request != nil && event.Delivered > request.delivered {
		request.prompt = event.Prompt
		request.delivered = event.Delivered
	}
}

func (u *adapterUsage) append(event billingEvent) error {
	line, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, err := u.file.Write(append(line, '\n')); err != nil {
		return err
	}
	u.apply(event)
	return nil
}

func (u *adapterUsage) admit(tenant, key, id string, at time.Time, adapter boundAdapter) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if key == "" {
		key = "/" + id
	}
	return u.append(billingEvent{Admission: &admission{
		Tenant: tenant, Key: key, ID: id, At: at.Unix(), Adapter: adapter,
	}})
}

func (u *adapterUsage) deliver(id string, prompt, completion int64) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if request := u.requests[id]; request == nil || request.delivered >= completion {
		return nil
	}
	return u.append(billingEvent{ID: id, Prompt: prompt, Delivered: completion})
}

type adapterUsageRow struct {
	Name             string `json:"adapter"`
	Version          int    `json:"version"`
	Release          string `json:"release"`
	Requests         int64  `json:"requests"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	DeviceTokens     int64  `json:"device_tokens"`
}

type tokenCount struct {
	ID      string `json:"usage_id"`
	Release string `json:"release"`
	Tokens  int64  `json:"tokens"`
}

func (u *adapterUsage) report(tenant string, from, to int64, sampled []tokenCount) []*adapterUsageRow {
	u.mu.Lock()
	defer u.mu.Unlock()
	type unit struct {
		Key     string
		Time    int64
		Release string
	}
	best := make(map[unit]*billableRequest)
	rows := make(map[string]*adapterUsageRow)
	ensure := func(a boundAdapter) *adapterUsageRow {
		row := rows[a.Release]
		if row == nil {
			row = &adapterUsageRow{Name: a.Name, Version: a.Version, Release: a.Release}
			rows[a.Release] = row
		}
		return row
	}
	requests := make([]*billableRequest, 0)
	for _, request := range u.requests {
		if request.Tenant == tenant {
			requests = append(requests, request)
		}
	}
	sort.Slice(requests, func(i, j int) bool { return requests[i].At < requests[j].At })
	admitted := make(map[string]int64)
	inWindow := make(map[string]*billableRequest)
	for _, request := range requests {
		at, exists := admitted[request.Key]
		if !exists || request.At-at >= 3600 {
			at = request.At
			admitted[request.Key] = at
		}
		if at < from || at >= to {
			continue
		}
		inWindow[request.ID] = request
		if request.delivered == 0 {
			continue
		}
		key := unit{request.Key, at, request.Adapter.Release}
		if old := best[key]; old == nil || request.delivered > old.delivered {
			best[key] = request
		}
	}
	for _, request := range best {
		row := ensure(request.Adapter)
		row.Requests++
		row.PromptTokens += request.prompt
		row.CompletionTokens += request.delivered
	}
	for _, count := range sampled {
		if request := inWindow[count.ID]; request != nil && request.Adapter.Release == count.Release {
			ensure(request.Adapter).DeviceTokens += count.Tokens
		}
	}
	result := make([]*adapterUsageRow, 0, len(rows))
	for _, row := range rows {
		result = append(result, row)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Name == result[j].Name {
			return result[i].Version < result[j].Version
		}
		return result[i].Name < result[j].Name
	})
	return result
}

func (s *Server) handleAdapterUsage(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.authenticate(r)
	if !ok {
		writeError(w, apiError{401, "unauthorized", "missing or unknown API key", false})
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, apiError{405, "invalid_request", "use GET", false})
		return
	}
	from, first := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)
	to, last := strconv.ParseInt(r.URL.Query().Get("to"), 10, 64)
	if first != nil || last != nil || from >= to || uint64(to)-uint64(from) > 2678400 {
		writeError(w, apiError{400, "invalid_request", "invalid usage window", false})
		return
	}
	type result struct {
		rows []tokenCount
		err  error
	}
	results := make(chan result, len(s.pool.engines))
	for _, engine := range s.pool.engines {
		go func(engine *Engine) {
			request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, engine.URL+"/internal/device-usage", nil)
			var rows []tokenCount
			if err == nil {
				var response *http.Response
				request.Header.Set("Authorization", "Bearer "+os.Getenv("JUNIPER_USAGE_TOKEN"))
				response, err = s.pool.client.Do(request)
				if err == nil {
					defer response.Body.Close()
					if response.StatusCode == http.StatusOK {
						err = json.NewDecoder(response.Body).Decode(&rows)
					} else {
						err = errors.New("device usage unavailable")
					}
				}
			}
			results <- result{rows, err}
		}(engine)
	}
	var sampled []tokenCount
	for range s.pool.engines {
		response := <-results
		if response.err != nil {
			writeError(w, apiError{503, "overloaded", "device usage temporarily unavailable", true})
			return
		}
		sampled = append(sampled, response.rows...)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "juniper.usage", "tenant": tenant.ID, "from": from, "to": to,
		"data": s.adapterUsage.report(tenant.ID, from, to, sampled),
	})
}
