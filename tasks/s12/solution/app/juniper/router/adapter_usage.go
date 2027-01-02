// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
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
	order     int // Journal order breaks ties within one admission second, also after replay.
	prompt    int64
	delivered int64
}

// adapterUsage accounts the adapter requests in a journal, so that a new router process goes on with the same numbers.
type adapterUsage struct {
	mu       sync.Mutex
	file     *os.File
	size     int64 // The length of the complete events in the file.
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
	if err := u.replay(); err != nil {
		file.Close()
		return nil, err
	}
	return u, nil
}

// replay reads the journal and removes the event that the last process did not finish.
func (u *adapterUsage) replay() error {
	reader := bufio.NewReaderSize(u.file, 1<<20)
	for {
		line, err := reader.ReadSlice('\n')
		if err == io.EOF {
			return u.file.Truncate(u.size)
		}
		if err != nil {
			return err
		}
		var event billingEvent
		if err := json.Unmarshal(line, &event); err != nil {
			return err
		}
		u.apply(event)
		u.size += int64(len(line))
	}
}

func (u *adapterUsage) apply(event billingEvent) {
	if a := event.Admission; a != nil {
		u.requests[a.ID] = &billableRequest{admission: *a, order: len(u.requests)}
		return
	}
	if request := u.requests[event.ID]; request != nil && event.Delivered > request.delivered {
		request.prompt = event.Prompt
		request.delivered = event.Delivered
	}
}

// append records an event. Once it is written, it survives the end of this process.
func (u *adapterUsage) append(event billingEvent) error {
	line, err := json.Marshal(event)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	if _, err := u.file.Write(line); err != nil {
		// What was written of the line must not run into the next one.
		return errors.Join(err, u.file.Truncate(u.size))
	}
	u.size += int64(len(line))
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

// deliver records that the client is about to have `completion` tokens of a request. Requests for the base model have
// no id and are not accounted here.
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

// tokenCount is how many tokens an engine has sampled for a request.
type tokenCount struct {
	ID      string `json:"usage_id"`
	Release string `json:"release"`
	Tokens  int64  `json:"tokens"`
}

// report lists the usage of the units whose first request was admitted in [from, to). The requests of a tenant with the
// same key within an hour are one unit. Bill its longest answer to the first version that delivered content.
func (u *adapterUsage) report(tenant string, from, to int64, sampled []tokenCount) []*adapterUsageRow {
	u.mu.Lock()
	defer u.mu.Unlock()
	type unit struct {
		key string
		at  int64
	}
	charged := make(map[unit]*adapterUsageRow)
	longest := make(map[unit]int64)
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
	sort.Slice(requests, func(i, j int) bool {
		if requests[i].At == requests[j].At {
			return requests[i].order < requests[j].order
		}
		return requests[i].At < requests[j].At
	})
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
		key := unit{request.Key, at}
		if charged[key] == nil {
			row := ensure(request.Adapter)
			row.Requests++
			row.PromptTokens += request.prompt
			charged[key] = row
		}
		if request.delivered > longest[key] {
			charged[key].CompletionTokens += request.delivered - longest[key]
			longest[key] = request.delivered
		}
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

// deviceTokens asks an engine for the tokens that its device has sampled for each request.
func (s *Server) deviceTokens(ctx context.Context, engine *Engine) ([]tokenCount, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, engine.URL+"/internal/device-usage", nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+os.Getenv("JUNIPER_USAGE_TOKEN"))
	response, err := s.pool.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s answered %d", engine.Node, response.StatusCode)
	}
	var counts []tokenCount
	err = json.NewDecoder(response.Body).Decode(&counts)
	return counts, err
}

func (s *Server) handleAdapterUsage(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.authenticate(r)
	if !ok {
		writeError(w, &apiError{401, "unauthorized", "missing or unknown API key", false})
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, &apiError{405, "invalid_request", "use GET", false})
		return
	}
	from, first := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)
	to, last := strconv.ParseInt(r.URL.Query().Get("to"), 10, 64)
	if first != nil || last != nil || from >= to || uint64(to)-uint64(from) > 2678400 {
		writeError(w, &apiError{400, "invalid_request", "invalid usage window", false})
		return
	}
	type reply struct {
		counts []tokenCount
		err    error
	}
	replies := make(chan reply, len(s.pool.engines))
	for _, engine := range s.pool.engines {
		go func(engine *Engine) {
			counts, err := s.deviceTokens(r.Context(), engine)
			replies <- reply{counts, err}
		}(engine)
	}
	var sampled []tokenCount
	for range s.pool.engines {
		answer := <-replies
		if answer.err != nil {
			// Without one engine the numbers would be too low, and nothing would show it.
			log.Printf("juniper-router: device usage: %v", answer.err)
			writeError(w, &apiError{503, "overloaded", "device usage temporarily unavailable", true})
			return
		}
		sampled = append(sampled, answer.counts...)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "juniper.usage", "tenant": tenant.ID, "from": from, "to": to,
		"data": s.adapterUsage.report(tenant.ID, from, to, sampled),
	})
}
