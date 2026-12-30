// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"

	"lattice.local/meta/internal/inventory"
)

const (
	// A chunk server that needs longer than this for a health check gets no new chunks.
	healthTimeout = 500 * time.Millisecond
	// A chunk server walks its whole volume to measure it. The limit leaves time to report a failure within the
	// 1200 ms that a client waits for one attempt.
	volumeTimeout = time.Second
)

type volumeUsage struct {
	Capacity uint64 `json:"capacity_bytes"`
	Physical uint64 `json:"physical_used_bytes"`
}

// askChunks sends one GET request to every chunk server at the same time and reports which of them answered in time.
func (s *Service) askChunks(path string, timeout time.Duration, read func(server int, body io.Reader) error) []bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	answered := make([]bool, len(s.chunks))
	var pending sync.WaitGroup
	for i, chunk := range s.chunks {
		pending.Add(1)
		go func(i int, url string) {
			defer pending.Done()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				return
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				return
			}
			defer response.Body.Close()
			answered[i] = response.StatusCode == http.StatusOK && read(i, response.Body) == nil
		}(i, "http://"+chunk.HTTPAddr()+path)
	}
	pending.Wait()
	return answered
}

// healthyChunks lists the chunk servers that can take new chunks.
func (s *Service) healthyChunks() []inventory.Process {
	answered := s.askChunks("/healthz", healthTimeout, func(int, io.Reader) error { return nil })
	healthy := make([]inventory.Process, 0, len(s.chunks))
	for i, ok := range answered {
		if ok {
			healthy = append(healthy, s.chunks[i])
		}
	}
	return healthy
}

// volumes adds up the capacity and the physical usage of all chunk servers. It returns nil unless all of them answer.
func (s *Service) volumes() *volumeUsage {
	parts := make([]volumeUsage, len(s.chunks))
	answered := s.askChunks("/capacity", volumeTimeout, func(server int, body io.Reader) error {
		return json.NewDecoder(body).Decode(&parts[server])
	})
	total := &volumeUsage{}
	for i, ok := range answered {
		if !ok {
			return nil
		}
		total.Capacity += parts[i].Capacity
		total.Physical += parts[i].Physical
	}
	return total
}
