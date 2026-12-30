// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

var adapterName = regexp.MustCompile(`^([a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?)(?:@(latest|[1-9][0-9]{0,5}))?$`)

// boundAdapter is the adapter version that a request was resolved to.
type boundAdapter struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
	Release string `json:"release"`
}

// registryAdapter is an adapter as the registry describes it.
type registryAdapter struct {
	Name     string `json:"name"`
	Latest   int    `json:"latest"`
	Versions []struct {
		Version int    `json:"version"`
		Release string `json:"release"`
		Deleted bool   `json:"deleted"`
	} `json:"versions"`
}

const (
	// registryPatience is longer than the registry needs to restart.
	registryPatience = 5 * time.Second
	registryRetry    = 100 * time.Millisecond
)

// The registry commits one transaction after the other. Excess requests queue in the transport, where cancellation and
// the timeout still apply. Changes have connections of their own: the acknowledgement of a deletion waits for the
// engines, up to a few seconds if one of them is down, and resolutions must not wait for it.
var (
	resolveHTTP = registryHTTP(4, 2*time.Second)
	changeHTTP  = registryHTTP(8, 9*time.Second)
)

func registryHTTP(connections int, timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: &http.Transport{
		DialContext:         (&net.Dialer{Timeout: time.Second}).DialContext,
		MaxConnsPerHost:     connections,
		MaxIdleConnsPerHost: connections,
		IdleConnTimeout:     time.Minute,
	}}
}

func (s *Server) askRegistryOnce(ctx context.Context, tenant, method, suffix string, body []byte) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, method, s.cfg.RegistryURL+"/internal/v2/adapters"+suffix, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("X-Juniper-Tenant", tenant)
	request.Header.Set("Content-Type", "application/json")
	client := changeHTTP
	if method == http.MethodGet {
		client = resolveHTTP
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	reply, err := io.ReadAll(response.Body)
	return response.StatusCode, reply, err
}

// askRegistry sends a catalog request and waits for a registry that is restarting. A change is sent again only if it
// cannot have arrived.
func (s *Server) askRegistry(ctx context.Context, tenant, method, suffix string, body []byte) (int, []byte, error) {
	deadline := time.Now().Add(registryPatience)
	for {
		status, reply, err := s.askRegistryOnce(ctx, tenant, method, suffix, body)
		repeatable := method == http.MethodGet || neverSent(err)
		if err == nil || !repeatable || ctx.Err() != nil || time.Now().After(deadline) {
			return status, reply, err
		}
		pause(ctx, registryRetry)
	}
}

// awaitRegistry returns when the registry has answered for the first time.
func (s *Server) awaitRegistry() {
	for {
		response, err := resolveHTTP.Get(s.cfg.RegistryURL + "/healthz")
		if err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				s.registrySeen.Store(true)
				return
			}
		}
		time.Sleep(registryRetry)
	}
}

// aliasArrivalGrace lets a request that reaches the router just after an alias move still use the
// target in effect before it. Such a request arrived before the move committed, and therefore before
// the move was acknowledged, so that target was current within the request's lifetime.
const aliasArrivalGrace = 2 * time.Millisecond

// aliasHistoryRetention bounds how long committed alias moves are kept for ordering requests.
const aliasHistoryRetention = time.Minute

// aliasMove is one alias move committed through this router: when its request reached the
// router, when the registry confirmed it, and the target it replaced.
type aliasMove struct {
	arrived   time.Time
	committed time.Time
	previous  int
}

// aliasHistory orders alias resolution by the time requests reach the router rather than by the
// time a handler gets to resolve them, so that a request that arrived before a move resolves to
// the target in effect at its arrival even when the move overtakes it inside the router.
type aliasHistory struct {
	mu    sync.Mutex
	moves map[string][]aliasMove
}

func aliasKey(tenant, name string) string { return tenant + "\x00" + name }

// A move and a resolution of the same alias must agree on commit order. Bound
// lock memory independently of the names supplied by clients, and avoid queuing
// an entire fleet's unrelated promotions behind one network round trip at a time.
func (s *Server) aliasGate(tenant, name string) *sync.RWMutex {
	h := fnv.New32a()
	_, _ = io.WriteString(h, aliasKey(tenant, name))
	return &s.aliasGates[h.Sum32()%uint32(len(s.aliasGates))]
}

func (h *aliasHistory) record(tenant, name string, move aliasMove) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.moves == nil {
		h.moves = map[string][]aliasMove{}
	}
	key := aliasKey(tenant, name)
	kept := make([]aliasMove, 0, len(h.moves[key])+1)
	for _, earlier := range h.moves[key] {
		if move.committed.Sub(earlier.committed) < aliasHistoryRetention {
			kept = append(kept, earlier)
		}
	}
	h.moves[key] = append(kept, move)
}

// targetAt returns the alias target in effect when a request arrived, if a move committed through
// this router after that arrival. Moves are recorded in commit order under the alias gate.
func (h *aliasHistory) targetAt(tenant, name string, arrived time.Time) (int, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, move := range h.moves[aliasKey(tenant, name)] {
		if arrived.Before(move.arrived.Add(aliasArrivalGrace)) && arrived.Before(move.committed) {
			return move.previous, true
		}
	}
	return 0, false
}

// resolveAdapter binds a reference to one version of an adapter of the tenant.
func (s *Server) resolveAdapter(ctx context.Context, tenant, ref string, arrived time.Time) (*boundAdapter, *apiError) {
	match := adapterName.FindStringSubmatch(ref)
	if match == nil {
		return nil, &apiError{400, "invalid_adapter_ref", "invalid adapter reference", false}
	}
	gate := s.aliasGate(tenant, match[1])
	gate.RLock()
	defer gate.RUnlock()
	status, reply, err := s.askRegistry(ctx, tenant, http.MethodGet, "/"+match[1], nil)
	if err != nil {
		return nil, &apiError{503, "overloaded", "catalog unavailable", true}
	}
	if status == http.StatusNotFound {
		return nil, &apiError{404, "adapter_not_found", "unknown adapter", false}
	}
	var adapter registryAdapter
	if status != http.StatusOK || json.Unmarshal(reply, &adapter) != nil {
		return nil, &apiError{500, "internal", "invalid catalog response", false}
	}
	version := adapter.Latest
	if match[2] != "" && match[2] != "latest" {
		version, _ = strconv.Atoi(match[2])
	} else if earlier, ok := s.aliases.targetAt(tenant, adapter.Name, arrived); ok && earlier != version {
		for _, item := range adapter.Versions {
			if item.Version == earlier && !item.Deleted {
				version = earlier
			}
		}
	}
	for _, item := range adapter.Versions {
		if item.Version != version {
			continue
		}
		if item.Deleted {
			return nil, &apiError{409, "adapter_version_deleted", "adapter version deleted", false}
		}
		return &boundAdapter{adapter.Name, version, item.Release}, nil
	}
	return nil, &apiError{404, "adapter_version_not_found", "unknown adapter version", false}
}

// handleAdapters passes the catalog routes of a tenant on to the registry.
func (s *Server) handleAdapters(w http.ResponseWriter, r *http.Request) {
	arrived := time.Now()
	tenant, ok := s.authenticate(r)
	if !ok {
		writeError(w, &apiError{401, "unauthorized", "missing or unknown API key", false})
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodPut, http.MethodDelete:
	default:
		writeError(w, &apiError{405, "invalid_request", "unsupported catalog method", false})
		return
	}
	body, problem := readBody(w, r)
	if problem != nil {
		writeError(w, problem)
		return
	}
	suffix := strings.TrimPrefix(r.URL.EscapedPath(), "/v1/adapters")
	move := r.Method == http.MethodPut && strings.HasSuffix(suffix, "/aliases/latest")
	name := strings.TrimSuffix(strings.TrimPrefix(suffix, "/"), "/aliases/latest")
	if move {
		gate := s.aliasGate(tenant.ID, name)
		gate.Lock()
		defer gate.Unlock()
	}
	status, reply, err := s.askRegistry(r.Context(), tenant.ID, r.Method, suffix, body)
	if err != nil {
		// The registry may have committed a change whose answer was lost.
		unchanged := r.Method == http.MethodGet || neverSent(err)
		writeError(w, &apiError{503, "overloaded", "catalog unavailable", unchanged})
		return
	}
	if status == http.StatusServiceUnavailable {
		writeError(w, &apiError{503, "overloaded", "the artifact cannot be read now", true})
		return
	}
	if move && status == http.StatusOK {
		var moved struct {
			Previous *int `json:"previous"`
		}
		if json.Unmarshal(reply, &moved) == nil && moved.Previous != nil {
			s.aliases.record(tenant.ID, name, aliasMove{arrived: arrived, committed: time.Now(), previous: *moved.Previous})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(reply)
}
