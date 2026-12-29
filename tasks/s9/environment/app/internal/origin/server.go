// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package origin

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"bramble/internal/manifest"
	"bramble/internal/metrics"
)

// Config is rendered from the inventory by scripts/render_config.py.
type Config struct {
	Listen         string  `json:"listen"`
	DataDir        string  `json:"data_dir"`
	AdminTokenFile string  `json:"admin_token_file"`
	MaxEgressMB    float64 `json:"max_egress_mb"` // per response, MiB/s; 0 = unlimited
}

type Server struct {
	cfg     Config
	store   *Store
	token   string
	metrics *metrics.Registry
}

func NewServer(cfg Config, store *Store, token string) *Server {
	return &Server{cfg: cfg, store: store, token: token, metrics: metrics.NewRegistry()}
}

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	body, err := json.Marshal(value)
	if err != nil {
		status = http.StatusInternalServerError
		body = []byte(`{"code":"INTERNAL","message":"encode"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	w.Write(body)
}

func fail(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, apiError{Code: code, Message: message})
}

func (s *Server) storeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		fail(w, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, ErrNotSealed):
		fail(w, http.StatusConflict, "NOT_SEALED", err.Error())
	case errors.Is(err, ErrEmpty):
		fail(w, http.StatusConflict, "EMPTY", err.Error())
	case errors.Is(err, ErrInvalidName):
		fail(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
	default:
		log.Printf("origin: %v", err)
		fail(w, http.StatusInternalServerError, "INTERNAL", err.Error())
	}
}

// countingWriter meters (and optionally paces) one response body.
type countingWriter struct {
	http.ResponseWriter
	status  int
	sent    int64
	rate    float64
	started time.Time
}

func (c *countingWriter) WriteHeader(status int) {
	c.status = status
	c.ResponseWriter.WriteHeader(status)
}

func (c *countingWriter) Write(p []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	n, err := c.ResponseWriter.Write(p)
	c.sent += int64(n)
	if c.rate > 0 {
		due := time.Duration(float64(c.sent) / c.rate * float64(time.Second))
		if wait := due - time.Since(c.started); wait > 0 {
			time.Sleep(wait)
		}
	}
	return n, err
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	cw := &countingWriter{ResponseWriter: w, started: time.Now()}
	if s.cfg.MaxEgressMB > 0 {
		cw.rate = s.cfg.MaxEgressMB * 1024 * 1024
	}
	route := s.route(cw, r)
	node := r.Header.Get("X-Node-Id")
	if node == "" {
		node = "unknown"
	}
	s.metrics.Add("bramble_origin_bytes_sent", "MiB sent to nodes", map[string]string{"node_id": node}, float64(cw.sent)/(1024*1024))
	status := cw.status
	if status == 0 {
		status = http.StatusOK
	}
	s.metrics.Add("bramble_origin_requests", "requests by path class", map[string]string{"path": route, "status": strconv.Itoa(status)}, 1)
}

func (s *Server) admin(r *http.Request) bool {
	return s.token != "" && r.Header.Get("X-Bramble-Admin-Token") == s.token
}

// route dispatches and returns a coarse route name for metrics.
func (s *Server) route(w http.ResponseWriter, r *http.Request) string {
	path := strings.Trim(r.URL.Path, "/")
	parts := strings.Split(path, "/")
	switch {
	case path == "healthz":
		writeJSON(w, http.StatusOK, map[string]bool{"ready": true})
		return "other"
	case path == "metrics":
		var buf bytes.Buffer
		s.metrics.WriteText(&buf)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Write(buf.Bytes())
		return "other"
	case len(parts) == 4 && parts[0] == "v1" && parts[1] == "models" && parts[3] == "versions" && r.Method == http.MethodGet:
		versions, err := s.store.Versions(parts[2])
		if err != nil {
			s.storeError(w, err)
			return "other"
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"model": parts[2], "versions": versions})
		return "other"
	case len(parts) >= 6 && parts[0] == "v1" && parts[1] == "models" && parts[3] == "versions":
		return s.versionRoute(w, r, parts[2], parts[4], parts[5:])
	}
	fail(w, http.StatusNotFound, "NOT_FOUND", "no route")
	return "other"
}

func (s *Server) versionRoute(w http.ResponseWriter, r *http.Request, model, version string, rest []string) string {
	switch {
	case len(rest) == 1 && rest[0] == "manifest" && r.Method == http.MethodGet:
		data, err := s.store.Manifest(model, version)
		if err != nil {
			s.storeError(w, err)
			return "manifest"
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Write(data)
		return "manifest"
	case len(rest) == 1 && rest[0] == "seal" && r.Method == http.MethodPost:
		if !s.admin(r) {
			fail(w, http.StatusUnauthorized, "UNAUTHENTICATED", "admin token required")
			return "admin"
		}
		m, err := s.store.Seal(model, version)
		if err != nil {
			s.storeError(w, err)
			return "admin"
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"model": model, "version": version, "files": len(m.Files), "total_bytes": m.TotalBytes})
		return "admin"
	case len(rest) == 2 && rest[0] == "files" && r.Method == http.MethodPut:
		if !s.admin(r) {
			fail(w, http.StatusUnauthorized, "UNAUTHENTICATED", "admin token required")
			return "admin"
		}
		entry, err := s.store.Put(model, version, rest[1], r.Body)
		if err != nil {
			s.storeError(w, err)
			return "admin"
		}
		writeJSON(w, http.StatusCreated, entry)
		return "admin"
	case len(rest) == 2 && rest[0] == "files" && r.Method == http.MethodGet:
		f, err := s.store.OpenFile(model, version, rest[1])
		if err != nil {
			s.storeError(w, err)
			return "file"
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			s.storeError(w, err)
			return "file"
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeContent(w, r, rest[1], info.ModTime(), f)
		return "file"
	}
	if !manifest.ValidModel(model) {
		fail(w, http.StatusBadRequest, "INVALID_ARGUMENT", "bad model")
		return "other"
	}
	fail(w, http.StatusNotFound, "NOT_FOUND", "no route")
	return "other"
}
