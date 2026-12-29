// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package controller

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"bramble/internal/metrics"
)

type Server struct {
	c       *Controller
	metrics *metrics.Registry
}

func NewServer(c *Controller) *Server {
	return &Server{c: c, metrics: metrics.NewRegistry()}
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
	writeJSON(w, status, map[string]string{"code": code, "message": message})
}

func controllerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		fail(w, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, ErrNotSealed):
		fail(w, http.StatusConflict, "NOT_SEALED", err.Error())
	case errors.Is(err, ErrRolloutActive):
		fail(w, http.StatusConflict, "ROLLOUT_ACTIVE", err.Error())
	case errors.Is(err, ErrInvalid):
		fail(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
	case errors.Is(err, ErrOrigin):
		fail(w, http.StatusBadGateway, "ORIGIN_UNAVAILABLE", err.Error())
	default:
		fail(w, http.StatusInternalServerError, "INTERNAL", err.Error())
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.Trim(r.URL.Path, "/")
	parts := strings.Split(path, "/")
	switch {
	case path == "healthz":
		writeJSON(w, http.StatusOK, map[string]bool{"ready": true})
	case path == "metrics":
		s.refreshMetrics()
		var buf bytes.Buffer
		s.metrics.WriteText(&buf)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Write(buf.Bytes())
	case path == "v1/rollouts" && r.Method == http.MethodPost:
		var req struct {
			Model   string `json:"model"`
			Version string `json:"version"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			fail(w, http.StatusBadRequest, "INVALID_ARGUMENT", "body must be a JSON object")
			return
		}
		rollout, err := s.c.Create(req.Model, req.Version)
		if err != nil {
			controllerError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, rollout)
	case path == "v1/rollouts" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]interface{}{"rollouts": s.c.List()})
	case len(parts) == 3 && parts[0] == "v1" && parts[1] == "rollouts" && r.Method == http.MethodGet:
		rollout, err := s.c.Get(parts[2])
		if err != nil {
			controllerError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, rollout)
	case path == "v1/reports" && r.Method == http.MethodPost:
		var rep Report
		if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
			fail(w, http.StatusBadRequest, "INVALID_ARGUMENT", "bad report")
			return
		}
		if err := s.c.Apply(rep); err != nil {
			controllerError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"accepted": true})
	case path == "v1/nodes" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]interface{}{"nodes": s.c.Nodes()})
	default:
		fail(w, http.StatusNotFound, "NOT_FOUND", "no route")
	}
}

func (s *Server) refreshMetrics() {
	counts := map[string]int{"running": 0, "completed": 0, "failed": 0}
	for _, r := range s.c.List() {
		counts[r.State]++
	}
	for state, n := range counts {
		s.metrics.Set("bramble_controller_rollouts", "rollouts by state", map[string]string{"state": state}, float64(n))
	}
}
