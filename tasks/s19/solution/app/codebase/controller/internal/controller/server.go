// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"heron/internal/agentapi"
	"heron/internal/events"
	"heron/internal/spec"
	"heron/internal/store"
)

const maxBody = 1 << 20

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]apiError{"error": {Code: code, Message: message}})
}

// Handler returns the public and internal HTTP API.
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", c.handleSubmit)
	mux.HandleFunc("GET /v1/jobs", c.handleList)
	mux.HandleFunc("GET /v1/jobs/{id}", c.handleStatus)
	mux.HandleFunc("GET /v1/jobs/{id}/events", c.handleEvents)
	mux.HandleFunc("GET /v1/jobs/{id}/checkpoints", c.handleCheckpoints)
	mux.HandleFunc("POST /v1/jobs/{id}/cancel", c.handleCancel)
	mux.HandleFunc("POST /internal/v1/reports", c.handleReport)
	mux.HandleFunc("GET /metrics", c.handleMetrics)
	mux.HandleFunc("GET /healthz", c.handleHealth)
	mux.HandleFunc("GET /readyz", c.handleReady)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "unknown path")
	})
	return mux
}

type jobView map[string]any

func (c *Controller) view(job store.Job) jobView {
	var attempt, step, reason any
	if job.AttemptID != "" {
		attempt = job.AttemptID
	}
	if job.FailureReason != "" {
		reason = job.FailureReason
	}
	if latest, ok := c.latestCheckpoint(job); ok {
		step = latest
	}
	return jobView{"job_id": job.ID, "name": job.Spec.Name, "api_version": job.Spec.APIVersion,
		"spec": job.Spec.Normalized(), "state": job.State, "failure_reason": reason,
		"attempt": job.Attempt, "attempt_id": attempt, "automatic_launches": max(0, job.Attempt-1),
		"last_committed_step": step, "created_unix_ms": job.CreatedUnixMs, "updated_unix_ms": job.UpdatedUnixMs}
}

func (c *Controller) handleSubmit(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "INVALID_SPEC", err.Error())
		return
	}
	sp, err := spec.Parse(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_SPEC", err.Error())
		return
	}
	job, err := c.jobs.Create(*sp)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	c.poke()
	writeJSON(w, http.StatusCreated, map[string]any{"job_id": job.ID, "state": job.State})
}

func (c *Controller) handleList(w http.ResponseWriter, r *http.Request) {
	jobs := c.jobs.List()
	views := make([]jobView, 0, len(jobs))
	for _, job := range jobs {
		views = append(views, c.view(job))
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": views})
}

func (c *Controller) handleStatus(w http.ResponseWriter, r *http.Request) {
	job, err := c.jobs.Get(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "unknown job")
		return
	}
	writeJSON(w, http.StatusOK, c.view(job))
}

func queryInt(r *http.Request, name string, fallback, low, high int) (int, bool) {
	return queryIntFromRaw(r.URL.Query().Get(name), fallback, low, high)
}

func queryIntFromRaw(raw string, fallback, low, high int) (int, bool) {
	if raw == "" {
		return fallback, true
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < low || value > high {
		return 0, false
	}
	return value, true
}

func (c *Controller) handleEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := c.jobs.Get(id); err != nil {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "unknown job")
		return
	}
	offset, okOffset := queryInt(r, "after", 0, 0, 1<<30)
	limit, okLimit := queryInt(r, "limit", 100, 1, 500)
	if !okOffset || !okLimit {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "after/limit out of range")
		return
	}
	page, next := events.Page(c.jobs.Events(id), offset, limit)
	var nextOffset any
	if next >= 0 {
		nextOffset = next
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": page, "next_after": nextOffset})
}

func (c *Controller) handleCheckpoints(w http.ResponseWriter, r *http.Request) {
	job, err := c.jobs.Get(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "unknown job")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"checkpoints": c.catalog(job)})
}

func (c *Controller) handleCancel(w http.ResponseWriter, r *http.Request) {
	job, err := c.Cancel(r.PathValue("id"))
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "NOT_FOUND", "unknown job")
	case errors.Is(err, errInvalidState):
		writeError(w, http.StatusConflict, "INVALID_STATE", "job is "+string(job.State))
	case err != nil:
		writeError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
	default:
		writeJSON(w, http.StatusOK, map[string]any{"job_id": job.ID, "state": job.State})
	}
}

func (c *Controller) handleReport(w http.ResponseWriter, r *http.Request) {
	var report agentapi.StageReport
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&report); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	if !c.HandleReport(report) {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "report has had no effect yet, repeat it")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *Controller) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_ = c.metrics.Write(w, c.jobs.List(), c.latestCheckpoint, c.jobs.Events)
}

func (c *Controller) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (c *Controller) handleReady(w http.ResponseWriter, r *http.Request) {
	if !c.Ready() {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "recovering")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
