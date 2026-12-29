// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"heron/internal/agentapi"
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
	return mux
}

type jobView struct {
	JobID              string       `json:"job_id"`
	Name               string       `json:"name"`
	State              store.State  `json:"state"`
	Attempt            int          `json:"attempt"`
	AttemptID          string       `json:"attempt_id"`
	Restarts           int          `json:"restarts"`
	FailureReason      string       `json:"failure_reason,omitempty"`
	Spec               spec.JobSpec `json:"spec"`
	LastCheckpointStep *int         `json:"last_checkpoint_step"`
	CreatedUnixMs      int64        `json:"created_unix_ms"`
	UpdatedUnixMs      int64        `json:"updated_unix_ms"`
}

func (c *Controller) view(job store.Job) jobView {
	v := jobView{
		JobID: job.ID, Name: job.Spec.Name, State: job.State, Attempt: job.Attempt, AttemptID: job.AttemptID,
		Restarts: job.Restarts, FailureReason: job.FailureReason, Spec: job.Spec,
		CreatedUnixMs: job.CreatedUnixMs, UpdatedUnixMs: job.UpdatedUnixMs,
	}
	if step, ok := c.latestCheckpoint(job); ok {
		v.LastCheckpointStep = &step
	}
	return v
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
	c.events.Append(job.ID, "", "job_submitted", map[string]any{"name": job.Spec.Name})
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
	offset, okOffset := queryInt(r, "offset", 0, 0, 1<<30)
	limit, okLimit := queryInt(r, "limit", 100, 1, 1000)
	if !okOffset || !okLimit {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "offset/limit out of range")
		return
	}
	page, next := c.events.Page(id, offset, limit)
	var nextOffset any
	if next >= 0 {
		nextOffset = next
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": page, "next_offset": nextOffset})
}

func (c *Controller) handleCheckpoints(w http.ResponseWriter, r *http.Request) {
	job, err := c.jobs.Get(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "unknown job")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job_id": job.ID, "stages": c.stageCheckpoints(job)})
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
	c.HandleReport(report)
	w.WriteHeader(http.StatusNoContent)
}

func (c *Controller) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	c.metrics.Write(w, c.jobs.List(), c.latestCheckpoint)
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
