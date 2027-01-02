// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package api serves the client and admin HTTP API of a metadata member.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"tidewater/meta/internal/chunkclient"
	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/placement"
	"tidewater/meta/internal/state"
)

const (
	maxKeyBytes  = 1024
	maxSize      = uint64(1) << 40
	maxBodyBytes = 16 << 20 // a commit lists up to maxSize/4 MiB chunks
)

var (
	uploadTokenPattern  = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)
	requestTokenPattern = regexp.MustCompile(`^[A-Za-z0-9_-]*$`)
	crcPattern          = regexp.MustCompile(`^[0-9a-f]{8}$`)
)

// errAlreadyDone ends a Mutate build without writing a record.
var errAlreadyDone = errors.New("already done")

// Handler is the HTTP entry point of tidemeta.
type Handler struct {
	core         *cluster.Core
	wal          func(http.ResponseWriter, *http.Request)
	migrate      func(uint64) error
	metricMu     sync.Mutex
	lastMigrated uint64
}

// New creates the handler.
func New(core *cluster.Core, walHandler func(http.ResponseWriter, *http.Request), force func(uint64) error) *Handler {
	handler := &Handler{core: core, wal: walHandler, migrate: force}
	rows := make([]spaceRow, 0)
	for _, node := range core.Inv.ByRole("chunk") {
		rows = append(rows, spaceRow{ID: node.ID})
	}
	handler.updateSpaceMetrics(rows)
	return handler
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.EscapedPath()
	get, post, del := r.Method == http.MethodGet, r.Method == http.MethodPost, r.Method == http.MethodDelete
	switch {
	case path == "/healthz" && get:
		h.healthz(w)
	case path == "/metrics" && get:
		h.metrics(w, r)
	case path == "/internal/v1/wal" && get:
		h.wal(w, r)
	case path == "/internal/v1/heartbeat" && post:
		h.heartbeat(w, r)
	case path == "/internal/v1/chunk-stored" && post:
		h.chunkStored(w, r)
	case path == "/v1/uploads" && post:
		h.beginUpload(w, r)
	case strings.HasPrefix(path, "/v1/uploads/") && strings.HasSuffix(path, "/commit") && post:
		h.commit(w, r, strings.TrimSuffix(strings.TrimPrefix(path, "/v1/uploads/"), "/commit"))
	case strings.HasPrefix(path, "/v1/keys/") && (get || del):
		key, err := url.PathUnescape(strings.TrimPrefix(path, "/v1/keys/"))
		if err != nil {
			h.fail(w, invalid("key is not percent-encoded correctly"))
			return
		}
		if get {
			h.getKey(w, key)
		} else {
			h.deleteKey(w, r, key)
		}
	case strings.HasPrefix(path, "/v1/objects/") && strings.HasSuffix(path, "/layout") && get:
		h.objectLayout(w, strings.TrimSuffix(strings.TrimPrefix(path, "/v1/objects/"), "/layout"), false)
	case path == "/admin/v1/cluster" && get:
		h.clusterView(w)
	case path == "/admin/v1/migration" && post:
		var req struct {
			State string `json:"state"`
		}
		if err := decode(r, &req); err != nil {
			h.fail(w, err)
			return
		}
		if req.State != "paused" && req.State != "running" {
			h.fail(w, invalid("invalid migration state"))
			return
		}
		if _, err := h.core.Mutate(state.RecMigration, func() (any, error) { return req.State, nil }); err != nil {
			h.fail(w, err)
			return
		}
		cluster.WriteJSON(w, http.StatusOK, h.migrationStatus())
	case path == "/admin/v1/migration" && get:
		h.answer(w, http.StatusOK, func() (any, error) { return h.migrationStatus(), nil })
	case path == "/admin/v1/space" && get:
		h.space(w, r)
	case path == "/admin/v1/layouts" && get:
		h.layouts(w, r)
	case strings.HasPrefix(path, "/admin/v1/objects/") && strings.HasSuffix(path, "/layout") && get:
		h.objectLayout(w, strings.TrimSuffix(strings.TrimPrefix(path, "/admin/v1/objects/"), "/layout"), true)
	case strings.HasPrefix(path, "/admin/v1/objects/") && strings.HasSuffix(path, "/migrate") && post:
		h.forceMigrate(w, strings.TrimSuffix(strings.TrimPrefix(path, "/admin/v1/objects/"), "/migrate"))
	case strings.HasPrefix(path, "/admin/v1/objects/") && strings.HasSuffix(path, "/rollback") && post:
		h.rollback(w, r, strings.TrimSuffix(strings.TrimPrefix(path, "/admin/v1/objects/"), "/rollback"))
	default:
		cluster.WriteError(w, &cluster.APIError{Status: http.StatusNotFound, Code: "INVALID_ARGUMENT", Message: "no such endpoint: " + r.Method + " " + path, Definite: true})
	}
}

// answer replies with what build reads from the state of the primary. This process can be
// suspended while another member takes over, so the reply counts only if the same term still
// holds after it was built.
func (h *Handler) answer(w http.ResponseWriter, status int, build func() (any, error)) {
	role, epoch, _ := h.core.Role()
	var reply any
	err := cluster.ErrNotPrimary
	if role == "primary" {
		reply, err = build()
		if role, now, _ := h.core.Role(); role != "primary" || now != epoch {
			err = cluster.ErrNotPrimary
		}
	}
	if err != nil {
		h.fail(w, err)
		return
	}
	cluster.WriteJSON(w, status, reply)
}

func invalid(msg string) *cluster.APIError {
	return &cluster.APIError{Status: http.StatusBadRequest, Code: "INVALID_ARGUMENT", Message: msg, Definite: true}
}

// fail maps internal errors onto the wire format.
func (h *Handler) fail(w http.ResponseWriter, err error) {
	var apiErr *cluster.APIError
	switch {
	case errors.As(err, &apiErr):
		cluster.WriteError(w, apiErr)
	case errors.Is(err, cluster.ErrNotPrimary):
		h.core.WriteNotPrimary(w)
	default:
		log.Printf("internal error: %v", err)
		cluster.WriteError(w, &cluster.APIError{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: err.Error(), Retryable: true})
	}
}

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return invalid("malformed JSON body: " + err.Error())
	}
	return nil
}

func validKey(key string) bool {
	return key != "" && len(key) <= maxKeyBytes && utf8.ValidString(key) && !strings.ContainsRune(key, 0)
}

func (h *Handler) healthz(w http.ResponseWriter) {
	role, _, _ := h.core.Role()
	cluster.WriteJSON(w, http.StatusOK, map[string]any{"ready": h.core.Ready(), "role": role})
}

type heartbeatBody struct {
	Node       string `json:"node"`
	UsedBytes  uint64 `json:"used_bytes"`
	Containers uint64 `json:"containers"`
}

func (h *Handler) heartbeat(w http.ResponseWriter, r *http.Request) {
	var hb heartbeatBody
	if err := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes)).Decode(&hb); err != nil || hb.Node == "" {
		h.fail(w, invalid("bad heartbeat"))
		return
	}
	h.core.NoteHeartbeat(hb.Node, hb.UsedBytes)
	_, epoch, primary := h.core.Role()
	cluster.WriteJSON(w, http.StatusOK, map[string]any{"meta_epoch": u64(epoch), "primary": primary})
}

type beginRequest struct {
	Key   string      `json:"key"`
	Size  json.Number `json:"size"`
	Token string      `json:"upload_token"`
}

type chunkPlanView struct {
	Index    uint32    `json:"index"`
	Length   uint64    `json:"length,string"`
	Replicas []NodeRef `json:"replicas"`
}

type uploadView struct {
	UploadID  uint64          `json:"upload_id,string"`
	ObjectID  uint64          `json:"object_id,string"`
	Key       string          `json:"key"`
	Size      uint64          `json:"size,string"`
	ChunkSize uint64          `json:"chunk_size,string"`
	Committed bool            `json:"committed"`
	Version   *string         `json:"version,omitempty"`
	Chunks    []chunkPlanView `json:"chunks"`
}

func (h *Handler) uploadReply(up state.Upload) uploadView {
	v := uploadView{UploadID: up.ID, ObjectID: up.ObjectID, Key: up.Key, Size: up.Size, ChunkSize: state.ChunkSize,
		Committed: up.Committed, Chunks: []chunkPlanView{}}
	if up.Committed {
		s := u64(up.Version)
		v.Version = &s
	}
	for _, p := range up.Plan {
		cv := chunkPlanView{Index: p.Index, Length: p.Length, Replicas: []NodeRef{}}
		for _, r := range p.Replicas {
			cv.Replicas = append(cv.Replicas, h.ref(r))
		}
		v.Chunks = append(v.Chunks, cv)
	}
	return v
}

func (h *Handler) beginUpload(w http.ResponseWriter, r *http.Request) {
	var req beginRequest
	if err := decode(r, &req); err != nil {
		h.fail(w, err)
		return
	}
	size, err := strconv.ParseUint(req.Size.String(), 10, 64)
	switch {
	case err != nil:
		h.fail(w, invalid("size must be a decimal u64"))
		return
	case !validKey(req.Key):
		h.fail(w, invalid("invalid key"))
		return
	case !uploadTokenPattern.MatchString(req.Token):
		h.fail(w, invalid("invalid upload_token"))
		return
	case size > maxSize:
		h.fail(w, &cluster.APIError{Status: http.StatusRequestEntityTooLarge, Code: "TOO_LARGE", Message: "object too large", Definite: true})
		return
	}
	var reply uploadView
	_, err = h.core.Mutate(state.RecUploadBegin, func() (any, error) {
		if up, ok := h.core.State.UploadByToken(req.Token); ok {
			if up.Key != req.Key || up.Size != size {
				return nil, &cluster.APIError{Status: http.StatusConflict, Code: "TOKEN_CONFLICT", Message: "upload token reused", Definite: true}
			}
			reply = h.uploadReply(up)
			return nil, errAlreadyDone
		}
		uploadID, objectID := h.core.State.NextIDs()
		plan, err := h.plan(size)
		if err != nil {
			return nil, err
		}
		body := state.UploadBegin{UploadID: uploadID, ObjectID: objectID, Key: req.Key, Size: size, Token: req.Token, Chunks: plan, AtMS: time.Now().UnixMilli()}
		reply = h.uploadReply(state.Upload{ID: uploadID, ObjectID: objectID, Key: req.Key, Size: size, Token: req.Token, Plan: plan})
		return body, nil
	})
	if err != nil && !errors.Is(err, errAlreadyDone) {
		h.fail(w, err)
		return
	}
	cluster.WriteJSON(w, http.StatusOK, reply)
}

// plan places every chunk on three racks, spreading consecutive chunks by usage.
func (h *Handler) plan(size uint64) ([]state.ChunkPlan, error) {
	var plan []state.ChunkPlan
	for index, offset := uint32(0), uint64(0); offset < size; index, offset = index+1, offset+state.ChunkSize {
		length := size - offset
		if length > state.ChunkSize {
			length = state.ChunkSize
		}
		cands := placement.FromInventory(h.core.Inv, h.core.NodeUp, h.core.UsedBytes)
		nodes, err := placement.ReplicasForUpload(cands)
		if err != nil {
			return nil, &cluster.APIError{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: "cannot place three replicas on available racks", Retryable: true, Definite: true}
		}
		for _, n := range nodes {
			h.core.PlanBytes(n, length)
		}
		plan = append(plan, state.ChunkPlan{Index: index, Length: length, Replicas: nodes})
	}
	return plan, nil
}

type commitRequest struct {
	Chunks []state.ChunkSum `json:"chunks"`
}

type commitReply struct {
	Key      string `json:"key"`
	ObjectID uint64 `json:"object_id,string"`
	Version  uint64 `json:"version,string"`
	Size     uint64 `json:"size,string"`
}

// chunkStored confirms an immutable upload before its coordinator replies to
// the client. A later commit can then survive the loss of a replica holder.
func (h *Handler) chunkStored(w http.ResponseWriter, r *http.Request) {
	var receipt state.ChunkStored
	if err := decode(r, &receipt); err != nil {
		h.fail(w, err)
		return
	}
	_, err := h.core.Mutate(state.RecChunkStored, func() (any, error) {
		up, ok := h.core.State.Upload(receipt.UploadID)
		if !ok || up.Committed {
			return nil, errAlreadyDone // late client retry
		}
		if up.ObjectID != receipt.ObjectID || up.Size != receipt.Size || int(receipt.Index) >= len(up.Plan) ||
			!crcPattern.MatchString(receipt.CRC32C) || !slices.Equal(receipt.Nodes, up.Plan[receipt.Index].Replicas) {
			return nil, invalid("chunk confirmation does not match upload plan")
		}
		if previous := up.Plan[receipt.Index].StoredCRC; previous != "" {
			if previous != receipt.CRC32C {
				return nil, invalid("chunk checksum changed after confirmation")
			}
			return nil, errAlreadyDone
		}
		return receipt, nil
	})
	if err != nil && !errors.Is(err, errAlreadyDone) {
		h.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Verify every checksum before publishing the manifest. For an upload left
// open by an older coordinator, check each planned replica directly.
func (h *Handler) verifyUpload(ctx context.Context, up state.Upload, sums []state.ChunkSum) error {
	byNode := make(map[string][]uint32)
	for _, chunk := range up.Plan {
		if chunk.StoredCRC != "" {
			if chunk.StoredCRC != sums[chunk.Index].CRC32C {
				return &cluster.APIError{Status: http.StatusConflict, Code: "UPLOAD_INCOMPLETE",
					Message: fmt.Sprintf("chunk %d checksum mismatch", chunk.Index), Definite: true}
			}
			continue
		}
		for _, node := range chunk.Replicas {
			byNode[node] = append(byNode[node], chunk.Index)
		}
	}
	if len(byNode) == 0 {
		return nil
	}
	type report struct {
		node   string
		copies map[uint32]chunkclient.StoredContainer
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	reports := make(chan report, len(byNode))
	for node := range byNode {
		go func() {
			inventory, err := h.core.Chunks.StorageInventory(ctx, node)
			result := report{node: node}
			if err == nil {
				result.copies = make(map[uint32]chunkclient.StoredContainer)
				for _, c := range inventory.Containers {
					if c.Kind == chunkclient.KindReplica && c.ObjectID == up.ObjectID {
						result.copies[c.ChunkIndex] = c
					}
				}
			}
			reports <- result
		}()
	}
	unreachable := false
	for range byNode {
		result := <-reports
		if result.copies == nil {
			unreachable = true
			continue
		}
		for _, i := range byNode[result.node] {
			c, found := result.copies[i]
			if !found || c.ReplicaCycle != 0 || c.Bytes != up.Plan[i].Length || c.CRC32C != sums[i].CRC32C {
				return &cluster.APIError{Status: http.StatusConflict, Code: "UPLOAD_INCOMPLETE",
					Message: fmt.Sprintf("chunk %d missing or mismatched on %s", i, result.node), Definite: true}
			}
		}
	}
	if unreachable {
		return &cluster.APIError{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE",
			Message: "cannot verify every planned replica", Retryable: true, Definite: true}
	}
	return nil
}

func (h *Handler) commit(w http.ResponseWriter, r *http.Request, rawID string) {
	uploadID, err := strconv.ParseUint(rawID, 10, 64)
	if err != nil {
		h.fail(w, invalid("bad upload id"))
		return
	}
	var req commitRequest
	if err := decode(r, &req); err != nil {
		h.fail(w, err)
		return
	}
	var reply commitReply
	_, err = h.core.Mutate(state.RecCommit, func() (any, error) {
		up, ok := h.core.State.Upload(uploadID)
		if !ok {
			return nil, &cluster.APIError{Status: http.StatusNotFound, Code: "UPLOAD_NOT_FOUND", Message: "unknown upload", Definite: true}
		}
		reply = commitReply{Key: up.Key, ObjectID: up.ObjectID, Version: up.Version, Size: up.Size}
		if up.Committed {
			return nil, errAlreadyDone
		}
		if len(req.Chunks) != len(up.Plan) {
			return nil, &cluster.APIError{Status: http.StatusConflict, Code: "UPLOAD_INCOMPLETE", Message: "commit must list every chunk", Definite: true}
		}
		for i, c := range req.Chunks {
			if c.Index != uint32(i) || c.Index != up.Plan[i].Index || !crcPattern.MatchString(c.CRC32C) {
				return nil, &cluster.APIError{Status: http.StatusConflict, Code: "UPLOAD_INCOMPLETE", Message: fmt.Sprintf("chunk %d missing or malformed", i), Definite: true}
			}
		}
		if err := h.verifyUpload(r.Context(), up, req.Chunks); err != nil {
			return nil, err
		}
		version := uint64(1)
		if entry, ok := h.core.State.Key(up.Key); ok {
			version = entry.Version + 1
		}
		reply.Version = version
		return state.Commit{UploadID: up.ID, ObjectID: up.ObjectID, Key: up.Key, Version: version, Chunks: req.Chunks, AtMS: time.Now().UnixMilli()}, nil
	})
	if err != nil && !errors.Is(err, errAlreadyDone) {
		h.fail(w, err)
		return
	}
	cluster.WriteJSON(w, http.StatusOK, reply)
}

func (h *Handler) getKey(w http.ResponseWriter, key string) {
	h.answer(w, http.StatusOK, func() (any, error) {
		if !validKey(key) {
			return nil, invalid("invalid key")
		}
		obj, version := h.core.State.Current(key)
		if obj == nil {
			return nil, &cluster.APIError{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "no such key", Definite: true,
				Extra: map[string]any{"version": u64(version)}}
		}
		h.core.Touch(obj.ID)
		return h.view(obj), nil
	})
}

type deleteReply struct {
	Key     string `json:"key"`
	Version uint64 `json:"version,string"`
}

func (h *Handler) deleteKey(w http.ResponseWriter, r *http.Request, key string) {
	if !validKey(key) {
		h.fail(w, invalid("invalid key"))
		return
	}
	token := r.Header.Get("x-tide-request-token")
	if !requestTokenPattern.MatchString(token) {
		h.fail(w, invalid("invalid x-tide-request-token"))
		return
	}
	var reply deleteReply
	_, err := h.core.Mutate(state.RecDelete, func() (any, error) {
		if token != "" {
			if d, ok := h.core.State.DeleteByToken(token); ok {
				reply = deleteReply{Key: d.Key, Version: d.Version}
				return nil, errAlreadyDone
			}
		}
		version := uint64(1)
		if entry, ok := h.core.State.Key(key); ok {
			version = entry.Version + 1
		}
		reply = deleteReply{Key: key, Version: version}
		return state.Delete{Key: key, Version: version, Token: token, AtMS: time.Now().UnixMilli()}, nil
	})
	if err != nil && !errors.Is(err, errAlreadyDone) {
		h.fail(w, err)
		return
	}
	cluster.WriteJSON(w, http.StatusOK, reply)
}

func (h *Handler) objectLayout(w http.ResponseWriter, rawID string, admin bool) {
	h.answer(w, http.StatusOK, func() (any, error) {
		id, err := strconv.ParseUint(rawID, 10, 64)
		if err != nil {
			return nil, invalid("bad object id")
		}
		obj, ok := h.core.State.Object(id)
		if !ok {
			return nil, &cluster.APIError{Status: http.StatusNotFound, Code: "OBJECT_GONE", Message: "unknown object", Definite: true}
		}
		if admin {
			return h.adminView(obj), nil
		}
		return h.view(obj), nil
	})
}

func (h *Handler) forceMigrate(w http.ResponseWriter, rawID string) {
	h.answer(w, http.StatusAccepted, func() (any, error) {
		id, err := strconv.ParseUint(rawID, 10, 64)
		if err != nil {
			return nil, invalid("bad object id")
		}
		return map[string]any{"object_id": u64(id), "state": state.Replicated}, h.migrate(id)
	})
}
