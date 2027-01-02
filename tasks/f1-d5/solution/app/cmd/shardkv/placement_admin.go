package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"time"
)

type PlacementRequest struct {
	Operation  Operation
	Expected   uint64
	CheckEpoch bool
}

type PlacementReply struct {
	Operation Operation
	Status    int
	Error     APIError
	Leader    string
}

type publicOperation struct {
	ID    string    `json:"id"`
	State string    `json:"state"`
	Epoch uint64    `json:"epoch,string"`
	Error *APIError `json:"error"`
}

func operationStatus(op Operation) publicOperation {
	return publicOperation{ID: op.ID, State: op.State, Epoch: op.Epoch, Error: op.Error}
}

func placementFailure(status int, msg string) PlacementReply {
	var code string
	switch status {
	case http.StatusBadRequest:
		code = "BAD_REQUEST"
	case http.StatusNotFound:
		code = "NOT_FOUND"
	case http.StatusConflict:
		code = "CONFLICT"
	case http.StatusGatewayTimeout:
		code = "TIMEOUT"
	default:
		code = "UNAVAILABLE"
	}
	return PlacementReply{Status: status, Error: APIError{Code: code, Message: msg, Retryable: code == "UNAVAILABLE" || code == "TIMEOUT"}}
}

func (a *Internal) AdmitPlacement(req PlacementRequest, out *PlacementReply) error {
	s := a.s
	if s.catalog == nil {
		return errors.New("not a controller")
	}
	if leading, leader := s.catalog.node.Leading(); !leading {
		*out = placementFailure(http.StatusServiceUnavailable, "control leader unavailable")
		out.Leader = leader
		return nil
	}
	s.adminLock.Lock()
	defer s.adminLock.Unlock()
	table, version, err := s.fetchCatalog()
	if err != nil {
		*out = placementFailure(http.StatusServiceUnavailable, "control quorum unavailable")
		return nil
	}
	if req.CheckEpoch && req.Expected != table.Epoch {
		*out = placementFailure(http.StatusConflict, "stale table epoch")
		return nil
	}
	op := req.Operation
	switch op.Kind {
	case "split", "move":
		shard := table.shard(op.Parent)
		if shard == nil {
			*out = placementFailure(http.StatusNotFound, "unknown shard")
			return nil
		}
		if op.Kind == "split" {
			if bytes.Compare(op.Split, shard.Start) <= 0 ||
				(shard.End != nil && bytes.Compare(op.Split, shard.End) >= 0) {
				*out = placementFailure(http.StatusBadRequest, "split key is outside the shard interior")
				return nil
			}
		} else {
			from, to := table.node(op.From), table.node(op.To)
			if from == nil || to == nil {
				*out = placementFailure(http.StatusNotFound, "unknown node")
				return nil
			}
			if to.State != "active" || !s.canMove(*shard, op.From, op.To) {
				*out = placementFailure(http.StatusConflict, "move would violate placement")
				return nil
			}
		}
	case "join", "retire":
		node := table.node(op.From)
		if node == nil {
			*out = placementFailure(http.StatusNotFound, "unknown node")
			return nil
		}
		if op.Kind == "join" {
			if node.State != "spare" {
				*out = placementFailure(http.StatusConflict, "only spare nodes can join")
				return nil
			}
			node.State = "active"
		} else {
			remaining := []string{}
			for _, candidate := range table.Nodes {
				if candidate.ID != node.ID && candidate.State == "active" {
					remaining = append(remaining, candidate.ID)
				}
			}
			if node.State != "active" || !s.retirementFeasible(remaining, len(table.Shards)) {
				*out = placementFailure(http.StatusConflict, "retirement would violate placement")
				return nil
			}
			node.State = "draining"
		}
	default:
		*out = placementFailure(http.StatusBadRequest, "unknown operation")
		return nil
	}
	for _, existing := range table.Ops {
		if existing.State == "running" {
			*out = placementFailure(http.StatusConflict, "another operation is running")
			return nil
		}
	}
	accepted, err := s.admit(table, version, op)
	if err != nil {
		*out = placementFailure(http.StatusServiceUnavailable, "operation admission was not confirmed")
		return nil
	}
	*out = PlacementReply{Status: http.StatusAccepted, Operation: accepted}
	return nil
}

func (s *Service) registerPlacement(handler *http.ServeMux) {
	handler.HandleFunc("GET /admin/v1/shards", s.serveShards)
	handler.HandleFunc("GET /admin/v1/cluster", func(w http.ResponseWriter, _ *http.Request) {
		s.writeCluster(w, s.catalog)
	})
	handler.HandleFunc("GET /admin/v1/nodes", func(w http.ResponseWriter, _ *http.Request) {
		table, _, err := s.fetchCatalog()
		if err != nil {
			writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "control quorum unavailable"))
			return
		}
		writeAdminJSON(w, http.StatusOK, map[string][]Placement{"nodes": table.Nodes})
	})
	handler.HandleFunc("GET /admin/v1/operations/{id}", func(w http.ResponseWriter, r *http.Request) {
		table, _, err := s.fetchCatalog()
		if err != nil {
			writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "control quorum unavailable"))
			return
		}
		if op := table.operation(r.PathValue("id")); op != nil {
			writeAdminJSON(w, http.StatusOK, operationStatus(*op))
		} else {
			writePlacementFailure(w, placementFailure(http.StatusNotFound, "unknown operation"))
		}
	})
	handler.HandleFunc("POST /admin/v1/shards/{id}/split", s.servePlacement)
	handler.HandleFunc("POST /admin/v1/shards/{id}/move", s.servePlacement)
	handler.HandleFunc("POST /admin/v1/nodes", s.servePlacement)
	handler.HandleFunc("DELETE /admin/v1/nodes/{id}", s.servePlacement)
}

func readAdminJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return false
	}
	return decoder.Decode(new(any)) == io.EOF
}

func writeAdminJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func writePlacementFailure(w http.ResponseWriter, reply PlacementReply) {
	writeAdminJSON(w, reply.Status, map[string]APIError{"error": reply.Error})
}

func (s *Service) servePlacement(w http.ResponseWriter, r *http.Request) {
	req := PlacementRequest{Operation: Operation{Parent: r.PathValue("id")}}
	valid := true
	switch r.Pattern {
	case "POST /admin/v1/shards/{id}/split":
		var input struct {
			Split []byte `json:"split_key_b64"`
			Epoch string `json:"expected_epoch"`
		}
		valid = readAdminJSON(w, r, &input)
		req.Operation.Kind, req.Operation.Split = "split", input.Split
		epoch, err := strconv.ParseUint(input.Epoch, 10, 64)
		valid = valid && err == nil && strconv.FormatUint(epoch, 10) == input.Epoch &&
			len(input.Split) > 0 && len(input.Split) <= s.schema.KeyMax
		req.Expected, req.CheckEpoch = epoch, true
	case "POST /admin/v1/shards/{id}/move":
		var input struct {
			From  string `json:"from"`
			To    string `json:"to"`
			Epoch string `json:"expected_epoch"`
		}
		valid = readAdminJSON(w, r, &input)
		req.Operation.Kind, req.Operation.From, req.Operation.To = "move", input.From, input.To
		epoch, err := strconv.ParseUint(input.Epoch, 10, 64)
		valid = valid && err == nil && strconv.FormatUint(epoch, 10) == input.Epoch &&
			input.From != "" && input.To != "" && input.From != input.To
		req.Expected, req.CheckEpoch = epoch, true
	case "POST /admin/v1/nodes":
		var input struct {
			ID string `json:"id"`
		}
		valid = readAdminJSON(w, r, &input) && input.ID != ""
		req.Operation.Kind, req.Operation.From = "join", input.ID
	case "DELETE /admin/v1/nodes/{id}":
		req.Operation.Kind, req.Operation.From = "retire", r.PathValue("id")
	default:
		valid = false
	}
	if !valid {
		writePlacementFailure(w, placementFailure(http.StatusBadRequest, "malformed placement request"))
		return
	}

	leader := s.catalog.node.Status().Leader
	if leader == "" || !slices.Contains(s.controls, leader) {
		writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "control leader unavailable"))
		return
	}
	var reply PlacementReply
	var err error
	if leader == s.self.ID {
		err = (&Internal{s}).AdmitPlacement(req, &reply)
	} else {
		// Avoid replaying an admission whose reply may have been lost.
		err = s.rpcCall(leader, "AdmitPlacement", req, &reply, 5*time.Second)
	}
	if err != nil {
		writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "operation admission was not confirmed"))
		return
	}
	if reply.Status != http.StatusAccepted {
		writePlacementFailure(w, reply)
		return
	}
	writeAdminJSON(w, http.StatusAccepted, struct {
		ID    string `json:"operation_id"`
		Epoch uint64 `json:"epoch,string"`
	}{reply.Operation.ID, reply.Operation.Epoch})
}
