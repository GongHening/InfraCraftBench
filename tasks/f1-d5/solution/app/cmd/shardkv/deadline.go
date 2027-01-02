// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"

	"kvref/internal/proto"
	"kvref/support/wallclock"
)

// Decode this endpoint's exact field set. Struct decoding would accept
// case-insensitive names, and ordinary map decoding hides duplicate fields.
func readDeadline(w http.ResponseWriter, r *http.Request) (map[string]string, bool) {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return nil, false
	}
	body := make(map[string]string, 3)
	for d.More() {
		name, err := d.Token()
		key, ok := name.(string)
		if err != nil || !ok || (key != "key_b64" && key != "value_b64" && key != "deadline_ns") {
			return nil, false
		}
		var value *string
		if _, exists := body[key]; exists || d.Decode(&value) != nil || value == nil {
			return nil, false
		}
		body[key] = *value
	}
	end, err := d.Token()
	return body, len(body) == 3 && err == nil && end == json.Delim('}') && d.Decode(new(any)) == io.EOF
}

// Reject before routing. An admitted write shares the normal PUT path,
// including quota, consensus, durability and version assignment.
func (s *Service) putBefore(w http.ResponseWriter, r *http.Request) {
	bad := func() {
		writePlacementFailure(w, placementFailure(http.StatusBadRequest, "invalid put-before request"))
	}
	body, valid := readDeadline(w, r)
	if !valid {
		bad()
		return
	}
	deadline, err := strconv.ParseUint(body["deadline_ns"], 10, 64)
	if err != nil || strconv.FormatUint(deadline, 10) != body["deadline_ns"] {
		bad()
		return
	}
	decode := func(field string, maxSize int) ([]byte, bool) {
		data, err := base64.StdEncoding.DecodeString(field)
		return data, err == nil && len(data) <= maxSize && base64.StdEncoding.EncodeToString(data) == field
	}
	key, validKey := decode(body["key_b64"], s.schema.KeyMax)
	value, validValue := decode(body["value_b64"], s.schema.ValueMax)
	if !validKey || len(key) == 0 || !validValue {
		bad()
		return
	}
	reading, err := wallclock.Read()
	if err != nil {
		writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "clock unavailable"))
		return
	}
	reply := map[string]any{
		"status": "EXPIRED", "version": "0", "pid": os.Getpid(),
		"wall_ns":      strconv.FormatInt(reading.WallNS, 10),
		"monotonic_ns": strconv.FormatInt(reading.MonotonicNS, 10),
	}
	if uint64(reading.WallNS) < deadline {
		out := s.route(Request{Op: proto.OpPut, Key: key, Value: value}, true)
		if out.Status == proto.StUnavailable && !out.uncertain {
			writePlacementFailure(w, placementFailure(http.StatusServiceUnavailable, "write route unavailable"))
			return
		}
		switch out.Status {
		case proto.StOK:
			reply["status"] = "OK"
			reply["version"] = strconv.FormatUint(out.Version, 10)
		case proto.StNoSpace:
			writePlacementFailure(w, placementFailure(http.StatusConflict, "capacity exhausted"))
			return
		default:
			writePlacementFailure(w, placementFailure(http.StatusGatewayTimeout, "PUT outcome unconfirmed"))
			return
		}
	}
	writeAdminJSON(w, http.StatusOK, reply)
}
