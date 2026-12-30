// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"cmp"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
)

// Request is the body of a client operation. Receipts hold the digest of its JSON form, so the
// names and the order of its fields are part of the data format.
type Request struct {
	Op              string `json:"op"`
	Key             string `json:"key"`
	Value           string `json:"value,omitempty"`
	Session         string `json:"session,omitempty"`
	Sequence        string `json:"sequence,omitempty"`
	ExpectedVersion string `json:"expected_version,omitempty"`
}

type Response struct {
	Status    string `json:"status"`
	Code      string `json:"code,omitempty"`
	Definite  bool   `json:"definite"`
	Retryable bool   `json:"retryable"`
	Value     string `json:"value,omitempty"`
	Version   string `json:"version,omitempty"`
}

// Header is a record without its value.
//
// Two numbers tell copies of a key apart, because several gateways can have written version 5 of
// it before one of them succeeded. Fence belongs to the gateway that wrote this copy and says
// which copy is newer. Spans belong to the history and say who created each version. They stay
// the same when a later gateway writes an old record again.
type Header struct {
	Key        string   `json:"key"`
	Version    uint64   `json:"version"`
	Deleted    bool     `json:"deleted"`
	SessionKey string   `json:"session_key"`
	Digest     string   `json:"digest"`
	Response   Response `json:"response"`
	Fence      uint64   `json:"fence,omitempty"`
	Spans      []Span   `json:"spans,omitempty"`
}

// Span says that the versions of a key from From up to the next span were created under Fence.
// Versions before the first span come from v0, which has no fences.
type Span struct {
	Fence uint64 `json:"fence"`
	From  uint64 `json:"from"`
}

// Record is the row of a key on a data volume. v0 wrote the same fields without fence and spans.
type Record struct {
	Header
	Value string `json:"value"`
}

// Receipt is the row of a session and sequence. v0 wrote only the digest and the response.
type Receipt struct {
	Key      string   `json:"key,omitempty"`
	Origin   uint64   `json:"origin,omitempty"` // the fence under which the version was created
	Digest   string   `json:"digest"`
	Response Response `json:"response"`
}

// compare orders the copies of one key by age.
func (h Header) compare(other Header) int {
	if order := cmp.Compare(h.Fence, other.Fence); order != 0 {
		return order
	}
	return cmp.Compare(h.Version, other.Version)
}

// origin returns the fence under which a version of this history was created.
func (h Header) origin(version uint64) uint64 {
	var fence uint64
	for _, span := range h.Spans {
		if span.From <= version {
			fence = span.Fence
		}
	}
	return fence
}

// includes reports whether a receipt is part of this history. The receipt of an interrupted
// mutation is not, if its version went to another one.
func (h Header) includes(r Receipt) bool {
	version := r.version()
	return version > 0 && version <= h.Version && h.origin(version) == r.Origin
}

// next returns the record that a mutation puts on top of this one.
func (h Header) next(q Request, key, token string, fence uint64) Record {
	version := h.Version + 1
	record := Record{Value: q.Value, Header: Header{
		Key:        key,
		Version:    version,
		Deleted:    strings.HasSuffix(q.Op, "delete"),
		SessionKey: token,
		Digest:     digest(q),
		Response:   Response{Status: "ok", Definite: true, Version: strconv.FormatUint(version, 10)},
		Fence:      fence,
		Spans:      h.Spans,
	}}
	if record.Deleted {
		record.Value = ""
	}
	if n := len(h.Spans); n == 0 || h.Spans[n-1].Fence != fence {
		record.Spans = append(slices.Clone(h.Spans), Span{Fence: fence, From: version})
	}
	return record
}

// receipt returns the receipt of the mutation that wrote this record.
func (h Header) receipt() Receipt {
	return Receipt{Key: h.Key, Origin: h.origin(h.Version), Digest: h.Digest, Response: h.Response}
}

func (r Receipt) version() uint64 {
	version, _ := strconv.ParseUint(r.Response.Version, 10, 64)
	return version
}

// answer returns what a read of this record tells the client.
func (r Record) answer() Response {
	if r.Version == 0 || r.Deleted {
		return fail("NOT_FOUND", true, false)
	}
	return Response{Status: "ok", Definite: true, Value: r.Value, Version: strconv.FormatUint(r.Version, 10)}
}

func digest(q Request) string {
	encoded, _ := json.Marshal(q)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func shard(key string) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum64() % ShardCount)
}

var errInvalid = errors.New("invalid request")

func unbase64(text string, limit int) ([]byte, bool) {
	data, err := base64.StdEncoding.Strict().DecodeString(text)
	// The decoder skips line breaks, which are not part of the format.
	return data, err == nil && len(data) <= limit && base64.StdEncoding.EncodedLen(len(data)) == len(text)
}

// StorageKey returns the key of the row that a request refers to.
func StorageKey(q Request) (string, error) {
	key, ok := unbase64(q.Key, 4096)
	if !ok || len(key) == 0 {
		return "", errInvalid
	}
	prefix := "kv/"
	if strings.HasPrefix(q.Op, "object_") {
		prefix = "obj/"
	}
	return prefix + hex.EncodeToString(key), nil
}

// validate returns the keys of the record and of the receipt that a request refers to. Only
// mutations have a receipt.
func validate(q Request) (key, token string, err error) {
	if key, err = StorageKey(q); err != nil {
		return "", "", err
	}
	limit := 1 << 20
	switch q.Op {
	case "get", "object_get":
		return key, "", nil
	case "put", "delete":
	case "object_put", "object_delete":
		limit = 16 << 20
	default:
		return "", "", errInvalid
	}
	_, valid := unbase64(q.Value, limit)
	if !valid || q.Session == "" || len(q.Session) > 128 || strings.ContainsAny(q.Session, "/\x00") ||
		q.Sequence == "0" || !decimal(q.Sequence) || q.ExpectedVersion != "" && !decimal(q.ExpectedVersion) {
		return "", "", errInvalid
	}
	return key, "session/" + q.Session + "/" + q.Sequence, nil
}

// decimal reports whether the text is the canonical form of an unsigned 64-bit number.
func decimal(text string) bool {
	n, err := strconv.ParseUint(text, 10, 64)
	return err == nil && strconv.FormatUint(n, 10) == text
}
