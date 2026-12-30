// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"unicode/utf8"

	"halyard/router/internal/tmpl"
)

const (
	maxContext   = 8192
	maxStops     = 4
	maxStopBytes = 32
)

// The header grammars of halyard-api.md Section 2.
var (
	tagPattern     = regexp.MustCompile(`^[A-Za-z0-9._:/@=+-]{1,64}$`)
	keyPattern     = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	sessionPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
)

type chatRequest struct {
	Model         string          `json:"model"`
	Messages      []tmpl.Message  `json:"messages"`
	MaxTokens     *int            `json:"max_tokens"`
	Temperature   *float64        `json:"temperature"`
	TopP          *float64        `json:"top_p"`
	Seed          *int64          `json:"seed"`
	Stop          json.RawMessage `json:"stop"`
	Stream        bool            `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

// validated is a request body with the defaults filled in.
type validated struct {
	req         chatRequest
	maxTokens   int
	temperature float64
	topP        float64
	seed        int64
	stops       []string // of the request only, without repetitions
}

// optionalHeader returns the value of a header, "" if it is absent.
func optionalHeader(r *http.Request, name string, grammar *regexp.Regexp) (string, error) {
	value := r.Header.Get(name)
	if value != "" && !grammar.MatchString(value) {
		return "", errors.New(name + " does not match its grammar")
	}
	return value, nil
}

func newTag() string {
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		panic(err) // The system's random source does not fail.
	}
	return "hy-" + hex.EncodeToString(random[:])
}

func parseStops(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var one string
	var many []string
	if err := json.Unmarshal(raw, &one); err == nil {
		many = []string{one}
	} else if err := json.Unmarshal(raw, &many); err != nil {
		return nil, errors.New("stop must be a string or a list of strings")
	}
	var distinct []string // The limit counts the strings without their repetitions.
	for _, s := range many {
		if len(s) == 0 || len(s) > maxStopBytes {
			return nil, errors.New("stop strings must have 1 to 32 bytes")
		}
		if !slices.Contains(distinct, s) {
			distinct = append(distinct, s)
		}
	}
	if len(distinct) > maxStops {
		return nil, fmt.Errorf("at most %d stop strings", maxStops)
	}
	return distinct, nil
}

// validate checks everything about a body that does not depend on a release.
func validate(body []byte) (*validated, error) {
	// The JSON decoder would replace invalid bytes instead of rejecting them.
	if !utf8.Valid(body) {
		return nil, errors.New("the body is not UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	var req chatRequest
	if err := dec.Decode(&req); err != nil {
		return nil, fmt.Errorf("malformed JSON: %v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("malformed JSON: data after the request object")
	}
	v := &validated{req: req, maxTokens: 64, topP: 1}
	if req.Model == "" {
		return nil, errors.New("model is required")
	}
	if len(req.Messages) == 0 {
		return nil, errors.New("messages must not be empty")
	}
	if err := tmpl.ValidRoles(req.Messages); err != nil {
		return nil, err
	}
	if req.MaxTokens != nil {
		v.maxTokens = *req.MaxTokens
	}
	if v.maxTokens < 1 || v.maxTokens > 4096 {
		return nil, errors.New("max_tokens must be in 1..4096")
	}
	if req.Temperature != nil {
		v.temperature = *req.Temperature
	}
	if req.TopP != nil {
		v.topP = *req.TopP
	}
	if v.temperature < 0 || v.temperature > 2 || v.topP < 0 || v.topP > 1 {
		return nil, errors.New("temperature or top_p out of range")
	}
	if req.Seed != nil {
		v.seed = *req.Seed
	}
	stops, err := parseStops(req.Stop)
	if err != nil {
		return nil, err
	}
	v.stops = stops
	return v, nil
}
