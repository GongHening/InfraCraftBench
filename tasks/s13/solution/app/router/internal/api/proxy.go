// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"halyard/router/internal/route"
)

// absencePause is how long a replica is avoided whose engine does not listen or is not ready. An engine is back
// seconds after a failure, so its replica is soon asked again.
const absencePause = 500 * time.Millisecond

// engineRequest is the body of POST /v1/generate, the private interface of the engines.
type engineRequest struct {
	RequestID      string   `json:"request_id"`
	Release        string   `json:"release"`
	Adapter        string   `json:"adapter,omitempty"`
	Template       string   `json:"template"`
	Tokenizer      string   `json:"tokenizer"`
	Scope          string   `json:"scope"`
	PromptTokenIDs []uint32 `json:"prompt_token_ids"`
	MaxTokens      int      `json:"max_tokens"`
	Temperature    float64  `json:"temperature"`
	TopP           float64  `json:"top_p"`
	Seed           int64    `json:"seed"`
	Stop           []string `json:"stop"`
}

// engineEvent is one line of the engine's answer: start, one token event for each token and done, or an error.
type engineEvent struct {
	Kind             string `json:"kind"`
	PromptTokens     int    `json:"prompt_tokens"`
	CachedTokens     int    `json:"cached_tokens"`
	Text             string `json:"text"`
	FinishReason     string `json:"finish_reason"`
	CompletionTokens int    `json:"completion_tokens"`
	Status           int    `json:"status"`
	Code             string `json:"code"`
	Definite         bool   `json:"definite"`
}

// engineError tells why a replica does not execute a request.
type engineError struct {
	status   int // 0 if the engine did not answer
	code     string
	definite bool // no device has worked for the request
}

func (e *engineError) Error() string {
	return fmt.Sprintf("the engine answered %d %s", e.status, e.code)
}

// engineStream is a request that an engine executes.
type engineStream struct {
	start   engineEvent
	replica *route.Replica
	body    io.ReadCloser
	lines   *bufio.Reader
	cancel  context.CancelFunc
}

func (st *engineStream) Close() {
	st.body.Close()
	st.cancel()
	st.replica.Done()
}

func (st *engineStream) next() (engineEvent, error) {
	var event engineEvent
	line, err := st.lines.ReadBytes('\n')
	if len(line) > 0 {
		err = json.Unmarshal(line, &event)
	}
	return event, err
}

// open sends the request to a replica that has been reserved for it and waits until the engine has admitted it.
func (s *Server) open(ctx context.Context, replica *route.Replica, body []byte) (*engineStream, *engineError) {
	ctx, cancel := context.WithCancel(ctx)
	st := &engineStream{replica: replica, body: http.NoBody, cancel: cancel}
	timer := time.AfterFunc(time.Duration(s.cfg.FirstByteTimeoutMS)*time.Millisecond, cancel)
	defer timer.Stop()
	fail := func(failed *engineError) (*engineStream, *engineError) {
		st.Close()
		return nil, failed
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, replica.URL+"/v1/generate", bytes.NewReader(body))
	if err != nil {
		return fail(&engineError{code: err.Error(), definite: true})
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.engines.Do(req)
	if err != nil {
		// Without a connection nothing has been sent. After any other error the engine may have the request.
		var network *net.OpError
		return fail(&engineError{code: err.Error(), definite: errors.As(err, &network) && network.Op == "dial"})
	}
	st.body, st.lines = resp.Body, bufio.NewReader(resp.Body)
	first, err := st.next()
	if err != nil {
		return fail(&engineError{code: err.Error()})
	}
	if first.Kind != "start" {
		return fail(&engineError{status: first.Status, code: first.Code, definite: first.Definite})
	}
	st.start = first
	return st, nil
}

// dispatch has one replica execute the request. It goes on to the next one only after an error that proves that no
// device has worked for the request.
func (s *Server) dispatch(ctx context.Context, job *engineRequest) (*engineStream, *apiError) {
	body, err := json.Marshal(job)
	if err != nil {
		return nil, newError(http.StatusInternalServerError, "internal", err.Error())
	}
	hashes := route.ChainHashes(job.PromptTokenIDs, s.cfg.AffinityBlocks,
		job.Release, orDash(job.Adapter), job.Template, job.Tokenizer, job.Scope)
	refused := newError(http.StatusConflict, "release_unavailable", "no replica takes requests for "+job.Release+" now")
	tried := map[*route.Replica]bool{}
	for {
		replica := s.pool.Choose(job.Release, hashes, s.digests, tried)
		if replica == nil {
			return nil, refused
		}
		tried[replica] = true
		if !s.pool.Reserve(replica, job.Release) {
			continue
		}
		stream, failed := s.open(ctx, replica, body)
		if failed == nil {
			return stream, nil
		}
		if !failed.definite || ctx.Err() != nil {
			return nil, newError(http.StatusBadGateway, "upstream", failed.Error())
		}
		switch failed.status {
		case 0, http.StatusConflict:
			replica.Avoid(absencePause)
		case http.StatusServiceUnavailable:
			refused = newError(http.StatusServiceUnavailable, "overloaded", failed.Error())
		default:
			return nil, newError(failed.status, failed.code, failed.Error())
		}
	}
}

// orDash is the notation for an optional adapter in headers and cache domains.
func orDash(adapter string) string {
	if adapter == "" {
		return "-"
	}
	return adapter
}
