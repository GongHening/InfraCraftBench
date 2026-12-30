// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

const (
	maxBody   = 24 << 20               // of any request or answer
	straggler = 100 * time.Millisecond // how long gather waits for more than enough answers
)

func fail(code string, definite, retryable bool) Response {
	return Response{Status: "error", Code: code, Definite: definite, Retryable: retryable}
}

func reply(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	replyRaw(w, status, body)
}

func replyRaw(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// errReplaced says that a newer gateway has taken over. It keeps its meaning between nodes.
var errReplaced = errors.New("a newer gateway has taken over")

// refuse answers a request of another node that failed.
func refuse(w http.ResponseWriter, err error) {
	status := http.StatusServiceUnavailable
	if errors.Is(err, errReplaced) {
		status = http.StatusGone
	}
	http.Error(w, err.Error(), status)
}

// decode reads exactly one JSON value with known fields. It answers the request if there is none.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	status := http.StatusMethodNotAllowed
	if r.Method == http.MethodPost {
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
		d.DisallowUnknownFields()
		if d.Decode(v) == nil {
			if _, err := d.Token(); err == io.EOF {
				return true
			}
		}
		status = http.StatusBadRequest
	}
	reply(w, status, fail("INVALID_REQUEST", true, false))
	return false
}

// readAll reads a body of limited size into one buffer.
func readAll(body io.Reader, size int64) ([]byte, error) {
	if size > maxBody {
		return nil, errors.New("body too large")
	}
	buffer := bytes.NewBuffer(make([]byte, 0, max(size, 0)+bytes.MinRead))
	if _, err := buffer.ReadFrom(io.LimitReader(body, maxBody+1)); err != nil {
		return nil, err
	}
	if buffer.Len() > maxBody {
		return nil, errors.New("body too large")
	}
	return buffer.Bytes(), nil
}

// call sends a request to another node and decodes the answer.
func (s *Server) call(ctx context.Context, url string, input, output any) error {
	body, err := json.Marshal(input)
	if err != nil {
		return err
	}
	answer, err := s.post(ctx, url, body)
	if err != nil {
		return err
	}
	return json.Unmarshal(answer, output)
}

// post sends a body to another node and returns the answer.
func (s *Server) post(ctx context.Context, url string, body []byte) ([]byte, error) {
	direct := func(r io.Reader) io.Reader { return r }
	return s.exchange(ctx, url, body, direct, direct)
}

// exchange is post with control over the two streams, which repair traffic needs. Any status but
// a success is an error. The answer is read to its end, so that the connection can be used again.
func (s *Server) exchange(ctx context.Context, url string, body []byte, out, in func(io.Reader) io.Reader) ([]byte, error) {
	open := func() (io.ReadCloser, error) { return io.NopCloser(out(bytes.NewReader(body))), nil }
	stream, _ := open()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, stream)
	if err != nil {
		return nil, err
	}
	req.ContentLength, req.GetBody = int64(len(body)), open
	req.Header.Set("Content-Type", "application/json")
	// Every request between nodes can be repeated. An entry without a value is not sent, but it
	// lets the transport try again when the peer has just closed an idle connection.
	req.Header["Idempotency-Key"] = []string{}
	res, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	answer, err := readAll(in(res.Body), res.ContentLength)
	switch {
	case err != nil:
		return nil, err
	case res.StatusCode == http.StatusGone:
		return nil, errReplaced
	case res.StatusCode/100 != 2:
		return nil, fmt.Errorf("%s: %s: %s", url, res.Status, bytes.TrimSpace(answer))
	}
	return answer, nil
}

// gather asks all nodes at the same time and returns the answers by node. It waits for every node
// until ctx ends. Once the answers are enough, it waits only a moment longer for the others.
func gather[T any](ctx context.Context, nodes []Node, ask func(context.Context, Node) (T, error), enough func(map[string]T) bool) map[string]T {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answer struct {
		node  string
		value T
		err   error
	}
	answers := make(chan answer, len(nodes))
	for _, node := range nodes {
		go func() {
			value, err := ask(ctx, node)
			answers <- answer{node.ID, value, err}
		}()
	}
	found := map[string]T{}
	var patience <-chan time.Time
	for range nodes {
		select {
		case a := <-answers:
			if a.err == nil {
				found[a.node] = a.value
			}
			if patience == nil && enough(found) {
				patience = time.After(straggler)
			}
		case <-patience:
			return found
		case <-ctx.Done():
			return found
		}
	}
	return found
}

// everyone lets gather wait for all nodes.
func everyone[T any](map[string]T) bool { return false }
