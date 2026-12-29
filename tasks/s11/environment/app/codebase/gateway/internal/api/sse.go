// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"
)

// sseWriter writes the chunks of fennel-api.md Section 6.
type sseWriter struct {
	w       http.ResponseWriter
	flusher http.Flusher
	id      string
	model   string
	created int64
}

func newSSE(w http.ResponseWriter, flusher http.Flusher, requestID, model string) *sseWriter {
	return &sseWriter{w: w, flusher: flusher, id: "chatcmpl-" + requestID, model: model, created: time.Now().Unix()}
}

func (s *sseWriter) write(payload any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		return err
	}
	data := bytes.TrimRight(buf.Bytes(), "\n")
	if _, err := s.w.Write(append(append([]byte("data: "), data...), '\n', '\n')); err != nil {
		return err
	}
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return nil
}

func (s *sseWriter) chunk(delta map[string]string, finish any) map[string]any {
	return map[string]any{
		"id": s.id, "object": "chat.completion.chunk", "created": s.created, "model": s.model,
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
	}
}

func (s *sseWriter) role() error {
	return s.write(s.chunk(map[string]string{"role": "assistant"}, nil))
}

func (s *sseWriter) content(text string) error {
	return s.write(s.chunk(map[string]string{"content": text}, nil))
}

func (s *sseWriter) finish(reason string) error {
	return s.write(s.chunk(map[string]string{}, reason))
}

func (s *sseWriter) usage(prompt, completion int) error {
	return s.write(map[string]any{
		"id": s.id, "object": "chat.completion.chunk", "created": s.created, "model": s.model, "choices": []any{},
		"usage": map[string]int{"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion},
	})
}

func (s *sseWriter) done() error {
	if _, err := s.w.Write([]byte("data: [DONE]\n\n")); err != nil {
		return err
	}
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return nil
}

func (s *sseWriter) fail(code, message string) error {
	return s.write(map[string]any{"error": map[string]string{"type": "internal_error", "code": code, "message": message}})
}
