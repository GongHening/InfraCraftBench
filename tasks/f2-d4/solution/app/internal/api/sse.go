// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"errors"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"f2ref/internal/shared"
)

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string. It escapes what JSON requires (the quote, the backslash, the control characters
// below 0x20), U+2028 and U+2029 and every byte that is not valid UTF-8 (as U+FFFD); everything else, non-ASCII text and U+FFFD
// included, stays as it is. It is the encoding of encoding/json with HTML escaping switched off, so an event is a single line
// (no LF, no CR) and the text of a token event reaches the client byte for byte.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch b {
			case '"', '\\':
				dst = append(dst, '\\', b)
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, "\xef\xbf\xbd"...)
			i += size
			start = i
			continue
		}
		if c == 0x2028 || c == 0x2029 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// sseWriter writes the events of one streaming response. The events are collected in buf and go out with flush, which writes them
// in one call and flushes the response, so that every token event leaves the process at once (openai-subset.md Section 8.2) and the
// events that belong together (the role event with the first token event; the finish event with the usage event and [DONE]) share
// one write.
type sseWriter struct {
	w    http.ResponseWriter
	rc   *http.ResponseController
	head []byte // `data: {"id":…,"object":"chat.completion.chunk","created":…,"model":…,"choices":`, the same in every chunk
	buf  []byte
}

func newSSEWriter(w http.ResponseWriter, id string, created int64, model string) *sseWriter {
	head := make([]byte, 0, 160)
	head = append(head, `data: {"id":`...)
	head = appendJSONString(head, id)
	head = append(head, `,"object":"chat.completion.chunk","created":`...)
	head = strconv.AppendInt(head, created, 10)
	head = append(head, `,"model":`...)
	head = appendJSONString(head, model)
	head = append(head, `,"choices":`...)
	return &sseWriter{w: w, rc: http.NewResponseController(w), head: head, buf: make([]byte, 0, 1024)}
}

// begin writes the status line and the headers of the stream (they leave with the first flush).
func (o *sseWriter) begin() {
	h := o.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	o.w.WriteHeader(http.StatusOK)
}

// role collects the role event: the first event of a stream; it carries no text.
func (o *sseWriter) role() {
	o.buf = append(o.buf, o.head...)
	o.buf = append(o.buf, `[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`+"\n\n"...)
}

// token collects the token event of one generated token; text may be "".
func (o *sseWriter) token(text string) {
	o.buf = append(o.buf, o.head...)
	o.buf = append(o.buf, `[{"index":0,"delta":{"content":`...)
	o.buf = appendJSONString(o.buf, text)
	o.buf = append(o.buf, `},"finish_reason":null}]}`+"\n\n"...)
}

// finish collects the finish event: an empty delta, never text.
func (o *sseWriter) finish(reason string) {
	o.buf = append(o.buf, o.head...)
	o.buf = append(o.buf, `[{"index":0,"delta":{},"finish_reason":`...)
	o.buf = appendJSONString(o.buf, reason)
	o.buf = append(o.buf, `}]}`+"\n\n"...)
}

// usageEvent collects the usage event: no choices, the usage object at the top level.
func (o *sseWriter) usageEvent(prompt, completion, total int) {
	o.buf = append(o.buf, o.head...)
	o.buf = append(o.buf, `[],"usage":{"prompt_tokens":`...)
	o.buf = strconv.AppendInt(o.buf, int64(prompt), 10)
	o.buf = append(o.buf, `,"completion_tokens":`...)
	o.buf = strconv.AppendInt(o.buf, int64(completion), 10)
	o.buf = append(o.buf, `,"total_tokens":`...)
	o.buf = strconv.AppendInt(o.buf, int64(total), 10)
	o.buf = append(o.buf, `}}`+"\n\n"...)
}

// done collects the last event of a successful stream.
func (o *sseWriter) done() {
	o.buf = append(o.buf, "data: [DONE]\n\n"...)
}

// writeErrorEvent collects the one error event that ends a stream whose status line has been sent. Nothing follows it: no finish
// event, no usage event, no [DONE].
func (o *sseWriter) writeErrorEvent(e *apiError) {
	o.buf = append(o.buf, "data: "...)
	o.buf = e.appendBody(o.buf)
	o.buf = append(o.buf, "\n\n"...)
}

// flush writes the collected events and flushes the response; an error means that the client is gone.
func (o *sseWriter) flush() error {
	var err error
	if len(o.buf) > 0 {
		_, err = o.w.Write(o.buf)
		o.buf = o.buf[:0]
	}
	if err != nil {
		return err
	}
	return o.rc.Flush()
}

// failureMessage is the message of the error that a failed job leaves in its last event.
func failureMessage(err error) string {
	if errors.Is(err, shared.ErrDevice) {
		return "device failure"
	}
	return "internal error"
}

// respondStream answers a streaming request (openai-subset.md Section 8). The status line is not written before the first token
// event is there, so a failure before it still has a status of its own (Section 8.3); from then on a failure ends the stream with
// exactly one error event. Every token event is written and flushed as soon as the engine has delivered it, and the engine delivers it
// only after the device has returned the token (Section 8.2). The finish event waits for the end of the job.
func (s *Server) respondStream(c *call) {
	ctx := c.r.Context()
	ev, how := s.next(ctx, c.h)
	switch how {
	case gone:
		panic(http.ErrAbortHandler) // nothing has been sent and nobody is there to read it; chat cancels the job
	case closed:
		c.finished = true
		writeError(c.w, s.internal("the request ended without a result"))
		return
	}
	if ctx.Err() != nil {
		panic(http.ErrAbortHandler) // the client left while the first event was already there
	}
	if ev.Err != nil {
		c.finished = true
		s.failure(c, ev.Err)
		return
	}

	out := newSSEWriter(c.w, c.id, c.created, s.p.Model.ID)
	out.begin()
	out.role()
	var t tally
	var first, last time.Time // when the first and the latest token event had been written
	for {
		t.add(ev)
		out.token(ev.Text)
		if out.flush() != nil {
			return // the client is gone; chat cancels the job
		}
		last = time.Now()
		if first.IsZero() {
			first = last
		}
		if ev.Final {
			break
		}
		ev, how = s.next(ctx, c.h)
		switch how {
		case gone:
			return
		case closed:
			c.finished = true
			s.streamFailure(c, out, errors.New("the stream ended without a final event"))
			return
		}
		if ev.Err != nil {
			c.finished = true
			s.streamFailure(c, out, ev.Err)
			return
		}
	}
	if !s.ended(ctx, c) {
		return
	}
	out.finish(ev.Finish)
	if c.includeUsage {
		prompt, completion, total := t.usage(c.job)
		out.usageEvent(prompt, completion, total)
	}
	out.done()
	if out.flush() != nil {
		return
	}
	// The response is complete: the request succeeded, and only now are TTFT and TPOT observed (observability.md Section 1).
	s.obs.TTFT(first.Sub(c.accepted))
	if n := t.completion; n >= 2 {
		s.obs.TPOT(last.Sub(first) / time.Duration(n-1))
	}
}

// streamFailure ends a stream whose status line has been sent: exactly one error event, and nothing after it.
func (s *Server) streamFailure(c *call, out *sseWriter, err error) {
	s.log.Warn("api: stream failed after the status line", "tag", c.job.Tag, "err", err)
	out.writeErrorEvent(s.internal(failureMessage(err)))
	_ = out.flush()
}
