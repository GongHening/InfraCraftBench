// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

// Bound cleanup on a broken engine connection. A healthy receiver answers only
// after its import call has returned or its queued submission has been removed.
const handoffDrainTimeout = 15 * time.Second

// Use the engine's one-request HTTP connection for the cancellation handshake.
// Closing its write half cancels the destination while retaining the read half
// until the destination acknowledges the end of the import.
func dispatchHandoff(ctx context.Context, address, requestID string, body []byte, firstEvent time.Duration) (*Stream, error) {
	request, err := http.NewRequest(http.MethodPost, "http://"+address+"/v1/engine/generate", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Fennel-Request-Id", requestID)
	request.Close = true

	admission, stopAdmission := context.WithTimeout(ctx, firstEvent)
	defer stopAdmission()
	dialer := net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}
	raw, err := dialer.DialContext(admission, "tcp", request.URL.Host)
	if err != nil {
		if cause := admission.Err(); cause != nil {
			return nil, &DispatchError{Timeout: errors.Is(cause, context.DeadlineExceeded), Err: cause}
		}
		return nil, &DispatchError{Connect: true, Err: err}
	}
	conn := raw.(*net.TCPConn)
	deadline, _ := admission.Deadline()
	_ = conn.SetWriteDeadline(deadline)

	type result struct {
		stream *Stream
		err    error
	}
	done := make(chan result)
	abandoned := make(chan struct{})
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		if err := request.Write(conn); err != nil {
			// A partial write may already have reached the engine. Let the
			// peer finish reading it before deciding that the export is safe.
			_ = conn.CloseWrite()
			_ = conn.SetReadDeadline(time.Now().Add(handoffDrainTimeout))
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), request)
		outcome := result{err: &DispatchError{Err: err}}
		if err == nil {
			outcome.stream, outcome.err = firstEventStream(resp, func() { _ = conn.Close() })
		}
		select {
		case done <- outcome:
		case <-abandoned:
			_ = conn.Close()
		}
	}()

	select {
	case outcome := <-done:
		if outcome.err != nil {
			_ = conn.Close()
			return nil, outcome.err
		}
		// Once the first event has arrived, the source can release its export.
		// Resume ordinary request cancellation for the rest of the stream.
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		// A decode leg can itself become a live migration source. In that
		// case the relay drains its receiver before cancelling this leg.
		outcome.stream.cancelOnPeer = stop
		outcome.stream.cancel = func() {
			stop()
			_ = conn.Close()
		}
		return outcome.stream, nil
	case <-admission.Done():
		_ = conn.CloseWrite()
		_ = conn.SetReadDeadline(time.Now().Add(handoffDrainTimeout))
		close(abandoned)
		cause := admission.Err()
		return nil, &DispatchError{
			Timeout: errors.Is(cause, context.DeadlineExceeded), Err: cause, HandoffDone: drained,
		}
	}
}
