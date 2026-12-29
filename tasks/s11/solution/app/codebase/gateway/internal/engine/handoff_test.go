// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestRetainedSourceSurvivesClientCancellation(t *testing.T) {
	produce := make(chan struct{}, 1)
	srv, address := engineStub(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `{"kind":"start"}`)
		w.(http.Flusher).Flush()
		select {
		case <-produce:
			fmt.Fprintln(w, `{"kind":"handoff"}`)
		case <-r.Context().Done():
		}
	})
	defer srv.Close()
	defer close(produce)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := NewClient().Dispatch(ctx, address, Request{RequestID: "source", Prefill: true}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.RetainForHandoff() {
		t.Fatal("source could not transfer cancellation ownership")
	}
	cancel()
	produce <- struct{}{}
	event, err := stream.Next()
	if err != nil || event.Kind != "handoff" {
		t.Fatalf("retained source closed before release: %+v %v", event, err)
	}
}

func TestAbandonedHandoffWaitsForRecipient(t *testing.T) {
	tests := []struct {
		name        string
		firstEvent  time.Duration
		wantTimeout bool
	}{
		{name: "client cancellation", firstEvent: 5 * time.Second},
		{name: "first event deadline", firstEvent: 250 * time.Millisecond, wantTimeout: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			gotRequest := make(chan struct{})
			gotEOF := make(chan error, 1)
			ack := make(chan struct{})
			defer close(ack)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
				reader := bufio.NewReader(conn)
				request, err := http.ReadRequest(reader)
				if err != nil {
					gotEOF <- err
					return
				}
				if _, err := io.Copy(io.Discard, request.Body); err != nil {
					gotEOF <- err
					return
				}
				_ = request.Body.Close()
				close(gotRequest)
				_, err = reader.ReadByte()
				gotEOF <- err
				<-ack
				_, _ = fmt.Fprint(conn, "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
			}()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				_, err := NewClient().Dispatch(ctx, listener.Addr().String(), Request{
					RequestID: "handoff", Handoff: []byte(`{}`),
				}, tt.firstEvent)
				result <- err
			}()
			select {
			case <-gotRequest:
			case <-time.After(time.Second):
				t.Fatal("recipient did not receive the handoff")
			}
			if !tt.wantTimeout {
				cancel()
			}
			var dispatchErr *DispatchError
			select {
			case err := <-result:
				if !errors.As(err, &dispatchErr) || dispatchErr.Timeout != tt.wantTimeout || dispatchErr.HandoffDone == nil {
					t.Fatalf("unexpected dispatch outcome: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("dispatch waited for the recipient acknowledgement")
			}
			select {
			case err := <-gotEOF:
				if err != io.EOF {
					t.Fatalf("recipient did not observe a write-half close: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("recipient was not cancelled")
			}
			select {
			case <-dispatchErr.HandoffDone:
				t.Fatal("export was released before the terminal response")
			default:
			}
			ack <- struct{}{}
			select {
			case <-dispatchErr.HandoffDone:
			case <-time.After(time.Second):
				t.Fatal("export was still held after the terminal response")
			}
		})
	}
}
