// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command sdk-testee is the Go SDK testee skeleton (task/interfaces/sdk.md section 7).
//
// The frame protocol is implemented; every SDK operation answers not_implemented. Build a real
// SDK on top of clients/go/quarry (retries, sessions, exact 64-bit values, byte offsets, SSE) and
// dispatch to it here.
package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
)

const maxFrame = 16 << 20
const sdkVersion = "0.0.0-skeleton"

func readFrame(r io.Reader) (map[string]any, error) {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(head[:])
	if size > maxFrame {
		return nil, errors.New("frame too large")
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	var frame map[string]any
	if err := json.Unmarshal(body, &frame); err != nil {
		return nil, err
	}
	return frame, nil
}

func writeFrame(w *bufio.Writer, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var head [4]byte
	binary.BigEndian.PutUint32(head[:], uint32(len(body)))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	return w.Flush()
}

func main() {
	in := bufio.NewReader(os.Stdin)
	out := bufio.NewWriter(os.Stdout)
	for {
		frame, err := readFrame(in)
		if err != nil {
			return
		}
		var reply map[string]any
		switch frame["cmd"] {
		case "hello":
			reply = map[string]any{"lang": "go", "sdk_version": sdkVersion, "features": []string{}}
		case "connect", "close":
			reply = map[string]any{"result": "ok"}
		case "op":
			reply = map[string]any{"id": frame["id"], "result": "error", "kind": "not_implemented",
				"code": "", "retryable": false, "attempts": 0}
		case "bye":
			_ = writeFrame(out, map[string]any{"result": "ok"})
			return
		default:
			reply = map[string]any{"result": "error", "kind": "protocol", "code": "", "retryable": false, "attempts": 0}
		}
		if err := writeFrame(out, reply); err != nil {
			os.Exit(1)
		}
	}
}
