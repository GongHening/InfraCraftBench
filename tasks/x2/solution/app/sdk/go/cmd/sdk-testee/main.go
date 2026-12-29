// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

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
const sdkVersion = "1.0.0"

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
	var sdk *client
	for {
		frame, err := readFrame(in)
		if err != nil {
			return
		}
		var reply map[string]any
		switch frame["cmd"] {
		case "hello":
			reply = map[string]any{"lang": "go", "sdk_version": sdkVersion, "features": []string{"ingest", "delete", "get", "retrieve", "answer", "usage", "session", "citation_text", "compare_versions"}}
		case "connect":
			config, _ := frame["config"].(object)
			sdk = newClient(config)
			reply = object{"result": "ok"}
		case "close":
			sdk = nil
			reply = map[string]any{"result": "ok"}
		case "op":
			if sdk == nil {
				reply = failure("protocol", 0, "", false)
			} else {
				args, _ := frame["args"].(object)
				reply = sdk.operate(str(frame, "op"), args)
			}
			reply["id"] = frame["id"]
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
