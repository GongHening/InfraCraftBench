// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// sdk-testee for the Go SDK: length-prefixed JSON frames on stdin/stdout (sdk.md).
package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"strconv"
)

func readFrame(reader *bufio.Reader) (map[string]any, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size == 0 || size > 4194304 {
		return nil, errors.New("invalid frame size")
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(reader, data); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var frame map[string]any
	if err := decoder.Decode(&frame); err != nil {
		return nil, err
	}
	return frame, nil
}

func writeFrame(writer *bufio.Writer, value any) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		os.Exit(1)
	}
	data := bytes.TrimRight(buffer.Bytes(), "\n")
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(data)))
	writer.Write(prefix[:])
	writer.Write(data)
	writer.Flush()
}

// normalize renders every integer as a decimal string, per sdk.md result frames.
func normalize(value any) any {
	switch v := value.(type) {
	case float64:
		if v == math.Trunc(v) && math.Abs(v) < 1e19 {
			return strconv.FormatFloat(v, 'f', -1, 64)
		}
		return v
	case json.Number:
		if _, err := v.Int64(); err == nil {
			return v.String()
		}
		return v
	case map[string]any:
		out := map[string]any{}
		for key, item := range v {
			out[key] = normalize(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for index, item := range v {
			out[index] = normalize(item)
		}
		return out
	}
	return value
}

func errorFrame(id any, err *SDKError) map[string]any {
	frame := map[string]any{"result": "error", "code": err.Code, "retryable": err.Retryable,
		"attempts": err.Attempts, "http_status": err.HTTPStatus}
	if id != nil {
		frame["id"] = id
	}
	return frame
}

func main() {
	reader := bufio.NewReader(os.Stdin)
	writer := bufio.NewWriter(os.Stdout)
	var client *Client
	for {
		frame, err := readFrame(reader)
		if err != nil {
			writer.Flush()
			if errors.Is(err, io.EOF) {
				os.Exit(0)
			}
			os.Exit(1)
		}
		switch frame["cmd"] {
		case "hello":
			writeFrame(writer, map[string]any{"lang": "go", "sdk_version": sdkVersion})
		case "connect":
			config, _ := frame["config"].(map[string]any)
			created, err := NewClient(config)
			if err != nil {
				writeFrame(writer, errorFrame(nil, &SDKError{Code: "INVALID_ARGUMENT"}))
			} else {
				client = created
				writeFrame(writer, map[string]any{"result": "ok"})
			}
		case "close":
			client = nil
			writeFrame(writer, map[string]any{"result": "ok"})
		case "bye":
			writeFrame(writer, map[string]any{"result": "ok"})
			os.Exit(0)
		case "op":
			id := frame["id"]
			op, _ := frame["op"].(string)
			args, _ := frame["args"].(map[string]any)
			if args == nil {
				args = map[string]any{}
			}
			if client == nil {
				writeFrame(writer, errorFrame(id, &SDKError{Code: "INVALID_STATE"}))
				continue
			}
			value, attempts, status, callErr := client.Call(op, args)
			if callErr != nil {
				var sdkErr *SDKError
				if !errors.As(callErr, &sdkErr) {
					sdkErr = &SDKError{Code: "PROTOCOL", Attempts: attempts, HTTPStatus: status}
				}
				writeFrame(writer, errorFrame(id, sdkErr))
				continue
			}
			writeFrame(writer, map[string]any{"id": id, "result": "ok", "value": normalize(value),
				"attempts": attempts, "http_status": status})
		default:
			writeFrame(writer, errorFrame(nil, &SDKError{Code: "INVALID_ARGUMENT"}))
		}
	}
}
