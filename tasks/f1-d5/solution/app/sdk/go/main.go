// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

type Endpoints struct {
	Services struct {
		KV      []string `json:"kv"`
		Control []string `json:"control"`
	} `json:"services"`
}

type Config struct {
	Endpoints  *Endpoints `json:"endpoints"`
	TimeoutMS  *int       `json:"timeout_ms"`
	MaxRetries *int       `json:"max_retries"`
}

type Command struct {
	Kind      string                     `json:"cmd"`
	ID        json.RawMessage            `json:"id"`
	Operation string                     `json:"op"`
	Args      map[string]json.RawMessage `json:"args"`
	Config    Config                     `json:"config"`
}

func send(value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(raw)))
	if _, err = os.Stdout.Write(prefix[:]); err != nil {
		return err
	}
	_, err = os.Stdout.Write(raw)
	return err
}

func readCommand(reader io.Reader) (Command, error) {
	var command Command
	var prefix [4]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return command, err
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size > MaxFrame {
		return command, errors.New("oversized adapter command")
	}
	raw := make([]byte, size)
	if _, err := io.ReadFull(reader, raw); err != nil {
		return command, err
	}
	err := json.Unmarshal(raw, &command)
	return command, err
}

func main() {
	path := flag.String("endpoints", "", "deployment endpoints file")
	flag.Parse()
	raw, err := os.ReadFile(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot read endpoints")
		os.Exit(2)
	}
	var endpoints Endpoints
	if err := json.Unmarshal(raw, &endpoints); err != nil {
		fmt.Fprintln(os.Stderr, "invalid endpoints")
		os.Exit(2)
	}

	reader := bufio.NewReader(os.Stdin)
	var client *Client
	defer func() { client.close() }()
	for {
		command, err := readCommand(reader)
		if err != nil {
			return
		}
		reply := map[string]any{"result": "ok"}
		switch command.Kind {
		case "hello":
			reply = map[string]any{"lang": "go", "sdk_version": "1.0.0", "optional_features": []string{}}
		case "connect":
			client.close()
			client, err = newClient(endpoints, command.Config)
		case "op":
			if client == nil {
				err = errors.New("SDK is not connected")
			} else {
				reply, err = client.operation(command)
			}
		case "close", "bye":
			client.close()
			client = nil
		default:
			err = errors.New("unknown adapter command")
		}
		if err != nil {
			reply = map[string]any{"result": "runtime_error", "detail": "invalid command or connection"}
			if command.ID != nil {
				reply["id"] = command.ID
			}
		}
		if send(reply) != nil || command.Kind == "bye" {
			return
		}
	}
}
