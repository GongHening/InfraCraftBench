// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package sdk implements the native KVP client and its retry policy.
package sdk

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

const magic = 0x4b56

var opcodes = map[string]byte{"ping": 2, "get": 16, "put": 17, "delete": 18, "scan": 19, "stats": 32}
var statuses = []string{"OK", "NOT_FOUND", "VERSION_MISMATCH", "BAD_REQUEST", "FRAME_TOO_LARGE",
	"KEY_TOO_LARGE", "VALUE_TOO_LARGE", "UNSUPPORTED", "OVERLOADED", "NO_SPACE", "INTERNAL",
	"UNAVAILABLE", "NOT_LEADER", "TIMEOUT", "SESSION_EXPIRED", "WRONG_SHARD"}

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

// Client holds a connection and route cache for one sequential caller.
type Client struct {
	endpoints        Endpoints
	conn             net.Conn
	address          string
	route, haveEpoch bool
	epoch, requestID uint64
	timeout          time.Duration
	retries          int
}

// NewClient connects and negotiates KVP with the first configured router.
func NewClient(endpoints Endpoints, config Config) (*Client, error) {
	if config.Endpoints != nil {
		endpoints = *config.Endpoints
	}
	timeout, retries := 5000, 3
	if config.TimeoutMS != nil {
		timeout = *config.TimeoutMS
	}
	if config.MaxRetries != nil {
		retries = *config.MaxRetries
	}
	if timeout <= 0 || retries < 0 || len(endpoints.Services.KV) == 0 {
		return nil, errors.New("invalid endpoint or retry configuration")
	}
	c := &Client{endpoints: endpoints, address: endpoints.Services.KV[0],
		timeout: time.Duration(timeout) * time.Millisecond, retries: retries}
	if err := c.connect(time.Now().Add(c.timeout)); err != nil {
		return nil, err
	}
	return c, nil
}

// Close releases the current connection.
func (c *Client) Close() {
	if c != nil && c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

func (c *Client) connect(deadline time.Time) error {
	conn, err := net.DialTimeout("tcp", c.address, time.Until(deadline))
	if err != nil {
		return err
	}
	c.conn = conn
	hello := binary.BigEndian.AppendUint64([]byte{1, 1}, 31)
	hello = append(hello, PutBytes([]byte("infracraftbench"))...)
	sent, frame, err := c.exchange(1, 0, hello, deadline)
	if err != nil || !sent {
		c.Close()
		return err
	}
	body := frame.Body
	if len(body) < 19 || binary.BigEndian.Uint16(body) != 0 || body[2] != 1 || binary.BigEndian.Uint32(body[11:15]) != MaxFrame || binary.BigEndian.Uint64(body[3:11])&^31 != 0 {
		c.Close()
		return errors.New("invalid HELLO selection")
	}
	offset := 15
	if _, err := TakeBytes(body, &offset); err != nil || offset != len(body) {
		c.Close()
		return errors.New("invalid HELLO fields")
	}
	c.route = binary.BigEndian.Uint64(body[3:11])&16 != 0
	return nil
}

func (c *Client) exchange(op byte, flags uint16, body []byte, deadline time.Time) (bool, WireFrame, error) {
	c.requestID++
	req, err := EncodeWire(WireFrame{Header{magic, 1, op, flags, c.requestID}, body})
	if err != nil {
		return false, WireFrame{}, err
	}
	if err := c.conn.SetDeadline(deadline); err != nil {
		return false, WireFrame{}, err
	}
	if n, err := c.conn.Write(req); err != nil || n != len(req) {
		if err == nil {
			err = io.ErrShortWrite
		}
		return false, WireFrame{}, err
	}
	reply, err := ReadWire(c.conn)
	if err == nil && reply.Header != (Header{magic, 1, op | 128, 0, c.requestID}) {
		err = errors.New("invalid response identity")
	}
	return true, reply, err
}

func (c *Client) redirect(hint string) {
	if hint != "" && hint != c.address {
		c.Close()
		c.address = hint
	}
}

func (c *Client) refresh(epoch uint64, hint string, deadline time.Time) bool {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	for _, endpoint := range c.endpoints.Services.Control {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+endpoint+"/admin/v1/shards", nil)
		if err != nil {
			continue
		}
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}
		var routes struct {
			Epoch string `json:"epoch"`
		}
		err = json.NewDecoder(io.LimitReader(response.Body, MaxFrame)).Decode(&routes)
		response.Body.Close()
		value, parseError := strconv.ParseUint(routes.Epoch, 10, 64)
		if err == nil && parseError == nil && response.StatusCode == 200 {
			c.epoch = max(c.epoch, value, epoch)
			c.haveEpoch = true
			c.redirect(hint)
			return true
		}
	}
	return false
}

func requestBody(operation string, args map[string]json.RawMessage) ([]byte, uint16, *uint64, error) {
	var body []byte
	var flags uint16
	used := 0
	rawField := func(key string) error {
		var value string
		if err := json.Unmarshal(args[key], &value); err != nil || string(args[key]) == "null" {
			return errors.New("missing or invalid binary field " + key)
		}
		raw, err := base64.StdEncoding.Strict().DecodeString(value)
		if err == nil {
			body = append(body, PutBytes(raw)...)
			used++
		}
		return err
	}
	number := func(key string) (uint64, error) {
		var value string
		if err := json.Unmarshal(args[key], &value); err != nil {
			return 0, err
		}
		used++
		return strconv.ParseUint(value, 10, 64)
	}
	for _, key := range map[string][]string{"get": {"key"}, "put": {"key", "value"},
		"delete": {"key"}, "scan": {"start", "end"}}[operation] {
		if err := rawField(key); err != nil {
			return nil, 0, nil, err
		}
	}
	if operation == "scan" {
		var limit uint32
		if err := json.Unmarshal(args["limit"], &limit); err != nil || limit < 1 || limit > 1000 {
			return nil, 0, nil, errors.New("invalid scan limit")
		}
		used++
		body = binary.BigEndian.AppendUint32(body, limit)
		if err := rawField("cursor"); err != nil {
			return nil, 0, nil, err
		}
	}
	for _, field := range []struct {
		key     string
		flag    uint16
		allowed bool
	}{
		{"expected_version", 1, operation == "put" || operation == "delete"},
		{"ttl_ms", 2, operation == "put"},
		{"client_id", 4, operation == "put" || operation == "delete"},
		{"seq", 4, operation == "put" || operation == "delete"},
	} {
		if _, ok := args[field.key]; !ok || !field.allowed {
			continue
		}
		value, err := number(field.key)
		if err != nil {
			return nil, 0, nil, err
		}
		flags |= field.flag
		body = binary.BigEndian.AppendUint64(body, value)
	}
	if (args["client_id"] != nil) != (args["seq"] != nil) {
		return nil, 0, nil, errors.New("incomplete session")
	}
	var epoch *uint64
	if args["route_epoch"] != nil && operation != "ping" && operation != "stats" {
		value, err := number("route_epoch")
		if err != nil {
			return nil, 0, nil, err
		}
		epoch = &value
	}
	if len(args) != used {
		return nil, 0, nil, errors.New("unexpected operation argument")
	}
	return body, flags, epoch, nil
}

type Reply struct {
	status string
	hint   string
	epoch  uint64
	value  map[string]any
}

func readReply(operation string, body []byte) (Reply, error) {
	f := bytes.NewReader(body)
	var code uint16
	if err := binary.Read(f, binary.BigEndian, &code); err != nil || int(code) >= len(statuses) {
		return Reply{}, errors.New("invalid response status")
	}
	reply := Reply{status: statuses[code], value: make(map[string]any)}
	offset := 2
	getBytes := func() ([]byte, error) { return TakeBytes(body, &offset) }
	getNumber := func() (uint64, error) {
		if len(body)-offset < 8 {
			return 0, io.ErrUnexpectedEOF
		}
		n := binary.BigEndian.Uint64(body[offset:])
		offset += 8
		return n, nil
	}
	if reply.status != "OK" {
		if _, err := getBytes(); err != nil {
			return Reply{}, err
		}
		if reply.status == "WRONG_SHARD" {
			value, err := getNumber()
			if err != nil {
				return Reply{}, err
			}
			reply.epoch = value
		}
		if reply.status == "WRONG_SHARD" || reply.status == "NOT_LEADER" {
			hint, err := getBytes()
			if err != nil {
				return Reply{}, err
			}
			reply.hint = string(hint)
		}
	} else {
		fields := map[string][]string{
			"get": {"version", "value"}, "put": {"version"}, "delete": {"version"},
			"stats": {"live_keys", "used_bytes", "capacity_bytes", "connections"},
		}
		for _, field := range fields[operation] {
			if field == "value" {
				value, err := getBytes()
				if err != nil {
					return Reply{}, err
				}
				reply.value[field] = base64.StdEncoding.EncodeToString(value)
			} else {
				value, err := getNumber()
				if err != nil {
					return Reply{}, err
				}
				reply.value[field] = strconv.FormatUint(value, 10)
			}
		}
		if operation == "scan" {
			if len(body)-offset < 4 {
				return Reply{}, io.ErrUnexpectedEOF
			}
			count := binary.BigEndian.Uint32(body[offset:])
			offset += 4
			if count > 1000 {
				return Reply{}, errors.New("invalid scan count")
			}
			items := make([]map[string]string, 0, count)
			for i := uint32(0); i < count; i++ {
				key, err := getBytes()
				if err != nil {
					return Reply{}, err
				}
				version, err := getNumber()
				if err != nil {
					return Reply{}, err
				}
				value, err := getBytes()
				if err != nil {
					return Reply{}, err
				}
				items = append(items, map[string]string{"key": base64.StdEncoding.EncodeToString(key),
					"version": strconv.FormatUint(version, 10), "value": base64.StdEncoding.EncodeToString(value)})
			}
			cursor, err := getBytes()
			if err != nil {
				return Reply{}, err
			}
			reply.value["entries"], reply.value["cursor"] = items, base64.StdEncoding.EncodeToString(cursor)
		}
	}
	if offset != len(body) {
		return Reply{}, errors.New("unexpected response fields")
	}
	return reply, nil
}

func transportStatus(err error) string {
	var network net.Error
	if errors.As(err, &network) {
		if network.Timeout() {
			return "TIMEOUT"
		}
		return "UNAVAILABLE"
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.ErrShortWrite) {
		return "UNAVAILABLE"
	}
	return "INTERNAL"
}

// Operation executes one command with the argument and result types in interfaces/sdk.md.
func (c *Client) Operation(command Command) (map[string]any, error) {
	op, ok := opcodes[command.Operation]
	if !ok {
		return nil, errors.New("unsupported operation")
	}
	body, flags, explicitEpoch, err := requestBody(command.Operation, command.Args)
	if err != nil {
		return nil, err
	}
	safe := op != 17 && op != 18 || flags&4 != 0
	deadline := time.Now().Add(c.timeout)
	routed := false
	attempts := 0
	for exchange := 0; ; exchange++ {
		reply := Reply{}
		err = nil
		if c.conn == nil {
			err = c.connect(deadline)
		}
		if err == nil {
			encoded, msk := body, flags
			if c.route && op != 2 && op != 32 && (c.haveEpoch || explicitEpoch != nil) {
				epoch := c.epoch
				if explicitEpoch != nil {
					epoch = *explicitEpoch
				}
				encoded = binary.BigEndian.AppendUint64(bytes.Clone(body), epoch)
				msk |= 8
			}
			var sent bool
			var received WireFrame
			sent, received, err = c.exchange(op, msk, encoded, deadline)
			if sent {
				attempts++
			}
			if err == nil {
				reply, err = readReply(command.Operation, received.Body)
				if err != nil {
					reply.status = "INTERNAL"
				}
			}
		}
		if err != nil {
			c.Close()
			if reply.status == "" {
				reply.status = transportStatus(err)
			}
		}
		status := reply.status
		if status == "OK" {
			return map[string]any{"id": command.ID, "result": "ok", "attempts": attempts, "value": reply.value}, nil
		}
		retry := status == "OVERLOADED" || status == "NOT_LEADER" || status == "WRONG_SHARD" ||
			safe && (status == "TIMEOUT" || status == "UNAVAILABLE")
		failure := map[string]any{"id": command.ID, "result": "error", "code": status, "attempts": attempts, "retryable": retry}
		if !retry || exchange >= c.retries || time.Until(deadline) <= 0 {
			return failure, nil
		}
		switch status {
		case "WRONG_SHARD":
			if !routed {
				if routeDeadline := time.Now().Add(2 * time.Second); routeDeadline.Before(deadline) {
					deadline = routeDeadline
				}
				routed = true
			}
			if !c.refresh(reply.epoch, reply.hint, deadline) {
				return failure, nil
			}
		case "NOT_LEADER":
			c.redirect(reply.hint)
		case "OVERLOADED":
			time.Sleep(min(12*time.Millisecond, max(0, time.Until(deadline))))
		default:
			if err != nil {
				time.Sleep(min(12*time.Millisecond, max(0, time.Until(deadline))))
			}
		}
	}
}
