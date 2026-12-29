// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"unicode/utf8"

	"f2ref/internal/params"
	"f2ref/internal/shared"
)

// chatRequest is the part of a validated chat completion body that the server uses (openai-subset.md Section 3).
type chatRequest struct {
	Model        string // the model member as the body wrote it
	ModelServed  bool   // the model member is a string equal to the served model: the model label of the metrics
	Messages     []shared.Message
	MaxTokens    int     // the default applied
	Temperature  float32 // decimal -> binary64 -> binary32, converted once
	TopP         float32 // the same; 1 when the body has none
	TempPositive bool    // the number the body wrote for temperature is greater than 0
	Seed         uint64  // the int64 of the body reinterpreted as uint64; valid when HasSeed
	HasSeed      bool
	Stops        []string // 0 to 4 distinct strings of 1 to 32 bytes of valid UTF-8
	Stream       bool
	IncludeUsage bool
}

// parseChat checks the body of a chat completion request against the rules of openai-subset.md Sections 3 to 3.3 and returns the
// request, or the 400 that answers it. Whether the model is the served one (404) and the context limit (400) are decided by the
// caller, after the members have been checked. The result is never nil, so that the caller can read ModelServed also when the
// body is invalid. It does not panic, whatever the bytes are (FuzzParseChat).
func parseChat(p *params.Params, body []byte) (*chatRequest, *apiError) {
	req := &chatRequest{MaxTokens: p.Limits.MaxTokensDefault, TopP: 1}

	// RFC 8259: JSON text exchanged between systems is UTF-8. encoding/json would silently replace invalid bytes.
	if !utf8.Valid(body) {
		return req, badRequest("", "the body is not valid UTF-8")
	}
	if first := bytes.TrimLeft(body, " \t\r\n"); len(first) == 0 || first[0] != '{' {
		return req, badRequest("", "the body is not a JSON object")
	}
	// The members are matched by their exact names (encoding/json would match "Model" with a field "model"); a repeated name
	// counts once, with the last value.
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return req, badRequest("", "the body is not valid JSON: "+err.Error())
	}

	// model: required, a string. Whether it names the served model is decided after the other members (404 after 400).
	switch rawModel := m["model"]; kindOf(rawModel) {
	case 0, 'n':
		return req, badRequest("model", "model is required")
	case '"':
		req.Model = decodeString(rawModel)
		req.ModelServed = req.Model == p.Model.ID
	default:
		return req, badRequest("model", "model must be a string")
	}

	// messages: required, a non-empty array of {role, content}.
	switch kindOf(m["messages"]) {
	case 0, 'n':
		return req, badRequest("messages", "messages is required")
	case '[':
	default:
		return req, badRequest("messages", "messages must be an array")
	}
	var items []json.RawMessage
	_ = json.Unmarshal(m["messages"], &items)
	if len(items) == 0 {
		return req, badRequest("messages", "messages must have at least one item")
	}
	req.Messages = make([]shared.Message, 0, len(items))
	for i, it := range items {
		msg, why := parseMessage(it)
		if why != "" {
			return req, badRequest("messages", "messages["+strconv.Itoa(i)+"]: "+why)
		}
		req.Messages = append(req.Messages, msg)
	}

	if raw := m["max_tokens"]; !absentOrNull(raw) {
		v, ok := parseInteger(raw)
		if !ok {
			return req, badRequest("max_tokens", "max_tokens must be an integer")
		}
		if v < 1 || v > int64(p.Limits.MaxTokensMax) {
			return req, badRequest("max_tokens", fmt.Sprintf("max_tokens must be between 1 and %d", p.Limits.MaxTokensMax))
		}
		req.MaxTokens = int(v)
	}

	// temperature and top_p: any JSON number within the bounds; the value is converted once, binary64 -> binary32 (never
	// ParseFloat(s, 32), which would round the decimal text straight to binary32).
	if raw := m["temperature"]; !absentOrNull(raw) {
		f, ok := parseNumber(raw)
		if !ok || !(f >= 0 && f <= 2) {
			return req, badRequest("temperature", "temperature must be a number between 0 and 2")
		}
		if f == 0 {
			f = 0 // -0 is 0
		}
		req.Temperature = float32(f)
		req.TempPositive = f > 0
	}
	if raw := m["top_p"]; !absentOrNull(raw) {
		f, ok := parseNumber(raw)
		if !ok || !(f >= 0 && f <= 1) {
			return req, badRequest("top_p", "top_p must be a number between 0 and 1")
		}
		if f == 0 {
			f = 0
		}
		req.TopP = float32(f)
	}

	// seed: an exact int64, sent to the device as its two's-complement reinterpretation as uint64.
	if raw := m["seed"]; !absentOrNull(raw) {
		v, ok := parseInteger(raw)
		if !ok {
			return req, badRequest("seed", "seed must be an integer in the int64 range")
		}
		req.Seed, req.HasSeed = uint64(v), true
	}

	if raw := m["stop"]; !absentOrNull(raw) {
		stops, why := parseStops(p, raw)
		if why != "" {
			return req, badRequest("stop", why)
		}
		req.Stops = stops
	}

	if raw := m["stream"]; !absentOrNull(raw) {
		switch string(raw) {
		case "true":
			req.Stream = true
		case "false":
		default:
			return req, badRequest("stream", "stream must be a boolean")
		}
	}
	if raw := m["stream_options"]; !absentOrNull(raw) {
		if kindOf(raw) != '{' {
			return req, badRequest("stream_options", "stream_options must be an object")
		}
		if !req.Stream {
			return req, badRequest("stream_options", `stream_options is only allowed together with "stream": true`)
		}
		var so map[string]json.RawMessage
		_ = json.Unmarshal(raw, &so)
		if u := so["include_usage"]; !absentOrNull(u) {
			switch string(u) {
			case "true":
				req.IncludeUsage = true
			case "false":
			default:
				return req, badRequest("stream_options", "include_usage must be a boolean")
			}
		}
	}

	// The OpenAI members that are not supported: null and the neutral value are accepted and do nothing, anything else is a 400.
	// Every other member is ignored.
	for _, u := range unsupported {
		if raw := m[u.name]; !absentOrNull(raw) && !u.neutral(raw) {
			return req, badRequest(u.name, u.name+" is not supported")
		}
	}
	return req, nil
}

// parseMessage checks one item of messages. why is "" when the item is valid, else the reason.
func parseMessage(raw json.RawMessage) (msg shared.Message, why string) {
	if kindOf(raw) != '{' {
		return msg, "must be an object"
	}
	var m map[string]json.RawMessage
	_ = json.Unmarshal(raw, &m)
	if kindOf(m["role"]) != '"' {
		return msg, "role must be a string"
	}
	switch role := decodeString(m["role"]); role {
	case "system", "user", "assistant":
		msg.Role = role
	default:
		return msg, `role must be "system", "user" or "assistant"`
	}
	if kindOf(m["content"]) != '"' {
		return msg, "content must be a string"
	}
	// An escaped unpaired surrogate becomes one U+FFFD each (tokenizer.md Section 9.4); a pair becomes one character.
	msg.Content = decodeString(m["content"])
	return msg, ""
}

// parseStops checks the stop member: a string, or an array of at most MaxStopStrings strings. Each string has 1 to MaxStopBytes bytes
// of valid UTF-8 after unescaping. Identical strings count once. why is "" when stop is valid.
func parseStops(p *params.Params, raw json.RawMessage) (stops []string, why string) {
	switch kindOf(raw) {
	case '"':
		s, why := parseStopString(p, raw)
		if why != "" {
			return nil, why
		}
		return []string{s}, ""
	case '[':
		var items []json.RawMessage
		_ = json.Unmarshal(raw, &items)
		if len(items) > p.Limits.MaxStopStrings {
			return nil, fmt.Sprintf("stop has more than %d items", p.Limits.MaxStopStrings)
		}
		for _, it := range items {
			if kindOf(it) != '"' {
				return nil, "every item of stop must be a string"
			}
			s, why := parseStopString(p, it)
			if why != "" {
				return nil, why
			}
			if !slices.Contains(stops, s) {
				stops = append(stops, s)
			}
		}
		return stops, ""
	default:
		return nil, "stop must be a string or an array of strings"
	}
}

func parseStopString(p *params.Params, lit json.RawMessage) (s, why string) {
	// encoding/json turns an escaped unpaired surrogate into U+FFFD, which would hide that the string is not valid UTF-8; so the
	// literal is looked at before it is decoded.
	if hasLoneSurrogateEscape(lit) {
		return "", "a stop string must be valid UTF-8: it contains an escaped unpaired surrogate"
	}
	s = decodeString(lit)
	if len(s) < 1 || len(s) > p.Limits.MaxStopBytes {
		return "", fmt.Sprintf("a stop string must have 1 to %d bytes", p.Limits.MaxStopBytes)
	}
	if !utf8.ValidString(s) {
		return "", "a stop string must be valid UTF-8"
	}
	return s, ""
}

// hasLoneSurrogateEscape reports whether the JSON string literal lit contains the escape of an unpaired surrogate: \uD800 to \uDBFF
// that is not followed by \uDC00 to \uDFFF, or \uDC00 to \uDFFF that does not follow a \uD800 to \uDBFF (hexadecimal digits of
// either case). The literal is known to be valid JSON, so every backslash starts a valid escape.
func hasLoneSurrogateEscape(lit []byte) bool {
	for i := 0; i < len(lit); i++ {
		if lit[i] != '\\' {
			continue
		}
		i++ // the escaped character; \\ and \" are skipped here, so their second character is never read as a backslash
		if i >= len(lit) || lit[i] != 'u' {
			continue
		}
		r, ok := hex4(lit, i+1)
		if !ok {
			return false
		}
		i += 4 // the last digit
		switch {
		case r >= 0xD800 && r <= 0xDBFF:
			if i+2 < len(lit) && lit[i+1] == '\\' && lit[i+2] == 'u' {
				if r2, ok := hex4(lit, i+3); ok && r2 >= 0xDC00 && r2 <= 0xDFFF {
					i += 6 // the pair is one character
					continue
				}
			}
			return true
		case r >= 0xDC00 && r <= 0xDFFF:
			return true
		}
	}
	return false
}

// hex4 reads the four hexadecimal digits at b[i:].
func hex4(b []byte, i int) (rune, bool) {
	if i < 0 || i+4 > len(b) {
		return 0, false
	}
	var r rune
	for _, c := range b[i : i+4] {
		switch {
		case c >= '0' && c <= '9':
			r = r<<4 | rune(c-'0')
		case c >= 'a' && c <= 'f':
			r = r<<4 | rune(c-'a'+10)
		case c >= 'A' && c <= 'F':
			r = r<<4 | rune(c-'A'+10)
		default:
			return 0, false
		}
	}
	return r, true
}

// unsupported lists the OpenAI members that the server does not support, in the order in which they are checked, with the test for
// their neutral values (openai-subset.md Section 3.3). A number is matched by its value: 1 and 1.0 are both 1.
var unsupported = []struct {
	name    string
	neutral func(raw json.RawMessage) bool
}{
	{"n", numberIs(1)},
	{"logprobs", func(raw json.RawMessage) bool { return string(raw) == "false" }},
	{"top_logprobs", func(json.RawMessage) bool { return false }},
	{"tools", emptyArray},
	{"tool_choice", stringIs("none")},
	{"functions", emptyArray},
	{"function_call", stringIs("none")},
	{"response_format", isTextFormat},
	{"presence_penalty", numberIs(0)},
	{"frequency_penalty", numberIs(0)},
	{"logit_bias", emptyObject},
	{"max_completion_tokens", func(json.RawMessage) bool { return false }},
}

func numberIs(want float64) func(json.RawMessage) bool {
	return func(raw json.RawMessage) bool {
		f, ok := parseNumber(raw)
		return ok && f == want
	}
}

func stringIs(want string) func(json.RawMessage) bool {
	return func(raw json.RawMessage) bool {
		return kindOf(raw) == '"' && decodeString(raw) == want
	}
}

func emptyArray(raw json.RawMessage) bool {
	var items []json.RawMessage
	return kindOf(raw) == '[' && json.Unmarshal(raw, &items) == nil && len(items) == 0
}

func emptyObject(raw json.RawMessage) bool {
	var members map[string]json.RawMessage
	return kindOf(raw) == '{' && json.Unmarshal(raw, &members) == nil && len(members) == 0
}

// isTextFormat: an object whose only member is "type" with the value "text".
func isTextFormat(raw json.RawMessage) bool {
	var members map[string]json.RawMessage
	if kindOf(raw) != '{' || json.Unmarshal(raw, &members) != nil || len(members) != 1 {
		return false
	}
	return stringIs("text")(members["type"])
}

// kindOf returns the first byte of a raw JSON value, which tells its type: '"' a string, '{' an object, '[' an array, 't' or 'f' a
// boolean, 'n' null, '-' or a digit a number. It is 0 for a member that is absent.
func kindOf(raw json.RawMessage) byte {
	if len(raw) == 0 {
		return 0
	}
	return raw[0]
}

// absentOrNull: a member that is absent or null counts as absent (openai-subset.md Section 3, "Rules").
func absentOrNull(raw json.RawMessage) bool {
	k := kindOf(raw)
	return k == 0 || k == 'n'
}

// decodeString decodes a JSON string literal. An escaped unpaired surrogate becomes U+FFFD, a pair becomes one character.
func decodeString(lit json.RawMessage) string {
	var s string
	_ = json.Unmarshal(lit, &s)
	return s
}

// parseInteger parses a JSON number without fraction and exponent as an exact int64; ok is false for anything else, an overflow
// included. The value never goes through a binary64 number, which would lose digits beyond 2^53.
func parseInteger(raw json.RawMessage) (v int64, ok bool) {
	if !isIntegerLiteral(raw) {
		return 0, false
	}
	v, err := strconv.ParseInt(string(raw), 10, 64)
	return v, err == nil
}

// parseNumber parses a JSON number as the binary64 value nearest to its decimal text; ok is false for a non-number and for a
// number beyond the range of binary64.
func parseNumber(raw json.RawMessage) (float64, bool) {
	if !isNumberLiteral(raw) {
		return 0, false
	}
	f, err := strconv.ParseFloat(string(raw), 64)
	if err != nil {
		return 0, false
	}
	return f, true
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// isIntegerLiteral: -?(0|[1-9][0-9]*)
func isIntegerLiteral(b []byte) bool {
	i := 0
	if i < len(b) && b[i] == '-' {
		i++
	}
	if i >= len(b) {
		return false
	}
	if b[i] == '0' {
		return i+1 == len(b)
	}
	if !isDigit(b[i]) {
		return false
	}
	for i++; i < len(b); i++ {
		if !isDigit(b[i]) {
			return false
		}
	}
	return true
}

// isNumberLiteral: -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?, the number of RFC 8259.
func isNumberLiteral(b []byte) bool {
	i, n := 0, len(b)
	if i < n && b[i] == '-' {
		i++
	}
	switch {
	case i >= n:
		return false
	case b[i] == '0':
		i++
	case isDigit(b[i]):
		for i < n && isDigit(b[i]) {
			i++
		}
	default:
		return false
	}
	if i < n && b[i] == '.' {
		i++
		j := i
		for i < n && isDigit(b[i]) {
			i++
		}
		if i == j {
			return false
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		j := i
		for i < n && isDigit(b[i]) {
			i++
		}
		if i == j {
			return false
		}
	}
	return i == n
}
