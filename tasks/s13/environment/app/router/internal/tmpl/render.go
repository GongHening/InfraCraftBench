// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package tmpl renders chat messages into prompt token ids.
//
// The router has rendered the sim-7b chat format since halyard 1.x. Newer formats are rendered by
// the engine, which owns the model-specific details, so this package only knows the original one.
package tmpl

import (
	"fmt"

	"halyard/router/internal/simtok"
)

// Message is one chat message of the public API.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func roleToken(role string) (uint32, error) {
	switch role {
	case "system":
		return simtok.System, nil
	case "user":
		return simtok.User, nil
	case "assistant":
		return simtok.Assistant, nil
	}
	return 0, fmt.Errorf("unsupported role %q", role)
}

// Render returns BOS, then ROLE content END for every message, then ASSISTANT.
func Render(tok *simtok.Tokenizer, messages []Message) ([]uint32, error) {
	out := []uint32{simtok.BOS}
	for _, m := range messages {
		role, err := roleToken(m.Role)
		if err != nil {
			return nil, err
		}
		out = append(out, role)
		out = append(out, tok.Encode([]byte(m.Content))...)
		out = append(out, simtok.End)
	}
	return append(out, simtok.Assistant), nil
}

// ValidRoles reports whether every message has a supported role.
func ValidRoles(messages []Message) error {
	for _, m := range messages {
		if _, err := roleToken(m.Role); err != nil {
			return err
		}
	}
	return nil
}
