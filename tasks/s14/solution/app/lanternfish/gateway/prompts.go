// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"errors"
	"net/url"
)

// Prompt is a version of the platform prompt library. The zero prompt stands for an unknown one.
type Prompt struct {
	PromptID string `json:"prompt_id"`
	Version  int64  `json:"version"`
	Text     string `json:"text"`
	Status   string `json:"status"`
}

var errPromptNotFound = errors.New("prompt not found")

// PromptLibrary resolves lf_prompt_ref to the published text through leases.
type PromptLibrary struct {
	leases *leases[Prompt]
}

// NewPromptLibrary creates an empty library client.
func NewPromptLibrary(control *controlClient) *PromptLibrary {
	return &PromptLibrary{newLeases(func(id string) (Prompt, error) {
		var prompt Prompt
		err := control.get("/internal/v1/prompts/"+url.PathEscape(id), &prompt)
		return prompt, err
	})}
}

// Get returns the published version of a prompt.
func (p *PromptLibrary) Get(id string) (Prompt, error) {
	prompt, err := p.leases.get(id)
	if err == nil && prompt.Status != "published" {
		err = errPromptNotFound
	}
	return prompt, err
}

func validPromptID(id string) bool {
	if len(id) == 0 || len(id) > 40 {
		return false
	}
	for i, c := range id {
		lower := c >= 'a' && c <= 'z'
		digit := c >= '0' && c <= '9'
		if !(lower || digit || (c == '-' && i > 0)) {
			return false
		}
	}
	return true
}
