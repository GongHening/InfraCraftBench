// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Prompt is a published prompt of the platform prompt library.
type Prompt struct {
	PromptID string `json:"prompt_id"`
	Version  int64  `json:"version"`
	Text     string `json:"text"`
	Status   string `json:"status"`
}

type cachedPrompt struct {
	prompt  Prompt
	missing bool
	expires time.Time
}

var errPromptNotFound = errors.New("prompt not found")

// PromptLibrary resolves lf_prompt_ref to the published text, with a local cache.
type PromptLibrary struct {
	mu      sync.Mutex
	entries map[string]cachedPrompt
	ttl     time.Duration
	control string
	token   string
	client  *http.Client
}

// NewPromptLibrary creates an empty library client.
func NewPromptLibrary(cfg Config) *PromptLibrary {
	return &PromptLibrary{
		entries: make(map[string]cachedPrompt),
		ttl:     cfg.promptTTL(),
		control: strings.TrimRight(cfg.ControlURL, "/"),
		token:   cfg.InternalToken,
		client:  &http.Client{Timeout: 2 * time.Second},
	}
}

// Get returns the published version of a prompt.
func (p *PromptLibrary) Get(id string) (Prompt, error) {
	now := time.Now()
	p.mu.Lock()
	entry, ok := p.entries[id]
	p.mu.Unlock()
	if ok && now.Before(entry.expires) {
		if entry.missing {
			return Prompt{}, errPromptNotFound
		}
		return entry.prompt, nil
	}
	prompt, found, err := p.fetch(id)
	if err != nil {
		if ok && !entry.missing {
			return entry.prompt, nil
		}
		return Prompt{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !found || prompt.Status != "published" {
		p.entries[id] = cachedPrompt{missing: true, expires: now.Add(30 * time.Second)}
		return Prompt{}, errPromptNotFound
	}
	p.entries[id] = cachedPrompt{prompt: prompt, expires: now.Add(p.ttl)}
	return prompt, nil
}

func (p *PromptLibrary) fetch(id string) (Prompt, bool, error) {
	var prompt Prompt
	request, err := http.NewRequest(http.MethodGet, p.control+"/internal/v1/prompts/"+url.PathEscape(id), nil)
	if err != nil {
		return prompt, false, err
	}
	request.Header.Set("X-LF-Internal-Token", p.token)
	response, err := p.client.Do(request)
	if err != nil {
		return prompt, false, err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		if err := json.NewDecoder(response.Body).Decode(&prompt); err != nil {
			return prompt, false, fmt.Errorf("decode prompt: %w", err)
		}
		return prompt, true, nil
	case http.StatusNotFound:
		return prompt, false, nil
	default:
		return prompt, false, fmt.Errorf("control answered %d", response.StatusCode)
	}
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
