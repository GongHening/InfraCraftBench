// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package tmpl reads the release catalog and renders chat messages with the template of a release.
package tmpl

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"halyard/router/internal/simtok"
)

// Message is one chat message of the public API.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// Template is one chat format of the catalog (releases.md Section 3).
type Template struct {
	BOS               bool     `json:"bos"`
	DefaultSystem     *string  `json:"default_system"`
	Clean             []string `json:"clean"`
	EOSAfterAssistant bool     `json:"eos_after_assistant"`
	GenerationPrompt  string   `json:"generation_prompt"`
}

// Release is one model release of the catalog.
type Release struct {
	Name         string   `json:"release"`
	Family       string   `json:"family"`
	Template     string   `json:"template"`
	Tokenizer    string   `json:"tokenizer"`
	DefaultStops []string `json:"default_stops"`
}

// Catalog is release-catalog.json without the fields that only other components read.
type Catalog struct {
	Templates map[string]Template `json:"templates"`
	Releases  []Release           `json:"releases"`
	Families  []struct {
		Alias          string            `json:"alias"`
		AdapterAliases map[string]string `json:"adapter_aliases"`
	} `json:"families"`
	Adapters []struct {
		Name    string `json:"name"`
		Release string `json:"release"`
		Base    string `json:"base_release"`
	} `json:"adapters"`
}

// LoadCatalog reads the catalog that the node agent names, or the one of a build in the current directory.
func LoadCatalog() (*Catalog, error) {
	path := os.Getenv("HALYARD_CATALOG")
	if path == "" {
		path = ".halyard-build/catalog/release-catalog.json"
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Catalog
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

// Lookup finds a release by its canonical name.
func (c *Catalog) Lookup(release string) (Release, bool) {
	for _, r := range c.Releases {
		if r.Name == release {
			return r, true
		}
	}
	return Release{}, false
}

// Adapter returns the adapter release that belongs to a model release, or "".
func (c *Catalog) Adapter(release, name string) string {
	for _, a := range c.Adapters {
		if a.Base == release && a.Name == name {
			return a.Release
		}
	}
	return ""
}

// Model is what a model name of the API stands for.
type Model struct {
	Release string // the release of a pinned request, "" for an alias
	Adapter string // the adapter name of an adapter alias, otherwise ""
}

// Model resolves a model name of the API. Only the names of the catalog exist.
func (c *Catalog) Model(name string) (Model, bool) {
	for _, family := range c.Families {
		if name == family.Alias {
			return Model{}, true
		}
		for adapter, alias := range family.AdapterAliases {
			if name == alias {
				return Model{Adapter: adapter}, true
			}
		}
	}
	_, ok := c.Lookup(name)
	return Model{Release: name}, ok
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

// ValidRoles reports whether every message has a supported role.
func ValidRoles(messages []Message) error {
	for _, m := range messages {
		if _, err := roleToken(m.Role); err != nil {
			return err
		}
	}
	return nil
}

// Render returns the prompt tokens of the messages in the template of the release.
func (c *Catalog) Render(tok *simtok.Tokenizer, release Release, messages []Message) ([]uint32, error) {
	t, ok := c.Templates[release.Template]
	if !ok {
		return nil, fmt.Errorf("unknown template %s", release.Template)
	}
	var out []uint32
	if t.BOS {
		out = append(out, simtok.BOS)
	}
	if t.DefaultSystem != nil && (len(messages) == 0 || messages[0].Role != "system") {
		out = append(out, simtok.System)
		out = append(out, tok.Encode([]byte(*t.DefaultSystem))...)
		out = append(out, simtok.End)
	}
	for _, message := range messages {
		role, err := roleToken(message.Role)
		if err != nil {
			return nil, err
		}
		content := message.Content
		for _, step := range t.Clean {
			switch step {
			case "crlf_to_lf":
				content = strings.ReplaceAll(content, "\r\n", "\n")
			case "strip_trailing_ascii_whitespace":
				content = strings.TrimRight(content, " \t\r\n")
			default:
				return nil, fmt.Errorf("unknown clean step %q", step)
			}
		}
		out = append(out, role)
		out = append(out, tok.Encode([]byte(content))...)
		out = append(out, simtok.End)
		if t.EOSAfterAssistant && message.Role == "assistant" {
			out = append(out, simtok.EOS)
		}
	}
	last, err := roleToken(t.GenerationPrompt)
	return append(out, last), err
}
