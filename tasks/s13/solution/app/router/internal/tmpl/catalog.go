// Package tmpl reads the release catalog shared by the engine, router and SDKs.
package tmpl

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"halyard/router/internal/simtok"
)

type Template struct {
	BOS               bool     `json:"bos"`
	DefaultSystem     *string  `json:"default_system"`
	Clean             []string `json:"clean"`
	EOSAfterAssistant bool     `json:"eos_after_assistant"`
	GenerationPrompt  string   `json:"generation_prompt"`
}
type Release struct {
	Name         string   `json:"release"`
	Template     string   `json:"template"`
	Tokenizer    string   `json:"tokenizer"`
	DefaultStops []string `json:"default_stops"`
}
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
	if err = json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Catalog) Lookup(release string) (Release, bool) {
	for _, r := range c.Releases {
		if r.Name == release {
			return r, true
		}
	}
	return Release{}, false
}

func (c *Catalog) Adapter(release, name string) string {
	for _, a := range c.Adapters {
		if a.Base == release && a.Name == name {
			return a.Release
		}
	}
	return ""
}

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
