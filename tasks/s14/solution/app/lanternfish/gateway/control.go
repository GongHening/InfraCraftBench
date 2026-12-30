// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Requests that are sent 2000 ms after a policy change or a republish must see it. A request may join a question
// that another one asked before it, so no question may stay open for as long as that.
const controlTimeout = 1500 * time.Millisecond

// controlClient reads from the control service.
type controlClient struct {
	base   string
	token  string
	client *http.Client
}

func newControlClient(cfg Config) *controlClient {
	return &controlClient{
		base:   strings.TrimRight(cfg.ControlURL, "/"),
		token:  cfg.InternalToken,
		client: &http.Client{Timeout: controlTimeout},
	}
}

func (c *controlClient) call(path string) (int, []byte, error) {
	request, err := http.NewRequest(http.MethodGet, c.base+path, nil)
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("X-LF-Internal-Token", c.token)
	response, err := c.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	return response.StatusCode, body, err
}

// get decodes an object of the control service. One that it does not know leaves value unchanged.
func (c *controlClient) get(path string, value any) error {
	status, body, err := c.call(path)
	switch {
	case err != nil:
		return err
	case status == http.StatusNotFound:
		return nil
	case status != http.StatusOK:
		return fmt.Errorf("control answered %d", status)
	}
	return json.Unmarshal(body, value)
}

func (c *controlClient) reachable() bool {
	status, _, err := c.call("/healthz")
	return err == nil && status == http.StatusOK
}
