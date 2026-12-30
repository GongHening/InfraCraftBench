// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"heron/internal/agentapi"
	"heron/internal/topology"
)

// Launcher talks to the node agents over HTTP. It tries every request once and
// within the deadline of its context; the controller decides about repeating it.
type Launcher struct {
	topo   *topology.Topology
	client *http.Client
}

// NewLauncher returns a launcher for the workers of a topology.
func NewLauncher(topo *topology.Topology) *Launcher {
	return &Launcher{topo: topo, client: &http.Client{}}
}

func (l *Launcher) do(ctx context.Context, method, nodeID, path string, body []byte) error {
	node, ok := l.topo.Node(nodeID)
	if !ok {
		return fmt.Errorf("unknown node %q", nodeID)
	}
	target := fmt.Sprintf("http://%s:%d%s", node.Address, agentapi.AgentPort, path)
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := l.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s: %s: %s", nodeID, path, resp.Status, bytes.TrimSpace(answer))
	}
	return nil
}

// Launch makes sure that a stage process was started.
func (l *Launcher) Launch(ctx context.Context, nodeID string, req agentapi.LaunchRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	return l.do(ctx, http.MethodPost, nodeID, "/v1/launch", body)
}

// Stop returns once the node runs no process of the given attempts and never
// will again.
func (l *Launcher) Stop(ctx context.Context, nodeID string, req agentapi.StopRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	return l.do(ctx, http.MethodPost, nodeID, "/v1/stop", body)
}

// Reach checks that packets between two workers get through.
func (l *Launcher) Reach(ctx context.Context, nodeID, peerID string) error {
	return l.do(ctx, http.MethodGet, nodeID, "/v1/reach?node="+url.QueryEscape(peerID), nil)
}
