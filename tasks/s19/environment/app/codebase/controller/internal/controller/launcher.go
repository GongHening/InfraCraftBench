// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"heron/internal/agentapi"
	"heron/internal/topology"
)

// Launcher talks to node agents.
type Launcher struct {
	topo   *topology.Topology
	client *http.Client
}

// NewLauncher returns a launcher whose agent calls time out after timeout.
func NewLauncher(topo *topology.Topology, timeout time.Duration) *Launcher {
	return &Launcher{topo: topo, client: &http.Client{Timeout: timeout}}
}

func (l *Launcher) agentURL(nodeID, path string) (string, error) {
	node, ok := l.topo.Node(nodeID)
	if !ok {
		return "", fmt.Errorf("unknown node %q", nodeID)
	}
	return fmt.Sprintf("http://%s:%d%s", node.Address, agentapi.AgentPort, path), nil
}

func (l *Launcher) post(ctx context.Context, nodeID, path string, body, out any) error {
	url, err := l.agentURL(nodeID, path)
	if err != nil {
		return err
	}
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := l.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s %s: %s: %s", nodeID, path, resp.Status, bytes.TrimSpace(msg))
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// Launch starts a stage process, retrying transient agent errors.
func (l *Launcher) Launch(ctx context.Context, nodeID string, req agentapi.LaunchRequest) (agentapi.LaunchResponse, error) {
	var resp agentapi.LaunchResponse
	var err error
	for try := 1; try <= 5; try++ {
		if err = l.post(ctx, nodeID, "/v1/launch", req, &resp); err == nil {
			return resp, nil
		}
		log.Printf("launch %s stage %d on %s failed (try %d): %v", req.JobID, req.Stage, nodeID, try, err)
	}
	return resp, err
}

// Kill signals a stage process through its agent.
func (l *Launcher) Kill(nodeID string, req agentapi.KillRequest) error {
	return l.post(context.Background(), nodeID, "/v1/kill", req, nil)
}
