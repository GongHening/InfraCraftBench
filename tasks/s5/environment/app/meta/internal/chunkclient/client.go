// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package chunkclient sends maintenance commands from metadata to chunk servers.
package chunkclient

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"tidewater/meta/internal/config"
)

// Client issues commands to chunk servers by inventory id.
type Client struct {
	inv  *config.Inventory
	http *http.Client
}

// New creates a client; encode and repair calls can take a while for large stripes.
func New(inv *config.Inventory) *Client {
	return &Client{inv: inv, http: &http.Client{Timeout: 120 * time.Second}}
}

// Source names a node that holds a copy of some data.
type Source struct {
	Node string `json:"node"`
	URL  string `json:"url"`
}

// EncodeChunk is one data chunk of a stripe and where to read it.
type EncodeChunk struct {
	Index   uint32   `json:"index"`
	Length  uint64   `json:"length"`
	CRC32C  string   `json:"crc32c"`
	Sources []Source `json:"sources"`
}

// EncodeTarget is where fragment position FragIndex must be written.
type EncodeTarget struct {
	FragIndex int    `json:"frag_index"`
	Node      string `json:"node"`
	URL       string `json:"url"`
}

// EncodeRequest asks a coordinator to build and distribute one stripe.
type EncodeRequest struct {
	ObjectID   string         `json:"object_id"`
	ObjectSize string         `json:"object_size"`
	Stripe     uint32         `json:"stripe"`
	Generation uint32         `json:"generation"`
	Chunks     []EncodeChunk  `json:"chunks"`
	Targets    []EncodeTarget `json:"targets"`
}

// RepairRequest asks a node holding a replica to copy it to Target.
type RepairRequest struct {
	ObjectID   string `json:"object_id"`
	ObjectSize string `json:"object_size"`
	Index      uint32 `json:"index"`
	Length     uint64 `json:"length"`
	CRC32C     string `json:"crc32c"`
	Target     Source `json:"target"`
}

// URL returns a node's service URL.
func (c *Client) URL(node string) (string, error) {
	n, ok := c.inv.Node(node)
	if !ok {
		return "", fmt.Errorf("unknown node %s", node)
	}
	return n.URL, nil
}

func (c *Client) do(method, url string, body any, epoch uint64) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-tide-meta-epoch", strconv.FormatUint(epoch, 10))
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	// 404 on delete means the file is already gone, which is what we wanted.
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("%s %s: %d %s", method, url, resp.StatusCode, bytes.TrimSpace(msg))
	}
	return nil
}

// DeleteReplica removes one replica file.
func (c *Client) DeleteReplica(node string, objectID uint64, index uint32, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	return c.do(http.MethodDelete, fmt.Sprintf("%s/v1/chunks/%d/%d", base, objectID, index), nil, epoch)
}

// DeleteFragment removes the fragment stored at a stripe position.
func (c *Client) DeleteFragment(node string, objectID uint64, stripe uint32, frag int, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	return c.do(http.MethodDelete, fmt.Sprintf("%s/v1/fragments/%d/%d/%d", base, objectID, stripe, frag), nil, epoch)
}

// Encode sends a stripe plan to its coordinator and waits for the fragments to be written.
func (c *Client) Encode(node string, req EncodeRequest, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	return c.do(http.MethodPost, base+"/internal/v1/encode", req, epoch)
}

// Repair asks a replica holder to copy a chunk to another node.
func (c *Client) Repair(node string, req RepairRequest, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	return c.do(http.MethodPost, base+"/internal/v1/repair", req, epoch)
}
