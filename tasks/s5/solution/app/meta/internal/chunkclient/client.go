// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package chunkclient sends maintenance commands from metadata to chunk servers.
package chunkclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	"tidewater/meta/internal/config"
)

// Kinds of a container (container-format.md section 2).
const (
	KindReplica  = 1
	KindFragment = 2
)

// deleteTimeout covers a request that the network delays for several seconds.
const deleteTimeout = 30 * time.Second

// refusal is an error reply of a chunk server.
type refusal struct {
	code string
	text string
}

func (e *refusal) Error() string { return e.text }

// Client issues commands to chunk servers by inventory id.
type Client struct {
	inv              *config.Inventory
	http             *http.Client
	MutationDeadline func(epoch uint64) time.Time
}

// New creates a client; encode and repair calls can take a while for large stripes.
func New(inv *config.Inventory) *Client {
	return &Client{inv: inv, http: &http.Client{Timeout: 120 * time.Second, Transport: &http.Transport{ResponseHeaderTimeout: 120 * time.Second, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext}}}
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
	ReplicaCycle uint32 `json:"replica_cycle"`
	ObjectID     string `json:"object_id"`
	ObjectSize   string `json:"object_size"`
	Index        uint32 `json:"index"`
	Length       uint64 `json:"length"`
	CRC32C       string `json:"crc32c"`
	Target       Source `json:"target"`
	Class        string `json:"class,omitempty"`
}

// PeerURL returns the endpoint for background transfers.
func (c *Client) PeerURL(node string) (string, error) {
	n, ok := c.inv.Node(node)
	if !ok || n.PeerURL == "" {
		return "", fmt.Errorf("no peer URL for %s", node)
	}
	return n.PeerURL, nil
}

// URL returns a node's service URL.
func (c *Client) URL(node string) (string, error) {
	n, ok := c.inv.Node(node)
	if !ok {
		return "", fmt.Errorf("unknown node %s", node)
	}
	return n.URL, nil
}

func (c *Client) do(ctx context.Context, method, url string, body any, epoch uint64) error {
	return c.doWithCycle(ctx, method, url, body, epoch, nil)
}

func (c *Client) doWithCycle(ctx context.Context, method, url string, body any, epoch uint64, replicaCycle *uint32) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-tide-meta-epoch", strconv.FormatUint(epoch, 10))
	if replicaCycle != nil {
		req.Header.Set("x-tide-replica-cycle", strconv.FormatUint(uint64(*replicaCycle), 10))
	}
	if c.MutationDeadline != nil {
		deadline := c.MutationDeadline(epoch)
		if !time.Now().Before(deadline) {
			return fmt.Errorf("metadata lease is no longer active for epoch %d", epoch)
		}
		req.Header.Set("x-tide-lease-deadline-ms", strconv.FormatInt(deadline.UnixMilli(), 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	// 404 on delete means the file is already gone, which is what we wanted.
	if method == http.MethodDelete && resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode >= 300 {
		var reply struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(msg, &reply)
		return &refusal{reply.Code, fmt.Sprintf("%s %s: %d %s", method, url, resp.StatusCode, bytes.TrimSpace(msg))}
	}
	return nil
}

// DeleteReplica removes the replica of one cycle. It also succeeds when the node holds a
// replica of another cycle there: the one to delete is gone, and the other one must stay.
func (c *Client) DeleteReplica(node string, objectID uint64, index uint32, epoch uint64, cycle uint32) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), deleteTimeout)
	defer cancel()
	err = c.doWithCycle(ctx, http.MethodDelete, fmt.Sprintf("%s/v1/chunks/%d/%d", base, objectID, index), nil, epoch, &cycle)
	var refused *refusal
	if errors.As(err, &refused) && refused.code == "STALE_REPLICA" {
		return nil
	}
	return err
}

// DeleteFragment removes the fragment stored at a stripe position.
func (c *Client) DeleteFragment(node string, objectID uint64, stripe uint32, frag int, generation uint32, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), deleteTimeout)
	defer cancel()
	return c.do(ctx, http.MethodDelete, fmt.Sprintf("%s/v1/fragments/%d/%d/%d?generation=%d", base, objectID, stripe, frag, generation), nil, epoch)
}

// Encode sends a stripe plan to its coordinator and waits for the fragments to be written.
func (c *Client) Encode(ctx context.Context, node string, req EncodeRequest, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, base+"/internal/v1/encode", req, epoch)
}

// Repair asks a replica holder to copy a chunk to another node.
func (c *Client) Repair(node string, req RepairRequest, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	return c.do(context.Background(), http.MethodPost, base+"/internal/v1/repair", req, epoch)
}

// StoredContainer is an observed payload and, if verified, its TDWC identity.
type StoredContainer struct {
	Bytes        uint64 `json:"bytes"`
	CRC32C       string `json:"crc32c"`
	Kind         uint8  `json:"kind"` // 0 for a file that failed verification
	ObjectID     uint64 `json:"object_id"`
	ChunkIndex   uint32 `json:"chunk_index"`
	ReplicaCycle uint32 `json:"replica_cycle"`
	StripeIndex  uint32 `json:"stripe_index"`
	Generation   uint32 `json:"generation"`
	FragIndex    uint32 `json:"frag_index"`
}

type StorageInventory struct {
	Quarantine uint64            `json:"quarantine_bytes"`
	Containers []StoredContainer `json:"containers"`
}

func (c *Client) StorageInventory(ctx context.Context, node string) (StorageInventory, error) {
	var inventory StorageInventory
	base, err := c.URL(node)
	if err != nil {
		return inventory, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/internal/v1/storage_inventory", nil)
	if err != nil {
		return inventory, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return inventory, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return inventory, fmt.Errorf("storage inventory from %s: HTTP %d", node, resp.StatusCode)
	}
	err = json.NewDecoder(resp.Body).Decode(&inventory)
	if err == nil && inventory.Containers == nil {
		err = fmt.Errorf("storage inventory from %s has no container list", node)
	}
	return inventory, err
}

type FragmentSource struct {
	Position int    `json:"frag_index"`
	URL      string `json:"url"`
}

type RestoreRequest struct {
	ReplicaCycle uint32           `json:"replica_cycle"`
	ObjectID     string           `json:"object_id"`
	ObjectSize   string           `json:"object_size"`
	Stripe       uint32           `json:"stripe"`
	Generation   uint32           `json:"generation"`
	Sources      []FragmentSource `json:"sources"`
	Chunks       []RestoreChunk   `json:"chunks"`
	Class        string           `json:"class,omitempty"`
	Target       *FragmentSource  `json:"fragment_target,omitempty"`
}

type RestoreChunk struct {
	Position int      `json:"frag_index"`
	Length   uint64   `json:"length"`
	CRC32C   string   `json:"crc32c"`
	Targets  []string `json:"targets"`
}

func (c *Client) Restore(node string, req RestoreRequest, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	return c.do(context.Background(), http.MethodPost, base+"/internal/v1/restore", req, epoch)
}

// Discard removes a damaged container that no layout names.
func (c *Client) Discard(node string, damage Corruption, epoch uint64) error {
	base, err := c.URL(node)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), deleteTimeout)
	defer cancel()
	return c.do(ctx, http.MethodPost, base+"/internal/v1/discard", damage, epoch)
}

// Corruption is a container that failed verification, identified by its location.
type Corruption struct {
	ObjectID   uint64 `json:"object_id,string"`
	Kind       string `json:"kind"`
	ChunkIndex uint32 `json:"chunk_index"`
	Stripe     uint32 `json:"stripe"`
	Position   int    `json:"frag_index"`
	Generation uint32 `json:"generation"`
}

func (c *Client) Corruptions(ctx context.Context, node string) ([]Corruption, error) {
	base, err := c.URL(node)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/internal/v1/corruptions", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("corruption inventory from %s: HTTP %d", node, resp.StatusCode)
	}
	var reports []Corruption
	err = json.NewDecoder(resp.Body).Decode(&reports)
	return reports, err
}
