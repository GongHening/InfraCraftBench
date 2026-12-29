// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package kv is the client for latkv shard groups (LKV/1).
package kv

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	opGet  byte = 0x01
	opTxn  byte = 0x02
	opScan byte = 0x03

	stOK              byte = 0
	stNotFound        byte = 1
	stConditionFailed byte = 2
	stNotLeader       byte = 3
	stBadRequest      byte = 4
	stUnavailable     byte = 5
	stInternal        byte = 6
)

// ExpectAbsent requires that a key does not exist.
const ExpectAbsent uint64 = 0

// ExpectPresent requires that a key exists with any version.
const ExpectPresent uint64 = math.MaxUint64

// ErrNotFound is returned by Get for a missing key.
var ErrNotFound = errors.New("kv: not found")

// ErrUnavailable means the shard did not answer within the retry budget.
var ErrUnavailable = errors.New("kv: shard unavailable")

// ConditionFailed reports which condition of a transaction did not hold.
type ConditionFailed struct{ Index uint32 }

func (c *ConditionFailed) Error() string { return fmt.Sprintf("kv: condition %d failed", c.Index) }

// IsConditionFailed reports whether err is a failed transaction condition.
func IsConditionFailed(err error) bool {
	var cf *ConditionFailed
	return errors.As(err, &cf)
}

// Cond is a version condition evaluated when the transaction is applied.
type Cond struct {
	Key    string
	Expect uint64
}

// Mutation is a put or a delete.
type Mutation struct {
	Key    string
	Value  []byte
	Delete bool
}

// Item is one stored key.
type Item struct {
	Key     string
	Version uint64
	Value   []byte
}

type conn struct {
	c net.Conn
	r *bufio.Reader
}

type group struct {
	shard  int
	addrs  []string
	mu     sync.Mutex
	leader int
	idle   [][]*conn
}

// Cluster routes requests to shard leaders.
type Cluster struct {
	groups []*group
	nextID atomic.Uint64
	// AttemptTimeout bounds one request/response exchange.
	AttemptTimeout time.Duration
	// RetryBudget bounds leader discovery and retries for one call.
	RetryBudget time.Duration
	Calls       atomic.Uint64
	Retries     atomic.Uint64
}

// NewCluster creates a client for shards whose replica addresses are given.
func NewCluster(shards [][]string) *Cluster {
	c := &Cluster{AttemptTimeout: 5 * time.Second, RetryBudget: 4 * time.Second}
	for i, addrs := range shards {
		g := &group{shard: i, addrs: addrs, idle: make([][]*conn, len(addrs))}
		c.groups = append(c.groups, g)
	}
	return c
}

// Shards returns the number of shards.
func (c *Cluster) Shards() int { return len(c.groups) }

func (g *group) current() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.leader
}

func (g *group) setLeader(r int) {
	g.mu.Lock()
	if r >= 0 && r < len(g.addrs) {
		g.leader = r
	}
	g.mu.Unlock()
}

func (g *group) rotate(from int) {
	g.mu.Lock()
	if g.leader == from {
		g.leader = (from + 1) % len(g.addrs)
	}
	g.mu.Unlock()
}

func (g *group) take(r int, timeout time.Duration) (*conn, error) {
	g.mu.Lock()
	if n := len(g.idle[r]); n > 0 {
		cn := g.idle[r][n-1]
		g.idle[r] = g.idle[r][:n-1]
		g.mu.Unlock()
		return cn, nil
	}
	g.mu.Unlock()
	nc, err := net.DialTimeout("tcp", g.addrs[r], timeout)
	if err != nil {
		return nil, err
	}
	return &conn{c: nc, r: bufio.NewReaderSize(nc, 64<<10)}, nil
}

func (g *group) put(r int, cn *conn) {
	g.mu.Lock()
	if len(g.idle[r]) < 8 {
		g.idle[r] = append(g.idle[r], cn)
		cn = nil
	}
	g.mu.Unlock()
	if cn != nil {
		cn.c.Close()
	}
}

func (c *Cluster) exchange(g *group, r int, op byte, body []byte) (byte, []byte, error) {
	cn, err := g.take(r, c.AttemptTimeout)
	if err != nil {
		return 0, nil, err
	}
	id := c.nextID.Add(1)
	frame := make([]byte, 4, 13+len(body))
	binary.BigEndian.PutUint32(frame, uint32(9+len(body)))
	frame = append(frame, op)
	frame = binary.BigEndian.AppendUint64(frame, id)
	frame = append(frame, body...)
	cn.c.SetDeadline(time.Now().Add(c.AttemptTimeout))
	if _, err := cn.c.Write(frame); err != nil {
		cn.c.Close()
		return 0, nil, err
	}
	var hdr [4]byte
	if _, err := io.ReadFull(cn.r, hdr[:]); err != nil {
		cn.c.Close()
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n < 10 || n > 16<<20 {
		cn.c.Close()
		return 0, nil, fmt.Errorf("kv: bad reply length %d", n)
	}
	reply := make([]byte, n)
	if _, err := io.ReadFull(cn.r, reply); err != nil {
		cn.c.Close()
		return 0, nil, err
	}
	if reply[0] != op|0x80 || binary.BigEndian.Uint64(reply[1:9]) != id {
		cn.c.Close()
		return 0, nil, errors.New("kv: mismatched reply")
	}
	g.put(r, cn)
	return reply[9], reply[10:], nil
}

func backoff(attempt int) time.Duration {
	d := time.Duration(20*(attempt+1)) * time.Millisecond
	if d > 200*time.Millisecond {
		d = 200 * time.Millisecond
	}
	return d
}

// do sends one request to the shard leader, following redirects and retrying
// transient failures until RetryBudget is spent.
func (c *Cluster) do(shard int, op byte, body []byte) (byte, []byte, error) {
	if shard < 0 || shard >= len(c.groups) {
		return 0, nil, fmt.Errorf("kv: no shard %d", shard)
	}
	c.Calls.Add(1)
	g := c.groups[shard]
	deadline := time.Now().Add(c.RetryBudget)
	var last error = ErrUnavailable
	for attempt := 0; attempt == 0 || time.Now().Before(deadline); attempt++ {
		if attempt > 0 {
			c.Retries.Add(1)
			time.Sleep(backoff(attempt))
		}
		r := g.current()
		status, payload, err := c.exchange(g, r, op, body)
		if err != nil {
			last = err
			g.rotate(r)
			continue
		}
		switch status {
		case stNotLeader:
			if len(payload) >= 4 {
				hint := binary.BigEndian.Uint32(payload)
				if int(hint) < len(g.addrs) {
					g.setLeader(int(hint))
					continue
				}
			}
			g.rotate(r)
		case stUnavailable:
			last = ErrUnavailable
		default:
			return status, payload, nil
		}
	}
	return 0, nil, fmt.Errorf("shard %d: %w (%v)", shard, ErrUnavailable, last)
}

func appendBytes(b []byte, v []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

func statusError(status byte) error {
	switch status {
	case stBadRequest:
		return errors.New("kv: bad request")
	case stInternal:
		return errors.New("kv: internal error")
	default:
		return fmt.Errorf("kv: unexpected status %d", status)
	}
}

// Get reads one key from the shard leader.
func (c *Cluster) Get(shard int, key string) (Item, error) {
	status, payload, err := c.do(shard, opGet, appendBytes(nil, []byte(key)))
	if err != nil {
		return Item{}, err
	}
	switch status {
	case stOK:
		if len(payload) < 12 {
			return Item{}, errors.New("kv: short get reply")
		}
		version := binary.BigEndian.Uint64(payload)
		n := binary.BigEndian.Uint32(payload[8:])
		if int(n) != len(payload)-12 {
			return Item{}, errors.New("kv: bad get reply")
		}
		return Item{Key: key, Version: version, Value: payload[12:]}, nil
	case stNotFound:
		return Item{}, ErrNotFound
	default:
		return Item{}, statusError(status)
	}
}

// Txn applies conditions and mutations atomically on one shard and returns the commit index.
func (c *Cluster) Txn(shard int, conds []Cond, muts []Mutation) (uint64, error) {
	var b []byte
	b = binary.BigEndian.AppendUint32(b, uint32(len(conds)))
	for _, cd := range conds {
		b = appendBytes(b, []byte(cd.Key))
		b = binary.BigEndian.AppendUint64(b, cd.Expect)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(muts)))
	for _, m := range muts {
		if m.Delete {
			b = append(b, 2)
			b = appendBytes(b, []byte(m.Key))
		} else {
			b = append(b, 1)
			b = appendBytes(b, []byte(m.Key))
			b = appendBytes(b, m.Value)
		}
	}
	status, payload, err := c.do(shard, opTxn, b)
	if err != nil {
		return 0, err
	}
	switch status {
	case stOK:
		if len(payload) < 8 {
			return 0, errors.New("kv: short txn reply")
		}
		return binary.BigEndian.Uint64(payload), nil
	case stConditionFailed:
		var idx uint32
		if len(payload) >= 4 {
			idx = binary.BigEndian.Uint32(payload)
		}
		return 0, &ConditionFailed{Index: idx}
	default:
		return 0, statusError(status)
	}
}

// Scan lists keys with prefix after the given key.
func (c *Cluster) Scan(shard int, prefix, after string, limit int) ([]Item, bool, error) {
	var b []byte
	b = appendBytes(b, []byte(prefix))
	b = appendBytes(b, []byte(after))
	b = binary.BigEndian.AppendUint32(b, uint32(limit))
	status, payload, err := c.do(shard, opScan, b)
	if err != nil {
		return nil, false, err
	}
	if status != stOK {
		return nil, false, statusError(status)
	}
	if len(payload) < 5 {
		return nil, false, errors.New("kv: short scan reply")
	}
	n := int(binary.BigEndian.Uint32(payload))
	p := payload[4:]
	items := make([]Item, 0, n)
	for i := 0; i < n; i++ {
		if len(p) < 4 {
			return nil, false, errors.New("kv: truncated scan key")
		}
		kl := int(binary.BigEndian.Uint32(p))
		if len(p) < 4+kl+8+4 {
			return nil, false, errors.New("kv: truncated scan row")
		}
		key := string(p[4 : 4+kl])
		version := binary.BigEndian.Uint64(p[4+kl:])
		vl := int(binary.BigEndian.Uint32(p[12+kl:]))
		if len(p) < 16+kl+vl {
			return nil, false, errors.New("kv: truncated scan value")
		}
		value := append([]byte(nil), p[16+kl:16+kl+vl]...)
		items = append(items, Item{Key: key, Version: version, Value: value})
		p = p[16+kl+vl:]
	}
	if len(p) < 1 {
		return nil, false, errors.New("kv: missing scan continuation flag")
	}
	return items, p[0] == 1, nil
}
