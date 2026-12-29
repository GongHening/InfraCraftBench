// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package replication ships the primary's WAL to the standby and handles promotion
// through the witness lease.
package replication

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
	"tidewater/meta/internal/witness"
)

const (
	pollInterval    = 200 * time.Millisecond
	failoverTimeout = 5 * time.Second
	leaseTTL        = 4 * time.Second
	renewInterval   = time.Second
	pollBatch       = 500
)

// Manager runs the role state machine of one metadata member.
type Manager struct {
	core    *cluster.Core
	witness *witness.Client
	http    *http.Client
}

// New wires the manager to the inventory's witness.
func New(core *cluster.Core) (*Manager, error) {
	ws := core.Inv.ByRole("witness")
	if len(ws) != 1 {
		return nil, fmt.Errorf("inventory needs exactly one witness, found %d", len(ws))
	}
	return &Manager{
		core:    core,
		witness: &witness.Client{URL: ws[0].URL, HTTP: &http.Client{Timeout: 2 * time.Second}},
		http:    &http.Client{Timeout: 3 * time.Second},
	}, nil
}

// Start launches the role loop in the background.
func (m *Manager) Start() {
	go m.run()
}

func (m *Manager) run() {
	m.decideInitialRole()
	for {
		if m.core.IsPrimary() {
			m.renewLoop()
		} else {
			m.standbyLoop()
		}
	}
}

// decideInitialRole: the first meta member in inventory order is the preferred primary.
func (m *Manager) decideInitialRole() {
	preferred := m.core.Inv.ByRole("meta")[0].ID
	for attempt := 0; ; attempt++ {
		lease, err := m.witness.Current()
		if err != nil {
			log.Printf("witness unavailable: %v", err)
			time.Sleep(time.Second)
			continue
		}
		now := time.Now().UnixMilli()
		switch {
		case lease.Holder == m.core.Self.ID && lease.Expires > now:
			// Restarted within our own lease: carry on as primary.
			m.core.SetRole("primary", lease.Epoch, m.core.Self.ID)
			return
		case lease.Holder != "" && lease.Expires > now:
			m.core.SetRole("standby", lease.Epoch, lease.Holder)
			return
		case m.core.Self.ID == preferred || attempt >= 10:
			if m.tryPromote(lease.Epoch + 1) {
				return
			}
		}
		time.Sleep(time.Second)
	}
}

func (m *Manager) tryPromote(epoch uint64) bool {
	ok, lease, err := m.witness.Acquire(m.core.Self.ID, epoch, leaseTTL)
	if err != nil {
		log.Printf("lease request failed: %v", err)
		return false
	}
	if !ok {
		m.core.SetRole("standby", lease.Epoch, lease.Holder)
		return false
	}
	m.core.SetRole("primary", epoch, m.core.Self.ID)
	if _, err := m.core.Mutate(state.RecEpoch, func() (any, error) {
		return state.Epoch{Epoch: epoch, Holder: m.core.Self.ID}, nil
	}); err != nil {
		log.Printf("recording epoch %d: %v", epoch, err)
	}
	log.Printf("%s is primary at epoch %d", m.core.Self.ID, epoch)
	return true
}

func (m *Manager) renewLoop() {
	for m.core.IsPrimary() {
		_, epoch, _ := m.core.Role()
		ok, lease, err := m.witness.Acquire(m.core.Self.ID, epoch, leaseTTL)
		if err != nil || !ok {
			// The witness rack is sometimes briefly unreachable during maintenance.
			// Keep serving and retry on the next tick instead of flapping the primary.
			log.Printf("lease renewal failed (holder=%s epoch=%d): %v", lease.Holder, lease.Epoch, err)
		}
		time.Sleep(renewInterval)
	}
}

func (m *Manager) standbyLoop() {
	lastOK := time.Now()
	for !m.core.IsPrimary() {
		_, epoch, primary := m.core.Role()
		if err := m.pollOnce(primary); err != nil {
			if time.Since(lastOK) > failoverTimeout && m.tryPromote(epoch+1) {
				return
			}
		} else {
			lastOK = time.Now()
		}
		time.Sleep(pollInterval)
	}
}

type walReply struct {
	Primary   string       `json:"primary"`
	MetaEpoch uint64       `json:"meta_epoch,string"`
	CommitLSN uint64       `json:"commit_lsn,string"`
	Records   []wal.Record `json:"records"`
}

func (m *Manager) pollOnce(primary string) error {
	node, ok := m.core.Inv.Node(primary)
	if !ok || node.ID == m.core.Self.ID {
		ok = false
		for _, n := range m.core.Inv.ByRole("meta") {
			if n.ID != m.core.Self.ID {
				node, ok = n, true
				break
			}
		}
		if !ok {
			return fmt.Errorf("no metadata peer configured")
		}
	}
	from := m.core.Log.LastLSN()
	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/internal/v1/wal?from=%d&max=%d", node.URL, from, pollBatch), nil)
	if err != nil {
		return err
	}
	req.Header.Set("x-tide-node", m.core.Self.ID)
	req.Header.Set("x-tide-software-version", cluster.SoftwareVersion)
	req.Header.Set("x-tide-features", strings.Join(cluster.Features, ","))
	req.Header.Set("x-tide-applied-lsn", strconv.FormatUint(from, 10))
	resp, err := m.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusServiceUnavailable {
		if hint := m.core.MemberByURL(resp.Header.Get("x-tide-primary")); hint != "" && hint != primary {
			_, epoch, _ := m.core.Role()
			m.core.SetRole("standby", epoch, hint)
		}
		return fmt.Errorf("%s is not primary", node.ID)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("wal poll of %s: status %d", node.ID, resp.StatusCode)
	}
	var rep walReply
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		return err
	}
	for _, rec := range rep.Records {
		if err := m.core.Log.AppendReplicated(rec); err != nil {
			return err
		}
		if err := m.core.State.Apply(rec); err != nil {
			return err
		}
	}
	m.core.SetRole("standby", rep.MetaEpoch, rep.Primary)
	return nil
}

// ServeWAL answers standby polls (GET /internal/v1/wal).
func (m *Manager) ServeWAL(w http.ResponseWriter, r *http.Request) {
	if member := r.Header.Get("x-tide-node"); member != "" {
		applied, _ := strconv.ParseUint(r.Header.Get("x-tide-applied-lsn"), 10, 64)
		var features []string
		for _, f := range strings.Split(r.Header.Get("x-tide-features"), ",") {
			if f = strings.TrimSpace(f); f != "" {
				features = append(features, f)
			}
		}
		m.core.NoteMember(member, r.Header.Get("x-tide-software-version"), features, applied)
	}
	if !m.core.IsPrimary() {
		m.core.WriteNotPrimary(w)
		return
	}
	from, err := strconv.ParseUint(r.URL.Query().Get("from"), 10, 64)
	if err != nil {
		cluster.WriteError(w, &cluster.APIError{Status: http.StatusBadRequest, Code: "INVALID_ARGUMENT", Message: "from must be a decimal LSN", Definite: true})
		return
	}
	limit, err := strconv.Atoi(r.URL.Query().Get("max"))
	if err != nil || limit <= 0 || limit > pollBatch {
		limit = pollBatch
	}
	_, epoch, _ := m.core.Role()
	cluster.WriteJSON(w, http.StatusOK, walReply{Primary: m.core.Self.ID, MetaEpoch: epoch, CommitLSN: m.core.Log.LastLSN(), Records: m.core.Log.From(from, limit)})
}
