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
	"sync"
	"time"

	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
	"tidewater/meta/internal/witness"
)

const (
	pollInterval    = 25 * time.Millisecond
	failoverTimeout = 5 * time.Second
	leaseTTL        = 4 * time.Second
	renewInterval   = time.Second
	pollBatch       = 500
)

// Manager runs the role state machine of one metadata member.
type Manager struct {
	core         *cluster.Core
	witness      *witness.Client
	http         *http.Client
	leaseMu      sync.Mutex
	outOfSync    string
	primarySince time.Time
}

// New wires the manager to the inventory's witness.
func New(core *cluster.Core) (*Manager, error) {
	ws := core.Inv.ByRole("witness")
	if len(ws) != 1 {
		return nil, fmt.Errorf("inventory needs exactly one witness, found %d", len(ws))
	}
	m := &Manager{
		core:    core,
		witness: &witness.Client{URL: ws[0].URL, HTTP: &http.Client{Timeout: 2 * time.Second}},
		http:    &http.Client{Timeout: 3 * time.Second},
	}
	core.AwaitReplication = m.awaitReplication
	return m, nil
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
		started := time.Now()
		lease, err := m.witness.Current()
		if err != nil {
			log.Printf("witness unavailable: %v", err)
			time.Sleep(time.Second)
			continue
		}
		remaining := time.Until(time.UnixMilli(lease.Expires))
		now := time.Now().UnixMilli()
		switch {
		case lease.Holder == m.core.Self.ID && remaining > 0:
			// Wait out the old process's lease before acquiring a new epoch.
			time.Sleep(time.Until(started.Add(remaining)) + 25*time.Millisecond)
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
	started := time.Now()
	ok, lease, err := m.witness.Acquire(m.core.Self.ID, epoch, leaseTTL)
	if err != nil {
		log.Printf("lease request failed: %v", err)
		return false
	}
	if !ok {
		m.core.SetRole("standby", lease.Epoch, lease.Holder)
		return false
	}
	m.leaseMu.Lock()
	m.primarySince = started
	m.outOfSync = lease.OutOfSync
	m.leaseMu.Unlock()
	if err := m.core.Promote(epoch, started.Add(leaseTTL-25*time.Millisecond)); err != nil {
		log.Printf("recording epoch %d: %v", epoch, err)
		return false
	}
	log.Printf("%s is primary at epoch %d", m.core.Self.ID, epoch)
	return true
}

func (m *Manager) renewLoop() {
	for m.core.IsPrimary() {
		_, epoch, _ := m.core.Role()
		m.leaseMu.Lock()
		started := time.Now()
		ok, lease, err := m.witness.Acquire(m.core.Self.ID, epoch, leaseTTL)
		switch {
		case err != nil:
			log.Printf("lease renewal failed: %v", err)
		case !ok:
			m.core.SetRole("standby", lease.Epoch, lease.Holder)
		default:
			m.core.SetLease(epoch, started.Add(leaseTTL-25*time.Millisecond))
		}
		m.leaseMu.Unlock()
		m.core.WithStableWAL(func(lsn uint64) {
			m.leaseMu.Lock()
			defer m.leaseMu.Unlock()
			if m.outOfSync == "" {
				return
			}
			for _, member := range m.core.Members() {
				if member.ID == m.outOfSync && cluster.SupportsEC(member.Features) && member.AppliedLSN >= lsn {
					if err := m.setOutOfSync(epoch, ""); err != nil {
						log.Printf("record standby in sync: %v", err)
					}
					break
				}
			}
		})
		time.Sleep(renewInterval)
	}
}

func (m *Manager) awaitReplication(lsn uint64) error {
	for m.core.IsPrimary() {
		_, epoch, _ := m.core.Role()
		m.leaseMu.Lock()
		var standby string
		var seen time.Time
		var ack uint64
		var compatible bool
		for _, node := range m.core.Inv.ByRole("meta") {
			if node.ID != m.core.Self.ID {
				standby = node.ID
				break
			}
		}
		for _, member := range m.core.Members() {
			if member.ID == standby {
				seen, ack = member.LastSeen, member.AppliedLSN
				compatible = cluster.SupportsEC(member.Features)
				break
			}
		}
		switch {
		case ack >= lsn && m.outOfSync == "":
			m.leaseMu.Unlock()
			return nil
		case ack >= lsn && compatible:
			err := m.setOutOfSync(epoch, "")
			m.leaseMu.Unlock()
			if err == nil {
				return nil
			}
		case m.outOfSync == standby && standby != "":
			m.leaseMu.Unlock()
			return nil
		case standby != "" && (!compatible || time.Since(seen) > 2*time.Second) && time.Since(m.primarySince) > 2*time.Second:
			err := m.setOutOfSync(epoch, standby)
			m.leaseMu.Unlock()
			if err == nil {
				return nil
			}
		default:
			m.leaseMu.Unlock()
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cluster.ErrNotPrimary
}

func (m *Manager) setOutOfSync(epoch uint64, peer string) error {
	started := time.Now()
	ok, _, err := m.witness.SetOutOfSync(m.core.Self.ID, epoch, leaseTTL, peer)
	if err != nil {
		return err
	}
	if !ok || !m.core.SetLease(epoch, started.Add(leaseTTL-25*time.Millisecond)) {
		return cluster.ErrNotPrimary
	}
	m.outOfSync = peer
	return nil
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
	req.Header.Set("x-tide-wal-digest", m.core.Log.PrefixDigest(from))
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
	if resp.StatusCode == http.StatusConflict && from > 0 {
		// At most a short suffix diverges in normal operation because each write
		// waits on its predecessor. Probe a lower prefix before dropping state.
		prefix, err := m.commonPrefix(node.URL, from)
		if err != nil {
			return err
		}
		return m.core.ReconcileStandby(prefix)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("wal poll of %s: status %d", node.ID, resp.StatusCode)
	}
	var rep walReply
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		return err
	}
	for _, rec := range rep.Records {
		if rec.Type < state.RecUploadBegin || rec.Type > state.RecAccessBatch {
			return fmt.Errorf("incompatible WAL record type %d", rec.Type)
		}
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

func (m *Manager) commonPrefix(url string, high uint64) (uint64, error) {
	low := uint64(0)
	for low+1 < high {
		mid := low + (high-low)/2
		req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/internal/v1/wal?from=%d&max=1", url, mid), nil)
		if err != nil {
			return 0, err
		}
		req.Header.Set("x-tide-features", strings.Join(cluster.Features, ","))
		req.Header.Set("x-tide-wal-digest", m.core.Log.PrefixDigest(mid))
		response, err := m.http.Do(req)
		if err != nil {
			return 0, err
		}
		response.Body.Close()
		switch response.StatusCode {
		case http.StatusOK:
			low = mid
		case http.StatusConflict:
			high = mid
		default:
			return 0, fmt.Errorf("WAL prefix probe: HTTP %d", response.StatusCode)
		}
	}
	return low, nil
}

// ServeWAL answers standby polls (GET /internal/v1/wal).
func (m *Manager) ServeWAL(w http.ResponseWriter, r *http.Request) {
	if !m.core.IsPrimary() {
		m.core.WriteNotPrimary(w)
		return
	}
	from, err := strconv.ParseUint(r.URL.Query().Get("from"), 10, 64)
	if err != nil {
		cluster.WriteError(w, &cluster.APIError{Status: http.StatusBadRequest, Code: "INVALID_ARGUMENT", Message: "from must be a decimal LSN", Definite: true})
		return
	}
	digest := r.Header.Get("x-tide-wal-digest")
	if digest != "" && digest != m.core.Log.PrefixDigest(from) {
		cluster.WriteError(w, &cluster.APIError{Status: http.StatusConflict, Code: "WAL_DIVERGED", Message: "replication prefix differs", Definite: true})
		return
	}

	if member := r.Header.Get("x-tide-node"); member != "" {
		applied, _ := strconv.ParseUint(r.Header.Get("x-tide-applied-lsn"), 10, 64)
		var features []string
		for _, f := range strings.Split(r.Header.Get("x-tide-features"), ",") {
			if f = strings.TrimSpace(f); f != "" {
				features = append(features, f)
			}
		}
		if applied != from || (applied > 0 && digest == "" && cluster.SupportsEC(features)) {
			applied = 0
		}
		if node, known := m.core.Inv.Node(member); known && node.Role == "meta" && member != m.core.Self.ID {
			m.core.NoteMember(member, r.Header.Get("x-tide-software-version"), features, applied)
		}
	}
	limit, err := strconv.Atoi(r.URL.Query().Get("max"))
	if err != nil || limit <= 0 || limit > pollBatch {
		limit = pollBatch
	}
	_, epoch, _ := m.core.Role()
	records := m.core.Log.From(from, limit)
	if !cluster.SupportsEC(strings.Split(r.Header.Get("x-tide-features"), ",")) {
		for i, rec := range records {
			if rec.Type == state.RecLayoutSet || rec.Type == state.RecMigration || rec.Type == state.RecAccessBatch {
				records = records[:i]
				break
			}
		}
	}
	cluster.WriteJSON(w, http.StatusOK, walReply{Primary: m.core.Self.ID, MetaEpoch: epoch, CommitLSN: m.core.Log.LastLSN(), Records: records})
}
