// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package replication ships the primary's WAL to the standby and handles promotion
// through the witness lease.
package replication

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"tidewater/meta/internal/cluster"
	"tidewater/meta/internal/config"
	"tidewater/meta/internal/state"
	"tidewater/meta/internal/wal"
	"tidewater/meta/internal/witness"
)

const (
	pollWait     = 500 * time.Millisecond // how long a primary holds a poll until there is news
	pollInterval = 25 * time.Millisecond  // minimum distance of polls that bring no news
	pollBatch    = 500

	leaseTTL      = 4 * time.Second
	leaseMargin   = 25 * time.Millisecond // the holder gives up this much earlier than the witness
	renewInterval = time.Second

	claimAfter    = 1500 * time.Millisecond // silence of the primary before its lease is claimed
	claimInterval = 100 * time.Millisecond
	bootstrapWait = 10 * time.Second // before a member that is not preferred starts a new cluster

	aloneAfter      = 2 * time.Second // meta-replication.md section 4
	stuckAfter      = 5 * time.Second // for a standby that polls but stores nothing
	refreshInterval = 250 * time.Millisecond
)

// Manager runs the role state machine of one metadata member.
type Manager struct {
	core    *cluster.Core
	peer    config.Node // the other metadata member
	witness *witness.Client
	http    *http.Client

	// leaseMu serializes the requests to the witness: the latest reply then describes its
	// record. It may be taken while the write lock of core is held, not the other way round.
	leaseMu sync.Mutex
	serial  uint64
	ecState bool // the witness excludes members without EC support

	mu       sync.Mutex
	answered time.Time // when the peer last served a poll, or the start of this process
	features []string
}

// New wires the manager to the inventory's witness and the other metadata member.
func New(core *cluster.Core) (*Manager, error) {
	witnesses, members := core.Inv.ByRole("witness"), core.Inv.ByRole("meta")
	if len(witnesses) != 1 || len(members) != 2 {
		return nil, fmt.Errorf("inventory needs one witness and two metadata members, found %d and %d", len(witnesses), len(members))
	}
	m := &Manager{
		core:     core,
		peer:     members[0],
		witness:  &witness.Client{URL: witnesses[0].URL, HTTP: &http.Client{Timeout: 2 * time.Second}},
		http:     &http.Client{Timeout: 3 * time.Second},
		answered: time.Now(),
		features: cluster.Features,
	}
	if m.peer.ID == core.Self.ID {
		m.peer = members[1]
	}
	core.AwaitReplication = m.awaitReplication
	core.ReserveEC = func() error { return m.recordEC(true) }
	return m, nil
}

// Start launches the loops in the background. Each acts only in the role it is meant for.
func (m *Manager) Start() {
	go m.pollLoop()
	go m.claimLoop()
	go m.renewLoop()
	go m.refreshLoop()
}

// claimLoop makes this member primary when nobody else holds the lease.
func (m *Manager) claimLoop() {
	m.findRole()
	led := time.Now()
	for {
		time.Sleep(claimInterval)
		if m.core.HoldsLease() {
			led = time.Now()
		} else if time.Since(led) > claimAfter && time.Since(m.lastAnswer()) > claimAfter {
			_, epoch, _ := m.core.Role()
			m.claim(epoch + 1)
		}
	}
}

// findRole decides the role of a starting member. The first metadata member in inventory
// order bootstraps a new cluster; afterwards the lease record tells whether there is a
// primary to follow.
func (m *Manager) findRole() {
	preferred := m.core.Inv.ByRole("meta")[0].ID == m.core.Self.ID
	started, reported := time.Now(), false
	for ; !m.core.Ready(); time.Sleep(claimInterval) {
		lease, err := m.witness.Current()
		if err != nil {
			if !reported {
				log.Printf("waiting for the witness: %v", err)
				reported = true
			}
			continue
		}
		remaining := time.Until(time.UnixMilli(lease.Expires))
		switch {
		case lease.Holder == m.core.Self.ID && remaining > 0:
			// The previous process of this member held it. The standby takes over when it ends.
			time.Sleep(remaining + 5*claimInterval)
		case remaining > 0:
			m.core.Follow(lease.Epoch, lease.Holder)
		case lease.Holder != "" || preferred || time.Since(started) > bootstrapWait:
			m.claim(lease.Epoch + 1)
		}
	}
}

// claim asks for the lease of a new epoch and promotes this member if it gets it. A refusal
// is expected while the old lease runs out.
func (m *Manager) claim(epoch uint64) {
	m.leaseMu.Lock()
	if m.core.HoldsLease() {
		m.leaseMu.Unlock()
		return
	}
	lease, until, err := m.request(epoch, witness.Request{})
	if err == nil {
		m.adopt(lease)
	}
	m.leaseMu.Unlock()
	if err == nil {
		err = m.core.Promote(epoch, until)
	}
	switch {
	case err == nil:
		log.Printf("%s is primary at epoch %d", m.core.Self.ID, epoch)
	case !errors.Is(err, cluster.ErrNotPrimary):
		log.Printf("claiming epoch %d: %v", epoch, err)
		time.Sleep(renewInterval)
	}
}

func (m *Manager) renewLoop() {
	for ; ; time.Sleep(renewInterval) {
		m.leaseMu.Lock()
		if m.core.HoldsLease() {
			_ = m.renew(witness.Request{})
		}
		m.leaseMu.Unlock()
	}
}

// request sends one lease request for this member. A refusal makes it a standby. The lease
// is counted from before the request, so it ends here before it ends at the witness. The
// caller holds leaseMu.
func (m *Manager) request(epoch uint64, req witness.Request) (witness.Lease, time.Time, error) {
	m.serial++
	req.Node, req.Epoch, req.TTLms = m.core.Self.ID, epoch, leaseTTL.Milliseconds()
	req.Features, req.Serial = m.advertised(), m.serial
	until := time.Now().Add(leaseTTL - leaseMargin)
	granted, lease, err := m.witness.Acquire(req)
	if err == nil && !granted {
		holder := lease.Holder
		if holder == m.core.Self.ID || time.Now().UnixMilli() >= lease.Expires {
			holder = ""
		}
		m.core.Follow(lease.Epoch, holder)
		err = cluster.ErrNotPrimary
	}
	return lease, until, err
}

// renew extends the lease and records the changes in req with it. The caller holds leaseMu.
func (m *Manager) renew(req witness.Request) error {
	_, epoch, _ := m.core.Role()
	if !m.core.HoldsLease() {
		return cluster.ErrNotPrimary
	}
	lease, until, err := m.request(epoch, req)
	if err == nil && !m.core.SetLease(epoch, until) {
		err = cluster.ErrNotPrimary
	}
	if err != nil {
		log.Printf("lease renewal failed: %v", err)
		return err
	}
	m.adopt(lease)
	return nil
}

// adopt takes over what the witness recorded with a granted request.
func (m *Manager) adopt(lease witness.Lease) {
	m.ecState = lease.ECState
	if lease.OutOfSync == m.peer.ID {
		m.core.SetStandby(cluster.StandbyOutOfSync)
	} else {
		m.core.SetStandby(cluster.StandbyInSync)
	}
}

// recordStandby changes whether the witness lets the peer take over.
func (m *Manager) recordStandby(inSync bool) error {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	outOfSync := m.peer.ID
	if inSync {
		// Without an answer the peer may already be free to take over. Until a renewal
		// tells, every record has to reach it.
		m.core.SetStandby(cluster.StandbyUnknown)
		outOfSync = ""
	}
	return m.renew(witness.Request{OutOfSync: &outOfSync})
}

// recordEC changes whether the witness excludes members without EC support.
func (m *Manager) recordEC(exists bool) error {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	if m.ecState == exists {
		return nil
	}
	m.ecState = false // a withdrawal counts from the moment it is sent
	return m.renew(witness.Request{ECState: &exists})
}

// awaitReplication returns once the log up to lsn survives the loss of this member: the
// standby has stored it, or the witness keeps the standby from taking over. The caller
// holds the write lock of core.
func (m *Manager) awaitReplication(lsn uint64) error {
	began := time.Now()
	for m.core.HoldsLease() {
		noted, limit := m.core.MemberNoted(), 10*time.Millisecond
		standby := m.core.Member(m.peer.ID)
		compatible := cluster.SupportsEC(standby.Features)
		switch {
		case m.core.Standby() == cluster.StandbyOutOfSync, compatible && standby.AppliedLSN >= lsn:
			return nil
		case !compatible && !standby.LastSeen.IsZero(), time.Since(m.lastContact()) > aloneAfter, time.Since(began) > stuckAfter:
			if m.recordStandby(false) == nil {
				continue
			}
			limit = claimInterval
		}
		await(noted, limit)
	}
	return cluster.ErrNotPrimary
}

func await(event <-chan struct{}, limit time.Duration) {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-event:
	case <-timer.C:
	}
}

// refreshLoop corrects the witness record when no mutation does it: members without EC
// support may take over again once no EC state is left, and so may a standby that caught up.
func (m *Manager) refreshLoop() {
	var tried uint64 // progress of the standby at the last attempt to readmit it
	for {
		time.Sleep(refreshInterval)
		if !m.core.IsPrimary() {
			continue
		}
		if m.core.State.ErasureCoded() != m.excludesOld() {
			m.core.WithStableWAL(func(uint64) { _ = m.recordEC(m.core.State.ErasureCoded()) })
		}
		confirmed, standby := m.core.State.Applied(), m.core.Member(m.peer.ID)
		switch m.core.Standby() {
		case cluster.StandbyInSync:
			// It stored every confirmed record once. If it reports fewer, it lost its volume.
			if !standby.LastSeen.IsZero() && standby.AppliedLSN < confirmed {
				_ = m.recordStandby(false)
			}
		case cluster.StandbyOutOfSync:
			// A standby close behind is up to date as soon as mutations pause. One that did not
			// move since the last pause is stuck and not worth another one.
			near := standby.AppliedLSN+pollBatch >= confirmed && standby.AppliedLSN != tried
			if cluster.SupportsEC(standby.Features) && time.Since(standby.LastSeen) < aloneAfter && (near || standby.AppliedLSN >= confirmed) {
				tried = standby.AppliedLSN
				m.core.WithStableWAL(m.readmit)
			}
		}
	}
}

func (m *Manager) excludesOld() bool {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	return m.ecState
}

// readmit gives the standby a moment to store the whole log and then lets it take over.
func (m *Manager) readmit(last uint64) {
	for limit := time.Now().Add(refreshInterval); time.Now().Before(limit); {
		noted := m.core.MemberNoted()
		if m.core.Member(m.peer.ID).AppliedLSN >= last {
			_ = m.recordStandby(true)
			return
		}
		await(noted, time.Until(limit))
	}
}

func (m *Manager) lastAnswer() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.answered
}

// lastContact is when the peer last served a poll or sent one.
func (m *Manager) lastContact() time.Time {
	seen, answered := m.core.Member(m.peer.ID).LastSeen, m.lastAnswer()
	if seen.After(answered) {
		return seen
	}
	return answered
}

func (m *Manager) advertised() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.features
}

func (m *Manager) pollLoop() {
	for {
		started := time.Now()
		if m.core.HoldsLease() {
			time.Sleep(pollInterval)
			continue
		}
		records, err := m.pull()
		switch {
		case err != nil:
			time.Sleep(claimInterval)
		case records == 0:
			time.Sleep(pollInterval - time.Since(started))
		}
	}
}

type walReply struct {
	Primary   string       `json:"primary"`
	MetaEpoch uint64       `json:"meta_epoch,string"`
	CommitLSN uint64       `json:"commit_lsn,string"`
	Records   []wal.Record `json:"records"`
}

// pull fetches the records after the end of the local log and returns their number. The
// request also tells the primary how far this member got.
func (m *Manager) pull() (int, error) {
	from := m.core.Log.LastLSN()
	resp, err := m.getWAL(from, pollBatch, pollWait)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusConflict {
		return 0, fmt.Errorf("wal poll of %s: status %d", m.peer.ID, resp.StatusCode)
	}
	m.mu.Lock()
	m.answered = time.Now()
	m.mu.Unlock()
	if resp.StatusCode == http.StatusConflict {
		// This member logged records that were never confirmed.
		prefix, err := m.commonPrefix(from)
		if err != nil {
			return 0, err
		}
		log.Printf("dropping WAL records %d to %d, which the primary does not have", prefix+1, from)
		return 0, m.core.ReconcileStandby(prefix)
	}
	var rep walReply
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		return 0, err
	}
	err = m.core.Replicate(rep.MetaEpoch, rep.Primary, rep.Records)
	if errors.Is(err, cluster.ErrUnknownRecord) {
		log.Printf("replication stops until this member is upgraded: %v", err)
		m.mu.Lock()
		m.features = []string{"wal-v2"}
		m.mu.Unlock()
	}
	return len(rep.Records), err
}

func (m *Manager) getWAL(from uint64, limit int, wait time.Duration) (*http.Response, error) {
	url := fmt.Sprintf("%s/internal/v1/wal?from=%d&max=%d&wait_ms=%d", m.peer.URL, from, limit, wait.Milliseconds())
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if wait > 0 { // a probe of commonPrefix says nothing about the progress of this member
		req.Header.Set("x-tide-node", m.core.Self.ID)
	}
	req.Header.Set("x-tide-software-version", cluster.SoftwareVersion)
	req.Header.Set("x-tide-features", strings.Join(m.advertised(), ","))
	req.Header.Set("x-tide-applied-lsn", strconv.FormatUint(m.core.State.Applied(), 10))
	req.Header.Set("x-tide-wal-digest", m.core.Log.PrefixDigest(from))
	return m.http.Do(req)
}

// commonPrefix finds the highest LSN below high up to which both logs agree.
func (m *Manager) commonPrefix(high uint64) (uint64, error) {
	low := uint64(0)
	for low+1 < high {
		mid := low + (high-low)/2
		resp, err := m.getWAL(mid, 1, 0)
		if err != nil {
			return 0, err
		}
		resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusOK:
			low = mid
		case http.StatusConflict:
			high = mid
		default:
			return 0, fmt.Errorf("wal prefix probe: status %d", resp.StatusCode)
		}
	}
	return low, nil
}

// ServeWAL answers standby polls (GET /internal/v1/wal).
func (m *Manager) ServeWAL(w http.ResponseWriter, r *http.Request) {
	_, epoch, _ := m.core.Role()
	if !m.core.HoldsLease() {
		m.core.WriteNotPrimary(w)
		return
	}
	query := r.URL.Query()
	from, err := strconv.ParseUint(query.Get("from"), 10, 64)
	if err != nil {
		cluster.WriteError(w, &cluster.APIError{Status: http.StatusBadRequest, Code: "INVALID_ARGUMENT", Message: "from must be a decimal LSN", Definite: true})
		return
	}
	digest := r.Header.Get("x-tide-wal-digest")
	if digest != "" && digest != m.core.Log.PrefixDigest(from) {
		cluster.WriteError(w, &cluster.APIError{Status: http.StatusConflict, Code: "WAL_DIVERGED", Message: "replication prefix differs", Definite: true})
		return
	}
	var features []string
	for _, f := range strings.Split(r.Header.Get("x-tide-features"), ",") {
		if f = strings.TrimSpace(f); f != "" {
			features = append(features, f)
		}
	}
	compatible := cluster.SupportsEC(features)
	if member := r.Header.Get("x-tide-node"); member == m.peer.ID {
		applied, _ := strconv.ParseUint(r.Header.Get("x-tide-applied-lsn"), 10, 64)
		applied = min(applied, from)
		if compatible && digest == "" {
			applied = 0 // without a digest the records may differ from the ones here
		}
		m.core.NoteMember(member, r.Header.Get("x-tide-software-version"), features, applied)
	}
	limit, err := strconv.Atoi(query.Get("max"))
	if err != nil || limit <= 0 || limit > pollBatch {
		limit = pollBatch
	}
	if wait, err := strconv.ParseUint(query.Get("wait_ms"), 10, 16); err == nil && wait > 0 {
		m.core.Log.Wait(from, min(time.Duration(wait)*time.Millisecond, pollWait))
	}
	records := append([]wal.Record{}, m.core.Log.From(from, limit)...)
	if !compatible {
		for i, rec := range records {
			if !state.KnownTo14(rec.Type) {
				records = records[:i]
				break
			}
		}
	}
	// The lease can end while a request waits or this process is suspended.
	if _, now, _ := m.core.Role(); now != epoch || !m.core.HoldsLease() {
		m.core.WriteNotPrimary(w)
		return
	}
	cluster.WriteJSON(w, http.StatusOK, walReply{Primary: m.core.Self.ID, MetaEpoch: epoch, CommitLSN: m.core.Log.LastLSN(), Records: records})
}
