// Package fabric is the fabric of a deployment: the process that carries the KV which ExportKV and ImportKV move between the
// devices (interfaces/simfabric.proto, docs/simaccel.md 3.9). It models the links (the order of the transfers on the two
// directions of every link, the time a transfer takes), checks the handles, asks the exporting daemon for the committed content
// of an export when a transfer ends and hands it to the importing daemon, follows the exports (a transfer ends when the export it
// reads is closed) and forwards releases. It keeps no state that survives it: the exports are in the devices.
package fabric

import (
	"context"
	crand "crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "infracraftbench/simaccel/daemon/internal/pb/fabric"
	"infracraftbench/simaccel/daemon/internal/timing"
	"infracraftbench/simaccel/daemon/internal/xfer"
)

// MaxMessage is the largest message on the fabric's connections.
const MaxMessage = xfer.MaxMessage

// maxNotices bounds the queue of one daemon: the notices and the requests of the fabric to it (Describe, Read, ReleaseOwn) wait in the
// same queue, in the order in which they were made, until the pump has sent them. A daemon that is that far behind does not read its
// stream any more: it is detached, and attaches again if it is alive.
const maxNotices = 1 << 16

// startRecheck is the shortest time between two looks at a waiting transfer that is not yet due (a timer that fires a little early,
// or a clock that the tests move by hand, must not make the fabric spin).
const startRecheck = time.Millisecond

// refusalLogEvery is the shortest time between two lines in the log about a daemon that is refused (the counter counts every one): a
// daemon with another salt asks again every 200 ms for ever.
const refusalLogEvery = 10 * time.Second

// maxRefusalNames bounds the table of the names under which daemons were refused (a daemon that asks under a new name every time would
// make it grow for ever): when it is full, the name whose last line in the log is the oldest is forgotten, and the next refusal under
// it has a line again.
const maxRefusalNames = 256

// defaultAttachGrace is how long after the fabric started a device that has not attached yet is taken to be alive and on its way
// (a fabric that is started again is joined by its daemons within a second or two).
const defaultAttachGrace = 30 * time.Second

// Config configures a Server.
type Config struct {
	Key       xfer.Key
	Bandwidth uint64 // bytes per second, per direction
	LatencyNs uint64 // fixed time per transfer
	Build     string
	Logger    *slog.Logger
	// Now returns CLOCK_MONOTONIC in nanoseconds (default: the daemon's clock).
	Now func() int64
	// RequestTimeout bounds a request to a daemon (default 10 s).
	RequestTimeout time.Duration
	// Instance names this start of the fabric (Welcome.instance); 0: a number made at random.
	Instance uint64
	// AttachGrace is how long after the start of the fabric a device that has not attached yet is taken to be alive and on its way:
	// the handles of its exports are then LINK_DOWN (the export may be open still), not UNKNOWN_EXPORT. A device that attached and
	// left, or that has not attached when the time is over, has left (its exports went with its process). Default 30 s; negative: none.
	AttachGrace time.Duration
}

var (
	errPeerGone = errors.New("the daemon has detached")
	errTimeout  = errors.New("the daemon did not answer in time")
)

type peer struct {
	uid        string
	session    uint64
	pid, minor uint32
	build      string
	keyCheck   []byte
	linkUp     bool // guarded by Server.mu
	stream     pb.Fabric_AttachServer
	sendMu     sync.Mutex // the stream has one sender: the pump (and the Welcome before it starts)
	reqMu      sync.Mutex // guards pending and nextReq
	pending    map[uint64]chan *pb.ReplyRequest
	nextReq    uint64
	done       chan struct{}
	doneOnce   sync.Once
	// turn orders the reservations of the transfers that use this device's egress: in the order in which they arrive. The turn is a
	// token (a channel of one) and not a mutex, so that a wait for it ends with the call that waits, or with the time that a request
	// to the device may take.
	turn chan struct{}
	// closedGen counts the times exports of this device were reported closed (Server.mu guards it): a reservation that asked the
	// device about an export before and finds it counted up after must ask again.
	closedGen uint64
	// The notices to the daemon, in the order the fabric made them: they are put in the queue with Server.mu held and sent by one
	// goroutine (pump), so that two changes of the plan of a transfer reach the daemon in the order they were made.
	qmu   sync.Mutex
	queue []*pb.Push
	kick  chan struct{}
}

func (p *peer) send(m *pb.Push) error {
	p.sendMu.Lock()
	defer p.sendMu.Unlock()
	select {
	case <-p.done:
		return errPeerGone
	default:
	}
	return p.stream.Send(m)
}

func (p *peer) end() { p.doneOnce.Do(func() { close(p.done) }) }

// waiting says whether a call waits for the reply to request id.
func (p *peer) waiting(id uint64) bool {
	p.reqMu.Lock()
	defer p.reqMu.Unlock()
	_, ok := p.pending[id]
	return ok
}

// enqueue puts a notice in the queue to the daemon. It never waits.
func (p *peer) enqueue(m *pb.Push) {
	p.qmu.Lock()
	p.queue = append(p.queue, m)
	over := len(p.queue) > maxNotices
	p.qmu.Unlock()
	select {
	case p.kick <- struct{}{}:
	default:
	}
	if over {
		p.end()
	}
}

// xferState is a reservation.
type xferState struct {
	it       *item
	from, to *peer
	exportID uint64
	epoch    uint64
	bytes    uint64
	nBlocks  uint32
	timer    *time.Timer // looks at the export when the transfer, which had to wait, is due to start; nil if there is none
	// looked says that the export was seen open when the transfer fell due to start (a transfer that starts at once was seen when it
	// was reserved). A transfer that is moved up to now by the plan, and has not been looked at, is looked at without waiting.
	looked bool
	// cut is why the transfer was cut (LINK_DOWN, or UNKNOWN_EXPORT: the export it reads was closed), OUTCOME_OK if it was not. A cut
	// transfer holds no link; it stays until its importer's Finish, so that a Fetch that comes after the cut is told why.
	cut pb.Outcome
}

// Server is the fabric.
type Server struct {
	pb.UnimplementedFabricServer
	cfg      Config
	now      func() int64
	lg       *slog.Logger
	instance uint64
	keyCheck [xfer.KeyCheckLen]byte

	mu        sync.Mutex
	peers     map[string]*peer
	sessions  map[uint64]*peer
	sched     scheduler
	transfers map[uint64]*xferState
	nextSess  uint64 // the sessions of this start of the fabric begin at a number made from its instance: a session number of an earlier start is none
	nextXfer  uint64
	ver       uint64 // the version of the plans of the transfers: counted up for every plan, under mu
	closed    bool
	started   int64           // when the fabric started (its clock)
	attached  map[string]bool // the devices that have attached since the fabric started, and may have left
	refusals  map[string]refusalLog

	reservedTotal, appliedTotal, cancelledTotal, failedTotal, bytesTotal, refusedTotal uint64

	gmu sync.Mutex
	gs  *grpc.Server
}

// refusalLog is what the log has said about the daemons that were refused under one name.
type refusalLog struct {
	last    int64  // when the last line was written
	skipped uint64 // refusals since then
}

// setRefusalLocked records what the log has said about the daemons refused under uid; the table is bounded (Server.mu is held).
func (s *Server) setRefusalLocked(uid string, rl refusalLog) {
	if _, known := s.refusals[uid]; !known && len(s.refusals) >= maxRefusalNames {
		oldest, oldestAt := "", int64(math.MaxInt64)
		for name, r := range s.refusals {
			if r.last < oldestAt {
				oldest, oldestAt = name, r.last
			}
		}
		delete(s.refusals, oldest)
	}
	s.refusals[uid] = rl
}

// New creates the fabric.
func New(cfg Config) *Server {
	if cfg.Now == nil {
		cfg.Now = timing.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.Bandwidth == 0 {
		cfg.Bandwidth = xfer.DefaultBandwidth
	}
	if cfg.Instance == 0 {
		var b [8]byte
		if _, err := crand.Read(b[:]); err == nil {
			cfg.Instance = binary.LittleEndian.Uint64(b[:])
		}
		cfg.Instance |= 1 // never 0, whatever the generator says
	}
	if cfg.AttachGrace == 0 {
		cfg.AttachGrace = defaultAttachGrace
	}
	return &Server{cfg: cfg, now: cfg.Now, lg: cfg.Logger, instance: cfg.Instance, keyCheck: cfg.Key.Check(), peers: map[string]*peer{},
		sessions: map[uint64]*peer{}, transfers: map[uint64]*xferState{}, nextSess: cfg.Instance << 24, started: cfg.Now(),
		attached: map[string]bool{}, refusals: map[string]refusalLog{}}
}

// Instance is the number that names this start of the fabric.
func (s *Server) Instance() uint64 { return s.instance }

// Serve serves the listener until Stop.
func (s *Server) Serve(lis net.Listener) error {
	gs := grpc.NewServer(grpc.MaxRecvMsgSize(MaxMessage), grpc.MaxSendMsgSize(MaxMessage))
	pb.RegisterFabricServer(gs, s)
	s.gmu.Lock()
	s.gs = gs
	s.gmu.Unlock()
	return gs.Serve(lis)
}

// Stop ends the connections and the Serve call.
func (s *Server) Stop() {
	s.mu.Lock()
	s.closed = true
	for _, xs := range s.transfers {
		if xs.timer != nil {
			xs.timer.Stop()
			xs.timer = nil
		}
	}
	s.mu.Unlock()
	s.gmu.Lock()
	gs := s.gs
	s.gmu.Unlock()
	if gs != nil {
		gs.Stop()
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Attach and the requests to a daemon

// Attach registers a daemon and serves its stream until the daemon goes away.
func (s *Server) Attach(req *pb.AttachRequest, stream pb.Fabric_AttachServer) error {
	if !xfer.ValidUID(req.GetUid()) {
		return status.Error(codes.InvalidArgument, "the device name must be 1 to 32 characters of A-Z a-z 0-9 _ -")
	}
	if subtle.ConstantTimeCompare(req.GetKeyCheck(), s.keyCheck[:]) != 1 {
		s.mu.Lock()
		s.refusedTotal++ // every refusal is counted; the log has a line every few seconds for each name
		rl := s.refusals[req.GetUid()]
		now := s.now()
		say := rl.last == 0 || now-rl.last >= int64(refusalLogEvery)
		skipped := rl.skipped
		if say {
			s.setRefusalLocked(req.GetUid(), refusalLog{last: now})
		} else {
			rl.skipped++
			s.refusals[req.GetUid()] = rl
		}
		s.mu.Unlock()
		if say {
			s.lg.Error("a daemon is refused: its key check value is not the fabric's, so it was given another salt", "uid", req.GetUid(),
				"daemon", xfer.HexOf(req.GetKeyCheck()), "fabric", xfer.HexOf(s.keyCheck[:]), "refused_since_last_line", skipped)
		}
		return status.Errorf(codes.FailedPrecondition,
			"the key of the device %q is not the key of the fabric: the daemon and the fabric were given different salts", req.GetUid())
	}
	p := &peer{uid: req.Uid, pid: req.Pid, minor: req.InterfaceMinor, build: req.DaemonBuild, keyCheck: append([]byte(nil), req.KeyCheck...),
		linkUp: req.LinkUp, stream: stream, pending: map[uint64]chan *pb.ReplyRequest{}, done: make(chan struct{}), kick: make(chan struct{}, 1),
		turn: make(chan struct{}, 1)}
	s.mu.Lock()
	if _, taken := s.peers[p.uid]; taken {
		s.mu.Unlock()
		return status.Errorf(codes.AlreadyExists, "a daemon is attached as %q already", p.uid)
	}
	s.nextSess++
	p.session = s.nextSess
	s.peers[p.uid] = p
	s.sessions[p.session] = p
	s.attached[p.uid] = true
	p.sendMu.Lock() // nothing is sent to the daemon before its Welcome
	s.mu.Unlock()
	err := stream.Send(&pb.Push{Body: &pb.Push_Welcome{Welcome: &pb.Welcome{Session: p.session, BandwidthBytesPerS: s.cfg.Bandwidth,
		LatencyNs: s.cfg.LatencyNs, FabricBuild: s.cfg.Build, Instance: s.instance}}})
	p.sendMu.Unlock()
	if err != nil {
		s.detach(p)
		return err
	}
	go s.pump(p)
	s.lg.Info("daemon attached", "uid", p.uid, "session", p.session, "pid", p.pid, "link_up", req.LinkUp) // p.linkUp is Server.mu's now
	select {
	case <-stream.Context().Done():
	case <-p.done:
	}
	s.detach(p)
	return nil
}

// pump sends the notices to a daemon in the order in which they were put in its queue.
func (s *Server) pump(p *peer) {
	for {
		select {
		case <-p.done:
			return
		case <-p.kick:
		}
		for {
			p.qmu.Lock()
			batch := p.queue
			p.queue = nil
			p.qmu.Unlock()
			if len(batch) == 0 {
				break
			}
			for _, m := range batch {
				if m.Id != 0 && !p.waiting(m.Id) {
					continue // a request whose caller has given up: its reply would find nobody
				}
				if err := p.send(m); err != nil {
					if !errors.Is(err, errPeerGone) {
						s.lg.Warn("cannot send a notice", "uid", p.uid, "err", err)
					}
					p.end()
					return
				}
			}
		}
	}
}

// detach forgets a daemon whose stream has ended: its requests fail, the transfers it was importing are dropped, and the transfers
// that read its exports end (the exports went with its process).
func (s *Server) detach(p *peer) {
	p.end()
	s.mu.Lock()
	if s.peers[p.uid] == p {
		delete(s.peers, p.uid)
	}
	delete(s.sessions, p.session)
	now := s.now()
	dropped, changed := s.sched.dropWhere(now, func(it *item) bool {
		xs := s.transfers[it.id]
		return xs != nil && (xs.to == p || xs.from == p)
	})
	for _, it := range dropped { // the transfers in line or running that p has a part in
		xs := s.transfers[it.id]
		switch {
		case xs == nil:
		case xs.to == p:
			s.failedTotal++ // its importer is gone: nobody to tell, and it is removed below
		default:
			s.markCutLocked(xs, pb.Outcome_OUTCOME_UNKNOWN_EXPORT, now) // the exports went with the process of the exporter
		}
	}
	for id, xs := range s.transfers { // the transfers of the importer that is gone, also those that have ended and wait for their Finish
		if xs.to == p {
			s.removeLocked(id)
		}
	}
	s.scheduleNoticesLocked(changed)
	s.mu.Unlock()
	s.lg.Info("daemon detached", "uid", p.uid, "session", p.session)
}

// removeLocked forgets a transfer (its timer too). The schedule is the caller's.
func (s *Server) removeLocked(id uint64) *xferState {
	xs := s.transfers[id]
	if xs == nil {
		return nil
	}
	delete(s.transfers, id)
	if xs.timer != nil {
		xs.timer.Stop()
		xs.timer = nil
	}
	return xs
}

// abortLocked tells the importing daemon that its transfer is cut at now, the time at which the transfers behind it were planned again
// (Server.mu is held, which fixes the order of the notices).
func (s *Server) abortLocked(xs *xferState, why pb.Outcome, now int64) {
	s.ver++
	xs.to.enqueue(&pb.Push{Body: &pb.Push_Abort{Abort: &pb.Abort{Transfer: xs.it.id, Reason: why, Version: s.ver, CutNs: uint64(now)}}})
}

// markCutLocked notes that a transfer was cut at now, which the caller has taken out of the schedule: its timer stops, the counters
// note it, and its importing daemon is told why. The transfer stays, as a cut one, until the Finish of the importer (Server.mu is
// held).
func (s *Server) markCutLocked(xs *xferState, why pb.Outcome, now int64) {
	xs.cut = why
	if xs.timer != nil {
		xs.timer.Stop()
		xs.timer = nil
	}
	s.failedTotal++
	s.abortLocked(xs, why, now)
}

// scheduleNoticesLocked makes the notices for transfers whose times have changed, in the order of the transfers, and looks again
// at when each is due to start (Server.mu is held).
func (s *Server) scheduleNoticesLocked(changed []*item) {
	for _, it := range changed {
		if xs := s.transfers[it.id]; xs != nil {
			s.ver++
			xs.to.enqueue(&pb.Push{Body: &pb.Push_Schedule{Schedule: &pb.Schedule{Transfer: it.id, StartNs: uint64(it.start),
				EndNs: uint64(it.end), Version: s.ver}}})
			s.armStartLocked(xs)
		}
	}
}

// cutLocked ends a transfer that is in line or runs: it leaves the schedule (the transfers behind it are planned again), its
// importing daemon is told why, and the counters note it (Server.mu is held).
func (s *Server) cutLocked(xs *xferState, why pb.Outcome) {
	now := s.now()
	changed := s.sched.drop(xs.it.id, now)
	s.markCutLocked(xs, why, now)
	s.scheduleNoticesLocked(changed)
}

// cutExportsLocked ends the transfers that read exports of exp that are closed: every export of the epoch or an earlier one, or the
// listed ones of the epoch. It returns how many it ended (Server.mu is held).
func (s *Server) cutExportsLocked(exp *peer, epoch uint64, all bool, ids map[uint64]bool) int {
	exp.closedGen++ // a reservation that asked the device about an export before this must ask again
	now := s.now()
	dropped, changed := s.sched.dropWhere(now, func(it *item) bool {
		xs := s.transfers[it.id]
		if xs == nil || xs.from != exp {
			return false
		}
		if all {
			return xs.epoch <= epoch
		}
		return xs.epoch == epoch && ids[xs.exportID]
	})
	for _, it := range dropped {
		if xs := s.transfers[it.id]; xs != nil {
			s.markCutLocked(xs, pb.Outcome_OUTCOME_UNKNOWN_EXPORT, now)
		}
	}
	s.scheduleNoticesLocked(changed)
	return len(dropped)
}

// armStartLocked arranges that the export of a transfer that has to wait for the links is looked at when the transfer is due to
// start. A transfer that starts at once was looked at when it was reserved; one that the plan has moved up to now, and that has not
// been looked at, is looked at without waiting (Server.mu is held).
func (s *Server) armStartLocked(xs *xferState) {
	if xs.timer != nil {
		xs.timer.Stop()
		xs.timer = nil
	}
	if s.closed {
		return
	}
	d := time.Duration(xs.it.start - s.now())
	if d <= 0 && xs.looked {
		return
	}
	if d < startRecheck {
		d = startRecheck
	}
	id := xs.it.id
	xs.timer = time.AfterFunc(d, func() { s.checkStart(id) })
}

// checkStart looks at the export of a waiting transfer that is due: a transfer from an export that is closed ends now and does not
// hold the links until the end it had been planned for.
func (s *Server) checkStart(id uint64) {
	s.mu.Lock()
	xs := s.transfers[id]
	if xs == nil || s.closed || s.sched.find(id) == nil {
		s.mu.Unlock()
		return
	}
	xs.timer = nil
	if xs.it.start > s.now() { // moved later, or the timer was early
		s.armStartLocked(xs)
		s.mu.Unlock()
		return
	}
	exp, epoch, eid := xs.from, xs.epoch, xs.exportID
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.RequestTimeout)
	_, st := s.describe(ctx, exp, epoch, eid)
	cancel()
	if st == expUnreachable {
		return
	}
	s.mu.Lock()
	if cur := s.transfers[id]; cur == xs && s.sched.find(id) != nil {
		if st == expClosed {
			s.cutLocked(xs, pb.Outcome_OUTCOME_UNKNOWN_EXPORT)
		} else {
			xs.looked = true // it is open now that the transfer is due
		}
	}
	s.mu.Unlock()
}

// call sends a request to a daemon and waits for its Reply.
func (s *Server) call(ctx context.Context, p *peer, m *pb.Push) (*pb.ReplyRequest, error) {
	p.reqMu.Lock()
	p.nextReq++
	id := p.nextReq
	ch := make(chan *pb.ReplyRequest, 1)
	p.pending[id] = ch
	p.reqMu.Unlock()
	defer func() {
		p.reqMu.Lock()
		delete(p.pending, id)
		p.reqMu.Unlock()
	}()
	m.Id = id
	select {
	case <-p.done:
		return nil, errPeerGone
	default:
	}
	// The request goes through the queue of the pump, like a notice: a daemon that does not read its stream holds the pump, not the
	// caller, whose time begins here. A queue that grows beyond the limit detaches the daemon, as for the notices.
	p.enqueue(m)
	t := time.NewTimer(s.cfg.RequestTimeout)
	defer t.Stop()
	select {
	case r := <-ch:
		if r.Error != "" {
			return nil, errors.New(r.Error)
		}
		return r, nil
	case <-p.done:
		return nil, errPeerGone
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.C:
		return nil, errTimeout
	}
}

// Reply delivers the answer of a daemon to the request that is waiting for it.
func (s *Server) Reply(ctx context.Context, req *pb.ReplyRequest) (*pb.ReplyResponse, error) {
	p := s.peerOf(req.GetSession())
	if p == nil {
		return nil, status.Error(codes.FailedPrecondition, "not attached")
	}
	p.reqMu.Lock()
	ch := p.pending[req.Id]
	p.reqMu.Unlock()
	if ch != nil {
		select {
		case ch <- req:
		default:
		}
	}
	return &pb.ReplyResponse{}, nil
}

func (s *Server) peerOf(session uint64) *peer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[session]
}

func (s *Server) peerByUID(uid string) *peer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peers[uid]
}

// What the fabric knows about an export after it has asked its device.
type expState int

const (
	expOpen        expState = iota // the device says it is open
	expClosed                      // the device says it is not, or the device has gone (the export went with its process)
	expUnreachable                 // the device is attached and did not answer in time, or the call failed: the fabric does not know
)

// describe asks the exporting daemon about an export.
func (s *Server) describe(ctx context.Context, exp *peer, epoch, id uint64) (*pb.ExportInfo, expState) {
	r, err := s.call(ctx, exp, &pb.Push{Body: &pb.Push_Describe{Describe: &pb.DescribeRequest{Export: &pb.ExportRef{ExportId: id, Epoch: epoch}}}})
	switch {
	case errors.Is(err, errPeerGone):
		return &pb.ExportInfo{}, expClosed
	case err != nil || r.GetDescribe() == nil:
		return &pb.ExportInfo{}, expUnreachable
	case !r.GetDescribe().Open:
		return &pb.ExportInfo{}, expClosed
	}
	return r.GetDescribe(), expOpen
}

// outcomeOf is the outcome of a call that needed an export to be open.
func outcomeOf(st expState) pb.Outcome {
	switch st {
	case expClosed:
		return pb.Outcome_OUTCOME_UNKNOWN_EXPORT
	case expUnreachable:
		return pb.Outcome_OUTCOME_LINK_DOWN
	}
	return pb.Outcome_OUTCOME_OK
}

// ---------------------------------------------------------------------------------------------------------------
// Transfers

// parse checks a handle and finds the exporting daemon; the outcome is OK, MALFORMED, UNKNOWN_EXPORT (the device has left: it
// attached to this fabric and went away, or it has not attached although the fabric has been up for longer than the grace) or
// LINK_DOWN (the device has not attached since the fabric started, which is recent: it may be alive and on its way, and its export
// open still).
func (s *Server) parse(handle string) (exp *peer, uid string, epoch, id uint64, out pb.Outcome) {
	uid, epoch, id, ok := s.cfg.Key.Parse(handle)
	if !ok {
		return nil, "", 0, 0, pb.Outcome_OUTCOME_MALFORMED
	}
	s.mu.Lock()
	exp = s.peers[uid]
	onItsWay := exp == nil && !s.attached[uid] && s.cfg.AttachGrace > 0 && s.now()-s.started < int64(s.cfg.AttachGrace)
	s.mu.Unlock()
	switch {
	case exp != nil:
		return exp, uid, epoch, id, pb.Outcome_OUTCOME_OK
	case onItsWay:
		return nil, uid, epoch, id, pb.Outcome_OUTCOME_LINK_DOWN
	}
	return nil, uid, epoch, id, pb.Outcome_OUTCOME_UNKNOWN_EXPORT
}

// ctxError is the error of a call whose context has ended, nil if it has not.
func ctxError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

// takeTurn waits for the turn to make a reservation on the egress of exp. The wait ends with the caller's context (its error is
// returned), with the departure of the device (errPeerGone) and, as a request to the device does, after the request timeout: a
// device that does not answer holds the turn for that long at most, and stalled is true for the one that has waited so long.
func (s *Server) takeTurn(ctx context.Context, exp *peer) (stalled bool, err error) {
	select {
	case exp.turn <- struct{}{}:
		return false, nil
	default:
	}
	t := time.NewTimer(s.cfg.RequestTimeout)
	defer t.Stop()
	select {
	case exp.turn <- struct{}{}:
		return false, nil
	case <-exp.done:
		return false, errPeerGone
	case <-ctx.Done():
		return false, status.FromContextError(ctx.Err()).Err()
	case <-t.C:
		return true, nil
	}
}

// Resolve tells the importing daemon what the handle names.
func (s *Server) Resolve(ctx context.Context, req *pb.ResolveRequest) (*pb.ResolveResponse, error) {
	if s.peerOf(req.GetSession()) == nil {
		return &pb.ResolveResponse{Outcome: pb.Outcome_OUTCOME_NOT_ATTACHED}, nil
	}
	exp, uid, epoch, id, out := s.parse(req.GetHandle())
	resp := &pb.ResolveResponse{Outcome: out, FromUid: uid, FromEpoch: epoch, ExportId: id}
	if out != pb.Outcome_OUTCOME_OK {
		return resp, nil
	}
	info, st := s.describe(ctx, exp, epoch, id)
	if err := ctxError(ctx); err != nil {
		// the caller is gone: what the question came to is no answer, and an outcome about the link (the call to the device ended
		// because the caller's context did) would be taken for a fact about the device
		return nil, err
	}
	if st != expOpen {
		resp.Outcome = outcomeOf(st)
		return resp, nil
	}
	resp.Export = info
	return resp, nil
}

// Reserve puts a transfer in the order of the links.
func (s *Server) Reserve(ctx context.Context, req *pb.ReserveRequest) (*pb.ReserveResponse, error) {
	imp := s.peerOf(req.GetSession())
	if imp == nil {
		return &pb.ReserveResponse{Outcome: pb.Outcome_OUTCOME_NOT_ATTACHED}, nil
	}
	exp, uid, epoch, id, out := s.parse(req.GetHandle())
	resp := &pb.ReserveResponse{Outcome: out, FromUid: uid, FromEpoch: epoch, ExportId: id}
	if out != pb.Outcome_OUTCOME_OK {
		return resp, nil
	}
	// the reservations that use the egress of one device are made in the order in which they arrive at it
	stalled, err := s.takeTurn(ctx, exp)
	switch {
	case errors.Is(err, errPeerGone):
		resp.Outcome = pb.Outcome_OUTCOME_UNKNOWN_EXPORT // the exports went with the process
		return resp, nil
	case err != nil:
		return nil, err
	case stalled:
		resp.Outcome = pb.Outcome_OUTCOME_LINK_DOWN // the device is attached and the turn did not come in the time of a request
		return resp, nil
	}
	defer func() { <-exp.turn }()
	// Ask the device about the export. Exports of the device that are reported closed while it is asked (the notice can come before
	// the answer) make the answer old: ask again, a few times.
	var info *pb.ExportInfo
	for try := 0; ; try++ {
		s.mu.Lock()
		gen := exp.closedGen
		s.mu.Unlock()
		var st expState
		info, st = s.describe(ctx, exp, epoch, id)
		if err := ctxError(ctx); err != nil {
			return nil, err
		}
		if st != expOpen {
			resp.Outcome = outcomeOf(st)
			return resp, nil
		}
		s.mu.Lock()
		if exp.closedGen == gen || try >= 3 {
			break // Server.mu is held
		}
		s.mu.Unlock()
	}
	if s.sessions[imp.session] != imp || s.peers[uid] != exp {
		s.mu.Unlock()
		resp.Outcome = pb.Outcome_OUTCOME_UNKNOWN_EXPORT
		return resp, nil
	}
	if !imp.linkUp || !exp.linkUp {
		if !exp.linkUp && exp != imp {
			// the link fault of the exporting device had an effect: its daemon is told, for the proof of effect
			exp.enqueue(&pb.Push{Body: &pb.Push_Effect{Effect: &pb.LinkEffect{}}})
		}
		s.mu.Unlock()
		resp.Outcome = pb.Outcome_OUTCOME_LINK_DOWN
		return resp, nil
	}
	dur := xfer.Scale(xfer.Duration(info.Bytes, s.cfg.Bandwidth, s.cfg.LatencyNs), req.GetTimeScale())
	now := s.now()
	s.nextXfer++
	tid := s.nextXfer
	it := s.sched.add(tid, now, exp.uid, imp.uid, int64(dur))
	xs := &xferState{it: it, from: exp, to: imp, exportID: id, epoch: epoch, bytes: info.Bytes, nBlocks: info.NBlocks,
		looked: it.start <= now} // a transfer that starts at once has just been looked at
	s.transfers[tid] = xs
	s.reservedTotal++
	s.ver++
	// the plan as one piece, read while the lock is held: the plan changes (a transfer ahead of this one is taken out) under the lock
	resp.Transfer, resp.StartNs, resp.EndNs, resp.DurationNs = tid, uint64(it.start), uint64(it.end), dur
	resp.Instance, resp.Version = s.instance, s.ver
	s.armStartLocked(xs)
	s.mu.Unlock()
	resp.Export = info
	return resp, nil
}

// Fetch reads the committed content of the export when the transfer has ended.
func (s *Server) Fetch(ctx context.Context, req *pb.FetchRequest) (*pb.FetchResponse, error) {
	imp := s.peerOf(req.GetSession())
	if imp == nil {
		return &pb.FetchResponse{Outcome: pb.Outcome_OUTCOME_NOT_ATTACHED}, nil
	}
	s.mu.Lock()
	xs := s.transfers[req.Transfer]
	if req.Instance != s.instance || xs == nil || xs.to != imp {
		s.mu.Unlock()
		return &pb.FetchResponse{Outcome: pb.Outcome_OUTCOME_UNKNOWN_TRANSFER}, nil
	}
	if xs.cut != pb.Outcome_OUTCOME_OK { // cut already: the importer is told why, and the notice may not have reached it yet
		s.mu.Unlock()
		return &pb.FetchResponse{Outcome: xs.cut}, nil
	}
	if !xs.from.linkUp || !xs.to.linkUp {
		s.mu.Unlock()
		return &pb.FetchResponse{Outcome: pb.Outcome_OUTCOME_LINK_DOWN}, nil
	}
	exp, id, epoch := xs.from, xs.exportID, xs.epoch
	s.mu.Unlock()
	r, err := s.call(ctx, exp, &pb.Push{Body: &pb.Push_Read{Read: &pb.ReadRequest{Export: &pb.ExportRef{ExportId: id, Epoch: epoch}}}})
	switch {
	case errors.Is(err, errPeerGone):
		return &pb.FetchResponse{Outcome: pb.Outcome_OUTCOME_UNKNOWN_EXPORT}, nil
	case err != nil || r.GetRead() == nil:
		return &pb.FetchResponse{Outcome: pb.Outcome_OUTCOME_LINK_DOWN}, nil // the daemon is there and did not answer: the export is not known to be gone
	case !r.GetRead().Open:
		return &pb.FetchResponse{Outcome: pb.Outcome_OUTCOME_UNKNOWN_EXPORT}, nil
	}
	s.mu.Lock()
	if xs.cut != pb.Outcome_OUTCOME_OK || s.transfers[req.Transfer] != xs {
		// the transfer was cut while the content was read (a link went down, the export was closed)
		why := xs.cut
		if why == pb.Outcome_OUTCOME_OK {
			why = pb.Outcome_OUTCOME_LINK_DOWN // the importer is gone
		}
		s.mu.Unlock()
		return &pb.FetchResponse{Outcome: why}, nil
	}
	changed := s.sched.drop(req.Transfer, s.now()) // it has ended: it no longer holds the links
	if xs.timer != nil {
		xs.timer.Stop()
		xs.timer = nil
	}
	s.scheduleNoticesLocked(changed)
	s.mu.Unlock()
	return &pb.FetchResponse{Outcome: pb.Outcome_OUTCOME_OK, Image: r.GetRead()}, nil
}

// Finish ends a reservation.
func (s *Server) Finish(ctx context.Context, req *pb.FinishRequest) (*pb.FinishResponse, error) {
	imp := s.peerOf(req.GetSession())
	if imp == nil {
		return &pb.FinishResponse{}, nil
	}
	s.mu.Lock()
	xs := s.transfers[req.Transfer]
	if req.Instance != s.instance || xs == nil || xs.to != imp {
		s.mu.Unlock()
		return &pb.FinishResponse{}, nil
	}
	s.removeLocked(req.Transfer)
	if xs.cut != pb.Outcome_OUTCOME_OK { // cut earlier and counted then; it holds no link
		s.mu.Unlock()
		return &pb.FinishResponse{}, nil
	}
	changed := s.sched.drop(req.Transfer, s.now())
	switch req.Kind {
	case pb.FinishKind_FINISH_APPLIED:
		s.appliedTotal++
		s.bytesTotal += xs.bytes
	case pb.FinishKind_FINISH_CANCELLED:
		s.cancelledTotal++
	default:
		s.failedTotal++
	}
	s.scheduleNoticesLocked(changed)
	s.mu.Unlock()
	resp := &pb.FinishResponse{}
	if req.Kind == pb.FinishKind_FINISH_APPLIED && req.Release {
		r, err := s.call(ctx, xs.from, &pb.Push{Body: &pb.Push_ReleaseOwn{ReleaseOwn: &pb.ReleaseOwnRequest{
			Export: []*pb.ExportRef{{ExportId: xs.exportID, Epoch: xs.epoch}}, ByImport: true}}})
		if err == nil && r.GetReleaseOwn().GetReleased() > 0 {
			resp.Released = true
		}
		if err == nil {
			// the export is closed now: the other transfers that read it end at this moment
			s.mu.Lock()
			s.cutExportsLocked(xs.from, xs.epoch, false, map[uint64]bool{xs.exportID: true})
			s.mu.Unlock()
		}
	}
	return resp, nil
}

// Release forwards the release of exports to the devices they belong to, which execute it at once.
func (s *Server) Release(ctx context.Context, req *pb.ReleaseRequest) (*pb.ReleaseResponse, error) {
	if s.peerOf(req.GetSession()) == nil {
		return nil, status.Error(codes.FailedPrecondition, "not attached")
	}
	resp := &pb.ReleaseResponse{}
	byDev := map[*peer][]*pb.ExportRef{}
	var order []*peer
	for _, h := range req.Handle {
		exp, _, epoch, id, out := s.parse(h)
		if out == pb.Outcome_OUTCOME_LINK_DOWN {
			resp.NotReached++ // its device has not attached to this fabric yet: the export may be open still
			continue
		}
		if out != pb.Outcome_OUTCOME_OK {
			resp.Unknown++ // no device of this deployment and run made it, or its device has gone and took its exports with it
			continue
		}
		if _, seen := byDev[exp]; !seen {
			order = append(order, exp)
		}
		byDev[exp] = append(byDev[exp], &pb.ExportRef{ExportId: id, Epoch: epoch})
	}
	for _, exp := range order {
		refs := byDev[exp]
		r, err := s.call(ctx, exp, &pb.Push{Body: &pb.Push_ReleaseOwn{ReleaseOwn: &pb.ReleaseOwnRequest{Export: refs}}})
		switch {
		case errors.Is(err, errPeerGone):
			resp.Unknown += uint32(len(refs)) // the device left: its exports went with its process
			continue
		case err != nil || r.GetReleaseOwn() == nil:
			resp.NotReached += uint32(len(refs)) // the export is not known to be closed
			continue
		}
		resp.Released += r.GetReleaseOwn().Released
		resp.Unknown += r.GetReleaseOwn().Unknown
		// whatever the device said, the exports are closed now: the transfers that read them end
		byEpoch := map[uint64]map[uint64]bool{}
		for _, ref := range refs {
			if byEpoch[ref.Epoch] == nil {
				byEpoch[ref.Epoch] = map[uint64]bool{}
			}
			byEpoch[ref.Epoch][ref.ExportId] = true
		}
		s.mu.Lock()
		for epoch, ids := range byEpoch {
			s.cutExportsLocked(exp, epoch, false, ids)
		}
		s.mu.Unlock()
	}
	return resp, nil
}

// ExportsClosed ends the transfers that read exports that their device has closed.
func (s *Server) ExportsClosed(ctx context.Context, req *pb.ExportsClosedRequest) (*pb.ExportsClosedResponse, error) {
	p := s.peerOf(req.GetSession())
	if p == nil {
		return nil, status.Error(codes.FailedPrecondition, "not attached")
	}
	ids := make(map[uint64]bool, len(req.ExportId))
	for _, id := range req.ExportId {
		ids[id] = true
	}
	s.mu.Lock()
	cut := s.cutExportsLocked(p, req.Epoch, req.All, ids)
	s.mu.Unlock()
	return &pb.ExportsClosedResponse{Cut: uint32(cut)}, nil
}

// SetLink records the state of a link. A link that goes down cuts the transfers that use it.
func (s *Server) SetLink(ctx context.Context, req *pb.SetLinkRequest) (*pb.SetLinkResponse, error) {
	p := s.peerOf(req.GetSession())
	if p == nil {
		return nil, status.Error(codes.FailedPrecondition, "not attached")
	}
	s.mu.Lock()
	p.linkUp = req.Up
	resp := &pb.SetLinkResponse{}
	if !req.Up {
		now := s.now()
		dropped, changed := s.sched.dropWhere(now, func(it *item) bool { return it.from == p.uid || it.to == p.uid })
		for _, it := range dropped {
			if xs := s.transfers[it.id]; xs != nil {
				s.markCutLocked(xs, pb.Outcome_OUTCOME_LINK_DOWN, now)
			}
		}
		resp.Aborted = uint32(len(dropped))
		s.scheduleNoticesLocked(changed)
	}
	s.mu.Unlock()
	s.lg.Info("link state", "uid", p.uid, "up", req.Up, "transfers_cut", resp.Aborted)
	return resp, nil
}

// GetStatus describes the fabric for the grader and the tests.
func (s *Server) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := &pb.GetStatusResponse{FabricBuild: s.cfg.Build, NowNs: uint64(s.now()), BandwidthBytesPerS: s.cfg.Bandwidth, LatencyNs: s.cfg.LatencyNs,
		ReservedTotal: s.reservedTotal, AppliedTotal: s.appliedTotal, CancelledTotal: s.cancelledTotal, FailedTotal: s.failedTotal,
		BytesTotal: s.bytesTotal, Instance: s.instance, KeyCheck: xfer.HexOf(s.keyCheck[:]), AttachRefusedTotal: s.refusedTotal}
	for _, xs := range s.transfers {
		if xs.cut != pb.Outcome_OUTCOME_OK {
			r.CutTransfers++ // cut, and waiting for the Finish of its importer
		}
	}
	for uid, p := range s.peers {
		eg, in := s.sched.busyUntil(uid)
		d := &pb.DeviceStatus{Uid: uid, Attached: true, LinkUp: p.linkUp, Session: p.session, Pid: p.pid, InterfaceMinor: p.minor,
			EgressFreeNs: uint64(eg), IngressFreeNs: uint64(in), KeyCheck: xfer.HexOf(p.keyCheck)}
		for _, xs := range s.transfers {
			if xs.cut != pb.Outcome_OUTCOME_OK {
				continue
			}
			if xs.to == p {
				d.TransfersIn++
			}
			if xs.from == p {
				d.TransfersOut++
			}
		}
		r.Device = append(r.Device, d)
	}
	sortDevices(r.Device)
	for _, it := range s.sched.items {
		if xs := s.transfers[it.id]; xs != nil {
			r.Transfer = append(r.Transfer, &pb.TransferStatus{Transfer: it.id, FromUid: xs.from.uid, ToUid: xs.to.uid, ExportId: xs.exportID,
				Bytes: xs.bytes, ReservedNs: uint64(it.reservedNs), StartNs: uint64(it.start), EndNs: uint64(it.end)})
		}
	}
	return r, nil
}

func sortDevices(d []*pb.DeviceStatus) {
	sort.Slice(d, func(i, j int) bool { return d[i].Uid < d[j].Uid })
}

// String describes the server for logs.
func (s *Server) String() string {
	return fmt.Sprintf("fabric(bandwidth=%d latency_ns=%d)", s.cfg.Bandwidth, s.cfg.LatencyNs)
}
