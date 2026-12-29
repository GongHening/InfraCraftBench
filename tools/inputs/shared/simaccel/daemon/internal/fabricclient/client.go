// Package fabricclient is the daemon's side of the connection to the fabric (interfaces/simfabric.proto): it keeps the
// Attach stream open (and opens it again when it breaks), answers the requests the fabric makes of the daemon through a
// Handler, hands the notices about the daemon's transfers to the Handler, and makes the calls of the importing daemon.
package fabricclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "infracraftbench/simaccel/daemon/internal/pb/fabric"
	"infracraftbench/simaccel/daemon/internal/xfer"
)

// ErrNotAttached is returned by a call made while the daemon is not attached to the fabric.
var ErrNotAttached = errors.New("not attached to the fabric")

// Handler is what the daemon does for the fabric. The methods are called from goroutines of the client; Describe, Read and
// ReleaseOwn may block (they take the device lock), the notices must not.
type Handler interface {
	// Attached is called each time the daemon has attached; instance names this start of the fabric (the transfer numbers of
	// another instance mean other transfers), the link parameters are those of the fabric.
	Attached(instance, bandwidthBytesPerS, latencyNs uint64)
	// Detached is called when the Attach stream has ended.
	Detached()
	Describe(ref *pb.ExportRef) *pb.ExportInfo
	Read(ref *pb.ExportRef) *pb.ExportImage
	// ReleaseOwn releases exports of this device at once, not in its queue. byImport: an applied import with release = true asks for
	// it (else it is the release of a handle that a caller gave to ReleaseExport on another device).
	ReleaseOwn(refs []*pb.ExportRef, byImport bool) *pb.ReleaseOwnResult
	// Schedule: the transfer now starts and ends at these times. Abort: the transfer is cut, at cutNs (0: the fabric did not say).
	// Both carry the version of the plan they belong to: the handler applies a plan only if its version is larger than the one it
	// applied last for the transfer. Effect: a link fault of this daemon has refused or cut a transfer of another device.
	Schedule(transfer, version, startNs, endNs uint64)
	Abort(transfer, version uint64, reason pb.Outcome, cutNs uint64)
	Effect()
	// SessionReady is called only when the state of the link changed while the daemon attached (a link fault began or ended after
	// the state was read for the Attach request), after Attached and once the session is in place and calls can be made: the daemon
	// tells the fabric the state of its link then, and tries again until it works. It is not called when the state did not change.
	SessionReady()
}

// Config configures a Client.
type Config struct {
	Socket  string
	UID     string
	Build   string
	Minor   uint32
	Pid     uint32
	Handler Handler
	// KeyCheck is the key check value of the daemon (xfer.Key.Check): the fabric refuses a device whose value is not its own.
	KeyCheck []byte
	// LinkUp says whether the link of the device is up (no link fault is active); it is reported when the daemon attaches.
	LinkUp func() bool
	Logger *slog.Logger
	// Retry is the pause between attempts to attach (default 200 ms).
	Retry time.Duration
}

// Client is the connection.
type Client struct {
	cfg  Config
	lg   *slog.Logger
	conn *grpc.ClientConn
	cl   pb.FabricClient

	session  atomic.Uint64
	instance atomic.Uint64
	refusal  atomic.Value // string: why the fabric refused the device, "" if it did not
	bw, lat  atomic.Uint64
	cancelMu sync.Mutex
	cancelAt context.CancelFunc // ends the current Attach stream
	attached chan struct{}      // closed (and replaced) as the daemon attaches and detaches
	attMu    sync.Mutex
	stop     context.CancelFunc
	done     chan struct{}
}

// New connects (lazily) to the fabric's socket. Run starts the attach loop.
func New(cfg Config) (*Client, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Retry <= 0 {
		cfg.Retry = 200 * time.Millisecond
	}
	if cfg.LinkUp == nil {
		cfg.LinkUp = func() bool { return true }
	}
	// The connection retries at most a second after the last failure, however long the fabric has been away (the default backoff
	// grows to two minutes, and a fabric that comes back after one would wait that long for its daemons).
	conn, err := grpc.NewClient("unix:"+cfg.Socket, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2,
			MaxDelay: time.Second}, MinConnectTimeout: time.Second}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(xfer.MaxMessage), grpc.MaxCallSendMsgSize(xfer.MaxMessage)))
	if err != nil {
		return nil, err
	}
	return &Client{cfg: cfg, lg: cfg.Logger, conn: conn, cl: pb.NewFabricClient(conn), attached: make(chan struct{}), done: make(chan struct{})}, nil
}

// Run starts the attach loop in the background; Close ends it.
func (c *Client) Run() {
	ctx, stop := context.WithCancel(context.Background())
	c.stop = stop
	go c.loop(ctx)
}

// Close detaches and ends the loop.
func (c *Client) Close() {
	if c.stop != nil {
		c.stop()
		<-c.done
	}
	c.conn.Close()
}

// Attached reports whether the daemon is attached now.
func (c *Client) Attached() bool { return c.session.Load() != 0 }

// Link returns the link parameters the fabric announced when the daemon attached last (0, 0 before the first time).
func (c *Client) Link() (bandwidthBytesPerS, latencyNs uint64) { return c.bw.Load(), c.lat.Load() }

// Instance is the instance of the fabric that the daemon is attached to (0: not attached).
func (c *Client) Instance() uint64 {
	if c.session.Load() == 0 {
		return 0
	}
	return c.instance.Load()
}

// Refused says why the fabric refused the device the last time it tried to attach (the salt of the daemon is not the fabric's), or
// "" if it did not.
func (c *Client) Refused() string {
	if v, ok := c.refusal.Load().(string); ok {
		return v
	}
	return ""
}

// WaitAttached waits until the daemon is attached, for at most d. A fabric that refuses the device ends the wait at once: waiting
// would not change its mind.
func (c *Client) WaitAttached(d time.Duration) error {
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	for {
		if c.Attached() {
			return nil
		}
		if why := c.Refused(); why != "" {
			return fmt.Errorf("the fabric at %s refused the device %q: %s", c.cfg.Socket, c.cfg.UID, why)
		}
		c.attMu.Lock()
		ch := c.attached
		c.attMu.Unlock()
		select {
		case <-ch:
		case <-deadline.C:
			return fmt.Errorf("the fabric at %s did not accept the device %q within %v", c.cfg.Socket, c.cfg.UID, d)
		}
	}
}

func (c *Client) signal() {
	c.attMu.Lock()
	close(c.attached)
	c.attached = make(chan struct{})
	c.attMu.Unlock()
}

func (c *Client) loop(ctx context.Context) {
	defer close(c.done)
	var lastLog time.Time
	for ctx.Err() == nil {
		c.conn.ResetConnectBackoff() // a fabric that has just come back is tried at once, not when the connection's backoff is over
		err := c.once(ctx, &lastLog)
		if ctx.Err() != nil {
			return
		}
		if time.Since(lastLog) > 10*time.Second || lastLog.IsZero() {
			c.lg.Warn("not attached to the fabric", "socket", c.cfg.Socket, "err", err)
			lastLog = time.Now()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(c.cfg.Retry):
		}
	}
}

// once makes one attachment and serves it until it ends.
func (c *Client) once(parent context.Context, lastLog *time.Time) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	up0 := c.cfg.LinkUp()
	stream, err := c.cl.Attach(ctx, &pb.AttachRequest{Uid: c.cfg.UID, InterfaceMinor: c.cfg.Minor, DaemonBuild: c.cfg.Build,
		Pid: c.cfg.Pid, LinkUp: up0, KeyCheck: c.cfg.KeyCheck})
	if err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			// the fabric knows the device and says that it will not do: the salts differ. It is not worth more than a log line a
			// minute to ask again, but the daemon keeps trying (the fabric may be started again with the right salt)
			if c.Refused() == "" {
				c.lg.Error("the fabric refused the device", "socket", c.cfg.Socket, "uid", c.cfg.UID, "err", err)
			}
			c.refusal.Store(status.Convert(err).Message())
			c.signal()
		}
		return err
	}
	w := first.GetWelcome()
	if w == nil {
		return errors.New("the fabric did not start with a Welcome")
	}
	c.cancelMu.Lock()
	c.cancelAt = cancel
	c.cancelMu.Unlock()
	c.bw.Store(w.BandwidthBytesPerS)
	c.lat.Store(w.LatencyNs)
	c.instance.Store(w.Instance)
	c.refusal.Store("")
	*lastLog = time.Time{}
	c.lg.Info("attached to the fabric", "socket", c.cfg.Socket, "uid", c.cfg.UID, "session", w.Session, "instance", w.Instance)
	c.cfg.Handler.Attached(w.Instance, w.BandwidthBytesPerS, w.LatencyNs)
	c.session.Store(w.Session)
	if c.cfg.LinkUp() != up0 {
		// A link fault began or ended while the daemon was attaching: the fabric has the old state. The handler tells it with the
		// retries of its link loop (a call that fails here must not be the last: the fabric would keep a state that is not the link's).
		c.cfg.Handler.SessionReady()
	}
	c.signal()
	defer func() {
		c.session.Store(0)
		c.cfg.Handler.Detached()
		c.signal()
	}()
	for {
		m, err := stream.Recv()
		if err != nil {
			return err
		}
		c.dispatch(w.Session, m)
	}
}

func (c *Client) dispatch(session uint64, m *pb.Push) {
	switch b := m.Body.(type) {
	case *pb.Push_Schedule:
		c.cfg.Handler.Schedule(b.Schedule.Transfer, b.Schedule.Version, b.Schedule.StartNs, b.Schedule.EndNs)
	case *pb.Push_Abort:
		c.cfg.Handler.Abort(b.Abort.Transfer, b.Abort.Version, b.Abort.Reason, b.Abort.CutNs)
	case *pb.Push_Effect:
		c.cfg.Handler.Effect()
	case *pb.Push_Describe, *pb.Push_Read, *pb.Push_ReleaseOwn:
		go c.serve(session, m)
	}
}

// serve answers a request of the fabric.
func (c *Client) serve(session uint64, m *pb.Push) {
	rep := &pb.ReplyRequest{Session: session, Id: m.Id}
	switch b := m.Body.(type) {
	case *pb.Push_Describe:
		rep.Body = &pb.ReplyRequest_Describe{Describe: c.cfg.Handler.Describe(b.Describe.Export)}
	case *pb.Push_Read:
		rep.Body = &pb.ReplyRequest_Read{Read: c.cfg.Handler.Read(b.Read.Export)}
	case *pb.Push_ReleaseOwn:
		rep.Body = &pb.ReplyRequest_ReleaseOwn{ReleaseOwn: c.cfg.Handler.ReleaseOwn(b.ReleaseOwn.Export, b.ReleaseOwn.ByImport)}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.cl.Reply(ctx, rep); err != nil {
		c.lg.Warn("cannot answer the fabric", "err", err)
	}
}

// detachIf ends the attachment if the fabric does not know the session any more (it started again, or the stream was lost).
func (c *Client) detachIf(stale bool) {
	if !stale {
		return
	}
	c.cancelMu.Lock()
	cancel := c.cancelAt
	c.cancelMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Client) sess() (uint64, error) {
	s := c.session.Load()
	if s == 0 {
		return 0, ErrNotAttached
	}
	return s, nil
}

// notAttached turns the gRPC error of a call into ErrNotAttached when the fabric has lost the session.
func (c *Client) wrap(err error) error {
	if err == nil {
		return nil
	}
	if status.Code(err) == codes.FailedPrecondition {
		c.detachIf(true)
		return ErrNotAttached
	}
	return err
}

// Resolve asks what a handle names.
func (c *Client) Resolve(ctx context.Context, handle string) (*pb.ResolveResponse, error) {
	s, err := c.sess()
	if err != nil {
		return nil, err
	}
	r, err := c.cl.Resolve(ctx, &pb.ResolveRequest{Session: s, Handle: handle})
	if err != nil {
		return nil, c.wrap(err)
	}
	if r.Outcome == pb.Outcome_OUTCOME_NOT_ATTACHED {
		c.detachIf(true)
		return nil, ErrNotAttached
	}
	return r, nil
}

// Reserve reserves the links for the transfer of an export into this device.
func (c *Client) Reserve(ctx context.Context, handle string, timeScale float64) (*pb.ReserveResponse, error) {
	s, err := c.sess()
	if err != nil {
		return nil, err
	}
	r, err := c.cl.Reserve(ctx, &pb.ReserveRequest{Session: s, Handle: handle, TimeScale: timeScale})
	if err != nil {
		return nil, c.wrap(err)
	}
	if r.Outcome == pb.Outcome_OUTCOME_NOT_ATTACHED {
		c.detachIf(true)
		return nil, ErrNotAttached
	}
	return r, nil
}

// Fetch reads the content of the export when the transfer has ended. instance is the one that made the reservation.
func (c *Client) Fetch(ctx context.Context, instance, transfer uint64) (*pb.FetchResponse, error) {
	s, err := c.sess()
	if err != nil {
		return nil, err
	}
	r, err := c.cl.Fetch(ctx, &pb.FetchRequest{Session: s, Transfer: transfer, Instance: instance})
	if err != nil {
		return nil, c.wrap(err)
	}
	if r.Outcome == pb.Outcome_OUTCOME_NOT_ATTACHED {
		c.detachIf(true)
		return nil, ErrNotAttached
	}
	return r, nil
}

// Finish ends a reservation; released says that the export was released. instance is the one that made the reservation.
func (c *Client) Finish(ctx context.Context, instance, transfer uint64, kind pb.FinishKind, release bool) (released bool, err error) {
	s, err := c.sess()
	if err != nil {
		return false, err
	}
	r, err := c.cl.Finish(ctx, &pb.FinishRequest{Session: s, Transfer: transfer, Kind: kind, Release: release, Instance: instance})
	if err != nil {
		return false, c.wrap(err)
	}
	return r.Released, nil
}

// Release forwards the release of exports named by handles. notReached counts the handles that could not be delivered to the device
// that owns the export: the export is still open.
func (c *Client) Release(ctx context.Context, handles []string) (released, unknown, notReached uint32, err error) {
	s, err := c.sess()
	if err != nil {
		return 0, 0, 0, err
	}
	r, err := c.cl.Release(ctx, &pb.ReleaseRequest{Session: s, Handle: handles})
	if err != nil {
		return 0, 0, 0, c.wrap(err)
	}
	return r.Released, r.Unknown, r.NotReached, nil
}

// ExportsClosed tells the fabric that exports of this device are closed (all of the epoch, or the listed ones): the transfers that
// read them end. cut is the number of transfers that it ended.
func (c *Client) ExportsClosed(ctx context.Context, epoch uint64, all bool, ids []uint64) (cut uint32, err error) {
	s, err := c.sess()
	if err != nil {
		return 0, err
	}
	r, err := c.cl.ExportsClosed(ctx, &pb.ExportsClosedRequest{Session: s, Epoch: epoch, All: all, ExportId: ids})
	if err != nil {
		return 0, c.wrap(err)
	}
	return r.Cut, nil
}

// SetLink tells the fabric that the link went down or came up; aborted is the number of transfers that it cut.
func (c *Client) SetLink(ctx context.Context, up bool) (aborted uint32, err error) {
	s, err := c.sess()
	if err != nil {
		return 0, err
	}
	r, err := c.cl.SetLink(ctx, &pb.SetLinkRequest{Session: s, Up: up})
	if err != nil {
		return 0, c.wrap(err)
	}
	return r.Aborted, nil
}
