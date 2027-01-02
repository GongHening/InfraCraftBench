// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package server is the reference KVP server: one goroutine per connection
// that reads a frame, executes it and writes the response. Because a
// connection never reads while a write is blocked, a client that stops
// reading stops the server from reading too (backpressure), and per-connection
// memory is bounded by two bufio buffers plus one request and one response.
// Crash-recovery and replicated tasks, whose responses wait for the log or for
// the cluster, give the connection a second goroutine that writes them
// (durable.go, cluster.go), and bound the waiting responses explicitly instead.
package server

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"kvref/internal/engine"
	"kvref/internal/proto"
	"kvref/internal/replica"
)

type Config struct {
	Schema     *proto.Schema
	Engine     *engine.Engine
	Metrics    *Metrics
	ServerName string
	Log        *Logger
	// Durable, when set (crash-recovery tasks), blocks until the given log
	// sequence number is durable. Responses are held until then, while the
	// connection goes on reading (durable.go).
	Durable func(lsn uint64)
	// DurableLSN returns the highest durable LSN without blocking, and LastLSN the highest LSN the log has handed
	// out. Both are set with Durable; New refuses a configuration that has Durable without them.
	DurableLSN func() uint64
	LastLSN    func() uint64
	// Cluster, when set (replicated tasks), executes data operations: the
	// leader runs them through the replicated log, other nodes answer
	// NOT_LEADER (cluster.go).
	Cluster Cluster
}

type Server struct {
	cfg      Config
	ln       net.Listener
	ready    atomic.Bool
	draining atomic.Bool
	drainEnd atomic.Int64 // unix nanos
	mu       sync.Mutex
	conns    map[*conn]struct{}
	wg       sync.WaitGroup
	writes   *writeBudget // replicated and crash-recovery tasks
	dur      *durWait     // crash-recovery tasks: holds each response until it is durable
}

func New(cfg Config) *Server {
	s := &Server{cfg: cfg, conns: map[*conn]struct{}{}, writes: newWriteBudget(maxWriteBytes)}
	if cfg.Durable != nil && cfg.Cluster == nil {
		if cfg.DurableLSN == nil || cfg.LastLSN == nil {
			// Without them the first response that has to wait for the log would call a nil function.
			panic("server: Config.Durable needs Config.DurableLSN and Config.LastLSN")
		}
		s.dur = &durWait{durable: cfg.DurableLSN, wait: cfg.Durable, writes: s.writes}
	}
	return s
}

func (s *Server) Ready() bool { return s.ready.Load() }

// Listen binds the KVP port; readiness flips to true once it accepts.
func (s *Server) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

func (s *Server) Serve() {
	if s.dur != nil {
		go s.dur.run() // not in New: the log it reads is not open before recovery has finished
	}
	s.ready.Store(true)
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			if s.draining.Load() {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			s.cfg.Log.Error("accept failed", "err", err.Error())
			time.Sleep(10 * time.Millisecond)
			continue
		}
		c := &conn{s: s, nc: nc}
		s.cfg.Metrics.connections.Add(1)
		s.mu.Lock()
		if s.draining.Load() {
			s.mu.Unlock()
			s.cfg.Metrics.connections.Add(-1)
			nc.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go c.run()
	}
}

// Shutdown implements REQ-F1-OPS-001: stop accepting, answer every request
// frame already received, close connections, all within timeout.
func (s *Server) Shutdown(timeout time.Duration) {
	s.ready.Store(false)
	end := time.Now().Add(timeout)
	s.drainEnd.Store(end.UnixNano())
	s.mu.Lock()
	s.draining.Store(true)
	s.ln.Close()
	for c := range s.conns {
		// Keep reading what clients already sent for up to 1 s, then stop.
		c.nc.SetReadDeadline(time.Now().Add(time.Second))
		c.nc.SetWriteDeadline(end)
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Until(end)):
		s.cfg.Log.Warn("shutdown deadline reached with connections still open")
	}
}

type conn struct {
	s       *Server
	nc      net.Conn
	br      *bufio.Reader
	bw      *bufio.Writer
	pending []pendingMetric // volatile responses waiting for the socket
	hello   bool
	granted uint64
	lsn     uint64    // LSN the response being built depends on
	held    int       // write budget the response being built gives back when its LSN is durable
	out     *outQueue // crash-recovery and replicated tasks: responses are written by another goroutine
	w       proto.Writer
	hdr     [4 + proto.HeaderBytes]byte
	req     []byte // see body
}

var errClose = errors.New("close connection")

// The 64 KiB buffers of a connection come from pools: clients that reconnect
// often (a client whose request timed out opens a new connection) would
// otherwise make the server allocate and collect them for every connection.
// SCAN pages, up to 2 MiB each, come from a pool too, so that a connection
// that has sent one SCAN does not hold the memory of a page until it closes.
var (
	readerPool = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 64<<10) }}
	writerPool = sync.Pool{New: func() any { return bufio.NewWriterSize(nil, 64<<10) }}
	pagePool   = sync.Pool{New: func() any { return new(proto.Writer) }}
)

func getReader(r io.Reader) *bufio.Reader {
	br := readerPool.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

func putReader(br *bufio.Reader) {
	br.Reset(nil)
	readerPool.Put(br)
}

func getWriter(w io.Writer) *bufio.Writer {
	bw := writerPool.Get().(*bufio.Writer)
	bw.Reset(w)
	return bw
}

func putWriter(bw *bufio.Writer) {
	bw.Reset(nil)
	writerPool.Put(bw)
}

func (c *conn) run() {
	defer func() {
		c.s.cfg.Metrics.connections.Add(-1)
		c.s.mu.Lock()
		delete(c.s.conns, c)
		c.s.mu.Unlock()
		c.s.wg.Done()
		putReader(c.br)
		if c.bw != nil {
			putWriter(c.bw)
		}
	}()
	c.br = getReader(c.nc)
	if c.s.cfg.Cluster != nil || c.s.dur != nil {
		c.out = newOutQueue(c) // its goroutine writes the responses, through a buffer of its own
	} else {
		c.bw = getWriter(c)
	}
	if c.s.draining.Load() {
		c.nc.SetReadDeadline(time.Now())
	}
	for {
		if err := c.serveOne(); err == nil {
			continue
		}
		// errClose, EOF, resets and drain deadlines all end the connection the same way.
		c.flush()
		if c.out != nil {
			c.out.finish() // every request read so far gets its response first
		}
		c.lingerClose()
		return
	}
}

// fill makes sure n bytes can be read, flushing buffered responses before a
// read could block (pipelined clients must not wait on our batching).
func (c *conn) fill(n int) {
	if c.br.Buffered() < n {
		c.flush()
	}
}

// flush writes the buffered responses (the reader of a task whose responses
// are written by another goroutine has none).
func (c *conn) flush() {
	if c.bw != nil {
		c.bw.Flush()
	}
}

type pendingMetric struct {
	start                 time.Time
	op, status, remaining int
}

// Write sits below the volatile connection's bufio.Writer. A write can
// finish several responses and only part of another, even on error.
func (c *conn) Write(p []byte) (int, error) {
	n, err := c.nc.Write(p)
	at, left, finished := time.Now(), n, 0
	for i := range c.pending {
		m := &c.pending[i]
		if m.remaining > left {
			m.remaining -= left
			break
		}
		left -= m.remaining
		c.s.cfg.Metrics.Response(m.op, m.status, at.Sub(m.start))
		finished++
	}
	copy(c.pending, c.pending[finished:])
	c.pending = c.pending[:len(c.pending)-finished]
	return n, err
}

// emit queues one response frame and its optional trailing value.
func (c *conn) emit(frame, extra []byte) {
	if c.out != nil {
		c.out.push(frame, extra)
		return
	}
	_, err := c.bw.Write(frame)
	if err == nil && extra != nil {
		_, err = c.bw.Write(extra)
	}
	if err != nil {
		c.pending = nil // the writer cannot complete any more responses
	}
}

// answer queues the response to a request and counts it. With a log the response waits in durWait until everything
// it observed is durable, so a crash can never undo something a client has seen, and the reader does not wait with
// it; it is counted, with the time it has taken, when it leaves (observability.md: handed to the socket).
func (c *conn) answer(op, st int, t0 time.Time, frame, extra []byte) {
	if c.s.cfg.Cluster == nil && c.s.dur == nil {
		// Register before either Write, which may flush or bypass the buffer.
		c.pending = append(c.pending, pendingMetric{t0, op, st, len(frame) + len(extra)})
		c.emit(frame, extra)
		return
	}
	if c.s.dur == nil {
		c.emit(frame, extra)
		c.s.cfg.Metrics.Response(op, st, time.Since(t0))
		return
	}
	lsn, held := c.lsn, c.held
	c.lsn, c.held = 0, 0
	c.s.dur.respond(c.out, frame, extra, lsn, held, op, st, t0)
}

func (c *conn) readFull(b []byte) error {
	c.fill(len(b))
	_, err := io.ReadFull(c.br, b)
	return err
}

// body returns memory for a request body of n bytes. It is the connection's own, used for one request after the other,
// if nothing refers to the request once it is answered: the engine then copies every value that fits (engine.Owns),
// and no other goroutine works on the request.
func (c *conn) body(n int) []byte {
	if c.out != nil || !c.s.cfg.Engine.Owns(n) {
		return make([]byte, n)
	}
	if cap(c.req) < n {
		c.req = make([]byte, n)
	}
	return c.req[:n]
}

func (c *conn) serveOne() error {
	sc := c.s.cfg.Schema
	if c.out != nil {
		c.out.waitRoom() // backpressure (REQ-F1-RES-003)
	}
	hdr := c.hdr[:]
	if err := c.readFull(hdr[:4]); err != nil {
		return err
	}
	plen := sc.PayloadLen(binary.BigEndian.Uint32(hdr[:4]))
	if plen < proto.HeaderBytes {
		return errClose
	}
	if err := c.readFull(hdr[4:]); err != nil {
		return err
	}
	magic := binary.BigEndian.Uint16(hdr[4:])
	version := hdr[6]
	opcode := hdr[7]
	flags := binary.BigEndian.Uint16(hdr[8:])
	rid := binary.BigEndian.Uint64(hdr[10:])
	if magic != sc.Magic {
		return errClose
	}
	label := c.opLabel(opcode)
	if plen > int64(sc.MaxFrame) {
		c.errorResp(label, opcode, rid, proto.StFrameTooLarge, "frame too large", time.Now())
		return errClose
	}
	body := c.body(int(plen) - proto.HeaderBytes)
	if err := c.readFull(body); err != nil {
		return err
	}
	t0 := time.Now()
	op := sc.OpByCode[opcode]

	if !c.hello {
		if opcode&sc.RespBit != 0 || op != proto.OpHello {
			c.errorResp(label, opcode, rid, proto.StBadRequest, "first frame must be HELLO", t0)
			return errClose
		}
		if flags != 0 {
			c.errorResp(label, opcode, rid, proto.StBadRequest, "undefined flag bits", t0)
			return errClose
		}
		return c.handleHello(opcode, rid, body, t0)
	}
	switch {
	case opcode&sc.RespBit != 0:
		c.errorResp(label, opcode, rid, proto.StBadRequest, "response opcode in a request", t0)
		return nil
	case op < 0:
		c.errorResp(label, opcode, rid, proto.StUnsupported, "unknown opcode", t0)
		return nil
	case op != proto.OpHello && version != 1:
		c.errorResp(label, opcode, rid, proto.StBadRequest, "wrong protocol version", t0)
		return nil
	case flags&^sc.FlagAll[op] != 0:
		c.errorResp(label, opcode, rid, proto.StBadRequest, "undefined flag bits", t0)
		return nil
	}
	need := sc.OpCap[op]
	for mask, capMask := range sc.FlagCap[op] {
		if flags&mask != 0 {
			need |= capMask
		}
	}
	if need&^c.granted != 0 {
		c.errorResp(label, opcode, rid, proto.StUnsupported, "capability not granted", t0)
		return nil
	}
	r := &proto.Reader{B: body}
	switch op {
	case proto.OpHello:
		c.errorResp(label, opcode, rid, proto.StBadRequest, "repeated HELLO", t0)
	case proto.OpPing:
		if !r.Done() {
			c.errorResp(label, opcode, rid, proto.StBadRequest, "malformed body", t0)
			return nil
		}
		c.okResp(op, opcode, rid, t0, nil)
	case proto.OpGet:
		key := r.Bytes()
		if !r.Done() {
			c.errorResp(label, opcode, rid, proto.StBadRequest, "malformed body", t0)
			return nil
		}
		if st := c.checkKey(key); st != proto.StOK {
			c.errorResp(label, opcode, rid, st, "invalid key", t0)
			return nil
		}
		if c.s.cfg.Cluster != nil {
			c.clusterRead(op, opcode, rid, len(body), t0, func(cw *conn) { cw.get(op, opcode, rid, t0, key) })
			return nil
		}
		c.get(op, opcode, rid, t0, key)
	case proto.OpPut:
		key := r.Bytes()
		val := r.Bytes()
		cond := flags&sc.FlagMasks[op]["CONDITIONAL"] != 0
		ttlFlag := flags&sc.FlagMasks[op]["TTL"] != 0
		sess := flags&sc.FlagMasks[op]["SESSION"] != 0 // replicated tasks only
		var expected, ttl, clientID, seq uint64
		if cond {
			expected = r.U64()
		}
		if ttlFlag {
			ttl = r.U64()
		}
		if sess {
			clientID, seq = r.U64(), r.U64()
		}
		if !r.Done() {
			c.errorResp(label, opcode, rid, proto.StBadRequest, "malformed body", t0)
			return nil
		}
		st := c.checkKey(key)
		if st == proto.StOK || st == proto.StBadRequest {
			if len(val) > sc.ValueMax {
				st = proto.StValueTooLarge
			}
		}
		if st == proto.StOK && ttlFlag && ttl == 0 {
			st = proto.StBadRequest
		}
		if st == proto.StOK && sess && (clientID == 0 || seq == 0) {
			st = proto.StBadRequest
		}
		if st != proto.StOK {
			c.errorResp(label, opcode, rid, st, "invalid field", t0)
			return nil
		}
		if c.s.cfg.Cluster != nil {
			c.clusterWrite(op, opcode, rid, len(body), t0,
				replica.EncodePut(key, val, cond, expected, ttl, sess, clientID, seq))
			return nil
		}
		held := c.reserveWrite(len(key) + len(val))
		ver, res, lsn := c.s.cfg.Engine.Put(key, val, cond, expected, ttl)
		c.setWritten(lsn, held, res)
		c.writeResult(op, opcode, rid, t0, ver, res)
	case proto.OpDelete:
		key := r.Bytes()
		cond := flags&sc.FlagMasks[op]["CONDITIONAL"] != 0
		sess := flags&sc.FlagMasks[op]["SESSION"] != 0 // replicated tasks only
		var expected, clientID, seq uint64
		if cond {
			expected = r.U64()
		}
		if sess {
			clientID, seq = r.U64(), r.U64()
		}
		if !r.Done() {
			c.errorResp(label, opcode, rid, proto.StBadRequest, "malformed body", t0)
			return nil
		}
		st := c.checkKey(key)
		if st == proto.StOK && sess && (clientID == 0 || seq == 0) {
			st = proto.StBadRequest
		}
		if st != proto.StOK {
			c.errorResp(label, opcode, rid, st, "invalid key", t0)
			return nil
		}
		if c.s.cfg.Cluster != nil {
			c.clusterWrite(op, opcode, rid, len(body), t0, replica.EncodeDelete(key, cond, expected, sess, clientID, seq))
			return nil
		}
		held := c.reserveWrite(len(key))
		ver, res, lsn := c.s.cfg.Engine.Delete(key, cond, expected)
		c.setWritten(lsn, held, res)
		c.writeResult(op, opcode, rid, t0, ver, res)
	case proto.OpScan:
		c.handleScan(op, opcode, rid, r, t0)
	case proto.OpStats:
		if !r.Done() {
			c.errorResp(label, opcode, rid, proto.StBadRequest, "malformed body", t0)
			return nil
		}
		live, used, capacity := c.s.cfg.Engine.Stats()
		c.lsn = c.lastLSN() // the numbers count the writes the log was handed, durable or not
		conns := c.s.cfg.Metrics.connections.Load()
		c.okResp(op, opcode, rid, t0, func(w *proto.Writer) {
			w.U64(uint64(live))
			w.U64(uint64(used))
			w.U64(uint64(capacity))
			w.U64(uint64(conns))
		})
	}
	return nil
}

func (c *conn) handleHello(opcode uint8, rid uint64, body []byte, t0 time.Time) error {
	sc := c.s.cfg.Schema
	r := &proto.Reader{B: body}
	minV := r.U8()
	maxV := r.U8()
	caps := r.U64()
	name := r.Bytes()
	if !r.Done() || len(name) > sc.NameMax {
		c.errorResp(proto.OpHello, opcode, rid, proto.StBadRequest, "malformed HELLO", t0)
		return errClose
	}
	if minV > 1 || maxV < 1 {
		c.errorResp(proto.OpHello, opcode, rid, proto.StUnsupported, "no common protocol version", t0)
		return errClose
	}
	c.hello = true
	c.granted = caps & sc.CapMask
	c.okResp(proto.OpHello, opcode, rid, t0, func(w *proto.Writer) {
		w.U8(1)
		w.U64(c.granted)
		w.U32(uint32(sc.MaxFrame))
		w.Str(c.s.cfg.ServerName)
	})
	return nil
}

// checkKey returns StOK, StKeyTooLarge or StBadRequest (empty key).
func (c *conn) checkKey(key []byte) int {
	switch {
	case len(key) > c.s.cfg.Schema.KeyMax:
		return proto.StKeyTooLarge
	case len(key) == 0:
		return proto.StBadRequest
	}
	return proto.StOK
}

// get executes a GET and answers it.
func (c *conn) get(op int, opcode uint8, rid uint64, t0 time.Time, key []byte) {
	sc, eng := c.s.cfg.Schema, c.s.cfg.Engine
	var fixed []byte // a value that never changes, written from where the engine has it
	res, lsn := eng.Read(key, func(ver uint64, val []byte) {
		c.w.B = c.w.B[:0]
		start := sc.BeginFrame(&c.w, opcode|sc.RespBit, rid)
		c.w.U16(sc.StatusCode[proto.StOK])
		c.w.U64(ver)
		if eng.Owns(len(val)) {
			c.w.Bytes(val)
		} else {
			c.w.U32(uint32(len(val)))
			fixed = val
		}
		sc.EndFrame(&c.w, start, len(fixed))
	})
	c.lsn = lsn
	if res != engine.OK {
		c.errorResp(op, opcode, rid, proto.StNotFound, "", t0)
		return
	}
	c.answer(op, proto.StOK, t0, c.w.B, fixed)
}

const cursorTag = 0x01

func (c *conn) handleScan(op int, opcode uint8, rid uint64, r *proto.Reader, t0 time.Time) {
	sc := c.s.cfg.Schema
	start := r.Bytes()
	end := r.Bytes()
	limit := r.U32()
	cursor := r.Bytes()
	if !r.Done() {
		c.errorResp(op, opcode, rid, proto.StBadRequest, "malformed body", t0)
		return
	}
	if len(start) > sc.KeyMax || len(end) > sc.KeyMax || int(limit) < sc.ScanMin || int(limit) > sc.ScanMax ||
		len(cursor) > sc.CursorMax {
		c.errorResp(op, opcode, rid, proto.StBadRequest, "invalid field", t0)
		return
	}
	from := string(start)
	if len(cursor) > 0 {
		if len(cursor) < 2 || cursor[0] != cursorTag || len(cursor)-1 > sc.KeyMax {
			c.errorResp(op, opcode, rid, proto.StBadRequest, "invalid cursor", t0)
			return
		}
		if after := string(cursor[1:]) + "\x00"; after > from {
			from = after
		}
	}
	if c.s.cfg.Cluster != nil {
		c.clusterRead(op, opcode, rid, len(r.B), t0, func(cw *conn) {
			cw.scanPage(op, opcode, rid, t0, start, end, from, limit)
		})
		return
	}
	c.scanPage(op, opcode, rid, t0, start, end, from, limit)
}

// scanPage executes one SCAN page and answers it.
func (c *conn) scanPage(op int, opcode uint8, rid uint64, t0 time.Time, start, end []byte, from string, limit uint32) {
	sc := c.s.cfg.Schema
	w := pagePool.Get().(*proto.Writer)
	defer pagePool.Put(w)
	w.B = w.B[:0]
	frame := sc.BeginFrame(w, opcode|sc.RespBit, rid)
	w.U16(sc.StatusCode[proto.StOK])
	countAt := len(w.B)
	w.U32(0) // the number of entries, known at the end
	var count uint32
	var last string
	more := false
	if !(len(end) > 0 && string(end) <= string(start)) {
		// Header + Status + count + NextCursor (at most 1 + KeyMax) must also fit.
		budget := sc.MaxFrame - proto.HeaderBytes - 2 - 4 - 4 - (1 + sc.KeyMax)
		more, c.lsn = c.s.cfg.Engine.Scan(from, string(end), int(limit), budget, 4+8+4,
			func(key string, version uint64, value []byte) {
				w.Str(key)
				w.U64(version)
				w.Bytes(value)
				count++
				last = key
			})
	}
	binary.BigEndian.PutUint32(w.B[countAt:], count)
	if more {
		w.U32(uint32(1 + len(last)))
		w.U8(cursorTag)
		w.B = append(w.B, last...)
	} else {
		w.U32(0)
	}
	sc.EndFrame(w, frame, 0)
	c.answer(op, proto.StOK, t0, w.B, nil)
}

func (c *conn) writeResult(op int, opcode uint8, rid uint64, t0 time.Time, ver uint64, res engine.Result) {
	switch res {
	case engine.OK:
		c.okResp(op, opcode, rid, t0, func(w *proto.Writer) { w.U64(ver) })
	case engine.NotFound:
		c.errorResp(op, opcode, rid, proto.StNotFound, "", t0)
	case engine.VersionMismatch:
		c.errorResp(op, opcode, rid, proto.StVersionMismatch, "version mismatch", t0)
	case engine.NoSpace:
		c.errorResp(op, opcode, rid, proto.StNoSpace, "capacity exceeded", t0)
	default:
		c.errorResp(op, opcode, rid, proto.StInternal, "internal error", t0)
	}
}

func (c *conn) okResp(op int, opcode uint8, rid uint64, t0 time.Time, fields func(*proto.Writer)) {
	sc := c.s.cfg.Schema
	c.w.B = c.w.B[:0]
	start := sc.BeginFrame(&c.w, opcode|sc.RespBit, rid)
	c.w.U16(sc.StatusCode[proto.StOK])
	if fields != nil {
		fields(&c.w)
	}
	sc.EndFrame(&c.w, start, 0)
	c.answer(op, proto.StOK, t0, c.w.B, nil)
}

func (c *conn) errorResp(op int, opcode uint8, rid uint64, st int, msg string, t0 time.Time) {
	sc := c.s.cfg.Schema
	c.w.B = c.w.B[:0]
	start := sc.BeginFrame(&c.w, opcode|sc.RespBit, rid)
	c.w.U16(sc.StatusCode[st])
	c.w.Str(msg)
	sc.EndFrame(&c.w, start, 0)
	c.answer(op, st, t0, c.w.B, nil)
}

func (c *conn) opLabel(opcode uint8) int {
	if opcode&c.s.cfg.Schema.RespBit != 0 {
		return proto.OpUnknown
	}
	if op := c.s.cfg.Schema.OpByCode[opcode]; op >= 0 {
		return op
	}
	return proto.OpUnknown
}

// lingerClose half-closes, discards whatever the client still sends for a
// short while, then closes. Closing with unread input would send a RST, and
// the client could lose responses we already wrote.
func (c *conn) lingerClose() {
	if tc, ok := c.nc.(*net.TCPConn); ok {
		tc.CloseWrite()
		deadline := time.Now().Add(time.Second)
		if c.s.draining.Load() {
			if end := time.Unix(0, c.s.drainEnd.Load()); end.Before(deadline) {
				deadline = end
			}
		}
		tc.SetReadDeadline(deadline)
		io.Copy(io.Discard, io.LimitReader(c.nc, 64<<20))
	}
	c.nc.Close()
}
