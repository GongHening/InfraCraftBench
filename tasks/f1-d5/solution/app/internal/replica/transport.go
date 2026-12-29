// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"time"

	"kvref/internal/raft"
)

// The peer transport: every node listens on its peer port, and keeps one
// outgoing connection to every other node of the inventory for Raft
// messages (one direction each; replies travel on the other node's
// connection). Snapshots travel on connections of their own, so that a
// long transfer never delays heartbeats.
//
// Frames are len u32 | kind u8 | payload. A connection starts with a hello
// frame naming the sender. Messages to a node that is unreachable are
// dropped once its queue is full: Raft retransmits what matters.
const (
	frameHello     = 1 // payload: sender name
	frameRaft      = 2 // payload: one message
	frameSnapHello = 3 // payload: sender name | term u64 | index u64 | size u64
	frameSnapData  = 4 // payload: file bytes
	frameSnapDone  = 5 // payload: ok u8

	maxFrame     = 64 << 20
	peerQueue    = 4096
	dialTimeout  = 500 * time.Millisecond
	writeTimeout = 3 * time.Second
	// tcpUserTimeout bounds how long sent data may stay unacknowledged
	// before the kernel drops the connection, so that a connection that
	// went dead in a partition is replaced as soon as the partition heals.
	tcpUserTimeout = 3000
)

type peer struct {
	name, addr string
	q          chan []byte
	stopc      chan struct{}
	security   *tls.Config
}

func newPeer(name, addr string, hello []byte, stopc chan struct{}, security *tls.Config) *peer {
	p := &peer{name: name, addr: addr, q: make(chan []byte, peerQueue), stopc: stopc, security: security}
	go p.run(hello)
	return p
}

// send queues an encoded frame; it is dropped if the queue is full.
func (p *peer) send(frame []byte) {
	select {
	case p.q <- frame:
	default:
	}
}

func dialPeer(addr string, security *tls.Config) (net.Conn, error) {
	var c net.Conn
	var err error
	if security == nil {
		c, err = net.DialTimeout("tcp", addr, dialTimeout)
	} else {
		c, err = tls.DialWithDialer(&net.Dialer{Timeout: dialTimeout}, "tcp", addr, security)
	}
	if err != nil {
		return nil, err
	}
	tunePeerConn(c)
	return c, nil
}

func tunePeerConn(c net.Conn) {
	if secured, ok := c.(*tls.Conn); ok {
		c = secured.NetConn()
	}
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	tc.SetNoDelay(true)
	tc.SetKeepAlive(true)
	tc.SetKeepAlivePeriod(2 * time.Second)
	setUserTimeout(c, tcpUserTimeout)
}

// setUserTimeout sets TCP_USER_TIMEOUT, in milliseconds, on a TCP connection.
func setUserTimeout(c net.Conn, ms int) {
	if secured, ok := c.(*tls.Conn); ok {
		c = secured.NetConn()
	}
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	if rc, err := tc.SyscallConn(); err == nil {
		rc.Control(func(fd uintptr) {
			syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, 0x12 /* TCP_USER_TIMEOUT */, ms)
		})
	}
}

// run keeps a connection to the peer and writes the queued frames to it,
// reconnecting with a short backoff after any failure.
func (p *peer) run(hello []byte) {
	backoff := 50 * time.Millisecond
	var retry [][]byte // frames of a batch whose write failed: sent again first
	for !p.stopped() {
		c, err := dialPeer(p.addr, p.security)
		if err != nil {
			select {
			case <-time.After(backoff):
			case <-p.stopc:
				return
			}
			backoff = min(2*backoff, 500*time.Millisecond)
			continue
		}
		backoff = 50 * time.Millisecond
		retry = p.pump(c, hello, retry)
		c.Close()
	}
}

func (p *peer) stopped() bool {
	select {
	case <-p.stopc:
		return true
	default:
		return false
	}
}

// pump writes queued frames to c, in batches, until the connection fails;
// it returns the frames of the batch that failed.
func (p *peer) pump(c net.Conn, hello []byte, retry [][]byte) [][]byte {
	c.SetWriteDeadline(time.Now().Add(writeTimeout))
	if _, err := c.Write(hello); err != nil { // at once: the receiver waits for it with a deadline
		return retry
	}
	// The peer never writes on this connection: a read returns only when
	// the connection dies, so a dead idle connection is replaced before the
	// next message is lost on it.
	dead := make(chan struct{})
	go func() {
		io.Copy(io.Discard, c)
		close(dead)
	}()
	var vec [][]byte
	batch := retry
	for {
		if len(batch) == 0 {
			select {
			case f := <-p.q:
				batch = append(batch, f)
			case <-dead:
				return nil
			case <-p.stopc:
				return nil
			}
		}
		for size := 0; size < 4<<20; {
			select {
			case f := <-p.q:
				batch = append(batch, f)
				size += len(f)
				continue
			default:
			}
			break
		}
		// The frames go out as they are (one writev): copying them into a buffer of
		// their own would double the memory a batch of fetched entries takes.
		vec = append(vec[:0], batch...)
		out := net.Buffers(vec)
		c.SetWriteDeadline(time.Now().Add(writeTimeout))
		if _, err := out.WriteTo(c); err != nil {
			return batch
		}
		for i, f := range batch {
			putFrame(f)
			batch[i], vec[i] = nil, nil
		}
		batch = batch[:0]
	}
}

// bigFrames recycles the frames of a megabyte or more once they are written:
// a node that serves fetches would otherwise allocate and collect one per fetch.
var bigFrames sync.Pool

const bigFrame = 1 << 20

// getFrame returns an empty buffer for a frame of up to n bytes, a recycled
// one if there is one of about that size.
func getFrame(n int) []byte {
	if p, ok := bigFrames.Get().(*[]byte); ok && cap(*p) >= n && cap(*p) <= 2*n {
		return (*p)[:0]
	}
	return make([]byte, 0, n)
}

// putFrame gives back a frame nobody uses any more.
func putFrame(b []byte) {
	if cap(b) >= bigFrame {
		bigFrames.Put(&b)
	}
}

func frame(kind byte, payload []byte) []byte {
	b := make([]byte, 5, 5+len(payload))
	binary.BigEndian.PutUint32(b, uint32(1+len(payload)))
	b[4] = kind
	return append(b, payload...)
}

func readFrame(r *bufio.Reader) (byte, []byte, error) {
	kind, b, _, err := readFrameInto(r, nil)
	return kind, b, err
}

// readFrameInto reads a frame into buf (grown when it is too small) and
// returns its payload, which is valid until buf is used again, and the buffer.
func readFrameInto(r *bufio.Reader, buf []byte) (kind byte, payload, nbuf []byte, err error) {
	var h [5]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, buf, err
	}
	n := binary.BigEndian.Uint32(h[:])
	if n < 1 || n > maxFrame {
		return 0, nil, buf, errors.New("bad frame length")
	}
	if cap(buf) < int(n-1) {
		buf = make([]byte, n-1)
	}
	buf = buf[:n-1]
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, buf, err
	}
	return h[4], buf, buf, nil
}

// ---------------------------------------------------------------- message codec

func putStr(b []byte, s string) []byte {
	b = append(b, byte(len(s)))
	return append(b, s...)
}

// msgHead starts a frame of a Raft message: the frame header, the message
// fields and the number of entries n. The entries follow (appendEntry), then
// msgEnd completes the frame.
func msgHead(b []byte, m *raft.Message, n int) []byte {
	b = append(b, 0, 0, 0, 0, frameRaft, byte(m.Type))
	b = putStr(b, m.From)
	b = putStr(b, m.To)
	for _, v := range []uint64{m.Term, m.LogTerm, m.Index, m.Commit, m.Hint, m.Context} {
		b = binary.BigEndian.AppendUint64(b, v)
	}
	var flags byte
	if m.Reject {
		flags |= 1
	}
	if m.Full {
		flags |= 2
	}
	b = append(b, flags)
	return binary.BigEndian.AppendUint32(b, uint32(n))
}

func appendEntry(b []byte, e *raft.Entry) []byte {
	b = binary.BigEndian.AppendUint64(b, e.Index)
	b = binary.BigEndian.AppendUint64(b, e.Term)
	b = append(b, byte(e.Type))
	b = binary.BigEndian.AppendUint32(b, uint32(len(e.Data)))
	return append(b, e.Data...)
}

// msgEnd sets the length of a frame.
func msgEnd(b []byte) []byte {
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	return b
}

func encodeMsg(m *raft.Message) []byte {
	size := 80 + len(m.From) + len(m.To)
	for i := range m.Entries {
		size += 21 + len(m.Entries[i].Data)
	}
	b := msgHead(make([]byte, 0, size+5), m, len(m.Entries))
	for i := range m.Entries {
		b = appendEntry(b, &m.Entries[i])
	}
	return msgEnd(b)
}

var errMsg = errors.New("malformed message")

func decodeMsg(b []byte) (raft.Message, error) {
	var m raft.Message
	str := func() (string, bool) {
		if len(b) < 1 || len(b) < 1+int(b[0]) {
			return "", false
		}
		s := string(b[1 : 1+b[0]])
		b = b[1+b[0]:]
		return s, true
	}
	if len(b) < 1 {
		return m, errMsg
	}
	m.Type = raft.MsgType(b[0])
	b = b[1:]
	var ok1, ok2 bool
	m.From, ok1 = str()
	m.To, ok2 = str()
	if !ok1 || !ok2 || len(b) < 6*8+1+4 {
		return m, errMsg
	}
	vals := []*uint64{&m.Term, &m.LogTerm, &m.Index, &m.Commit, &m.Hint, &m.Context}
	for _, v := range vals {
		*v = binary.BigEndian.Uint64(b)
		b = b[8:]
	}
	m.Reject, m.Full = b[0]&1 != 0, b[0]&2 != 0
	n := binary.BigEndian.Uint32(b[1:])
	b = b[5:]
	if n > 1<<20 {
		return m, errMsg
	}
	if n > 0 {
		m.Entries = make([]raft.Entry, n)
	}
	for i := range m.Entries {
		if len(b) < 21 {
			return m, errMsg
		}
		e := &m.Entries[i]
		e.Index = binary.BigEndian.Uint64(b)
		e.Term = binary.BigEndian.Uint64(b[8:])
		e.Type = raft.EntryType(b[16])
		l := int(binary.BigEndian.Uint32(b[17:]))
		if len(b) < 21+l {
			return m, errMsg
		}
		if l > 0 {
			// Each entry gets its own allocation: the state machine keeps
			// values, and a shared buffer would keep whole messages alive.
			e.Data = make([]byte, l)
			copy(e.Data, b[21:21+l])
		}
		b = b[21+l:]
	}
	if len(b) != 0 {
		return m, errMsg
	}
	return m, nil
}
