// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"kvref/internal/raft"
)

const (
	snapChunk       = 1 << 20
	snapIdleTimeout = 30 * time.Second
	snapDoneTimeout = 120 * time.Second
	// A received snapshot is made durable every recvSyncEvery bytes, not in
	// one sync after the last byte: a sync of a whole snapshot (hundreds of
	// MB) on storage that other nodes share holds up their log syncs, and so
	// every commit of the cluster, for a second or more. The receiver does
	// not read while it syncs, so the sender's snapshot connection waits up
	// to snapUserTimeout instead of the 3 s of the Raft streams.
	recvSyncEvery   = 32 << 20
	snapUserTimeout = int(2 * snapIdleTimeout / time.Millisecond)
)

// acceptLoop serves connections to the peer port: Raft message streams and
// snapshot transfers.
func (n *Node) acceptLoop() {
	for {
		c, err := n.ln.Accept()
		if err != nil {
			select {
			case <-n.stopc:
				return
			default:
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		go n.serveConn(c)
	}
}

func (n *Node) serveConn(c net.Conn) {
	defer c.Close()
	tunePeerConn(c)
	br := bufio.NewReaderSize(c, 256<<10)
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	kind, p, err := readFrame(br)
	if err != nil {
		return
	}
	switch kind {
	case frameHello:
		sender := string(p)
		if _, ok := n.info[sender]; !ok {
			return
		}
		c.SetReadDeadline(time.Time{}) // keepalives detect a dead peer
		// The payload buffer is reused: decodeMsg copies what it keeps.
		var buf []byte
		for {
			kind, p, nb, err := readFrameInto(br, buf)
			if buf = nb; cap(buf) > 8<<20 {
				buf = nil // a frame this large is rare: do not keep its buffer
			}
			if err != nil || kind != frameRaft {
				return
			}
			m, err := decodeMsg(p)
			if err != nil {
				n.log.Warn("bad peer message", "err", err.Error())
				return
			}
			if m.From != sender || m.To != n.self {
				return
			}
			select {
			case n.recvc <- m:
			case <-n.stopc:
				return
			}
		}
	case frameSnapHello:
		if len(p) < 25 || len(p) < 1+int(p[0])+24 {
			return
		}
		from := string(p[1 : 1+p[0]])
		if _, ok := n.info[from]; !ok {
			return
		}
		q := p[1+p[0]:]
		index, size := binary.BigEndian.Uint64(q[8:]), binary.BigEndian.Uint64(q[16:])
		ok := n.receiveSnapshot(c, br, from, index, size)
		c.SetWriteDeadline(time.Now().Add(5 * time.Second))
		res := byte(0)
		if ok {
			res = 1
		}
		c.Write(frame(frameSnapDone, []byte{res}))
	}
}

// startSnapshotSend sends the latest snapshot to a follower in the
// background and reports the result to the core.
func (n *Node) startSnapshotSend(to string) {
	if n.snapSending[to] {
		return
	}
	n.snapSending[to] = true
	term := n.r.HardState().Term
	go func() {
		err := n.sendSnapshot(to, term)
		if err != nil {
			n.log.Warn("snapshot transfer failed", "to", to, "err", err.Error())
		}
		n.ctrl(func() {
			delete(n.snapSending, to)
			n.r.ReportSnapshot(to, err == nil)
		})
	}()
}

func (n *Node) sendSnapshot(to string, term uint64) error {
	// A directory listing can also see a received file awaiting Raft's
	// decision. Send only a completed local snapshot or an accepted install.
	index := max(n.snapIndex.Load(), n.snapHanded.Load())
	if index == 0 {
		return errors.New("no snapshot to send")
	}
	f, err := os.Open(filepath.Join(n.cfg.DataDir, snapName(index)))
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	c, err := dialPeer(n.info[to].Peer, n.cfg.Group)
	if err != nil {
		return err
	}
	defer c.Close()
	setUserTimeout(c, snapUserTimeout)
	t0 := time.Now()
	hello := []byte{byte(len(n.self))}
	hello = append(hello, n.self...)
	hello = binary.BigEndian.AppendUint64(hello, term)
	hello = binary.BigEndian.AppendUint64(hello, index)
	hello = binary.BigEndian.AppendUint64(hello, uint64(st.Size()))
	c.SetWriteDeadline(time.Now().Add(snapIdleTimeout))
	if _, err := c.Write(frame(frameSnapHello, hello)); err != nil {
		return err
	}
	buf := make([]byte, snapChunk)
	fh := [5]byte{4: frameSnapData} // the frame header of every chunk
	for off := int64(0); off < st.Size(); {
		k, err := f.ReadAt(buf, off)
		if k == 0 && err != nil {
			return err
		}
		c.SetWriteDeadline(time.Now().Add(snapIdleTimeout))
		binary.BigEndian.PutUint32(fh[:], uint32(1+k))
		chunk := net.Buffers{fh[:], buf[:k]} // one writev: no copy of the chunk
		if _, err := chunk.WriteTo(c); err != nil {
			return err
		}
		off += int64(k)
	}
	c.SetReadDeadline(time.Now().Add(snapDoneTimeout))
	kind, p, err := readFrame(bufio.NewReader(c))
	if err != nil {
		return err
	}
	if kind != frameSnapDone || len(p) != 1 || p[0] != 1 {
		return errors.New("the follower refused the snapshot")
	}
	n.log.Info("snapshot sent", "to", to, "index", index, "bytes", st.Size(), "seconds", time.Since(t0).Seconds())
	return nil
}

// receiveSnapshot writes a snapshot streamed by the leader, verifies it,
// makes it durable and installs it. It reports whether the follower now has
// the snapshot's state (installed, or already ahead of it).
func (n *Node) receiveSnapshot(c net.Conn, br *bufio.Reader, from string, index, size uint64) bool {
	n.recvMu.Lock()
	defer n.recvMu.Unlock()
	// A second copy of an accepted install could replace the file that
	// the apply loop still needs and then unlink it when Raft refuses it.
	if index <= n.applied.Load() || index <= n.snapHanded.Load() {
		return true
	}
	dir := n.cfg.DataDir
	tmp := filepath.Join(dir, fmt.Sprintf("recv-%020d.tmp", index))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		n.log.Warn("snapshot receive failed", "err", err.Error())
		return false
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(tmp)
		}
	}()
	if err := copySnapshotData(c, br, f, size); err != nil {
		if !errors.Is(err, errSnapStream) {
			n.log.Warn("snapshot receive failed", "err", err.Error())
		}
		return false
	}
	if f.Close() != nil {
		return false
	}
	meta, err := readSnapshot(tmp, nil, nil)
	if err != nil || meta.Index != index {
		n.log.Warn("received snapshot is damaged", "from", from, "index", index)
		return false
	}
	// The log or a local snapshot may have caught up during the transfer.
	// Recheck under the publication lock so a refused transfer cannot replace
	// and then unlink a local snapshot at the same index.
	n.publishMu.Lock()
	defer n.publishMu.Unlock()
	if index <= n.applied.Load() || index <= n.snapHanded.Load() {
		return true
	}
	final := filepath.Join(dir, snapName(index))
	if renameSnapshot(tmp, final) != nil {
		return false
	}
	ok = true
	type installResult struct {
		installed bool
		caughtUp  bool
	}
	result := make(chan installResult, 1)
	if !n.ctrl(func() {
		installed := n.r.InstallSnapshot(raft.SnapMeta{Index: meta.Index, Term: meta.Term, Voters: meta.Voters})
		if installed {
			n.lastLogTs = max(n.lastLogTs, meta.Clock)
			n.applyHanded = meta.Index
			n.snapHanded.Store(meta.Index)
		}
		// A role change can also reject the transfer. Acknowledge it
		// only if the local log already covers the snapshot in that case.
		result <- installResult{installed: installed, caughtUp: n.r.Committed() >= meta.Index}
	}) {
		return false
	}
	select {
	case r := <-result:
		if !r.installed {
			os.Remove(final)
		}
		return r.installed || r.caughtUp
	case <-n.loopDone:
		return false
	}
}

// errSnapStream is a broken or malformed stream from the leader (not logged:
// the leader reports the failed transfer).
var errSnapStream = errors.New("bad snapshot stream")

type syncWriter interface {
	io.Writer
	Sync() error
}

// copySnapshotData copies the size bytes of a snapshot's data frames from br
// to f and makes them durable, syncing every recvSyncEvery bytes on the way.
func copySnapshotData(c interface{ SetReadDeadline(time.Time) error }, br *bufio.Reader, f syncWriter, size uint64) error {
	bw := bufio.NewWriterSize(f, 1<<20)
	var buf []byte
	var synced uint64
	for got := uint64(0); got < size; {
		c.SetReadDeadline(time.Now().Add(snapIdleTimeout))
		var kind byte
		var p []byte
		var err error
		kind, p, buf, err = readFrameInto(br, buf)
		// An empty data frame would renew the read deadline without progress.
		if err != nil || kind != frameSnapData || len(p) == 0 || got+uint64(len(p)) > size {
			return errSnapStream
		}
		if _, err := bw.Write(p); err != nil {
			return err
		}
		got += uint64(len(p))
		if got-synced >= recvSyncEvery {
			if err := bw.Flush(); err != nil {
				return err
			}
			if err := f.Sync(); err != nil {
				return err
			}
			synced = got
		}
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	return f.Sync()
}
