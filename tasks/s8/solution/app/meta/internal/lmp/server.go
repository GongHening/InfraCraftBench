// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package lmp

import (
	"bufio"
	"encoding/binary"
	"io"
	"log"
	"net"
	"syscall"
	"time"
)

// Handler serves one decoded request.
type Handler interface {
	Handle(op uint16, args Args) (status uint16, result []Value)
}

// MaxFrame bounds a request frame.
const MaxFrame = 32 << 20

// Serve accepts connections until the listener fails.
func Serve(ln net.Listener, h Handler) {
	for {
		c, err := ln.Accept()
		if err != nil {
			log.Printf("lmp: accept: %v", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		go serveConn(c, h)
	}
}

// An abandoned transport attempt can leave a complete frame in the receive
// buffer. Check the socket before dispatch so a paused server does not execute
// stale mutations when it resumes.
func clientConnected(c net.Conn) bool {
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return true
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return false
	}
	connected := false
	err = raw.Control(func(fd uintptr) {
		var sample [1]byte
		for {
			n, _, readErr := syscall.Recvfrom(int(fd), sample[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
			if readErr != syscall.EINTR {
				connected = n > 0 || readErr == syscall.EAGAIN || readErr == syscall.EWOULDBLOCK
				return
			}
		}
	})
	return err == nil && connected
}

func serveConn(c net.Conn, h Handler) {
	defer c.Close()
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	r := bufio.NewReaderSize(c, 64<<10)
	w := bufio.NewWriterSize(c, 64<<10)
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n < 10 || n > MaxFrame {
			return
		}
		frame := make([]byte, n)
		if _, err := io.ReadFull(r, frame); err != nil {
			return
		}
		if !clientConnected(c) {
			return
		}
		op := binary.BigEndian.Uint16(frame)
		id := binary.BigEndian.Uint64(frame[2:])
		status := uint16(5) // INVAL
		var result []Value
		value, rest, err := Decode(frame[10:], 0)
		if list, ok := value.([]Value); err == nil && ok && len(rest) == 0 {
			status, result = h.Handle(op, Args(list))
		}
		payload := Append(nil, result)
		out := make([]byte, 4, 16+len(payload))
		binary.BigEndian.PutUint32(out, uint32(12+len(payload)))
		out = binary.BigEndian.AppendUint16(out, op|0x8000)
		out = binary.BigEndian.AppendUint64(out, id)
		out = binary.BigEndian.AppendUint16(out, status)
		out = append(out, payload...)
		if _, err := w.Write(out); err != nil {
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}
