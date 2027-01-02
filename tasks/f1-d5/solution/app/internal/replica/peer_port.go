// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"errors"
	"io"
	"net"
	"time"
)

// ServeGroups routes each connection once. The remainder of the stream uses
// the same framing as a group with its own listener, including snapshots.
func ServeGroups(listener net.Listener, lookup func(string) *Node) {
	for {
		c, err := listener.Accept()
		if err != nil {
			return
		}
		go func() {
			if err := routeGroup(c, lookup); err != nil {
				c.Close()
			}
		}()
	}
}

func routeGroup(c net.Conn, lookup func(string) *Node) error {
	c.SetDeadline(time.Now().Add(dialTimeout))
	var size [1]byte
	if _, err := io.ReadFull(c, size[:]); err != nil {
		return err
	}
	id := make([]byte, size[0])
	if _, err := io.ReadFull(c, id); err != nil {
		return err
	}
	node := lookup(string(id))
	if node == nil {
		return errors.New("no local member of group")
	}
	if _, err := c.Write([]byte{1}); err != nil {
		return err
	}
	c.SetDeadline(time.Time{})
	node.serveConn(c)
	return nil
}

// The acknowledgment distinguishes a missing group from a connected peer.
// A spare with no replica follows the normal reconnect backoff.
func joinGroup(c net.Conn, group string) error {
	if group == "" {
		return nil
	}
	c.SetDeadline(time.Now().Add(dialTimeout))
	if _, err := c.Write(putStr(nil, group)); err != nil {
		return err
	}
	var ack [1]byte
	if _, err := io.ReadFull(c, ack[:]); err != nil {
		return err
	}
	if ack[0] != 1 {
		return errors.New("group handshake failed")
	}
	return c.SetDeadline(time.Time{})
}
