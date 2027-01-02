package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kvref/internal/proto"
	"kvref/internal/server"
)

func TestStandaloneKVPVersionOne(t *testing.T) {
	schemaPath := filepath.Join("..", "..", "task", "interfaces", "kvp.json")
	raw, err := os.ReadFile(schemaPath)
	if os.IsNotExist(err) {
		t.Skip("run solution/solve.sh over the starter to include the public protocol schema")
	}
	if err != nil {
		t.Fatal(err)
	}
	schema, err := proto.Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	client, peer := net.Pipe()
	done := make(chan struct{})
	t.Cleanup(func() {
		client.Close()
		peer.Close()
		<-done
	})
	if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	service := &Service{
		schema: schema,
		meters: server.NewMetrics("kv_", "op", "code", 5),
	}
	service.inv.Config.Capacity = 1 << 30
	go func() {
		defer close(done)
		service.serveKVP(peer, true)
	}()

	exchange := func(op byte, id uint64, body []byte) []byte {
		t.Helper()
		// Encode independently of the server codec, using the public D5 header.
		prefix := binary.BigEndian.AppendUint32(nil, uint32(14+len(body)))
		prefix = binary.BigEndian.AppendUint16(prefix, 19286)
		prefix = append(prefix, 1, op, 0, 0)
		prefix = binary.BigEndian.AppendUint64(prefix, id)
		if _, err := client.Write(append(prefix, body...)); err != nil {
			t.Fatal(err)
		}
		var length uint32
		if err := binary.Read(client, binary.BigEndian, &length); err != nil {
			t.Fatal(err)
		}
		if length < 16 || length > 1024 {
			t.Fatalf("unexpected frame length %d", length)
		}
		response := make([]byte, length)
		if _, err := io.ReadFull(client, response); err != nil {
			t.Fatal(err)
		}
		prefix[7] |= 0x80
		if !bytes.Equal(response[:14], prefix[4:18]) {
			t.Fatalf("wrong response header %x", response[:14])
		}
		if status := binary.BigEndian.Uint16(response[14:16]); status != 0 {
			t.Fatalf("opcode %d reported status %d", op, status)
		}
		return response[16:]
	}

	hello := binary.BigEndian.AppendUint64([]byte{1, 1}, 0x1f)
	hello = binary.BigEndian.AppendUint32(hello, 4)
	hello = append(hello, "test"...)
	reply := exchange(1, 1, hello)
	if len(reply) < 17 || reply[0] != 1 || binary.BigEndian.Uint64(reply[1:]) != 0x1f ||
		binary.BigEndian.Uint32(reply[9:]) != 2097152 ||
		int(binary.BigEndian.Uint32(reply[13:])) != len(reply)-17 {
		t.Fatalf("invalid HELLO reply %x", reply)
	}
	if reply := exchange(2, 2, nil); len(reply) != 0 {
		t.Fatalf("unexpected PING body %x", reply)
	}
	stats := exchange(32, 3, nil)
	wantStats := binary.BigEndian.AppendUint64(make([]byte, 16), 1<<30)
	wantStats = binary.BigEndian.AppendUint64(wantStats, 0)
	if !bytes.Equal(stats, wantStats) {
		t.Fatalf("invalid empty STATS body %x", stats)
	}
}

func TestWrongShardResponseIsCounted(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "task", "interfaces", "kvp.json"))
	if os.IsNotExist(err) {
		t.Skip("run solution/solve.sh over the starter to include the public protocol schema")
	}
	if err != nil {
		t.Fatal(err)
	}
	schema, err := proto.Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{schema: schema, self: Host{ID: "n1"}, meters: server.NewMetrics("kv_", "op", "code", 5)}
	table := Table{Epoch: 7, QuotaReady: true, Shards: []Shard{{ID: "s0", Replicas: []string{"n2"}, Leader: "n2"}}}
	service.table.Store(&table)
	service.hosts = map[string]Host{"n2": {Address: "192.0.2.2"}, "catalog": {}}
	service.controls = []string{"catalog"}
	attachScanPeer(t, service, "catalog", resumedScanPeer{table: table})
	client, peer := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		service.serveKVP(peer, false)
	}()
	frame := func(op byte, body []byte) {
		t.Helper()
		request := binary.BigEndian.AppendUint32(nil, uint32(14+len(body)))
		request = append(binary.BigEndian.AppendUint16(request, 19286), 1, op, 0, 0)
		request = append(binary.BigEndian.AppendUint64(request, 1), body...)
		if _, err := client.Write(request); err != nil {
			t.Fatal(err)
		}
		var length uint32
		if err := binary.Read(client, binary.BigEndian, &length); err != nil {
			t.Fatal(err)
		}
		if _, err := io.CopyN(io.Discard, client, int64(length)); err != nil {
			t.Fatal(err)
		}
	}
	frame(1, append(binary.BigEndian.AppendUint64([]byte{1, 1}, 0x1f), 0, 0, 0, 0))
	frame(16, []byte{0, 0, 0, 1, 'k'})
	client.Close()
	<-done
	var text bytes.Buffer
	service.meters.Write(&text, schema, 0, 0)
	if want := "kv_requests_total{op=\"GET\",code=\"WRONG_SHARD\"} 1\n"; !bytes.Contains(text.Bytes(), []byte(want)) {
		t.Fatalf("missing %q in\n%s", want, text.String())
	}
}

func TestShutdownAnswersArrivedRequests(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "task", "interfaces", "kvp.json"))
	if os.IsNotExist(err) {
		t.Skip("run solution/solve.sh over the starter to include the public protocol schema")
	}
	if err != nil {
		t.Fatal(err)
	}
	schema, err := proto.Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{schema: schema, bind: "127.0.0.1", kvConns: make(map[net.Conn]struct{}),
		meters: server.NewMetrics("kv_", "op", "code", 5)}
	if err := service.listen("0", true); err != nil {
		t.Fatal(err)
	}
	client, err := net.Dial("tcp", service.listeners[0].Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	frame := func(op byte, id uint64, body []byte) []byte {
		b := binary.BigEndian.AppendUint32(nil, uint32(14+len(body)))
		b = append(binary.BigEndian.AppendUint16(b, 19286), 1, op, 0, 0)
		return append(binary.BigEndian.AppendUint64(b, id), body...)
	}
	receive := func() error {
		var length uint32
		if err := binary.Read(client, binary.BigEndian, &length); err != nil {
			return err
		}
		_, err := io.CopyN(io.Discard, client, int64(length))
		return err
	}
	client.SetDeadline(time.Now().Add(5 * time.Second))
	client.Write(frame(1, 1, append(binary.BigEndian.AppendUint64([]byte{1, 1}, 0x1f), 0, 0, 0, 0)))
	if err := receive(); err != nil {
		t.Fatal(err)
	}
	var requests []byte
	for id := uint64(2); id < 2002; id++ {
		requests = append(requests, frame(2, id, nil)...)
	}
	if _, err := client.Write(requests); err != nil {
		t.Fatal(err)
	}
	// Keep a simulated refresh blocked until the last response and EOF.
	refreshDone := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		service.shutdown(nil, refreshDone, nil)
		close(stopped)
	}()
	defer func() {
		close(refreshDone)
		select {
		case <-stopped:
		case <-time.After(time.Second):
			t.Error("shutdown did not finish after refresh completed")
		}
	}()
	for i := 0; i < 2000; i++ {
		if err := receive(); err != nil {
			t.Fatalf("response %d: %v", i, err)
		}
	}
	if err := receive(); err != io.EOF {
		t.Fatalf("after the last response: %v", err)
	}
	select {
	case <-stopped:
		t.Fatal("shutdown exhausted its deadline before draining the connection")
	default:
	}
}

// A complete request can still be queued in the socket while the previous
// response is stalled. Keep the first response blocked past the read deadline.
type delayedHello struct {
	net.Conn
	writing  chan struct{}
	deadline chan time.Time
}

func (c *delayedHello) SetReadDeadline(at time.Time) error {
	err := c.Conn.SetReadDeadline(at)
	select {
	case c.deadline <- at:
	default:
	}
	return err
}

func (c *delayedHello) Write(p []byte) (int, error) {
	if p[7] == 0x81 {
		close(c.writing)
		select {
		case at := <-c.deadline:
			time.Sleep(time.Until(at) + time.Millisecond)
		case <-time.After(2 * time.Second):
			return 0, os.ErrDeadlineExceeded
		}
	}
	return c.Conn.Write(p)
}

func TestShutdownDrainsQueuedFramesAfterDelayedReply(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.SetDeadline(time.Now().Add(5 * time.Second))
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	conn := &delayedHello{peer, make(chan struct{}), make(chan time.Time, 1)}
	schema := &proto.Schema{Magic: 19286, MaxFrame: 2097152, RespBit: 128}
	schema.OpByCode[1], schema.OpByCode[2] = proto.OpHello, proto.OpPing
	service := &Service{schema: schema, kvConns: map[net.Conn]struct{}{conn: {}},
		meters: server.NewMetrics("kv_", "op", "code", 5)}

	// One HELLO, two complete PINGs and a partial PING are already sent
	// before the server starts. Only the first three get responses.
	var requests proto.Writer
	start := schema.BeginFrame(&requests, 1, 1)
	requests.U8(1)
	requests.U8(1)
	requests.U64(0)
	requests.U32(0)
	schema.EndFrame(&requests, start, 0)
	for id := uint64(2); id <= 4; id++ {
		start := schema.BeginFrame(&requests, 2, id)
		schema.EndFrame(&requests, start, 0)
	}
	if _, err := client.Write(requests.B[:len(requests.B)-1]); err != nil {
		t.Fatal(err)
	}
	service.kvWG.Go(func() {
		defer conn.Close()
		service.serveKVP(conn, true)
	})
	select {
	case <-conn.writing:
	case <-time.After(time.Second):
		t.Fatal("HELLO reply did not start")
	}
	service.drainClients()
	for id := uint64(1); id <= 3; id++ {
		var header [20]byte
		if _, err := io.ReadFull(client, header[:]); err != nil {
			t.Fatalf("missing reply %d: %v", id, err)
		}
		if binary.BigEndian.Uint64(header[10:]) != id || binary.BigEndian.Uint16(header[18:]) != 0 {
			t.Fatalf("wrong reply for %d: %x", id, header)
		}
		if _, err := io.CopyN(io.Discard, client, int64(binary.BigEndian.Uint32(header[:]))-16); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("expected EOF on partial request, got %v", err)
	}
}
