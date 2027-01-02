package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net"
	"testing"
	"time"

	"infracraftbench/tools/internal/kvp"
	"infracraftbench/tools/internal/workload"
)

func readRequest(c net.Conn) []byte {
	var size uint32
	if err := binary.Read(c, binary.BigEndian, &size); err != nil {
		return nil
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(c, buf); err != nil {
		return nil
	}
	return buf
}

func TestHistoryStdinStop(t *testing.T) {
	for _, stopFirst := range []string{"stdin", "max-duration"} {
		st := newStopper()
		reader, writer := io.Pipe()
		defer reader.Close()
		done := make(chan struct{})
		go func() {
			st.stopOnEOF(reader)
			close(done)
		}()
		if _, err := writer.Write([]byte("alive")); err != nil || st.stopped() {
			t.Fatal("stopped before EOF", err)
		}
		if stopFirst == "max-duration" {
			st.stop("max-duration")
		}
		writer.Close()
		<-done
		if st.why() != stopFirst {
			t.Fatal(st.why())
		}
	}
}

func TestClusterHistoryDefiniteError(t *testing.T) {
	for _, test := range []struct{ status, want string }{
		{"SESSION_EXPIRED", "fail"}, {"BAD_REQUEST", "fail"}, {"INTERNAL", "info"},
	} {
		t.Run(test.status, func(t *testing.T) {
			local, remote := net.Pipe()
			defer local.Close()
			defer remote.Close()
			go func() {
				if readRequest(remote) != nil {
					frame := responseFrame(1, 1, 0)
					binary.BigEndian.PutUint16(frame[18:], 1)
					remote.Write(frame)
				}
			}()
			s := testSchema()
			s.StatusName[1] = test.status
			s.Definite = map[string]bool{"SESSION_EXPIRED": true, "BAD_REQUEST": true}
			c := &clusterClient{s: s, nc: local, br: bufio.NewReader(local), addrs: []string{"member"},
				clientID: 1, seq: 1, attemptTO: time.Second, unexpected: map[string]int64{}}
			op := &histOp{f: "put", val: 42}
			h := &histConn{valBytes: 16}
			var b bytes.Buffer
			hw := &histWriter{w: bufio.NewWriter(&b)}
			counts := map[string]int64{}
			got := c.run(op, true, []string{"k"}, h, hw, time.Second, counts)
			if got != test.want || counts[test.want] != 1 || c.unexpected[test.status] != 1 {
				t.Fatalf("got %s, counts=%v, unexpected=%v", got, counts, c.unexpected)
			}
		})
	}
}

func TestClusterLoadBody(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		local, remote := net.Pipe()
		defer local.Close()
		defer remote.Close()
		go func() {
			put := readRequest(remote)
			const start = kvp.HeaderBytes + 4 + 16 + 4
			if len(put) < start+1024 {
				return
			}
			value := put[start : start+1024]
			remote.Write(responseFrame(1, 1, 1))
			if readRequest(remote) == nil {
				return
			}
			if corrupt {
				value[len(value)-1] ^= 1
			}
			frame := append(binary.BigEndian.AppendUint32(responseFrame(3, 2, 1), 1024), value...)
			binary.BigEndian.PutUint32(frame, uint32(len(frame)-4))
			remote.Write(frame)
		}()
		s := testSchema()
		s.OpName[3] = "GET"
		s.Opcode["GET"] = 3
		s.ResponseFields = map[string][]kvp.Field{
			"PUT": {{Type: "uint64"}}, "GET": {{Type: "uint64"}, {Type: "bytes"}},
		}
		var events []hevent
		hist := newSink(io.Discard, func(b []byte, e hevent) []byte {
			events = append(events, e)
			return b
		})
		wl := &workload.Def{}
		wl.Keyspace.KeyFormat = "k%015d"
		env := &loadEnv{s: s, wl: wl, valBytes: 1024, addrs: []string{"member"}, hist: hist, proto: &sampleLog{},
			cfg: &clusterLoadConfig{OpDeadline: time.Second, AttemptTO: time.Second}}
		c := &loadClient{env: env, nc: local, br: bufio.NewReader(local), statuses: map[string]int64{},
			clientID: 1, rng: rand.New(rand.NewPCG(1, 2))}
		for _, op := range []string{"PUT", "GET"} {
			if _, typ := c.runJob(&loadJob{op: op, sched: now(), id: 7}, 0); typ != "ok" {
				t.Fatal(typ)
			}
		}
		if err := hist.finish(); err != nil || len(events) != 4 {
			t.Fatal("incomplete history")
		}
		written, read := events[0].Value["v"], events[3].Value["v"]
		if (written != read) != corrupt {
			t.Fatalf("corrupt=%v: written=%v, read=%v", corrupt, written, read)
		}
	}
}
