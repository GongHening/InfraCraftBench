package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"infracraftbench/tools/internal/kvp"
	"infracraftbench/tools/internal/workload"
)

func testSchema() *kvp.Schema {
	return &kvp.Schema{MaxFrame: 4096, RespBit: 128, Opcode: map[string]uint8{"PUT": 1},
		OpName: map[uint8]string{1: "PUT", 2: "DELETE"}, StatusName: map[uint16]string{0: "OK"}}
}

func responseFrame(op byte, rid, version uint64) []byte {
	frame := make([]byte, 28)
	binary.BigEndian.PutUint32(frame, 24)
	frame[6], frame[7] = 1, op|128
	binary.BigEndian.PutUint64(frame[10:], rid)
	binary.BigEndian.PutUint64(frame[20:], version)
	return frame
}

func TestOpenWrongOperationAndLateRefusal(t *testing.T) {
	c := &conn{s: testSchema(), br: bufio.NewReader(bytes.NewReader(responseFrame(2, 7, 1))),
		inflight: map[uint64]*pending{7: {req: kvp.Request{Op: "PUT"}}}, sem: make(chan struct{}, 1), dead: make(chan struct{})}
	c.sem <- struct{}{}
	cl := newClassStats()
	sum := runSummary{Classes: map[string]*classStats{"PUT": cl}, ThresholdsMs: map[string]float64{"PUT": 5}}
	c.reader(func(p *pending, status string, done int64) {
		sum.answer("PUT", status, 5000001, []byte("wrong"), p.version)
		c.closing.Store(true)
	}, func(*pending, *kvp.Response) bool { return true })
	sum.answer("PUT", "OK", 5000000, []byte("right"), 2)
	sum.answer("PUT", "OVERLOADED", 5000001, []byte("late"), 9)
	if cl.Wrong != 1 || cl.Statuses["WRONG_RESPONSE"] != 1 || cl.Exceed != 2 || cl.ExceedNonOK != 2 ||
		sum.PutWitnessKey != "right" || sum.PutWitnessVersion != 2 {
		t.Fatal("wrong response or late refusal miscounted")
	}
}

func TestOpenCloseWhileWriterHasSlot(t *testing.T) {
	c := &conn{queue: make(chan *pending, 1), sem: make(chan struct{}, 1), bw: bufio.NewWriter(io.Discard)}
	c.queue <- &pending{}
	close(c.queue)
	writerHook = func(*pending) { c.closing.Store(true) }
	defer func() { writerHook = nil }()
	n := 0
	c.writer(func(*pending) { n++ })
	if n != 1 || len(c.inflight) != 0 {
		t.Fatal("request lost between queue and inflight map")
	}
}

func TestClosedBrokenConnectionAccounting(t *testing.T) {
	for _, mode := range []string{"write", "read", "unknown-rid", "wrong-op", "bad-version"} {
		t.Run(mode, func(t *testing.T) {
			local, remote := net.Pipe()
			defer remote.Close()
			if mode == "write" {
				remote.Close()
			} else {
				go func() {
					defer remote.Close()
					var header [4]byte
					if _, err := io.ReadFull(remote, header[:]); err != nil {
						return
					}
					if _, err := io.CopyN(io.Discard, remote, int64(binary.BigEndian.Uint32(header[:]))); err != nil {
						return
					}
					switch mode {
					case "unknown-rid":
						remote.Write(responseFrame(1, 17, 1))
					case "wrong-op":
						remote.Write(responseFrame(2, 1, 1))
					case "bad-version":
						remote.Write(responseFrame(1, 1, 0))
					}
				}()
			}
			c := &conn{nc: local, br: bufio.NewReader(local)}
			wl := &workload.Def{MaxInFlightPerConnection: 1, Mix: map[string]float64{"PUT": 1}}
			wl.Keyspace.Count = 1
			sum := &runSummary{Classes: map[string]*classStats{}, ThresholdsMs: map[string]float64{"PUT": 1}, LoaderOK: true}
			file := filepath.Join(t.TempDir(), "summary.json")
			err := runClosed(testSchema(), []*conn{c}, wl, [][]byte{[]byte("key")}, [][]byte{[]byte("value")},
				rand.New(rand.NewPCG(0, 1)), sum, 0, 1, file, time.Second, file+".clock")
			if err != nil {
				t.Fatal(err)
			}
			cl := sum.Classes["PUT"]
			var wrong int64
			if mode == "wrong-op" || mode == "bad-version" {
				wrong = 1
			}
			if sum.BrokenConns != 1 || cl.Timeouts != 1 || cl.Exceed < 1 || cl.Wrong != wrong ||
				cl.Count != 1+wrong || sum.Measured != cl.Count || sum.GoodRate != 0 || cl.Bound != nil {
				t.Fatalf("incorrect broken connection accounting %+v", cl)
			}
			raw, err := os.ReadFile(file + ".clock")
			var clock map[string]int64
			if err != nil || json.Unmarshal(raw, &clock) != nil || clock["start_ns"] != sum.MeasurementStart ||
				clock["end_ns"] != sum.MeasurementEnd || sum.MeasurementEnd-sum.MeasurementStart != 1e9 {
				t.Fatal("window clock did not match summary")
			}
		})
	}
}
