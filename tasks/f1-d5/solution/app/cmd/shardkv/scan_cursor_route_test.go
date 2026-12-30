package main

import (
	"bytes"
	"net"
	"net/rpc"
	"sync/atomic"
	"testing"

	"kvref/internal/engine"
	"kvref/internal/proto"
)

type resumedScanPeer struct {
	table   Table
	catalog func() Table
	execute func(Request, *Result)
}

func (p resumedScanPeer) Catalog(_ bool, out *CatalogReply) error {
	if p.catalog != nil {
		p.table = p.catalog()
	}
	*out = CatalogReply{Table: p.table, Available: true}
	return nil
}

func (p resumedScanPeer) Execute(request Request, out *Result) error {
	p.execute(request, out)
	return nil
}

func attachScanPeer(t *testing.T, service *Service, id string, peer resumedScanPeer) {
	t.Helper()
	rpcServer := rpc.NewServer()
	if err := rpcServer.RegisterName("Storage", peer); err != nil {
		t.Fatal(err)
	}
	server, client := net.Pipe()
	go rpcServer.ServeConn(server)
	connection := rpc.NewClient(client)
	service.peers.Store(id, connection)
	t.Cleanup(func() { connection.Close() })
}

func TestResumeScanRefreshesRemovedLeaderPlacement(t *testing.T) {
	stale := Table{Epoch: 17, Shards: []Shard{
		{ID: "s8", End: []byte("m"), Replicas: []string{"left"}, Leader: "left"},
		{ID: "s9", Start: []byte("m"), Replicas: []string{"old"}, Leader: "old"},
	}}
	fresh := Table{Epoch: 19, Shards: []Shard{
		stale.Shards[0],
		{ID: "s9", Start: []byte("m"), Replicas: []string{"new"}, Leader: "new"},
	}}
	for _, tc := range []struct {
		name      string
		published Table
		want      int
	}{
		{"placement advanced", fresh, proto.StOK},
		{"placement unchanged", stale, proto.StUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := &Service{
				hosts:    map[string]Host{"left": {}, "old": {}, "new": {}, "catalog": {}},
				controls: []string{"catalog"},
				schema:   &proto.Schema{MaxFrame: 2097152},
			}
			service.table.Store(&stale)
			attachScanPeer(t, service, "catalog", resumedScanPeer{table: tc.published})
			attachScanPeer(t, service, "left", resumedScanPeer{execute: func(req Request, out *Result) {
				if req.Shard != "s8" || !bytes.Equal(req.Start, []byte{'a', 0}) || string(req.End) != "m" {
					t.Errorf("unexpected left continuation: %+v", req)
				}
				*out = Result{Status: proto.StOK, Entries: []engine.ScanEntry{{Key: "b", Version: 1}}}
			}})
			attachScanPeer(t, service, "old", resumedScanPeer{execute: func(_ Request, out *Result) {
				*out = Result{Status: proto.StNotLeader}
			}})
			attachScanPeer(t, service, "new", resumedScanPeer{execute: func(req Request, out *Result) {
				if req.Shard != "s9" || string(req.Start) != "m" || string(req.End) != "z" {
					t.Errorf("unexpected moved continuation: %+v", req)
				}
				*out = Result{Status: proto.StOK, Entries: []engine.ScanEntry{{Key: "n", Version: 1}}}
			}})

			cursor := []byte{1, 'a'}
			result := service.route(Request{Op: proto.OpScan, End: []byte("z"),
				Limit: 3, Cursor: cursor}, true)
			if result.Status != tc.want {
				t.Fatalf("resume status = %d, want %d", result.Status, tc.want)
			}
			if tc.want == proto.StOK && (len(result.Entries) != 2 || result.Entries[0].Key != "b" ||
				result.Entries[1].Key != "n" || len(result.Cursor) != 0) {
				t.Fatalf("unexpected resumed page: %+v", result)
			}
			if !bytes.Equal(cursor, []byte{1, 'a'}) {
				t.Fatalf("input cursor changed: %x", cursor)
			}
		})
	}
}

func TestDirectRequestsConsultCurrentPlacementBeforeRedirectOrScan(t *testing.T) {
	service := &Service{
		self:     Host{ID: "former"},
		hosts:    map[string]Host{"former": {}, "new": {Address: "192.0.2.2"}, "catalog": {}},
		controls: []string{"catalog"},
		schema:   &proto.Schema{MaxFrame: 2097152},
	}
	fresh := Table{Epoch: 19, QuotaReady: true, Shards: []Shard{
		{ID: "s9", Replicas: []string{"new"}, Leader: "new"},
	}}
	attachScanPeer(t, service, "catalog", resumedScanPeer{table: fresh})
	attachScanPeer(t, service, "new", resumedScanPeer{execute: func(_ Request, _ *Result) {
		t.Error("former voter forwarded a direct request")
	}})
	for _, members := range [][]string{{"former", "new"}, {"new"}} {
		for _, req := range []Request{
			{Op: proto.OpGet, Key: []byte("n")},
			{Op: proto.OpPut, Key: []byte("n"), Value: []byte("x")},
			{Op: proto.OpDelete, Key: []byte("n")},
			{Op: proto.OpScan, Start: []byte("n"), Limit: 1},
		} {
			service.table.Store(&Table{Epoch: 17, QuotaReady: true, Shards: []Shard{
				{ID: "s9", Replicas: members, Leader: "new"},
			}})
			got := service.route(req, false)
			if got.Status != wrongShard || got.Epoch != 19 || got.Hint != "192.0.2.2:7001" {
				t.Fatalf("op %d with cached voters %v returned %+v", req.Op, members, got)
			}
		}
	}
}

func TestRetryWaitsForSplitPublication(t *testing.T) {
	service := &Service{
		hosts:    map[string]Host{"voter": {}, "catalog": {}},
		controls: []string{"catalog"},
	}
	parent := Table{Epoch: 1, QuotaReady: true, Shards: []Shard{
		{ID: "s1", Replicas: []string{"voter"}, Leader: "voter"},
	}}
	service.table.Store(&parent)
	var lookups, parentAttempts atomic.Int32
	attachScanPeer(t, service, "catalog", resumedScanPeer{catalog: func() Table {
		if lookups.Add(1) == 1 {
			return Table{Epoch: 2, QuotaReady: true, Shards: parent.Shards,
				Ops: []Operation{{Kind: "split", Parent: "s1", State: "running"}}}
		}
		return Table{Epoch: 3, QuotaReady: true, Shards: []Shard{
			{ID: "s2", End: []byte("m"), Replicas: []string{"voter"}, Leader: "voter"},
			{ID: "s3", Start: []byte("m"), Replicas: []string{"voter"}, Leader: "voter"},
		}}
	}})
	attachScanPeer(t, service, "voter", resumedScanPeer{execute: func(req Request, out *Result) {
		if req.Shard == "s1" {
			parentAttempts.Add(1)
			out.Status = wrongShard
			return
		}
		if req.Shard != "s3" || !req.Session || req.Client != 4 || req.Seq != 7 ||
			!req.Cond || req.Expected != 8 || req.TTL != 5000 || string(req.Value) != "new" {
			t.Errorf("changed write on retry: %+v", req)
		}
		*out = Result{Status: proto.StOK, Version: 9}
	}})
	got := service.route(Request{Op: proto.OpPut, Key: []byte("m"), Value: []byte("new"),
		Session: true, Client: 4, Seq: 7, Cond: true, Expected: 8, TTL: 5000}, true)
	if got.Status != proto.StOK || got.Version != 9 || parentAttempts.Load() != 1 {
		t.Fatalf("result %+v, attempts on sealed parent %d", got, parentAttempts.Load())
	}
}
