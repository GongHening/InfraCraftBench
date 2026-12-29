package main

import (
	"bytes"
	"net"
	"net/rpc"
	"testing"

	"kvref/internal/engine"
	"kvref/internal/proto"
)

type resumedScanPeer struct {
	table   Table
	execute func(Request, *Result)
}

func (p resumedScanPeer) Catalog(_ bool, out *CatalogReply) error {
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
