package main

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestMaterializedKeyReroutesByFullLogicalKey(t *testing.T) {
	logical := bytes.Repeat([]byte{0x91, 0x00, 0xff, 0x10}, 256)
	physical := binary.BigEndian.AppendUint16(bytes.Clone(materializedPrefix), uint16(len(logical)))
	physical = append(append(physical, logical...), make([]byte, 32)...)
	s := &Service{materializedKeys: true}
	if !bytes.Equal(s.placementKey(physical), logical) {
		t.Fatal("materialized key was not routed by all logical bytes")
	}
	if !bytes.Equal(s.placementKey(physical[:len(physical)-1]), physical[:len(physical)-1]) {
		t.Fatal("malformed reserved prefix was decoded")
	}
	s.materializedKeys = false
	if !bytes.Equal(s.placementKey(physical), physical) {
		t.Fatal("standalone D5 reinterpreted a binary key")
	}
}

func TestObjectChunkSharesMetadataRangeAcrossSplit(t *testing.T) {
	chunk := append(bytes.Clone(objectChunkPrefix), bytes.Repeat([]byte("fe"), 32)...)
	boundary := []byte("\x00f1-platform/n")
	table := Table{Shards: []Shard{{ID: "s0", End: boundary}, {ID: "s1", Start: boundary}}}
	if table.find(chunk).ID == table.find(objectMetadataKey).ID {
		t.Fatal("test boundary fails to separate the physical keys")
	}
	service := &Service{materializedKeys: true}
	if table.find(service.placementKey(chunk)).ID != table.find(service.placementKey(objectMetadataKey)).ID {
		t.Fatal("private object content and its publication root were split")
	}
	service.materializedKeys = false
	if !bytes.Equal(service.placementKey(chunk), chunk) {
		t.Fatal("standalone D5 reinterpreted an object-prefixed binary key")
	}
}
