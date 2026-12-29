package main

import (
	"bytes"
	"encoding/binary"
)

var materializedPrefix = []byte("\x00f1-d6/kv-value/")

// Object chunks follow the publication root across shard splits and moves.
var objectChunkPrefix = []byte("\x00f1-platform/object-chunk/v2/")
var objectMetadataKey = []byte("\x00f1-platform/metadata/v1")

func materializedRoutingKey(key []byte) ([]byte, bool) {
	const digestBytes = 32
	if !bytes.HasPrefix(key, materializedPrefix) {
		return key, false
	}
	tail := key[len(materializedPrefix):]
	if len(tail) < 2+digestBytes {
		return key, false
	}
	length := int(binary.BigEndian.Uint16(tail))
	if length < 1 || length > 1024 || len(tail) != 2+length+digestBytes {
		return key, false
	}
	return tail[2 : 2+length], true
}

func (s *Service) placementKey(key []byte) []byte {
	if s.materializedKeys {
		if len(key) == len(objectChunkPrefix)+64 && bytes.HasPrefix(key, objectChunkPrefix) {
			return objectMetadataKey
		}
		key, _ = materializedRoutingKey(key)
	}
	return key
}
