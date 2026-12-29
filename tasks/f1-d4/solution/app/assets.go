// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package kvref embeds the variant files the generator materializes next to
// the reference implementation: the KVP schema (the same file agents see as
// task/interfaces/kvp.json) and the variant params (metric names, admin path,
// depth, reserved ports).
package kvref

import _ "embed"

//go:embed kvp.json
var KVPJSON []byte

//go:embed params.json
var ParamsJSON []byte
