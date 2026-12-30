// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package kvref embeds the two files that describe the task and its variant:
// the KVP schema (the same file as interfaces/kvp.json of the task) and the
// params (depth, metric names, admin path, reserved ports).
package kvref

import _ "embed"

//go:embed kvp.json
var KVPJSON []byte

//go:embed params.json
var ParamsJSON []byte
