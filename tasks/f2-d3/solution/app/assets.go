// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package f2ref embeds the task-specific params.json for internal/params.
package f2ref

import _ "embed"

// ParamsJSON is params.json.
//
//go:embed params.json
var ParamsJSON []byte
