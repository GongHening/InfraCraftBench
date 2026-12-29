// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command drctl is the Twinlake operator CLI (interfaces/drctl.md).
package main

import (
	"fmt"
	"os"
)

// Exit codes of drctl.md section 2.
const (
	exitOK          = 0
	exitError       = 1
	exitUsage       = 2
	exitPartial     = 3
	exitUnreachable = 4
	exitRefused     = 5
	exitAborted     = 6
	exitTimeout     = 7
)

const usageText = `usage: drctl --config FILE <command> [arguments]

commands:
  status [--json]
  switchover --to REGION [--max-lag-ms N] [--wait] [--timeout SECONDS]
  failover --to REGION --force --accept-data-loss [--wait] [--timeout SECONDS]
  failback --to REGION [--wait] [--timeout SECONDS]
  conflicts list [--json]
  conflicts resolve ID --action reapply|discard
  drill --scenario NAME --runbook FILE --source REGION --target REGION --dry-run`

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) < 3 || args[0] != "--config" {
		fmt.Fprintln(os.Stderr, usageText)
		return exitUsage
	}
	command, rest := args[2], args[3:]
	if _, known := commands[command]; !known {
		fmt.Fprintln(os.Stderr, "unknown command:", command)
		fmt.Fprintln(os.Stderr, usageText)
		return exitUsage
	}
	cfg, err := loadConfig(args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return exitUsage
	}
	return commands[command](cfg, rest)
}

var commands = map[string]func(*Config, []string) int{
	"status":     runStatus,
	"switchover": runSwitchover,
	"failover":   runFailover,
	"failback":   runFailback,
	"conflicts":  runConflicts,
	"drill":      runDrill,
}
