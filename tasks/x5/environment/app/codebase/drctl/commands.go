// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"
)

// flags is a small parser for "--name value" and boolean "--name" arguments.
type flags struct {
	values   map[string]string
	booleans map[string]bool
	rest     []string
}

func parseFlags(args []string, withValue, boolean []string) (*flags, error) {
	takes := map[string]bool{}
	for _, name := range withValue {
		takes[name] = true
	}
	isBool := map[string]bool{}
	for _, name := range boolean {
		isBool[name] = true
	}
	result := &flags{values: map[string]string{}, booleans: map[string]bool{}}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case takes[arg]:
			if i+1 >= len(args) {
				return nil, fmt.Errorf("%s needs a value", arg)
			}
			result.values[arg] = args[i+1]
			i++
		case isBool[arg]:
			result.booleans[arg] = true
		case len(arg) > 2 && arg[:2] == "--":
			return nil, fmt.Errorf("unknown flag %s", arg)
		default:
			result.rest = append(result.rest, arg)
		}
	}
	return result, nil
}

func (f *flags) region(name string) (string, error) {
	value := f.values[name]
	if value != "east" && value != "west" {
		return "", fmt.Errorf("%s must be east or west", name)
	}
	return value, nil
}

func (f *flags) seconds(name string, fallback int) (int, error) {
	value, ok := f.values[name]
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

var errNotImplemented = errors.New("not implemented in the starter: see interfaces/drctl.md section 3")

func notImplemented(command string) int {
	fmt.Fprintf(os.Stderr, "drctl %s: %v\n", command, errNotImplemented)
	return exitError
}

func usage(command string, err error) int {
	fmt.Fprintf(os.Stderr, "drctl %s: %v\n", command, err)
	return exitUsage
}

func runSwitchover(cfg *Config, args []string) int {
	f, err := parseFlags(args, []string{"--to", "--max-lag-ms", "--timeout"}, []string{"--wait"})
	if err != nil {
		return usage("switchover", err)
	}
	if _, err := f.region("--to"); err != nil {
		return usage("switchover", err)
	}
	if _, err := f.seconds("--timeout", 120); err != nil {
		return usage("switchover", err)
	}
	return notImplemented("switchover")
}

func runFailover(cfg *Config, args []string) int {
	f, err := parseFlags(args, []string{"--to", "--timeout"}, []string{"--force", "--accept-data-loss", "--wait"})
	if err != nil {
		return usage("failover", err)
	}
	if _, err := f.region("--to"); err != nil {
		return usage("failover", err)
	}
	if !f.booleans["--force"] || !f.booleans["--accept-data-loss"] {
		return usage("failover", errors.New("--force and --accept-data-loss are both required"))
	}
	return notImplemented("failover")
}

func runFailback(cfg *Config, args []string) int {
	f, err := parseFlags(args, []string{"--to", "--timeout"}, []string{"--wait"})
	if err != nil {
		return usage("failback", err)
	}
	if _, err := f.region("--to"); err != nil {
		return usage("failback", err)
	}
	return notImplemented("failback")
}

func runConflicts(cfg *Config, args []string) int {
	if len(args) == 0 || (args[0] != "list" && args[0] != "resolve") {
		return usage("conflicts", errors.New("expected list or resolve"))
	}
	return notImplemented("conflicts " + args[0])
}

func runDrill(cfg *Config, args []string) int {
	f, err := parseFlags(args, []string{"--scenario", "--runbook", "--source", "--target"}, []string{"--dry-run"})
	if err != nil {
		return usage("drill", err)
	}
	if !f.booleans["--dry-run"] {
		return usage("drill", errors.New("only --dry-run is supported"))
	}
	return notImplemented("drill")
}
