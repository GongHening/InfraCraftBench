// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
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

func usage(command string, err error) int {
	fmt.Fprintf(os.Stderr, "drctl %s: %v\n", command, err)
	return exitUsage
}

func emit(value any, code int) int {
	if err := json.NewEncoder(os.Stdout).Encode(value); err != nil {
		return exitError
	}
	return code
}

func responseCode(response *Response, err error) int {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return exitUnreachable
	}
	if response.Status >= 200 && response.Status < 300 && response.JSON != nil {
		return exitOK
	}
	if response.Status == 409 {
		switch response.errorCode() {
		case "CONFLICT", "EPOCH_MISMATCH", "PRIMARY_ALIVE", "RESYNC_INCOMPLETE", "SWITCHOVER_PRECONDITION":
			return emit(response.JSON, exitRefused)
		}
	}
	return emit(response.JSON, exitError)
}

func admin(cfg *Config, region string) string {
	return strings.TrimRight(cfg.Regions[region].Admin, "/") + "/geo/v1/"
}

func runSwitchover(cfg *Config, args []string) int { return transition(cfg, args, "switchover") }
func runFailover(cfg *Config, args []string) int   { return transition(cfg, args, "failover") }
func runFailback(cfg *Config, args []string) int   { return transition(cfg, args, "failback") }

func transition(cfg *Config, args []string, name string) int {
	values := []string{"--to", "--timeout"}
	switches := []string{"--wait"}
	if name == "switchover" {
		values = append(values, "--max-lag-ms")
	}
	if name == "failover" {
		switches = append(switches, "--force", "--accept-data-loss")
	}
	f, err := parseFlags(args, values, switches)
	if err != nil {
		return usage(name, err)
	}
	if len(f.rest) != 0 {
		return usage(name, errors.New("unexpected positional argument"))
	}
	target, err := f.region("--to")
	if err != nil {
		return usage(name, err)
	}
	seconds, err := f.seconds("--timeout", 120)
	if err != nil {
		return usage(name, err)
	}
	limit := int64(5000)
	if raw, ok := f.values["--max-lag-ms"]; ok {
		limit, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || limit < 0 {
			return usage(name, errors.New("max-lag-ms must be nonnegative"))
		}
	}
	api := newAPI(cfg)
	where := target
	body := map[string]any{"to": target}
	if name == "failover" {
		if !f.booleans["--force"] || !f.booleans["--accept-data-loss"] {
			return usage(name, errors.New("--force and --accept-data-loss are required"))
		}
		state := readRegion(api, cfg, target)
		if !state.Reachable {
			return exitUnreachable
		}
		body["expected_epoch"] = state.Epoch
		body["force"] = true
	} else {
		view := collectStatus(cfg)
		to := view.Regions[target]
		if name == "switchover" {
			lag, err := to.LagMS.Int64()
			if !to.Reachable || to.Role != "secondary" || err != nil || lag > limit {
				return emit(map[string]any{"reason": "target is unavailable, not secondary, or above the lag limit"}, exitRefused)
			}
			body["max_lag_ms"] = limit
		}
		where = view.Primary
		if view.Regions[where] == nil || !view.Regions[where].Reachable {
			return exitUnreachable
		}
		body["expected_epoch"] = view.Regions[where].Epoch
	}
	response, err := api.Post(admin(cfg, where)+name, body)
	if code := responseCode(response, err); code != exitOK {
		return code
	}
	last := response.JSON
	if !f.booleans["--wait"] {
		return emit(last, exitOK)
	}
	path := admin(cfg, where) + "status"
	if name != "failover" {
		id, ok := last["id"].(string)
		if !ok || id == "" {
			return emit(last, exitError)
		}
		path = admin(cfg, where) + "switchovers/" + url.PathEscape(id)
	}
	deadline := time.Now().Add(time.Duration(seconds) * time.Second)
	for time.Now().Before(deadline) {
		api.client.Timeout = min(cfg.timeout(), time.Until(deadline))
		record, err := api.Get(path)
		if time.Now().After(deadline) {
			break
		}
		// A poll that got no answer says nothing about the transfer, so only a definite one ends the wait.
		if err == nil && record.Status < 500 {
			if code := responseCode(record, nil); code != exitOK {
				return code
			}
			last = record.JSON
			if name == "failover" && last["role"] == "primary" || last["state"] == "COMPLETED" {
				return emit(last, exitOK)
			}
			if last["state"] == "ABORTED" {
				return emit(last, exitAborted)
			}
		}
		time.Sleep(min(500*time.Millisecond, time.Until(deadline)))
	}
	return emit(last, exitTimeout)
}

func runConflicts(cfg *Config, args []string) int {
	if len(args) == 0 {
		return usage("conflicts", errors.New("specify list or resolve"))
	}
	list := args[0] == "list"
	var id, action string
	if list {
		if len(args) > 2 || len(args) == 2 && args[1] != "--json" {
			return exitUsage
		}
	} else {
		f, err := parseFlags(args[1:], []string{"--action"}, nil)
		if err != nil || args[0] != "resolve" || len(f.rest) != 1 {
			return exitUsage
		}
		id, action = f.rest[0], f.values["--action"]
		if id == "" || action != "reapply" && action != "discard" {
			return exitUsage
		}
	}
	view := collectStatus(cfg)
	if state := view.Regions[view.Primary]; state == nil || !state.Reachable {
		return exitUnreachable
	}
	api := newAPI(cfg)
	path := admin(cfg, view.Primary) + "conflicts"
	var response *Response
	var err error
	if list {
		response, err = api.Get(path)
	} else {
		response, err = api.Post(path+"/"+url.PathEscape(id)+"/resolve", map[string]string{"action": action})
	}
	if code := responseCode(response, err); code != exitOK {
		return code
	}
	if list {
		items, ok := response.JSON["conflicts"].([]any)
		if !ok {
			return exitError
		}
		return emit(items, exitOK)
	}
	return emit(response.JSON, exitOK)
}

func runDrill(cfg *Config, args []string) int {
	f, err := parseFlags(args, []string{"--scenario", "--runbook", "--source", "--target"}, []string{"--dry-run"})
	if err != nil || len(f.rest) != 0 || !f.booleans["--dry-run"] {
		return exitUsage
	}
	source, e1 := f.region("--source")
	target, e2 := f.region("--target")
	if e1 != nil || e2 != nil || source == target {
		return exitUsage
	}
	var book struct {
		Format, Scenario, Description string
		Steps                         []struct {
			ID      string
			Run     []string
			Timeout int    `json:"timeout_s"`
			Exit    []int  `json:"expect_exit"`
			Failure string `json:"on_failure"`
			Note    string
		}
	}
	file, err := os.Open(f.values["--runbook"])
	if err != nil {
		return exitUsage
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&book)
	if err != nil || book.Format != "twl-runbook-v1" || book.Scenario != f.values["--scenario"] ||
		(book.Scenario != "planned-switchover" && book.Scenario != "region-loss" && book.Scenario != "failback") ||
		book.Description == "" || len(book.Description) > 4000 || len(book.Steps) == 0 || len(book.Steps) > 20 {
		return exitUsage
	}
	sub := map[string]string{"{config}": cfg.path, "{source}": source, "{target}": target}
	ids := map[string]bool{}
	idPattern := regexp.MustCompile("^[a-z0-9-]{1,32}$")
	steps := []map[string]any{}
	for _, step := range book.Steps {
		if !idPattern.MatchString(step.ID) || ids[step.ID] || len(step.Run) < 4 || len(step.Run) > 24 ||
			step.Run[0] != "drctl" || step.Run[1] != "--config" || step.Run[2] != "{config}" ||
			step.Timeout < 1 || step.Timeout > 900 || len(step.Exit) == 0 || len(step.Note) > 500 ||
			step.Failure != "abort" && step.Failure != "continue" {
			return exitUsage
		}
		switch step.Run[3] {
		case "status", "switchover", "failover", "failback", "conflicts":
		default:
			return exitUsage
		}
		allowed := map[int]bool{}
		for _, code := range step.Exit {
			if code < 0 || code > 7 || allowed[code] {
				return exitUsage
			}
			allowed[code] = true
		}
		ids[step.ID] = true
		for i, arg := range step.Run {
			if value, ok := sub[arg]; ok {
				step.Run[i] = value
			} else if arg == "" || len(arg) > 256 || strings.ContainsAny(arg, "{}") {
				return exitUsage
			}
		}
		steps = append(steps, map[string]any{"id": step.ID, "argv": step.Run})
	}
	return emit(map[string]any{"scenario": book.Scenario, "steps": steps}, exitOK)
}
