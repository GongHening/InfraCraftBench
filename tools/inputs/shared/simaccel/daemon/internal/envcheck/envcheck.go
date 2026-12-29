// Package envcheck collects the environment facts of the device (spec 21.4, the part that belongs to the daemon):
// the host, the timer check, the round trip of an empty call.
package envcheck

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "infracraftbench/simaccel/daemon/internal/pb/v0"
	"infracraftbench/simaccel/daemon/internal/timing"
)

// Host holds the static facts about the machine.
type Host struct {
	CPUModel, CPUFlags, Microcode, Kernel, Hypervisor, SMT, Governor string
	CPUsOnline                                                       uint32
	Affinity                                                         string
	FreqKHz                                                          uint32
}

func readTrim(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// relevant CPU flags (the ones the build and the timers depend on)
var wantFlags = map[string]bool{"avx": true, "avx2": true, "bmi1": true, "bmi2": true, "fma": true, "sse4_2": true,
	"avx512f": true, "hypervisor": true, "constant_tsc": true, "nonstop_tsc": true, "tsc_deadline_timer": true,
	"invtsc": true, "tsc_known_freq": true, "pti": true, "ht": true}

// CPUList renders a sorted list of CPU numbers as "0,1,2,3".
func CPUList(cpus []int) string {
	var s []string
	for _, c := range cpus {
		s = append(s, strconv.Itoa(c))
	}
	return strings.Join(s, ",")
}

// Affinity returns the CPUs the calling thread may run on.
func Affinity() []int {
	var set unix.CPUSet
	if err := unix.SchedGetaffinity(0, &set); err != nil {
		return nil
	}
	var out []int
	for i := 0; i < 1024; i++ {
		if set.IsSet(i) {
			out = append(out, i)
		}
	}
	return out
}

// ReadHost reads the host facts; every field is best effort.
func ReadHost() Host {
	h := Host{}
	f, err := os.Open("/proc/cpuinfo")
	if err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			k, v, ok := strings.Cut(sc.Text(), ":")
			if !ok {
				continue
			}
			k, v = strings.TrimSpace(k), strings.TrimSpace(v)
			switch k {
			case "model name":
				if h.CPUModel == "" {
					h.CPUModel = v
				}
			case "microcode":
				if h.Microcode == "" {
					h.Microcode = v
				}
			case "flags":
				if h.CPUFlags == "" {
					var keep []string
					for _, fl := range strings.Fields(v) {
						if wantFlags[fl] {
							keep = append(keep, fl)
						}
					}
					sort.Strings(keep)
					h.CPUFlags = strings.Join(keep, " ")
				}
			}
		}
		f.Close()
	}
	var u unix.Utsname
	if unix.Uname(&u) == nil {
		h.Kernel = unix.ByteSliceToString(u.Release[:])
	}
	h.Hypervisor = "none"
	if strings.Contains(h.CPUFlags, "hypervisor") {
		h.Hypervisor = "yes"
		for _, p := range []string{"/sys/hypervisor/type", "/sys/class/dmi/id/sys_vendor", "/sys/class/dmi/id/product_name"} {
			if v := readTrim(p); v != "" {
				h.Hypervisor += " " + v
			}
		}
	}
	switch readTrim("/sys/devices/system/cpu/smt/active") {
	case "1":
		h.SMT = "on"
	case "0":
		h.SMT = "off"
	default:
		h.SMT = "unknown"
	}
	aff := Affinity()
	h.Affinity = CPUList(aff)
	h.CPUsOnline = uint32(runtime.NumCPU())
	if len(aff) > 0 {
		base := fmt.Sprintf("/sys/devices/system/cpu/cpu%d/cpufreq/", aff[0])
		h.Governor = readTrim(base + "scaling_governor")
		if v, err := strconv.Atoi(readTrim(base + "scaling_cur_freq")); err == nil {
			h.FreqKHz = uint32(v)
		}
	}
	return h
}

// TimerRow is the lateness of the wait of a Step for one target duration, in ns.
type TimerRow struct {
	TargetNs                     int64
	Samples                      int
	P50, P99, P999, Max          int64
	PlainP50, PlainP99, PlainMax int64
}

// TimerResult is the result of TimerCheck.
type TimerResult struct {
	Rows            []TimerRow
	SlackNs         uint32
	SpinCPUFraction float64
}

func pct(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p * float64(len(sorted)-1))
	return sorted[i]
}

// TimerCheck measures the lateness of the wait with the timer fix (locked thread, 1 ns slack, 200 us busy-wait) and,
// for comparison, of an ordinary sleep (default slack, no busy-wait), for each target duration.
func TimerCheck(samples int, targets []int64) TimerResult {
	out := make(chan TimerResult, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		var res TimerResult
		w, err := timing.NewWake()
		if err != nil {
			out <- res
			return
		}
		defer w.Close()
		var st atomic.Int32
		var spinCPU, waited int64
		timing.SetSlack1ns()
		res.SlackNs = timing.Slack()
		for _, tg := range targets {
			row := TimerRow{TargetNs: tg, Samples: samples}
			late := make([]int64, samples)
			plain := make([]int64, samples)
			for i := 0; i < samples; i++ {
				dl := timing.Now() + tg
				r := timing.Until(dl, w, &st, timing.SpinWindow)
				late[i] = r.TEnd - dl
				spinCPU += r.SpinCPU
				waited += tg
			}
			timing.SetSlack(50000) // what an ordinary thread has
			for i := 0; i < samples; i++ {
				dl := timing.Now() + tg
				plain[i] = timing.Plain(dl) - dl
			}
			timing.SetSlack1ns()
			sort.Slice(late, func(a, b int) bool { return late[a] < late[b] })
			sort.Slice(plain, func(a, b int) bool { return plain[a] < plain[b] })
			row.P50, row.P99, row.P999, row.Max = pct(late, 0.5), pct(late, 0.99), pct(late, 0.999), late[len(late)-1]
			row.PlainP50, row.PlainP99, row.PlainMax = pct(plain, 0.5), pct(plain, 0.99), plain[len(plain)-1]
			res.Rows = append(res.Rows, row)
		}
		if waited > 0 {
			res.SpinCPUFraction = float64(spinCPU) / float64(waited)
		}
		out <- res
	}()
	return <-out
}

// RTTResult is the round trip of an empty call.
type RTTResult struct {
	Samples       int
	P50, P99, Max uint64
}

// RoundTrip measures GetStats over the public socket with a client of its own.
func RoundTrip(socket string, samples int) (RTTResult, error) {
	conn, err := grpc.NewClient("unix:"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return RTTResult{}, err
	}
	defer conn.Close()
	cl := pb.NewSimAccelClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 20; i++ { // warm up: connection, caches
		if _, err := cl.GetStats(ctx, &pb.GetStatsRequest{}); err != nil {
			return RTTResult{}, err
		}
	}
	d := make([]int64, samples)
	for i := range d {
		t0 := timing.Now()
		if _, err := cl.GetStats(ctx, &pb.GetStatsRequest{}); err != nil {
			return RTTResult{}, err
		}
		d[i] = timing.Now() - t0
	}
	sort.Slice(d, func(a, b int) bool { return d[a] < d[b] })
	return RTTResult{Samples: samples, P50: uint64(pct(d, 0.5)), P99: uint64(pct(d, 0.99)), Max: uint64(d[len(d)-1])}, nil
}
