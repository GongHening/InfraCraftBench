//go:build linux && amd64

package clockskew

import (
	"bufio"
	"bytes"
	"debug/elf"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// vdsoInfo is the parsed vDSO of a target process: its load address and the
// absolute entry addresses of the three time functions we hook.
type vdsoInfo struct {
	base        uint64
	end         uint64
	image       []byte
	syscallAddr uint64            // absolute address of a `syscall` (0f 05) inside the vDSO
	sym         map[string]uint64 // base name -> absolute entry address
}

// targets lists the exported symbols we hook, grouped by the base name used for
// the replacement functions. Both the __vdso_ prefixed and unprefixed aliases
// are patched (they usually share an address, which we then dedupe).
var targetSyms = map[string][]string{
	"clock_gettime": {"__vdso_clock_gettime", "clock_gettime"},
	"gettimeofday":  {"__vdso_gettimeofday", "gettimeofday"},
	"time":          {"__vdso_time", "time"},
}

func findVDSORange(pid int) (base, end uint64, err error) {
	f, err := os.Open(fmt.Sprintf("/proc/%d/maps", pid))
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		ln := sc.Text()
		if !strings.HasSuffix(ln, "[vdso]") {
			continue
		}
		fld := strings.Fields(ln)
		r := strings.SplitN(fld[0], "-", 2)
		base, _ = strconv.ParseUint(r[0], 16, 64)
		end, _ = strconv.ParseUint(r[1], 16, 64)
		return base, end, nil
	}
	return 0, 0, fmt.Errorf("no [vdso] mapping in pid %d (static binary without vDSO?)", pid)
}

// parseVDSO reads the vDSO image out of the (stopped) target and resolves the
// hook symbols plus a reusable `syscall` instruction address.
func parseVDSO(pid int) (*vdsoInfo, error) {
	base, end, err := findVDSORange(pid)
	if err != nil {
		return nil, err
	}
	image, err := readMem(pid, base, int(end-base))
	if err != nil {
		return nil, fmt.Errorf("read vdso image: %w", err)
	}
	ef, err := elf.NewFile(bytes.NewReader(image))
	if err != nil {
		return nil, fmt.Errorf("parse vdso elf: %w", err)
	}
	if ef.Machine != elf.EM_X86_64 {
		return nil, fmt.Errorf("vdso machine %v, want x86-64", ef.Machine)
	}
	syms, err := ef.DynamicSymbols()
	if err != nil {
		return nil, fmt.Errorf("vdso dynsym: %w", err)
	}
	byName := map[string]uint64{}
	for _, s := range syms {
		byName[s.Name] = base + s.Value // ET_DYN: Value is an offset from base
	}
	info := &vdsoInfo{base: base, end: end, image: image, sym: map[string]uint64{}}
	for want, aliases := range targetSyms {
		for _, al := range aliases {
			if v, ok := byName[al]; ok {
				info.sym[al] = v
				if _, done := info.sym[want]; !done {
					info.sym[want] = v // canonical entry for this group
				}
			}
		}
		if _, ok := info.sym[want]; !ok {
			return nil, fmt.Errorf("vdso symbol %s not found", want)
		}
	}
	for i := 0; i+1 < len(image); i++ {
		if image[i] == 0x0f && image[i+1] == 0x05 {
			info.syscallAddr = base + uint64(i)
			break
		}
	}
	if info.syscallAddr == 0 {
		return nil, fmt.Errorf("no syscall instruction found inside vdso")
	}
	return info, nil
}

// uniqueEntries returns the distinct entry addresses to patch across all
// aliases, each mapped to the replacement function base name. Aliases that
// share an address (the usual case) collapse to one patch.
func (v *vdsoInfo) uniqueEntries() map[uint64]string {
	out := map[uint64]string{}
	for name, aliases := range targetSyms {
		for _, al := range aliases {
			if addr, ok := v.sym[al]; ok {
				out[addr] = name
			}
		}
	}
	return out
}
