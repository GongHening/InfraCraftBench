//go:build linux && amd64

package clockskew

import "encoding/binary"

// Page layout for the injected RWX page. Code lives in [0, codeLimit); the data
// words sit well past it so a growing replacement never overruns them.
const (
	pageSize  = 4096
	offMagic  = 0x400 // uint64 magic, marks a page this package injected
	offOffset = 0x408 // int64  wall-clock offset in nanoseconds (updated in place)
	offCount  = 0x410 // uint64 call counter, bumped by every patched function
	codeLimit = offMagic

	// "CKSKEW" + version. Found through the jump target on re-application.
	magic = 0x31_57_45_4b_53_4b // little-endian bytes: 4b 53 4b 45 57 31 00 00

	// amd64 syscall numbers.
	sysClockGettime = 228
	sysGettimeofday = 96
	sysTime         = 201
	sysMmap         = 9

	// Clock ids whose results are shifted. Everything else passes through.
	clockRealtime       = 0
	clockRealtimeCoarse = 5
	clockTAI            = 11

	nsPerSec = 1000000000
	usPerSec = 1000000
)

// replacements holds the three hand-assembled functions and their offsets
// within the page, given the page base address (so movabs data references and
// the vDSO jump targets are absolute and correct).
type replacements struct {
	page    []byte         // full page image to write (code + data words)
	funcOff map[string]int // symbol base name -> offset of its replacement
}

// buildPage assembles clock_gettime/gettimeofday/time replacements laid out at
// 16-byte boundaries from offset 0, and writes the magic/offset/counter words.
func buildPage(pageBase uint64, offsetNs int64) replacements {
	dataOff := pageBase + offOffset
	dataCtr := pageBase + offCount

	type blk struct {
		name string
		code []byte
	}
	blks := []blk{
		{"clock_gettime", genClockGettime(dataOff, dataCtr)},
		{"gettimeofday", genGettimeofday(dataOff, dataCtr)},
		{"time", genTime(dataOff, dataCtr)},
	}

	page := make([]byte, pageSize)
	funcOff := map[string]int{}
	pos := 0
	for _, b := range blks {
		if pos%16 != 0 {
			pos += 16 - pos%16
		}
		if pos+len(b.code) > codeLimit {
			panic("clockskew: replacement code does not fit before data words")
		}
		copy(page[pos:], b.code)
		funcOff[b.name] = pos
		pos += len(b.code)
	}
	binary.LittleEndian.PutUint64(page[offMagic:], magic)
	binary.LittleEndian.PutUint64(page[offOffset:], uint64(offsetNs))
	binary.LittleEndian.PutUint64(page[offCount:], 0)
	return replacements{page: page, funcOff: funcOff}
}

// incCounter emits: movabs r11, dataCtr; lock inc qword [r11].
func incCounter(a *asm, dataCtr uint64) {
	a.movabsR11(dataCtr)
	a.emit(0xf0, 0x49, 0xff, 0x03)
}

// loadOffsetR11 emits: movabs r11, dataOff; mov r11, [r11]  (r11 = offsetNs).
func loadOffsetR11(a *asm, dataOff uint64) {
	a.movabsR11(dataOff)
	a.emit(0x4d, 0x8b, 0x1b)
}

func u32(v int32) []byte {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(v))
	return b[:]
}

// genClockGettime: int __vdso_clock_gettime(clockid_t rdi, struct timespec *rsi).
// Does the real syscall, and on CLOCK_REALTIME / _COARSE / _TAI adds offsetNs to
// *rsi (tv_nsec += off; normalize). rdi and rsi survive the syscall.
func genClockGettime(dataOff, dataCtr uint64) []byte {
	a := newAsm()
	a.emit(0xf3, 0x0f, 0x1e, 0xfa)                  // endbr64 (NOP without CET; satisfies IBT)
	a.emit(0xb8, sysClockGettime, 0x00, 0x00, 0x00) // mov eax, 228
	a.emit(0x0f, 0x05)                              // syscall
	a.emit(0x48, 0x85, 0xc0)                        // test rax, rax
	a.j8(0x75, "done")                              // jnz done (return -errno)
	incCounter(a, dataCtr)
	a.emit(0x48, 0x83, 0xff, clockRealtime)
	a.j8(0x74, "adj")
	a.emit(0x48, 0x83, 0xff, clockRealtimeCoarse)
	a.j8(0x74, "adj")
	a.emit(0x48, 0x83, 0xff, clockTAI)
	a.j8(0x74, "adj")
	a.j8(0xeb, "done")
	a.label("adj")
	loadOffsetR11(a, dataOff)
	a.emit(0x4c, 0x03, 0x5e, 0x08) // add r11, [rsi+8]   (r11 = tv_nsec + off)
	a.emit(0x49, 0x81, 0xfb)       // cmp r11, imm32
	a.emit(u32(nsPerSec)...)
	a.j8(0x7c, "neg")        // jl neg
	a.emit(0x49, 0x81, 0xeb) // sub r11, 1e9
	a.emit(u32(nsPerSec)...)
	a.emit(0x48, 0xff, 0x06) // inc qword [rsi]   (tv_sec++)
	a.j8(0xeb, "store")
	a.label("neg")
	a.emit(0x4d, 0x85, 0xdb) // test r11, r11
	a.j8(0x7d, "store")      // jge store
	a.emit(0x49, 0x81, 0xc3) // add r11, 1e9
	a.emit(u32(nsPerSec)...)
	a.emit(0x48, 0xff, 0x0e) // dec qword [rsi]   (tv_sec--)
	a.label("store")
	a.emit(0x4c, 0x89, 0x5e, 0x08) // mov [rsi+8], r11
	a.label("done")
	a.emit(0xc3) // ret (rax = 0 on the adjusted path)
	return a.resolve()
}

// genGettimeofday: int __vdso_gettimeofday(struct timeval *rdi, void *rsi).
// Always CLOCK_REALTIME; adds offsetNs/1000 microseconds to *rdi.
func genGettimeofday(dataOff, dataCtr uint64) []byte {
	a := newAsm()
	a.emit(0xf3, 0x0f, 0x1e, 0xfa)                  // endbr64
	a.emit(0xb8, sysGettimeofday, 0x00, 0x00, 0x00) // mov eax, 96
	a.emit(0x0f, 0x05)                              // syscall
	a.emit(0x48, 0x85, 0xc0)                        // test rax, rax
	a.j8(0x75, "done")
	incCounter(a, dataCtr)
	loadOffsetR11(a, dataOff) // r11 = offsetNs
	a.emit(0x4c, 0x89, 0xd8)  // mov rax, r11
	a.emit(0x48, 0xc7, 0xc1)  // mov rcx, imm32 (=1000)
	a.emit(u32(1000)...)
	a.emit(0x48, 0x99)             // cqo
	a.emit(0x48, 0xf7, 0xf9)       // idiv rcx   -> rax = offsetNs/1000 (us, signed)
	a.emit(0x48, 0x03, 0x47, 0x08) // add rax, [rdi+8]  (rax = tv_usec + off_us)
	a.emit(0x48, 0x3d)             // cmp rax, imm32 (=1e6)
	a.emit(u32(usPerSec)...)
	a.j8(0x7c, "neg")
	a.emit(0x48, 0x2d) // sub rax, 1e6
	a.emit(u32(usPerSec)...)
	a.emit(0x48, 0xff, 0x07) // inc qword [rdi]  (tv_sec++)
	a.j8(0xeb, "store")
	a.label("neg")
	a.emit(0x48, 0x85, 0xc0) // test rax, rax
	a.j8(0x7d, "store")
	a.emit(0x48, 0x05) // add rax, 1e6
	a.emit(u32(usPerSec)...)
	a.emit(0x48, 0xff, 0x0f) // dec qword [rdi]  (tv_sec--)
	a.label("store")
	a.emit(0x48, 0x89, 0x47, 0x08) // mov [rdi+8], rax
	a.emit(0x31, 0xc0)             // xor eax, eax (return 0)
	a.label("done")
	a.emit(0xc3)
	return a.resolve()
}

// genTime: time_t __vdso_time(time_t *rdi). Computes floor(realtime+off) via a
// CLOCK_REALTIME syscall into the red zone, so a 200 ms shift crosses second
// boundaries correctly. Falls back to the real time() syscall on error.
func genTime(dataOff, dataCtr uint64) []byte {
	a := newAsm()
	a.emit(0xf3, 0x0f, 0x1e, 0xfa)                  // endbr64
	a.emit(0x49, 0x89, 0xfa)                        // mov r10, rdi   (save t* across syscall)
	a.emit(0x48, 0x8d, 0x74, 0x24, 0xf0)            // lea rsi, [rsp-16]
	a.emit(0x31, 0xff)                              // xor edi, edi   (CLOCK_REALTIME)
	a.emit(0xb8, sysClockGettime, 0x00, 0x00, 0x00) // mov eax, 228
	a.emit(0x0f, 0x05)                              // syscall
	a.emit(0x48, 0x85, 0xc0)                        // test rax, rax
	a.j8(0x75, "fallback")
	incCounter(a, dataCtr)
	a.emit(0x48, 0x8b, 0x44, 0x24, 0xf0) // mov rax, [rsp-16]   (tv_sec)
	loadOffsetR11(a, dataOff)            // r11 = offsetNs
	a.emit(0x4c, 0x03, 0x5c, 0x24, 0xf8) // add r11, [rsp-8]    (tv_nsec + off)
	a.emit(0x49, 0x81, 0xfb)             // cmp r11, 1e9
	a.emit(u32(nsPerSec)...)
	a.j8(0x7c, "neg")
	a.emit(0x48, 0xff, 0xc0) // inc rax (sec++)
	a.j8(0xeb, "fin")
	a.label("neg")
	a.emit(0x4d, 0x85, 0xdb) // test r11, r11
	a.j8(0x7d, "fin")
	a.emit(0x48, 0xff, 0xc8) // dec rax (sec--)
	a.label("fin")
	a.emit(0x4d, 0x85, 0xd2) // test r10, r10
	a.j8(0x74, "ret")        // je ret (t == NULL)
	a.emit(0x49, 0x89, 0x02) // mov [r10], rax
	a.label("ret")
	a.emit(0xc3) // ret (rax = seconds)
	a.label("fallback")
	a.emit(0x4c, 0x89, 0xd7)                // mov rdi, r10
	a.emit(0xb8, sysTime, 0x00, 0x00, 0x00) // mov eax, 201
	a.emit(0x0f, 0x05)                      // syscall
	a.emit(0xc3)
	return a.resolve()
}

// patchJump returns the 12-byte absolute jump written over a vDSO entry:
// movabs rax, target; jmp rax.
func patchJump(target uint64) []byte {
	b := make([]byte, 0, 12)
	b = append(b, 0x48, 0xb8)
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], target)
	b = append(b, tmp[:]...)
	b = append(b, 0xff, 0xe0) // jmp rax
	return b
}
