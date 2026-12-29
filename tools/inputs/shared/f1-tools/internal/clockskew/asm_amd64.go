//go:build linux && amd64

package clockskew

import "encoding/binary"

// asm is a tiny x86-64 code buffer with label support, enough to hand-assemble
// the three vDSO replacement functions. It supports raw byte emission, 64-bit
// immediates, and short (rel8) conditional/unconditional jumps that are
// back-patched once all labels are known. Every jump in the replacements spans
// well under 128 bytes, so rel8 always suffices.
type asm struct {
	buf    []byte
	labels map[string]int
	fixes  []fix
}

type fix struct {
	at    int // index of the rel8 byte to patch
	label string
}

func newAsm() *asm { return &asm{labels: map[string]int{}} }

func (a *asm) emit(b ...byte) { a.buf = append(a.buf, b...) }

func (a *asm) imm64(v uint64) {
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], v)
	a.buf = append(a.buf, tmp[:]...)
}

// movabsR11 emits movabs r11, imm64 (49 BB iv).
func (a *asm) movabsR11(v uint64) { a.emit(0x49, 0xBB); a.imm64(v) }

func (a *asm) label(name string) { a.labels[name] = len(a.buf) }

// j8 emits a one-byte-opcode jump (e.g. 0xEB jmp, 0x74 je, 0x75 jne, 0x7C jl,
// 0x7D jge) with a rel8 displacement to label, patched by resolve.
func (a *asm) j8(op byte, label string) {
	a.emit(op, 0x00)
	a.fixes = append(a.fixes, fix{at: len(a.buf) - 1, label: label})
}

// resolve back-patches every rel8 and returns the finished code.
func (a *asm) resolve() []byte {
	for _, f := range a.fixes {
		target, ok := a.labels[f.label]
		if !ok {
			panic("clockskew asm: undefined label " + f.label)
		}
		d := target - (f.at + 1) // rel8 is relative to the next instruction byte
		if d < -128 || d > 127 {
			panic("clockskew asm: rel8 out of range for " + f.label)
		}
		a.buf[f.at] = byte(int8(d))
	}
	return a.buf
}
