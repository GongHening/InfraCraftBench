// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package textstream

import "unicode/utf8"

// utf8Decoder is the WHATWG UTF-8 decoder in replacement mode (tokenizer.md Section 5).
type utf8Decoder struct {
	cp           rune
	needed, seen int
	lower, upper byte
}

func (d *utf8Decoder) reset() { d.cp, d.needed, d.seen, d.lower, d.upper = 0, 0, 0, 0x80, 0xBF }

// push decodes one byte and appends what it outputs (nothing, one or two scalar values) to out.
func (d *utf8Decoder) push(out []byte, b byte) []byte {
	for {
		if d.needed == 0 {
			switch {
			case b <= 0x7F:
				return append(out, b)
			case b >= 0xC2 && b <= 0xDF:
				d.needed, d.cp = 1, rune(b&0x1F)
			case b >= 0xE0 && b <= 0xEF:
				if b == 0xE0 {
					d.lower = 0xA0
				} else if b == 0xED {
					d.upper = 0x9F
				}
				d.needed, d.cp = 2, rune(b&0x0F)
			case b >= 0xF0 && b <= 0xF4:
				if b == 0xF0 {
					d.lower = 0x90
				} else if b == 0xF4 {
					d.upper = 0x8F
				}
				d.needed, d.cp = 3, rune(b&0x07)
			default:
				return append(out, "\uFFFD"...)
			}
			return out
		}
		if b < d.lower || b > d.upper {
			d.reset()
			out = append(out, "\uFFFD"...)
			continue // the byte is processed again as a first byte
		}
		d.lower, d.upper = 0x80, 0xBF
		d.cp = d.cp<<6 | rune(b&0x3F)
		d.seen++
		if d.seen == d.needed {
			out = utf8.AppendRune(out, d.cp)
			d.reset()
		}
		return out
	}
}

// eof reports whether the bytes of an incomplete character are held, and drops them.
func (d *utf8Decoder) eof() bool {
	if d.needed == 0 {
		return false
	}
	d.reset()
	return true
}
