// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package lmp implements LMP/1, the binary metadata RPC used by liblattice.
//
// Frame: u32 length | u16 op | u64 request id | payload. Response: u32 length |
// u16 op|0x8000 | u64 request id | u16 status | payload. A payload is one
// tagged value, always a list at the top level:
//
//	0x01 uint (u64)   0x02 int (i64)   0x03 bytes (u32 length + data)
//	0x04 list (u32 count + values)     0x05 nil
package lmp

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	tagUint  byte = 0x01
	tagInt   byte = 0x02
	tagBytes byte = 0x03
	tagList  byte = 0x04
	tagNil   byte = 0x05
)

// Value is uint64, int64, []byte, string, []Value or nil.
type Value = interface{}

// ErrDecode reports malformed payloads.
var ErrDecode = errors.New("lmp: malformed payload")

// Append encodes v at the end of b.
func Append(b []byte, v Value) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, tagNil)
	case uint64:
		b = append(b, tagUint)
		return binary.BigEndian.AppendUint64(b, x)
	case uint32:
		b = append(b, tagUint)
		return binary.BigEndian.AppendUint64(b, uint64(x))
	case int:
		b = append(b, tagInt)
		return binary.BigEndian.AppendUint64(b, uint64(int64(x)))
	case int64:
		b = append(b, tagInt)
		return binary.BigEndian.AppendUint64(b, uint64(x))
	case bool:
		b = append(b, tagUint)
		if x {
			return binary.BigEndian.AppendUint64(b, 1)
		}
		return binary.BigEndian.AppendUint64(b, 0)
	case []byte:
		b = append(b, tagBytes)
		b = binary.BigEndian.AppendUint32(b, uint32(len(x)))
		return append(b, x...)
	case string:
		b = append(b, tagBytes)
		b = binary.BigEndian.AppendUint32(b, uint32(len(x)))
		return append(b, x...)
	case []Value:
		b = append(b, tagList)
		b = binary.BigEndian.AppendUint32(b, uint32(len(x)))
		for _, item := range x {
			b = Append(b, item)
		}
		return b
	default:
		panic(fmt.Sprintf("lmp: cannot encode %T", v))
	}
}

// Decode parses one value and returns the remaining bytes.
func Decode(b []byte, depth int) (Value, []byte, error) {
	if len(b) < 1 || depth > 8 {
		return nil, nil, ErrDecode
	}
	tag, b := b[0], b[1:]
	switch tag {
	case tagNil:
		return nil, b, nil
	case tagUint, tagInt:
		if len(b) < 8 {
			return nil, nil, ErrDecode
		}
		u := binary.BigEndian.Uint64(b)
		if tag == tagInt {
			return int64(u), b[8:], nil
		}
		return u, b[8:], nil
	case tagBytes:
		if len(b) < 4 {
			return nil, nil, ErrDecode
		}
		n := int(binary.BigEndian.Uint32(b))
		if len(b)-4 < n {
			return nil, nil, ErrDecode
		}
		return append([]byte(nil), b[4:4+n]...), b[4+n:], nil
	case tagList:
		if len(b) < 4 {
			return nil, nil, ErrDecode
		}
		n := int(binary.BigEndian.Uint32(b))
		b = b[4:]
		if n > len(b) {
			return nil, nil, ErrDecode
		}
		out := make([]Value, 0, n)
		for i := 0; i < n; i++ {
			var item Value
			var err error
			item, b, err = Decode(b, depth+1)
			if err != nil {
				return nil, nil, err
			}
			out = append(out, item)
		}
		return out, b, nil
	default:
		return nil, nil, ErrDecode
	}
}

// Args gives typed access to request arguments.
type Args []Value

// Uint returns argument i as an unsigned integer.
func (a Args) Uint(i int) (uint64, error) {
	if i >= len(a) {
		return 0, ErrDecode
	}
	switch x := a[i].(type) {
	case uint64:
		return x, nil
	case int64:
		if x < 0 {
			return 0, ErrDecode
		}
		return uint64(x), nil
	}
	return 0, ErrDecode
}

// Int returns argument i as a signed integer.
func (a Args) Int(i int) (int64, error) {
	if i >= len(a) {
		return 0, ErrDecode
	}
	switch x := a[i].(type) {
	case int64:
		return x, nil
	case uint64:
		return int64(x), nil
	}
	return 0, ErrDecode
}

// Str returns argument i as a string.
func (a Args) Str(i int) (string, error) {
	if i >= len(a) {
		return "", ErrDecode
	}
	if x, ok := a[i].([]byte); ok {
		return string(x), nil
	}
	return "", ErrDecode
}

// List returns argument i as a list.
func (a Args) List(i int) ([]Value, error) {
	if i >= len(a) {
		return nil, ErrDecode
	}
	if x, ok := a[i].([]Value); ok {
		return x, nil
	}
	return nil, ErrDecode
}
