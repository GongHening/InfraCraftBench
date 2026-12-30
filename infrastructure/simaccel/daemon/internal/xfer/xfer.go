// Package xfer holds what the daemons and the fabric share about the transfer of KV between devices (interfaces/simaccel.proto
// 0.3, docs/simaccel.md 3.9): the export handle that the SUT passes around, the key that makes and checks it, the names of
// the devices on the fabric, and the time a transfer takes.
//
// A handle is ASCII, at most 128 bytes, and looks like
//
//	kvx1.<uid>.<epoch>.<export id>.<code>
//
// where uid is the name of the exporting device on the fabric, epoch its epoch when the export was made and the export id the
// id there (both 16 lower-case hex digits), and the code 32 hex digits of a MAC over the other fields under a key that is
// derived from the salt of the run. The SUT sees none of the key or the salt: a handle it did not get from ExportKV, or one
// from another run, does not verify. The handle is not secret; it only has to be unforgeable.
package xfer

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"math/bits"
	"strconv"
	"strings"
)

const (
	// HandlePrefix starts every handle; the digit is the version of the format.
	HandlePrefix = "kvx1."
	// MaxHandleLen is the longest handle (simaccel.proto: ExportKVResponse.export).
	MaxHandleLen = 128
	// MaxUIDLen is the longest name of a device on the fabric.
	MaxUIDLen = 32

	// DefaultBandwidth and DefaultLatencyNs are the link of a device: 12.5 GB/s per direction and 30 us per transfer.
	DefaultBandwidth = uint64(12_500_000_000)
	DefaultLatencyNs = uint64(30_000)

	// MaxMessage is the largest message on the connections to the fabric: an image of 16384 blocks of 32 slots is 9 MB.
	MaxMessage = 64 << 20

	// MaxDuration bounds the length of a transfer (the same bound as the time charged for a Step).
	MaxDuration = uint64(1) << 62

	macLen = 16 // bytes of the MAC in a handle (32 hex digits)
)

// ValidUID reports whether s is a name for a device on the fabric: 1 to 32 characters of A-Z a-z 0-9 _ -. The characters
// are chosen so that a name is safe in a handle (no dot), in a file name and in a log line.
func ValidUID(s string) bool {
	if len(s) < 1 || len(s) > MaxUIDLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// Key makes and checks handles. The zero Key is not valid: use DeriveKey.
type Key struct{ k [32]byte }

// DeriveKey derives the handle key from the salt of the run (the salt that the core is created with). The derivation is
// one-way, so a handle and the key tell nothing about the salt.
func DeriveKey(salt [16]byte) Key {
	m := hmac.New(sha256.New, salt[:])
	m.Write([]byte("simaccel kvx1 handle key v1"))
	var k Key
	m.Sum(k.k[:0])
	return k
}

// KeyCheckLen is the length of the key check value in bytes.
const KeyCheckLen = 8

// Check is the key check value of the key: the first 8 bytes of HMAC-SHA256, under the key, of the text "attach". A daemon sends it
// when it attaches to the fabric, and the fabric refuses a value that is not its own: the two were given the same salt, or the
// handles one makes could not be checked by the other. The value tells nothing of the key, which it is a one-way function of.
func (k *Key) Check() [KeyCheckLen]byte {
	m := hmac.New(sha256.New, k.k[:])
	m.Write([]byte("attach"))
	var out [KeyCheckLen]byte
	copy(out[:], m.Sum(nil))
	return out
}

// HexOf is the check value as 16 hex digits (what the logs and the status of the fabric show).
func HexOf(check []byte) string { return hex.EncodeToString(check) }

func (k *Key) mac(uid string, epoch, id uint64) [macLen]byte {
	m := hmac.New(sha256.New, k.k[:])
	m.Write([]byte(HandlePrefix))
	m.Write([]byte{0})
	m.Write([]byte(uid))
	m.Write([]byte{0})
	var b [16]byte
	putHex16(b[:0], epoch)
	m.Write(b[:])
	putHex16(b[:0], id)
	m.Write(b[:])
	var out [macLen]byte
	copy(out[:], m.Sum(nil))
	return out
}

func putHex16(dst []byte, v uint64) []byte {
	const digits = "0123456789abcdef"
	var b [16]byte
	for i := 15; i >= 0; i-- {
		b[i] = digits[v&15]
		v >>= 4
	}
	return append(dst, b[:]...)
}

// Make returns the handle of export id of the device uid in the given epoch. uid must satisfy ValidUID.
func (k *Key) Make(uid string, epoch, id uint64) string {
	var sb strings.Builder
	sb.Grow(len(HandlePrefix) + len(uid) + 1 + 16 + 1 + 16 + 1 + 2*macLen)
	sb.WriteString(HandlePrefix)
	sb.WriteString(uid)
	sb.WriteByte('.')
	var b [16]byte
	sb.Write(putHex16(b[:0], epoch))
	sb.WriteByte('.')
	sb.Write(putHex16(b[:0], id))
	sb.WriteByte('.')
	m := k.mac(uid, epoch, id)
	sb.WriteString(hex.EncodeToString(m[:]))
	return sb.String()
}

// Parse checks a handle and returns the fields it carries. ok is false for anything that is not a handle made by this key:
// the wrong shape, a name that is not valid, or a code that does not match.
func (k *Key) Parse(h string) (uid string, epoch, id uint64, ok bool) {
	if len(h) > MaxHandleLen || !strings.HasPrefix(h, HandlePrefix) {
		return "", 0, 0, false
	}
	parts := strings.Split(h[len(HandlePrefix):], ".")
	if len(parts) != 4 || !ValidUID(parts[0]) || len(parts[1]) != 16 || len(parts[2]) != 16 || len(parts[3]) != 2*macLen {
		return "", 0, 0, false
	}
	epoch, err := strconv.ParseUint(parts[1], 16, 64)
	if err != nil || !lowerHex(parts[1]) {
		return "", 0, 0, false
	}
	id, err = strconv.ParseUint(parts[2], 16, 64)
	if err != nil || !lowerHex(parts[2]) {
		return "", 0, 0, false
	}
	var got [macLen]byte
	if n, err := hex.Decode(got[:], []byte(parts[3])); err != nil || n != macLen || !lowerHex(parts[3]) {
		return "", 0, 0, false
	}
	want := k.mac(parts[0], epoch, id)
	if !hmac.Equal(got[:], want[:]) {
		return "", 0, 0, false
	}
	return parts[0], epoch, id, true
}

func lowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Duration is the time a transfer of the given number of bytes takes on a link, in nanoseconds, before the time scale:
// latency + ceil(bytes * 10^9 / bandwidth) (docs/simaccel.md 3.9). A bandwidth of 0 gives MaxDuration.
func Duration(bytes, bandwidth, latencyNs uint64) uint64 {
	if bandwidth == 0 {
		return MaxDuration
	}
	hi, lo := bits.Mul64(bytes, 1_000_000_000)
	if hi >= bandwidth { // the quotient does not fit in 64 bits
		return MaxDuration
	}
	q, r := bits.Div64(hi, lo, bandwidth)
	if r != 0 {
		q++
	}
	if q > MaxDuration || latencyNs > MaxDuration-q {
		return MaxDuration
	}
	return q + latencyNs
}

// Scale multiplies a duration by the time scale of the importing daemon, rounded to the nearest nanosecond, the way the
// time charged for a Step is (a scale of 1 leaves it as it is).
func Scale(ns uint64, scale float64) uint64 {
	if scale == 1 {
		return ns
	}
	v := float64(ns)*scale + 0.5
	if !(v >= 0) {
		return 0
	}
	if v >= float64(MaxDuration) {
		return MaxDuration
	}
	return uint64(v)
}

// ImageBytes is the size of the image of an export of n blocks of blockTokens slots (17 bytes a slot, simaccel_core.h 7.1).
func ImageBytes(nBlocks, blockTokens uint32) uint64 {
	return uint64(nBlocks) * uint64(blockTokens) * 17
}
