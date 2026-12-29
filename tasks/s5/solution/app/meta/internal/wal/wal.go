// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package wal is the metadata write-ahead log: length-prefixed JSON frames with a
// CRC32C each, replayed at startup and shipped to the standby by LSN.
package wal

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// maxFrame bounds a single record; larger frames are treated as a torn tail.
const maxFrame = 64 << 20

// Record is one log entry. LSNs start at 1 and are contiguous.
type Record struct {
	LSN  uint64          `json:"lsn,string"`
	Type uint32          `json:"type"`
	Body json.RawMessage `json:"body"`
}

// Log is an append-only file plus an in-memory copy used for replication.
type Log struct {
	mu      sync.Mutex
	file    *os.File
	path    string
	records []Record
	lastLSN uint64
	digests [][sha256.Size]byte
	ends    []int64
}

// Open replays dir/wal.log, truncating an incomplete tail left by a crash.
func Open(dir string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	l := &Log{file: f, path: path}
	good, err := l.load()
	if err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Truncate(good); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

func (l *Log) load() (int64, error) {
	if _, err := l.file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	r := bufio.NewReader(l.file)
	var offset int64
	header := make([]byte, 8)
	for {
		if _, err := io.ReadFull(r, header); err != nil {
			return offset, nil
		}
		size := binary.LittleEndian.Uint32(header[0:4])
		sum := binary.LittleEndian.Uint32(header[4:8])
		if size == 0 || size > maxFrame {
			return offset, nil
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(r, payload); err != nil {
			return offset, nil
		}
		if crc32.Checksum(payload, castagnoli) != sum {
			return offset, nil
		}
		var rec Record
		if err := json.Unmarshal(payload, &rec); err != nil {
			return offset, fmt.Errorf("wal frame at %d: %w", offset, err)
		}
		if rec.LSN != l.lastLSN+1 {
			return offset, fmt.Errorf("wal lsn gap at offset %d: %d after %d", offset, rec.LSN, l.lastLSN)
		}
		offset += int64(8 + size)
		l.note(rec, payload, offset)
	}
}

// Append assigns the next LSN and makes the record durable on this member.
func (l *Log) Append(typ uint32, body any) (Record, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return Record{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := Record{LSN: l.lastLSN + 1, Type: typ, Body: raw}
	if err := l.write(rec); err != nil {
		return Record{}, err
	}
	return rec, nil
}

// AppendReplicated stores a record received from the primary under its original LSN.
func (l *Log) AppendReplicated(rec Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if rec.LSN <= l.lastLSN {
		return nil
	}
	if rec.LSN != l.lastLSN+1 {
		return fmt.Errorf("replicated lsn %d does not follow %d", rec.LSN, l.lastLSN)
	}
	return l.write(rec)
}

func (l *Log) write(rec Record) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	frame := make([]byte, 8+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32.Checksum(payload, castagnoli))
	copy(frame[8:], payload)
	if _, err := l.file.Write(frame); err != nil {
		return err
	}
	if err := l.file.Sync(); err != nil {
		return err
	}
	var previousEnd int64
	if l.lastLSN > 0 {
		previousEnd = l.ends[l.lastLSN-1]
	}
	l.note(rec, payload, previousEnd+int64(len(frame)))
	return nil
}

func (l *Log) note(rec Record, payload []byte, end int64) {
	hash := sha256.New()
	if l.lastLSN > 0 {
		hash.Write(l.digests[l.lastLSN-1][:])
	}
	hash.Write(payload)
	var digest [sha256.Size]byte
	hash.Sum(digest[:0])
	l.records = append(l.records, rec)
	l.digests = append(l.digests, digest)
	l.ends = append(l.ends, end)
	l.lastLSN = rec.LSN
}

func (l *Log) PrefixDigest(lsn uint64) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lsn == 0 || lsn > l.lastLSN {
		return ""
	}
	return hex.EncodeToString(l.digests[lsn-1][:])
}

func (l *Log) Trim(lsn uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lsn >= l.lastLSN {
		return nil
	}
	var end int64
	if lsn > 0 {
		end = l.ends[lsn-1]
	}
	if err := l.file.Truncate(end); err != nil {
		return err
	}
	if _, err := l.file.Seek(end, io.SeekStart); err != nil {
		return err
	}
	if err := l.file.Sync(); err != nil {
		return err
	}
	l.records, l.digests, l.ends = l.records[:lsn], l.digests[:lsn], l.ends[:lsn]
	l.lastLSN = lsn
	return nil
}

// LastLSN is the highest LSN durable on this member.
func (l *Log) LastLSN() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastLSN
}

// From returns up to limit records with LSN greater than after (limit <= 0: no bound).
func (l *Log) From(after uint64, limit int) []Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	if after >= l.lastLSN {
		return nil
	}
	start := int(after)
	end := len(l.records)
	if limit > 0 && end-start > limit {
		end = start + limit
	}
	out := make([]Record, end-start)
	copy(out, l.records[start:end])
	return out
}

// Replay calls fn for every record in LSN order.
func (l *Log) Replay(fn func(Record) error) error {
	l.mu.Lock()
	records := make([]Record, len(l.records))
	copy(records, l.records)
	l.mu.Unlock()
	for _, rec := range records {
		if err := fn(rec); err != nil {
			return err
		}
	}
	return nil
}

// Close releases the file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}
