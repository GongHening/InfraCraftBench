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
	"time"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

const (
	// maxFrame bounds a single record; larger frames are treated as a torn tail.
	maxFrame = 64 << 20
	// maxBatch bounds the bytes From returns, unless one record alone is larger. A batch
	// must fit in one HTTP reply (deploy.md section 5).
	maxBatch = 8 << 20
)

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
	records []Record
	lastLSN uint64
	digests [][sha256.Size]byte // chained, so one digest identifies a whole prefix
	ends    []int64             // file offset after each record
	changed chan struct{}       // closed and replaced when a record is added
	broken  error               // set when a failed write could not be undone
}

// Open replays dir/wal.log, truncating an incomplete tail left by a crash.
func Open(dir string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	l := &Log{file: f, changed: make(chan struct{})}
	err = l.load()
	if err == nil {
		err = l.rewind()
	}
	// A new log must survive a power loss together with the directories that name it.
	if err == nil {
		err = syncDir(dir)
	}
	if err == nil {
		err = syncDir(filepath.Dir(dir))
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// load reads every complete record and stops at the first torn one.
func (l *Log) load() error {
	r := bufio.NewReader(l.file)
	header := make([]byte, 8)
	for {
		if _, err := io.ReadFull(r, header); err != nil {
			return nil
		}
		size := binary.LittleEndian.Uint32(header[0:4])
		sum := binary.LittleEndian.Uint32(header[4:8])
		if size == 0 || size > maxFrame {
			return nil
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil
		}
		if crc32.Checksum(payload, castagnoli) != sum {
			return nil
		}
		var rec Record
		if err := json.Unmarshal(payload, &rec); err != nil {
			return fmt.Errorf("wal frame at %d: %w", l.end(), err)
		}
		if rec.LSN != l.lastLSN+1 {
			return fmt.Errorf("wal lsn gap at offset %d: %d after %d", l.end(), rec.LSN, l.lastLSN)
		}
		l.note(rec, payload)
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

// AppendReplicated stores records received from the primary under their original LSNs and
// makes them durable together.
func (l *Log) AppendReplicated(records ...Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for len(records) > 0 && records[0].LSN <= l.lastLSN {
		records = records[1:]
	}
	for i, rec := range records {
		if rec.LSN != l.lastLSN+1+uint64(i) {
			return fmt.Errorf("replicated lsn %d does not follow %d", rec.LSN, l.lastLSN+uint64(i))
		}
	}
	return l.write(records...)
}

// write adds records with one fsync. After a failure the file is cut back to its last
// complete record: a torn frame in front of later records would hide them on reload.
func (l *Log) write(records ...Record) error {
	if l.broken != nil {
		return l.broken
	}
	if len(records) == 0 {
		return nil
	}
	var frames []byte
	payloads := make([][]byte, len(records))
	for i, rec := range records {
		payload, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		if len(payload) > maxFrame {
			return fmt.Errorf("wal record of %d bytes is too large", len(payload))
		}
		frames = binary.LittleEndian.AppendUint32(frames, uint32(len(payload)))
		frames = binary.LittleEndian.AppendUint32(frames, crc32.Checksum(payload, castagnoli))
		frames = append(frames, payload...)
		payloads[i] = payload
	}
	_, err := l.file.Write(frames)
	if err == nil {
		err = l.file.Sync()
	}
	if err != nil {
		if undo := l.rewind(); undo != nil {
			l.broken = fmt.Errorf("wal unusable after a failed write: %w", undo)
		}
		return err
	}
	for i, rec := range records {
		l.note(rec, payloads[i])
	}
	close(l.changed)
	l.changed = make(chan struct{})
	return nil
}

func (l *Log) note(rec Record, payload []byte) {
	hash := sha256.New()
	if l.lastLSN > 0 {
		hash.Write(l.digests[l.lastLSN-1][:])
	}
	hash.Write(payload)
	var digest [sha256.Size]byte
	hash.Sum(digest[:0])
	end := l.end() + int64(8+len(payload))
	l.records = append(l.records, rec)
	l.digests = append(l.digests, digest)
	l.ends = append(l.ends, end)
	l.lastLSN = rec.LSN
}

// end is the file offset after the last complete record.
func (l *Log) end() int64 {
	if l.lastLSN == 0 {
		return 0
	}
	return l.ends[l.lastLSN-1]
}

// rewind drops everything in the file behind the last complete record.
func (l *Log) rewind() error {
	end := l.end()
	if err := l.file.Truncate(end); err != nil {
		return err
	}
	if _, err := l.file.Seek(end, io.SeekStart); err != nil {
		return err
	}
	return l.file.Sync()
}

// PrefixDigest identifies the content of the log up to lsn ("" when it is not in the log).
func (l *Log) PrefixDigest(lsn uint64) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lsn == 0 || lsn > l.lastLSN {
		return ""
	}
	return hex.EncodeToString(l.digests[lsn-1][:])
}

// Trim drops every record after lsn.
func (l *Log) Trim(lsn uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lsn >= l.lastLSN {
		return nil
	}
	l.records, l.digests, l.ends = l.records[:lsn], l.digests[:lsn], l.ends[:lsn]
	l.lastLSN = lsn
	if err := l.rewind(); err != nil {
		l.broken = fmt.Errorf("wal unusable after a failed trim: %w", err)
		return err
	}
	return nil
}

// LastLSN is the highest LSN durable on this member.
func (l *Log) LastLSN() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastLSN
}

// From returns records with LSN greater than after: at most limit (no bound if it is not
// positive) and at most maxBatch bytes, but at least one when there is any.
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
	var base int64
	if start > 0 {
		base = l.ends[start-1]
	}
	for end-start > 1 && l.ends[end-1]-base > maxBatch {
		end--
	}
	out := make([]Record, end-start)
	copy(out, l.records[start:end])
	return out
}

// Wait returns once the log holds a record after lsn or the limit has passed.
func (l *Log) Wait(lsn uint64, limit time.Duration) {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	for {
		l.mu.Lock()
		last, changed := l.lastLSN, l.changed
		l.mu.Unlock()
		if last > lsn {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			return
		}
	}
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
