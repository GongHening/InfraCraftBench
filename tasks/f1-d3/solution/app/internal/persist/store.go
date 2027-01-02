// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package persist

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"kvref/internal/engine"
)

// ErrBusy: a snapshot is already being written.
var ErrBusy = errors.New("snapshot in progress")

const (
	snapshotFloor = 32 << 20         // the log is not worth a snapshot before it holds this many bytes of records
	snapshotRetry = 10 * time.Second // the server's next attempt after one that failed
)

// Store owns the WAL and the snapshots of one data directory.
type Store struct {
	WAL       *WAL
	dir       string
	eng       *engine.Engine
	hooks     Hooks
	snapMu    sync.Mutex
	snapIndex atomic.Uint64
	logged    atomic.Int64 // bytes of records in the log, counted from the snapshot the server started with
	snapAt    atomic.Int64 // logged when the last snapshot started
}

// Open recovers the engine state from dir and starts the log writer.
func Open(dir string, alwaysSync bool, eng *engine.Engine, hooks Hooks) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w, snapLSN, logged, err := recoverState(dir, eng)
	if err != nil {
		return nil, err
	}
	w.batch, w.hooks, w.retry = !alwaysSync, hooks, retryEvery
	w.cond = sync.NewCond(&w.mu)
	w.room = sync.NewCond(&w.mu)
	w.durCond = sync.NewCond(&w.durMu)
	if w.seg == nil {
		name := filepath.Join(dir, segName(w.nextLSN))
		f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		if err := reserveSpace(syscall.Fallocate, f, 0); err != nil {
			f.Close()
			os.Remove(name)
			return nil, err
		}
		// Zero-filled here, before the log is used, as preallocate does for the others (about a second).
		// A failed fill leaves a segment as good as an unfilled one once it is synced, as in preallocate.
		if zeroFill(f, SegmentBytes, nil, nil) != nil {
			if err := f.Sync(); err != nil {
				f.Close()
				os.Remove(name)
				return nil, err
			}
		}
		if err := syncDir(dir); err != nil {
			return nil, err
		}
		w.seg = f
		w.segments = append(w.segments, segInfo{path: name, first: w.nextLSN})
		w.walBytes.Add(SegmentBytes)
	}
	s := &Store{WAL: w, dir: dir, eng: eng, hooks: hooks}
	s.snapIndex.Store(snapLSN)
	s.logged.Store(logged)
	go w.run()
	go w.retryLoop()
	go w.preallocate()
	go s.snapshotLoop()
	return s, nil
}

// Append is the engine's LogFunc.
func (s *Store) Append(m *engine.Mutation) (uint64, error) {
	lsn, err := s.WAL.Append(m)
	if err == nil {
		s.logged.Add(int64(recordSize(m)))
	}
	return lsn, err
}

func (s *Store) SnapshotIndex() uint64 { return s.snapIndex.Load() }

// Snapshot writes a snapshot now and truncates the WAL behind it.
func (s *Store) Snapshot() (uint64, error) {
	if !s.snapMu.TryLock() {
		return 0, ErrBusy
	}
	defer s.snapMu.Unlock()
	start := s.logged.Load()
	// Every mutation with LSN <= S is applied in memory before the first
	// chunk is read (the engine lock orders them), so the snapshot reflects
	// at least everything up to S.
	S := s.WAL.LastLSN()
	s.WAL.snapping.Store(true) // the zero-fill of the next segment waits meanwhile (zerofill.go)
	err := writeSnapshot(s.dir, s.eng, S, s.WAL.Settle)
	s.WAL.snapping.Store(false)
	if err != nil {
		if s.hooks.SnapshotFailed != nil {
			s.hooks.SnapshotFailed(err)
		}
		return 0, err
	}
	s.snapIndex.Store(S)
	s.snapAt.Store(start)
	if snaps, err := listSnapshots(s.dir); err == nil {
		for _, old := range snaps {
			if old.s < S {
				os.Remove(old.path)
			}
		}
	}
	s.WAL.DropBefore(S)
	if s.hooks.SnapshotDone != nil {
		s.hooks.SnapshotDone()
	}
	return S, nil
}

// A short delete record or a TTL expiry can leave a large snapshot behind
// even when the log is nearly empty. Include the old snapshot and allow for
// the spare preallocated segment when checking the space budget (SNP-007).
func (s *Store) needsSnapshot() bool {
	_, used, _ := s.eng.Stats()
	if s.logged.Load()-s.snapAt.Load() > max(snapshotFloor, used) {
		return true
	}
	size := s.WAL.WALBytes() + SegmentBytes
	if st, err := os.Stat(filepath.Join(s.dir, snapName(s.SnapshotIndex()))); err == nil {
		bytes := st.Size()
		if stat, ok := st.Sys().(*syscall.Stat_t); ok {
			bytes = max(bytes, stat.Blocks*512) // include filesystem block rounding
		}
		size += bytes
	}
	return size > 3*used+(256<<20)
}

func (s *Store) snapshotLoop() {
	var retryAt time.Time
	for now := range time.Tick(time.Second) {
		s.WAL.mu.Lock()
		closed := s.WAL.closed
		s.WAL.mu.Unlock()
		if closed {
			return
		}
		if now.Before(retryAt) || !s.needsSnapshot() {
			continue
		}
		if _, err := s.Snapshot(); err != nil && err != ErrBusy {
			retryAt = now.Add(snapshotRetry) // each attempt fills what is left of a full volume, which writes may need
		}
	}
}

func (s *Store) Close() { s.WAL.Close() }
