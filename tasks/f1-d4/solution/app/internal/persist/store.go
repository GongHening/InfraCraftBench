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

// Store owns the WAL and the snapshots of one data directory.
type Store struct {
	WAL       *WAL
	dir       string
	eng       *engine.Engine
	hooks     Hooks
	snapMu    sync.Mutex
	snapIndex atomic.Uint64
	walAtSnap atomic.Int64 // WAL bytes appended when the last snapshot started
	appended  atomic.Int64 // WAL bytes appended in total
}

// Open recovers the engine state from dir and starts the log writer.
func Open(dir string, alwaysSync bool, eng *engine.Engine, hooks Hooks) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w, snapLSN, err := recoverState(dir, eng)
	if err != nil {
		return nil, err
	}
	w.sync, w.hooks, w.retry, w.syncGap = alwaysSync, hooks, retryEvery, syncEvery
	w.cond = sync.NewCond(&w.mu)
	w.room = sync.NewCond(&w.mu)
	w.durCond = sync.NewCond(&w.durMu)
	if w.seg == nil {
		name := filepath.Join(dir, segName(w.nextLSN))
		f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		if err := reserveSpace(syscall.Fallocate, f, SegmentBytes); err != nil {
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
		w.seg, w.segFirst, w.segOff = f, w.nextLSN, 0
		w.segments = append(w.segments, segInfo{path: name, first: w.nextLSN})
		w.walBytes.Add(SegmentBytes)
	}
	s := &Store{WAL: w, dir: dir, eng: eng, hooks: hooks}
	s.snapIndex.Store(snapLSN)
	go w.run()
	go w.retryLoop()
	go w.preallocate()
	if !alwaysSync {
		go w.syncLoop()
	}
	go s.snapshotLoop()
	return s, nil
}

// Append is the engine's LogFunc.
func (s *Store) Append(m *engine.Mutation) (uint64, error) {
	lsn, err := s.WAL.Append(m)
	if err == nil {
		s.appended.Add(int64(recordSize(m)))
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
	start := s.appended.Load()
	// Every mutation with LSN <= S is applied in memory before the first
	// chunk is read (the engine lock orders them), so the snapshot reflects
	// at least everything up to S.
	S := s.WAL.LastLSN()
	s.WAL.snapping.Store(true) // the zero-fill of the next segment waits meanwhile (zerofill.go)
	_, err := writeSnapshot(s.dir, s.eng, S)
	s.WAL.snapping.Store(false)
	if err != nil {
		return 0, err
	}
	s.snapIndex.Store(S)
	s.walAtSnap.Store(start)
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

// snapshotLoop snapshots once the WAL written since the last snapshot exceeds
// max(64 MiB, used bytes); this bounds disk use to about 3x the live data.
func (s *Store) snapshotLoop() {
	for range time.Tick(time.Second) {
		_, used, _ := s.eng.Stats()
		since := s.appended.Load() - s.walAtSnap.Load()
		if since > max(64<<20, used) {
			s.Snapshot()
		}
	}
}

func (s *Store) Close() { s.WAL.Close() }
