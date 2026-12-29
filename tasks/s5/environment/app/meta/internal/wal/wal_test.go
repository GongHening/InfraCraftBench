// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAppendAndReopen(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := l.Append(2, map[string]int{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if got := l2.LastLSN(); got != 5 {
		t.Fatalf("last lsn %d, want 5", got)
	}
	if got := len(l2.From(2, 0)); got != 3 {
		t.Fatalf("From(2) returned %d records", got)
	}
	if got := len(l2.From(0, 2)); got != 2 {
		t.Fatalf("limit ignored: %d", got)
	}
}

func TestTornTailIsDropped(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := l.Append(3, map[string]string{"k": "v"}); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()
	f, err := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{9, 0, 0, 0, 1, 2}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	l2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.LastLSN() != 3 {
		t.Fatalf("torn tail not dropped: %d", l2.LastLSN())
	}
	rec, err := l2.Append(3, map[string]string{"k": "w"})
	if err != nil || rec.LSN != 4 {
		t.Fatalf("append after recovery: %v %d", err, rec.LSN)
	}
}
