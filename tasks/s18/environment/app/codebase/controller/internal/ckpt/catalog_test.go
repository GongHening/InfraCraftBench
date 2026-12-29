// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ckpt

import (
	"os"
	"path/filepath"
	"testing"
)

func writeCheckpoint(t *testing.T, root, job string, step string, manifest bool) {
	t.Helper()
	dir := filepath.Join(root, job, "step-"+step)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "state.osck"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if manifest {
		body := `{"format":"osprey-ckpt-v1","step":` + step + `,"world_size":4}`
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestListSkipsDirectoriesWithoutManifest(t *testing.T) {
	root := t.TempDir()
	writeCheckpoint(t, root, "j-1", "20", true)
	writeCheckpoint(t, root, "j-1", "40", false)
	list, err := NewCatalog(root).List("j-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Step != 20 || list[0].WorldSize != 4 {
		t.Fatalf("unexpected catalog %+v", list)
	}
}

func TestLatestStep(t *testing.T) {
	root := t.TempDir()
	catalog := NewCatalog(root)
	if catalog.LatestStep("j-2") != nil {
		t.Fatal("empty job must have no latest checkpoint")
	}
	writeCheckpoint(t, root, "j-2", "20", true)
	writeCheckpoint(t, root, "j-2", "40", true)
	latest := catalog.LatestStep("j-2")
	if latest == nil || *latest != 40 {
		t.Fatalf("latest = %v", latest)
	}
}

func TestPruneKeepsNewest(t *testing.T) {
	root := t.TempDir()
	catalog := NewCatalog(root)
	for _, step := range []string{"20", "40", "60"} {
		writeCheckpoint(t, root, "j-3", step, true)
	}
	retention := NewRetention(catalog, func() map[string]int { return nil }, 0)
	removed, err := retention.Prune("j-3", 2)
	if err != nil || removed != 1 {
		t.Fatalf("removed=%d err=%v", removed, err)
	}
	list, _ := catalog.List("j-3")
	if len(list) != 2 || list[0].Step != 40 {
		t.Fatalf("unexpected catalog after prune %+v", list)
	}
}
