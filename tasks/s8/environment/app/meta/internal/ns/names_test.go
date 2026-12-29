// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"strings"
	"testing"
)

func TestValidName(t *testing.T) {
	cases := map[string]error{
		"model.bin":              nil,
		"step-1200":              nil,
		"":                       StInval,
		".":                      StInval,
		"..":                     StInval,
		"a/b":                    StInval,
		"a\x00b":                 StInval,
		strings.Repeat("n", 255): nil,
		strings.Repeat("n", 256): StNameTooLong,
	}
	for name, want := range cases {
		if got := ValidName(name); got != want {
			t.Errorf("ValidName(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestKeysAndShards(t *testing.T) {
	if got := dentryKey(5, "x"); got != "d/0000000000000005/x" {
		t.Fatalf("dentryKey = %q", got)
	}
	if got := inodeKey(RootIno); got != "i/0000000000000001" {
		t.Fatalf("inodeKey = %q", got)
	}
	if shardOf(RootIno) != 1 || shardOf(8) != 0 || shardOf(11) != 3 {
		t.Fatal("shardOf must be ino modulo 4")
	}
}

func TestMergeChunksTrimsTail(t *testing.T) {
	old := []ChunkRef{{Index: 0, ID: strings.Repeat("a", 32), Len: 4 << 20}, {Index: 1, ID: strings.Repeat("b", 32), Len: 4 << 20}}
	updated := []ChunkRef{{Index: 1, ID: strings.Repeat("c", 32), Len: 100}}
	got := mergeChunks(old, updated, (4<<20)+50, DefaultChunkKiB)
	if len(got) != 2 || got[1].ID != strings.Repeat("c", 32) || got[1].Len != 50 {
		t.Fatalf("unexpected merge: %+v", got)
	}
	if got := mergeChunks(old, nil, 10, DefaultChunkKiB); len(got) != 1 || got[0].Len != 10 {
		t.Fatalf("truncate: %+v", got)
	}
}

func TestStatusNames(t *testing.T) {
	if StNotEmpty.Error() != "NOTEMPTY" || Status(99).Error() != "STATUS_99" {
		t.Fatal("status names")
	}
}
