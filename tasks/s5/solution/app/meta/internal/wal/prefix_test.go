// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package wal

import "testing"

func TestDivergentPrefixCanBeTrimmedAndReplayed(t *testing.T) {
	dir := t.TempDir()
	old, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	leader, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	base, err := leader.Append(1, map[string]string{"value": "shared"})
	if err != nil {
		t.Fatal(err)
	}
	if err := old.AppendReplicated(base); err != nil {
		t.Fatal(err)
	}
	if _, err := old.Append(2, map[string]string{"value": "diverged"}); err != nil {
		t.Fatal(err)
	}
	winner, err := leader.Append(2, map[string]string{"value": "authoritative"})
	if err != nil {
		t.Fatal(err)
	}
	if old.PrefixDigest(1) != leader.PrefixDigest(1) || old.PrefixDigest(2) == leader.PrefixDigest(2) {
		t.Fatal("prefix digest did not identify divergence at LSN 2")
	}
	if err := old.Trim(1); err != nil {
		t.Fatal(err)
	}
	if err := old.AppendReplicated(winner); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	old, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if old.LastLSN() != 2 || old.PrefixDigest(2) != leader.PrefixDigest(2) {
		t.Fatal("reopened WAL did not retain the authoritative prefix")
	}
}
