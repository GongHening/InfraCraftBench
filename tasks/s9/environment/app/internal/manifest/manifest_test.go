// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package manifest

import "testing"

func TestCanonicalOrderAndEscapes(t *testing.T) {
	m := V1{Model: "sim-70b", Version: "v1", TotalBytes: 3, Files: []FileEntry{
		{Bytes: 2, Name: "b.bin", SHA256: "aa"},
		{Bytes: 1, Name: "a.bin", SHA256: "bb"},
	}}
	m.SortFiles()
	got := string(m.Canonical())
	want := `{"files":[{"bytes":1,"name":"a.bin","sha256":"bb"},{"bytes":2,"name":"b.bin","sha256":"aa"}],"model":"sim-70b","total_bytes":3,"version":"v1"}`
	if got != want {
		t.Fatalf("canonical mismatch\n got %s\nwant %s", got, want)
	}
	if q := QuoteString("a\"b\\c\x01"); q != `"a\"b\\c\u0001"` {
		t.Fatalf("quote: %s", q)
	}
}

func TestParseRejectsTotals(t *testing.T) {
	digest := "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
	ok := `{"files":[{"bytes":5,"name":"a.bin","sha256":"` + digest + `"}],"model":"m","total_bytes":5,"version":"v1"}`
	if _, err := ParseV1([]byte(ok)); err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}
	bad := `{"files":[{"bytes":5,"name":"a.bin","sha256":"` + digest + `"}],"model":"m","total_bytes":6,"version":"v1"}`
	if _, err := ParseV1([]byte(bad)); err == nil {
		t.Fatal("wrong total accepted")
	}
	if _, err := ParseV1([]byte(`{"files":[],"model":"M","total_bytes":0,"version":"v1"}`)); err == nil {
		t.Fatal("upper-case model accepted")
	}
}

func TestNames(t *testing.T) {
	for _, name := range []string{"MANIFEST.json", ".hidden", "a/b", ""} {
		if ValidFileName(name) {
			t.Fatalf("accepted %q", name)
		}
	}
	if !ValidFileName("layers-00.bin") || !ValidVersion("v2.1-rc_3") {
		t.Fatal("rejected valid names")
	}
}
