// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"testing"
	"time"
)

func TestUsageAcrossAliasMove(t *testing.T) {
	dir := t.TempDir()
	u, err := openAdapterUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	var sampled []tokenCount
	for i, a := range []boundAdapter{
		{Name: "guide", Version: 1, Release: "guide-r1"},
		{Name: "guide", Version: 2, Release: "guide-r2"},
	} {
		id := "request-" + a.Release
		if err := u.admit("birch", "key", id, time.Unix(100, int64(i)), a); err != nil {
			t.Fatal(err)
		}
		if err := u.deliver(id, 20, int64(4+i)); err != nil {
			t.Fatal(err)
		}
		sampled = append(sampled, tokenCount{id, a.Release, int64(6 + i)})
	}
	u.file.Close()
	u, err = openAdapterUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer u.file.Close()
	rows := u.report("birch", 100, 101, sampled)
	if len(rows) != 2 {
		t.Fatalf("want two device rows, got %v", rows)
	}
	want := []adapterUsageRow{
		{"guide", 1, "guide-r1", 1, 20, 5, 6},
		{"guide", 2, "guide-r2", 0, 0, 0, 7},
	}
	for i, row := range rows {
		if *row != want[i] {
			t.Errorf("got %+v, want %+v", *row, want[i])
		}
	}
}

func TestAdapterUsageSurvivesRestartAndCountsOneUnit(t *testing.T) {
	dir := t.TempDir()
	a := boundAdapter{Name: "guide", Version: 2, Release: "guide-r2"}
	record := func(u *adapterUsage, tag string, at int64, completion int64) {
		t.Helper()
		if err := u.admit("birch", "same-unit", tag, time.Unix(at, 0), a); err != nil {
			t.Fatal(err)
		}
		if err := u.deliver(tag, 20, completion); err != nil {
			t.Fatal(err)
		}
	}
	u, err := openAdapterUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	record(u, "first", 100, 4)
	record(u, "retry", 102, 8)
	record(u, "next-unit", 3700, 3)
	// The process dies while it writes an event.
	if _, err := u.file.WriteString(`{"ID":"next-unit","Prom`); err != nil {
		t.Fatal(err)
	}
	u.file.Close()
	if u, err = openAdapterUsage(dir); err != nil {
		t.Fatal(err)
	}
	record(u, "other-unit", 9000, 1)
	u.file.Close()
	if u, err = openAdapterUsage(dir); err != nil {
		t.Fatal(err)
	}
	defer u.file.Close()
	sampled := []tokenCount{{"first", a.Release, 6}, {"retry", a.Release, 9}, {"next-unit", a.Release, 4}}
	rows := u.report("birch", 100, 101, sampled)
	if len(rows) != 1 {
		t.Fatalf("want one adapter row, got %v", rows)
	}
	row := rows[0]
	if row.Name != a.Name || row.Version != a.Version || row.Release != a.Release ||
		row.Requests != 1 || row.PromptTokens != 20 || row.CompletionTokens != 8 || row.DeviceTokens != 15 {
		t.Fatalf("unexpected usage: %+v", row)
	}
	if got := u.report("birch", 101, 3700, sampled); len(got) != 0 {
		t.Fatalf("retry was counted outside the admission window: %v", got)
	}
	if got := u.report("cedar", 0, 5000, sampled); len(got) != 0 {
		t.Fatalf("foreign tenant usage leaked: %v", got)
	}
	if got := u.report("birch", 3700, 3701, sampled); len(got) != 1 || got[0].DeviceTokens != 4 {
		t.Fatalf("key reuse after 3600s did not create its own unit: %v", got)
	}
}
